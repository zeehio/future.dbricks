# Cluster environment helpers: runtime and R version checks, versioned volume
# library paths, and installation of R packages through the driver.

BASE_PACKAGES <- c(
  "base", "compiler", "datasets", "graphics", "grDevices", "grid", "methods",
  "parallel", "splines", "stats", "stats4", "tcltk", "tools", "utils"
)

or_else <- function(x, y) {
  if (is.null(x)) y else x
}

retry_api <- function(
  fn,
  ...,
  max_tries = getOption("future.dbricks.retries", 3L),
  delay = getOption("future.dbricks.retry.delay", 0.5)
) {
  max_tries <- as.integer(max_tries)
  if (is.na(max_tries) || max_tries < 1L) {
    max_tries <- 1L
  }
  attempt <- 1L
  repeat {
    result <- tryCatch(
      list(ok = TRUE, value = fn(...)),
      error = function(e) list(ok = FALSE, error = e)
    )
    if (isTRUE(result$ok)) {
      return(result$value)
    }
    if (attempt >= max_tries) {
      stop(result$error)
    }
    Sys.sleep(delay * 2^(attempt - 1L))
    attempt <- attempt + 1L
  }
}

r_major_minor <- function(version) {
  parts <- strsplit(as.character(version), ".", fixed = TRUE)[[1L]]
  if (length(parts) >= 2L) {
    paste(parts[1:2], collapse = ".")
  } else {
    as.character(version)
  }
}

parse_dbr_version <- function(spark_version) {
  if (
    !is.character(spark_version) ||
      length(spark_version) != 1L ||
      is.na(spark_version) ||
      !nzchar(spark_version)
  ) {
    stop(
      "Could not determine the Databricks Runtime version for this cluster.",
      call. = FALSE
    )
  }
  version <- sub("^([0-9]+(?:\\.[0-9]+|\\.[xX])?).*$", "\\1", spark_version)
  version <- gsub("[^A-Za-z0-9._-]", "_", version)
  paste0("DBR", version)
}

validate_volume_path <- function(path, arg) {
  if (
    !is.character(path) ||
      length(path) != 1L ||
      is.na(path) ||
      !nzchar(path)
  ) {
    stop(
      sprintf("`%s` must be a non-empty character scalar.", arg),
      call. = FALSE
    )
  }
  path <- sub("/+$", "", path)
  if (!startsWith(path, "/Volumes/")) {
    stop(
      sprintf(
        "`%s` must be a path inside a Unity Catalog Volume (starting with '/Volumes/').",
        arg
      ),
      call. = FALSE
    )
  }
  path
}

list_all_clusters <- function() {
  clusters <- list()
  page_token <- NULL
  repeat {
    page <- retry_api(
      brickster::db_cluster_list,
      page_size = 100L,
      page_token = page_token
    )
    if (length(page$clusters) > 0L) {
      clusters <- c(clusters, page$clusters)
    }
    page_token <- page$next_page_token
    if (is.null(page_token) || !nzchar(page_token)) {
      break
    }
  }
  clusters
}

resolve_cluster_id <- function(cluster_id) {
  if (
    !is.character(cluster_id) ||
      length(cluster_id) != 1L ||
      is.na(cluster_id) ||
      !nzchar(cluster_id)
  ) {
    stop("`cluster_id` must be a non-empty cluster ID or cluster name.", call. = FALSE)
  }
  clusters <- list_all_clusters()
  ids <- vapply(
    clusters,
    function(cluster) or_else(cluster[["cluster_id"]], NA_character_),
    character(1)
  )
  names <- vapply(
    clusters,
    function(cluster) or_else(cluster[["cluster_name"]], NA_character_),
    character(1)
  )
  if (cluster_id %in% ids) {
    return(cluster_id)
  }
  matches <- which(!is.na(names) & names == cluster_id)
  if (length(matches) == 1L) {
    return(ids[matches[1L]])
  }
  if (length(matches) > 1L) {
    states <- vapply(
      clusters[matches],
      function(cluster) or_else(cluster[["state"]], "unknown"),
      character(1)
    )
    stop(
      sprintf(
        "Multiple Databricks clusters are named '%s': %s. Use a cluster ID instead.",
        cluster_id,
        paste(
          sprintf("%s (%s)", ids[matches], states),
          collapse = ", "
        )
      ),
      call. = FALSE
    )
  }
  found <- tryCatch(
    retry_api(brickster::db_cluster_get, cluster_id),
    error = function(e) NULL
  )
  if (!is.null(found)) {
    return(or_else(found[["cluster_id"]], cluster_id))
  }
  stop(
    sprintf(
      "No Databricks cluster with ID or name '%s' was found.",
      cluster_id
    ),
    call. = FALSE
  )
}

resolve_auto_start_setting <- function() {
  auto_start <- getOption("future.dbricks.auto_start", TRUE)
  if (
    !is.logical(auto_start) ||
      length(auto_start) != 1L ||
      is.na(auto_start)
  ) {
    warning(
      "Invalid future.dbricks.auto_start; using default TRUE.",
      call. = FALSE
    )
    return(TRUE)
  }
  auto_start
}

resolve_positive_option <- function(name, fallback) {
  value <- getOption(name, fallback)
  if (
    !is.numeric(value) ||
      length(value) != 1L ||
      is.na(value) ||
      !is.finite(value) ||
      value <= 0
  ) {
    warning(
      sprintf("Invalid %s; using default %s.", name, fallback),
      call. = FALSE
    )
    return(fallback)
  }
  as.numeric(value)
}

ensure_cluster_running <- function(cluster_id, auto_start = NULL) {
  if (is.null(auto_start)) {
    auto_start <- resolve_auto_start_setting()
  }
  if (
    !is.logical(auto_start) ||
      length(auto_start) != 1L ||
      is.na(auto_start)
  ) {
    stop("`auto_start` must be TRUE or FALSE.", call. = FALSE)
  }
  timeout <- resolve_positive_option("future.dbricks.start.timeout", 1800)
  poll_interval <- resolve_positive_option(
    "future.dbricks.start.poll.interval", 5
  )
  deadline <- Sys.time() + timeout
  started <- FALSE
  waiting_announced <- FALSE
  repeat {
    cluster <- retry_api(brickster::db_cluster_get, cluster_id)
    state <- toupper(or_else(cluster[["state"]], "UNKNOWN"))
    if (identical(state, "RUNNING")) {
      if (started) {
        message(sprintf("Databricks cluster '%s' is running.", cluster_id))
      }
      return(invisible(cluster))
    }
    if (!isTRUE(auto_start)) {
      stop(
        sprintf(
          paste0(
            "Databricks cluster '%s' is not running (state: %s). ",
            "Start it before using future.dbricks or set ",
            "options(future.dbricks.auto_start = TRUE)."
          ),
          cluster_id, state
        ),
        call. = FALSE
      )
    }
    if (identical(state, "TERMINATED")) {
      if (!started) {
        message(
          sprintf(
            "Databricks cluster '%s' is stopped (state: %s); starting it...",
            cluster_id, state
          )
        )
        retry_api(brickster::db_cluster_start, cluster_id)
        started <- TRUE
      }
    } else if (
      state %in% c(
        "PENDING", "STARTING", "RESIZING", "RESTARTING", "TERMINATING"
      )
    ) {
      if (!waiting_announced) {
        message(
          sprintf(
            "Waiting for Databricks cluster '%s' to be running (state: %s)...",
            cluster_id, state
          )
        )
        waiting_announced <- TRUE
      }
    } else {
      stop(
        sprintf(
          "Databricks cluster '%s' cannot be started (state: %s).",
          cluster_id, state
        ),
        call. = FALSE
      )
    }
    if (Sys.time() >= deadline) {
      stop(
        sprintf(
          "Timed out after %.0f seconds waiting for Databricks cluster '%s' to start (state: %s).",
          timeout, cluster_id, state
        ),
        call. = FALSE
      )
    }
    Sys.sleep(poll_interval)
  }
}

cluster_runtime_label <- function(cluster_id) {
  cluster <- ensure_cluster_running(cluster_id)
  parse_dbr_version(cluster$spark_version)
}

check_volume_dir <- function(volume_dir) {
  volume_dir <- validate_volume_path(volume_dir, "volume_dir")
  exists <- retry_api(brickster::db_volume_dir_exists, volume_dir)
  if (!isTRUE(exists)) {
    stop(
      sprintf(
        "`volume_dir` does not exist or is not accessible: %s",
        volume_dir
      ),
      call. = FALSE
    )
  }
  local_probe <- tempfile(fileext = ".txt")
  on.exit(unlink(local_probe), add = TRUE)
  writeLines("probe", local_probe)
  probe <- file.path(
    volume_dir,
    paste0(
      ".future-dbricks-probe-",
      Sys.getpid(), "-",
      gsub("\\.", "", format(Sys.time(), "%Y%m%d%H%M%OS6"))
    )
  )
  write_error <- tryCatch(
    {
      retry_api(
        brickster::db_volume_write,
        probe, local_probe,
        overwrite = TRUE
      )
      NULL
    },
    error = function(e) e
  )
  if (inherits(write_error, "error")) {
    stop(
      sprintf(
        "`volume_dir` is not writable: %s (%s)",
        volume_dir, conditionMessage(write_error)
      ),
      call. = FALSE
    )
  }
  try(retry_api(brickster::db_volume_delete, probe), silent = TRUE)
  invisible(TRUE)
}

lib_dir_with_suffix <- function(lib_dir_base, dbr_label, r_version) {
  suffix <- paste0("-", dbr_label, "-R", r_major_minor(r_version))
  existing <- regmatches(
    lib_dir_base,
    regexpr("-DBR[^-/]+-R[0-9]+\\.[0-9]+$", lib_dir_base)
  )
  if (length(existing) == 1L && nzchar(existing)) {
    if (identical(existing, suffix)) {
      return(lib_dir_base)
    }
    base_without <- substr(
      lib_dir_base,
      1L,
      nchar(lib_dir_base) - nchar(existing)
    )
    stop(
      sprintf(
        paste0(
          "Incompatible `lib_dir` suffix '%s' with cluster runtime (%s, R %s). ",
          "Expected suffix '%s', i.e. '%s'."
        ),
        existing, dbr_label, r_major_minor(r_version), suffix,
        paste0(base_without, suffix)
      ),
      call. = FALSE
    )
  }
  paste0(lib_dir_base, suffix)
}

r_string_literal <- function(x) {
  encodeString(x, quote = "\"")
}

r_vector_literal <- function(x) {
  if (length(x) == 0L) {
    return("character(0)")
  }
  paste0(
    "c(",
    paste(vapply(x, r_string_literal, character(1)), collapse = ", "),
    ")"
  )
}

env_query_command <- function(lib_dir = NULL, packages = character()) {
  lib_literal <- if (is.null(lib_dir)) "NULL" else r_string_literal(lib_dir)
  pkgs_literal <- r_vector_literal(packages)
  paste0(
    "(function() {\n",
    "  lib <- ", lib_literal, "\n",
    "  if (!is.null(lib) && dir.exists(lib)) .libPaths(c(lib, .libPaths()))\n",
    "  cat(\"R_VERSION\\t\", as.character(getRversion()), \"\\n\", sep = \"\")\n",
    "  fut <- tryCatch(as.character(packageVersion(\"future\")), error = function(e) \"MISSING\")\n",
    "  cat(\"FUTURE_VERSION\\t\", fut, \"\\n\", sep = \"\")\n",
    "  pkgs <- ", pkgs_literal, "\n",
    "  for (p in pkgs) {\n",
    "    v <- tryCatch(as.character(packageVersion(p)), error = function(e) \"MISSING\")\n",
    "    cat(\"PKG\\t\", p, \"\\t\", v, \"\\n\", sep = \"\")\n",
    "  }\n",
    "  ip <- installed.packages()\n",
    "  if (nrow(ip) > 0L) {\n",
    "    ip <- ip[!duplicated(ip[, \"Package\"]), , drop = FALSE]\n",
    "    cat(sprintf(\"PKG\\t%s\\t%s\\n\", ip[, \"Package\"], ip[, \"Version\"]), sep = \"\")\n",
    "  }\n",
    "  invisible(NULL)\n",
    "})()"
  )
}

parse_env_query <- function(output) {
  lines <- strsplit(as.character(output), "\r?\n", perl = TRUE)[[1L]]
  r_version <- NA_character_
  future_version <- NA_character_
  packages <- character()
  for (line in lines) {
    fields <- strsplit(line, "\t", fixed = TRUE)[[1L]]
    if (length(fields) < 2L) {
      next
    }
    key <- fields[1L]
    if (identical(key, "R_VERSION")) {
      r_version <- fields[2L]
    } else if (identical(key, "FUTURE_VERSION")) {
      future_version <- if (identical(fields[2L], "MISSING")) {
        NA_character_
      } else {
        fields[2L]
      }
    } else if (identical(key, "PKG") && length(fields) >= 3L) {
      value <- if (identical(fields[3L], "MISSING")) {
        NA_character_
      } else {
        fields[3L]
      }
      if (!fields[2L] %in% names(packages)) {
        packages[[fields[2L]]] <- value
      }
    }
  }
  list(
    r_version = r_version,
    future_version = future_version,
    packages = packages
  )
}

run_cluster_command <- function(
  cluster_id,
  command,
  context_id = NULL,
  language = "r",
  timeout = getOption("future.dbricks.command.timeout", 300),
  poll_interval = 0.2
) {
  own_context <- is.null(context_id)
  if (own_context) {
    context_id <- brickster::db_context_create(
      cluster_id = cluster_id,
      language = language
    )$id
    on.exit(
      try(
        retry_api(brickster::db_context_destroy, cluster_id, context_id),
        silent = TRUE
      ),
      add = TRUE
    )
  }
  command <- paste(command, collapse = "\n")
  cmd <- brickster::db_context_command_run(
    cluster_id = cluster_id,
    context_id = context_id,
    language = language,
    command = command
  )
  deadline <- Sys.time() + timeout
  i <- 1L
  repeat {
    st <- retry_api(
      brickster::db_context_command_status,
      cluster_id = cluster_id,
      context_id = context_id,
      command_id = cmd$id
    )
    status <- st$status
    if (is_terminal_status(status)) {
      break
    }
    if (Sys.time() > deadline) {
      try(
        retry_api(
          brickster::db_context_command_cancel,
          cluster_id = cluster_id,
          context_id = context_id,
          command_id = cmd$id
        ),
        silent = TRUE
      )
      stop("Timed out waiting for a Databricks command to finish.", call. = FALSE)
    }
    Sys.sleep(min(poll_interval * 1.5^(i - 1L), 2))
    i <- i + 1L
  }
  results <- st$results
  if (
    !identical(tolower(status), "finished") ||
      identical(results$resultType, "error")
  ) {
    cause <- tryCatch(
      utils::getFromNamespace("handle_cmd_error", "brickster")(st, language),
      error = function(e) {
        or_else(
          or_else(results$cause, results$summary),
          sprintf("Databricks command ended with status '%s'.", status)
        )
      }
    )
    stop(cause, call. = FALSE)
  }
  if (identical(results$resultType, "text")) {
    return(or_else(results$data, ""))
  }
  if (is.null(results)) {
    return("")
  }
  or_else(results$data, "")
}

query_cluster_env <- function(
  cluster_id,
  lib_dir = NULL,
  packages = character(),
  context_id = NULL
) {
  output <- run_cluster_command(
    cluster_id = cluster_id,
    command = env_query_command(lib_dir = lib_dir, packages = packages),
    context_id = context_id
  )
  parse_env_query(output)
}

cluster_library_info <- function(
  cluster_id,
  lib_dir_base,
  packages = character()
) {
  if (!is.null(lib_dir_base)) {
    lib_dir_base <- validate_volume_path(lib_dir_base, "lib_dir")
  }
  dbr_label <- cluster_runtime_label(cluster_id)
  context_id <- brickster::db_context_create(
    cluster_id = cluster_id,
    language = "r"
  )$id
  on.exit(
    try(
      retry_api(brickster::db_context_destroy, cluster_id, context_id),
      silent = TRUE
    ),
    add = TRUE
  )
  r_info <- query_cluster_env(
    cluster_id = cluster_id,
    lib_dir = NULL,
    context_id = context_id
  )
  if (is.na(r_info$r_version)) {
    stop("Could not determine the R version of the Databricks cluster.", call. = FALSE)
  }
  lib_dir <- if (is.null(lib_dir_base)) {
    NULL
  } else {
    lib_dir_with_suffix(lib_dir_base, dbr_label, r_info$r_version)
  }
  info <- query_cluster_env(
    cluster_id = cluster_id,
    lib_dir = lib_dir,
    packages = packages,
    context_id = context_id
  )
  info$cluster_id <- cluster_id
  info$dbr <- dbr_label
  info$lib_dir_base <- lib_dir_base
  info$lib_dir <- lib_dir
  info
}

future_required_packages <- function(future) {
  pkgs <- future[["packages"]]
  if (is.null(pkgs)) {
    pkgs <- character()
  }
  code <- paste(deparse(future[["expr"]]), collapse = "\n")
  ns_hits <- regmatches(
    code,
    gregexpr("[A-Za-z][A-Za-z0-9.]*(?=::)", code, perl = TRUE)
  )[[1L]]
  lib_calls <- regmatches(
    code,
    gregexpr(
      "(library|require)\\(\\s*[\"']?[A-Za-z][A-Za-z0-9.]*",
      code,
      perl = TRUE
    )
  )[[1L]]
  lib_hits <- sub(
    "^(library|require)\\(\\s*[\"']?",
    "",
    lib_calls,
    perl = TRUE
  )
  global_hits <- character()
  globals <- future[["globals"]]
  if (is.list(globals)) {
    for (g in globals) {
      if (is.function(g)) {
        env_name <- environmentName(environment(g))
        if (startsWith(env_name, "package:")) {
          global_hits <- c(global_hits, sub("^package:", "", env_name))
        }
      }
    }
  }
  all_pkgs <- unique(c(pkgs, ns_hits, lib_hits, global_hits))
  all_pkgs <- all_pkgs[nzchar(all_pkgs)]
  setdiff(all_pkgs, BASE_PACKAGES)
}

apply_version_policy <- function(policy, message) {
  if (identical(policy, "error")) {
    stop(message, call. = FALSE)
  }
  if (identical(policy, "warning")) {
    warning(message, call. = FALSE)
  }
  invisible(NULL)
}

local_package_version <- function(package) {
  tryCatch(
    as.character(utils::packageVersion(package)),
    error = function(e) NA_character_
  )
}

compare_env_versions <- function(
  info,
  packages = character(),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore")
) {
  r_version_policy <- match.arg(r_version_policy)
  future_version_policy <- match.arg(future_version_policy)
  local_r <- as.character(getRversion())
  local_future <- local_package_version("future")
  cluster_r <- info$r_version
  cluster_future <- info$future_version
  r_match <- identical(
    r_major_minor(local_r),
    r_major_minor(cluster_r)
  )
  future_missing <- is.na(cluster_future)
  future_match <- !future_missing && identical(cluster_future, local_future)

  if (!r_match) {
    apply_version_policy(
      r_version_policy,
      sprintf(
        "Local R %s does not match the cluster R %s (major.minor versions should match).",
        local_r, cluster_r
      )
    )
  }
  if (future_missing) {
    lib_msg <- if (is.null(info$lib_dir)) {
      "Install it as a cluster library"
    } else {
      sprintf(
        paste0(
          "Install it with dbricks_install_packages(cluster_id = \"%s\", ",
          "lib_dir = \"%s\", packages = \"future\")"
        ),
        or_else(info$cluster_id, "<cluster_id>"),
        or_else(info$lib_dir_base, info$lib_dir)
      )
    }
    apply_version_policy(
      future_version_policy,
      sprintf(
        "The 'future' package is not available on the Databricks cluster. %s.",
        lib_msg
      )
    )
  } else if (!future_match) {
    apply_version_policy(
      future_version_policy,
      sprintf(
        "Local 'future' %s does not match cluster 'future' %s. Install the same version on both sides.",
        local_future, cluster_future
      )
    )
  }

  pkgs <- unique(as.character(packages))
  local_versions <- vapply(pkgs, local_package_version, character(1))
  cluster_versions <- unname(info$packages[pkgs])
  cluster_versions[is.na(cluster_versions)] <- NA_character_
  packages_df <- data.frame(
    package = pkgs,
    local_version = unname(local_versions),
    cluster_version = cluster_versions,
    available = !is.na(cluster_versions),
    same_version = !is.na(cluster_versions) &
      !is.na(local_versions) &
      cluster_versions == local_versions,
    stringsAsFactors = FALSE
  )
  structure(
    list(
      dbr = info$dbr,
      lib_dir = info$lib_dir,
      lib_dir_base = info$lib_dir_base,
      local_r = local_r,
      cluster_r = cluster_r,
      r_match = r_match,
      local_future = local_future,
      cluster_future = cluster_future,
      future_match = future_match,
      future_missing = future_missing,
      packages = packages_df
    ),
    class = "future_dbricks_env_check"
  )
}

#' Check the Databricks cluster environment
#'
#' Compare the local and cluster versions of R and the \pkg{future} package,
#' and check which requested packages are available in the cluster and in the
#' versioned package library on the Unity Catalog Volume.
#'
#' @param cluster_id Character scalar. The ID or exact name of an interactive
#'   Databricks cluster. If a name matches several clusters, an error lists the
#'   matching IDs. A stopped (`TERMINATED`) cluster is started automatically
#'   unless `options(future.dbricks.auto_start = FALSE)` is set.
#' @param lib_dir Character scalar or `NULL`. Base path in a Unity Catalog
#'   Volume where R packages are installed, for example
#'   `"/Volumes/main/default/r-libs"`. A version suffix such as
#'   `"-DBR17.3-R4.6"` is appended automatically based on the cluster runtime
#'   and R version. If `NULL`, no volume library is used.
#' @param packages Optional character vector of package names to check.
#' @param r_version_policy One of `"warning"`, `"error"` or `"ignore"` when
#'   local and cluster R major.minor versions differ. Defaults to `"warning"`.
#' @param future_version_policy One of `"error"`, `"warning"` or `"ignore"` when
#'   the \pkg{future} package is missing or differs between local and cluster.
#'   Defaults to `"error"`.
#'
#' @returns An object of class `future_dbricks_env_check` with the resolved
#'   library path and version comparisons. It has a `print()` method.
#' @seealso [dbricks_cluster()], [dbricks_install_packages()]
#' @examples
#' \dontrun{
#' dbricks_check_env(
#'   cluster_id = "0123-456789-abcdef",
#'   lib_dir = "/Volumes/main/default/r-libs",
#'   packages = c("future", "dplyr")
#' )
#' }
#' @export
dbricks_check_env <- function(
  cluster_id,
  lib_dir = NULL,
  packages = character(),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore")
) {
  r_version_policy <- match.arg(r_version_policy)
  future_version_policy <- match.arg(future_version_policy)
  packages <- unique(as.character(packages))
  cluster_id <- resolve_cluster_id(cluster_id)
  info <- cluster_library_info(
    cluster_id = cluster_id,
    lib_dir_base = lib_dir,
    packages = packages
  )
  info$cluster_id <- cluster_id
  compare_env_versions(
    info,
    packages = packages,
    r_version_policy = r_version_policy,
    future_version_policy = future_version_policy
  )
}

#' @export
print.future_dbricks_env_check <- function(x, ...) {
  cat("Databricks runtime:", x$dbr, "\n")
  cat(
    "Library path:",
    or_else(x$lib_dir, "<cluster libraries only>"),
    "\n"
  )
  cat(
    sprintf(
      "R: local %s | cluster %s (%s)\n",
      x$local_r,
      x$cluster_r,
      if (x$r_match) "match" else "MISMATCH"
    )
  )
  cluster_future <- if (x$future_missing) {
    "missing"
  } else {
    x$cluster_future
  }
  cat(
    sprintf(
      "future: local %s | cluster %s (%s)\n",
      x$local_future,
      cluster_future,
      if (x$future_match) "match" else "MISMATCH"
    )
  )
  if (nrow(x$packages) > 0L) {
    cat("Packages:\n")
    for (i in seq_len(nrow(x$packages))) {
      row <- x$packages[i, , drop = FALSE]
      status <- if (!row$available) {
        "missing"
      } else if (isTRUE(row$same_version)) {
        row$cluster_version
      } else {
        sprintf("%s (local %s)", row$cluster_version, row$local_version)
      }
      cat(sprintf("  %s: %s\n", row$package, status))
    }
  }
  invisible(x)
}

default_cran_repo <- function() {
  repos <- getOption("repos")
  if (is.null(repos) || length(repos) == 0L) {
    return("https://cloud.r-project.org")
  }
  repo <- unname(repos["CRAN"])
  if (is.na(repo) || !nzchar(repo) || identical(repo, "@CRAN@")) {
    repo <- unname(repos[[1L]])
  }
  if (is.na(repo) || !nzchar(repo) || identical(repo, "@CRAN@")) {
    "https://cloud.r-project.org"
  } else {
    repo
  }
}

install_packages_command <- function(
  lib_dir,
  packages,
  repos,
  dependencies,
  extra_args,
  bioc = FALSE
) {
  extra_literal <- paste(deparse(extra_args, width.cutoff = 500L), collapse = " ")
  deps_literal <- paste(
    deparse(dependencies, width.cutoff = 500L),
    collapse = " "
  )
  if (isTRUE(bioc)) {
    install_block <- paste0(
      "  .libPaths(c(staging, lib, .libPaths()))\n",
      "  options(repos = c(CRAN = repos))\n",
      "  if (!requireNamespace(\"BiocManager\", quietly = TRUE)) {\n",
      "    install.packages(\"BiocManager\", lib = staging, repos = repos)\n",
      "  }\n",
      "  if (!requireNamespace(\"BiocManager\", quietly = TRUE)) {\n",
      "    stop(\"Failed to install BiocManager\")\n",
      "  }\n",
      "  do.call(\n",
      "    BiocManager::install,\n",
      "    c(list(pkgs, lib = staging, update = FALSE, ask = FALSE, dependencies = deps), extra)\n",
      "  )\n"
    )
  } else {
    install_block <- paste0(
      "  .libPaths(c(staging, lib, .libPaths()))\n",
      "  do.call(\n",
      "    install.packages,\n",
      "    c(list(pkgs, lib = staging, repos = repos, dependencies = deps), extra)\n",
      "  )\n"
    )
  }
  paste0(
    "(function() {\n",
    "  lib <- ", r_string_literal(lib_dir), "\n",
    "  pkgs <- ", r_vector_literal(packages), "\n",
    "  repos <- ", r_string_literal(repos), "\n",
    "  deps <- ", deps_literal, "\n",
    "  extra <- ", extra_literal, "\n",
    "  dir.create(lib, recursive = TRUE, showWarnings = FALSE)\n",
    "  if (!dir.exists(lib)) {\n",
    "    stop(sprintf(\"Could not create library directory: %s\", lib))\n",
    "  }\n",
    "  staging <- tempfile(\"future-databricks-lib-\")\n",
    "  dir.create(staging, recursive = TRUE)\n",
    "  on.exit(unlink(staging, recursive = TRUE, force = TRUE), add = TRUE)\n",
    install_block,
    "  installed <- list.dirs(staging, full.names = FALSE, recursive = FALSE)\n",
    "  installed <- installed[!startsWith(installed, \".\")]\n",
    "  lib_pkgs <- list.dirs(lib, full.names = FALSE, recursive = FALSE)\n",
    "  lib_pkgs <- lib_pkgs[!startsWith(lib_pkgs, \".\")]\n",
    "  failed <- setdiff(pkgs, union(installed, lib_pkgs))\n",
    "  if (length(failed) > 0L) {\n",
    "    stop(sprintf(\n",
    "      \"Failed to install package(s): %s\",\n",
    "      paste(failed, collapse = \", \")\n",
    "    ))\n",
    "  }\n",
    "  backup <- tempfile(\"future-databricks-backup-\")\n",
    "  dir.create(backup, recursive = TRUE)\n",
    "  on.exit(unlink(backup, recursive = TRUE, force = TRUE), add = TRUE)\n",
    "  for (p in installed) {\n",
    "    dest <- file.path(lib, p)\n",
    "    had_old <- dir.exists(dest)\n",
    "    if (had_old) {\n",
    "      ok_backup <- file.copy(dest, backup, recursive = TRUE, overwrite = TRUE)\n",
    "      if (!isTRUE(ok_backup)) {\n",
    "        stop(sprintf(\"Failed to back up package %s from %s\", p, lib))\n",
    "      }\n",
    "      unlink(dest, recursive = TRUE, force = TRUE)\n",
    "    }\n",
    "    ok <- file.copy(file.path(staging, p), lib, recursive = TRUE, overwrite = TRUE)\n",
    "    if (!isTRUE(ok)) {\n",
    "      if (had_old) {\n",
    "        file.copy(file.path(backup, p), lib, recursive = TRUE, overwrite = TRUE)\n",
    "      }\n",
    "      stop(sprintf(\"Failed to copy package %s into %s\", p, lib))\n",
    "    }\n",
    "  }\n",
    "  .libPaths(setdiff(.libPaths(), staging))\n",
    "  versions <- vapply(\n",
    "    pkgs,\n",
    "    function(p) {\n",
    "      tryCatch(\n",
    "        {\n",
    "          loadNamespace(p)\n",
    "          as.character(packageVersion(p))\n",
    "        },\n",
    "        error = function(e) \"MISSING\"\n",
    "      )\n",
    "    },\n",
    "    character(1)\n",
    "  )\n",
    "  bad <- names(versions)[versions == \"MISSING\"]\n",
    "  if (length(bad) > 0L) {\n",
    "    stop(sprintf(\n",
    "      \"Installed package(s) cannot be loaded from %s: %s\",\n",
    "      lib, paste(bad, collapse = \", \")\n",
    "    ))\n",
    "  }\n",
    "  manifest_path <- file.path(lib, \".future-databricks-manifest.rds\")\n",
    "  manifest <- if (file.exists(manifest_path)) {\n",
    "    tryCatch(readRDS(manifest_path), error = function(e) list())\n",
    "  } else {\n",
    "    list()\n",
    "  }\n",
    "  manifest_packages <- manifest$packages\n",
    "  if (is.null(manifest_packages)) manifest_packages <- character()\n",
    "  manifest_packages[names(versions)] <- versions\n",
    "  manifest$packages <- manifest_packages\n",
    "  manifest$updated <- format(Sys.time(), \"%Y-%m-%dT%H:%M:%SZ\", tz = \"UTC\")\n",
    "  local_manifest <- tempfile(fileext = \".rds\")\n",
    "  saveRDS(manifest, local_manifest)\n",
    "  if (!isTRUE(file.copy(local_manifest, manifest_path, overwrite = TRUE))) {\n",
    "    stop(sprintf(\"Failed to write manifest in %s\", lib))\n",
    "  }\n",
    "  cat(sprintf(\"INSTALLED\\t%s\\t%s\\n\", names(versions), versions), sep = \"\")\n",
    "})()"
  )
}

parse_install_output <- function(output) {
  lines <- strsplit(as.character(output), "\r?\n", perl = TRUE)[[1L]]
  installed <- list()
  for (line in lines) {
    fields <- strsplit(line, "\t", fixed = TRUE)[[1L]]
    if (length(fields) == 3L && identical(fields[1L], "INSTALLED")) {
      installed[[fields[2L]]] <- fields[3L]
    }
  }
  data.frame(
    package = names(installed),
    version = unname(unlist(installed)),
    stringsAsFactors = FALSE
  )
}

#' Install R packages into the volume library
#'
#' Install packages on the Databricks cluster and copy them into the versioned
#' package library in a Unity Catalog Volume.
#'
#' Packages are compiled and installed in a temporary directory on the cluster
#' driver first (the Unity Catalog Volume FUSE mount does not support the append
#' operations used during package installation), and the installed package
#' directories are then copied into the volume library.
#'
#' Set `bioc = TRUE` to install Bioconductor packages through
#' `BiocManager::install()`. `BiocManager` chooses the Bioconductor release
#' matching the cluster R version, and `repos` is used as the CRAN repository
#' for CRAN dependencies. Bioconductor packages with compiled code may require
#' system libraries on the cluster nodes.
#'
#' @inheritParams dbricks_check_env
#' @param lib_dir Character scalar. Base path in a Unity Catalog Volume where
#'   packages are installed. The version suffix is appended automatically (for
#'   example, `"-DBR17.3-R4.6"`). A path already ending with the matching
#'   suffix is also accepted; a mismatching suffix is an error.
#' @param packages Character vector of package names to install.
#' @param repos Character scalar. CRAN or Posit Package Manager repository URL.
#'   Defaults to the local `CRAN` repository option, or CRAN if unset.
#' @param dependencies Passed to [utils::install.packages()] (or to
#'   `BiocManager::install()` when `bioc = TRUE`). Defaults to `NA`.
#' @param bioc Logical scalar. If `TRUE`, install packages and their
#'   dependencies with `BiocManager::install()`. Defaults to `FALSE`.
#' @param timeout Numeric scalar. Maximum time in seconds to wait for the
#'   installation command. Defaults to 1800 seconds.
#' @param ... Additional arguments passed to [utils::install.packages()] (or to
#'   `BiocManager::install()` when `bioc = TRUE`) on the cluster. They must be
#'   simple R values that can be embedded in the command.
#'
#' @returns A data frame with the installed package names and versions.
#' @seealso [dbricks_check_env()], [dbricks_cluster()]
#' @examples
#' \dontrun{
#' dbricks_install_packages(
#'   cluster_id = "0123-456789-abcdef",
#'   lib_dir = "/Volumes/main/default/r-libs",
#'   packages = c("future", "jsonlite")
#' )
#'
#' dbricks_install_packages(
#'   cluster_id = "0123-456789-abcdef",
#'   lib_dir = "/Volumes/main/default/r-libs",
#'   packages = "BiocGenerics",
#'   bioc = TRUE
#' )
#' }
#' @export
dbricks_install_packages <- function(
  cluster_id,
  lib_dir,
  packages,
  repos = NULL,
  dependencies = NA,
  bioc = FALSE,
  timeout = getOption("future.dbricks.install.timeout", 1800),
  ...
) {
  if (
    !is.character(packages) ||
      length(packages) == 0L ||
      anyNA(packages) ||
      any(!nzchar(packages))
  ) {
    stop("`packages` must be a non-empty character vector.", call. = FALSE)
  }
  packages <- unique(packages)
  if (is.null(repos)) {
    repos <- default_cran_repo()
  }
  if (
    !is.character(repos) ||
      length(repos) != 1L ||
      is.na(repos) ||
      !nzchar(repos)
  ) {
    stop("`repos` must be a non-empty character scalar.", call. = FALSE)
  }
  if (!is.logical(bioc) || length(bioc) != 1L || is.na(bioc)) {
    stop("`bioc` must be TRUE or FALSE.", call. = FALSE)
  }
  cluster_id <- resolve_cluster_id(cluster_id)
  lib_dir_base <- validate_volume_path(lib_dir, "lib_dir")
  info <- cluster_library_info(
    cluster_id = cluster_id,
    lib_dir_base = lib_dir_base,
    packages = character()
  )
  effective_lib <- info$lib_dir
  message(
    sprintf(
      "Installing %s%s into %s (cluster %s, R %s)",
      paste(packages, collapse = ", "),
      if (isTRUE(bioc)) " (Bioconductor)" else "",
      effective_lib,
      info$dbr,
      info$r_version
    )
  )
  extra_args <- list(...)
  output <- run_cluster_command(
    cluster_id = cluster_id,
    command = install_packages_command(
      lib_dir = effective_lib,
      packages = packages,
      repos = repos,
      dependencies = dependencies,
      extra_args = extra_args,
      bioc = bioc
    ),
    timeout = timeout
  )
  parse_install_output(output)
}
