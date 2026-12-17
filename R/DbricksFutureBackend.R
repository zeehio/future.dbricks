# future.dbricks: Future API backend on the Databricks Command Execution API.
#
# Design
#  * worker  = one R execution context on an interactive cluster (pooled/reused)
#  * payload = getFutureData(future) saved as RDS in a UC Volume (input.rds)
#  * cluster = future:::evalFuture(readRDS(input.rds)) -> output.rds (FutureResult)
#  * client  = polls command status; downloads output.rds in result()
#
# Requirements on the cluster: R available (dedicated/single-user access mode),
# /Volumes FUSE access, and the 'future' package (plus any packages the future uses).
#
# Modelled on future.callr (future >= 1.58). NOT YET TESTED against a workspace.
# brickster argument names/return fields to verify are marked with VERIFY.

# --- helpers --------------------------------------------------------------

import_future <- function(name) utils::getFromNamespace(name, "future")

registry <- function(...) import_future("FutureRegistry")(...)

TERMINAL_STATUSES <- c("finished", "error", "cancelled", "canceled")

is_terminal_status <- function(status) {
  !is.null(status) && tolower(status) %in% TERMINAL_STATUSES
}

resolve_poll_settings <- function() {
  fallback_interval <- 0.25
  fallback_alpha <- 1.5
  fallback_max <- 5
  check_value <- function(x, name, fallback, threshold, strict) {
    valid <- is.numeric(x) &&
      length(x) == 1L &&
      !is.na(x) &&
      is.finite(x) &&
      if (strict) x > threshold else x >= threshold
    if (!valid) {
      warning(
        sprintf("Invalid %s; using default %s.", name, fallback),
        call. = FALSE
      )
      return(fallback)
    }
    as.numeric(x)
  }
  interval <- getOption(
    "future.dbricks.wait.interval",
    getOption("future.wait.interval", fallback_interval)
  )
  alpha <- getOption(
    "future.dbricks.wait.alpha",
    getOption("future.wait.alpha", fallback_alpha)
  )
  max_interval <- getOption(
    "future.dbricks.wait.max.interval",
    fallback_max
  )
  interval <- check_value(
    interval, "future.dbricks.wait.interval", fallback_interval, 0, TRUE
  )
  alpha <- check_value(
    alpha, "future.dbricks.wait.alpha", fallback_alpha, 1, FALSE
  )
  max_interval <- check_value(
    max_interval, "future.dbricks.wait.max.interval", fallback_max, 0, TRUE
  )
  if (max_interval < interval) {
    max_interval <- interval
  }
  list(interval = interval, alpha = alpha, max_interval = max_interval)
}

resolve_throttle_setting <- function() {
  throttle <- getOption("future.dbricks.resolved.throttle", 0.25)
  if (
    !is.numeric(throttle) ||
      length(throttle) != 1L ||
      is.na(throttle) ||
      !is.finite(throttle) ||
      throttle < 0
  ) {
    warning(
      "Invalid future.dbricks.resolved.throttle; using default 0.25.",
      call. = FALSE
    )
    return(0.25)
  }
  as.numeric(throttle)
}

poll_sleep_seconds <- function(backend, i) {
  min(
    backend[["future.wait.interval"]] * backend[["future.wait.alpha"]]^(i - 1L),
    backend[["future.wait.max.interval"]]
  )
}

# --- placeholder used by plan() --------------------------------------------

#' dbricks cluster futures
#'
#' Evaluate futures on an existing interactive Databricks cluster using the
#' Databricks Command Execution API through \pkg{brickster}. Each future is run
#' in an R execution context of the cluster, and its payload and result are
#' exchanged as RDS files in a Unity Catalog Volume.
#'
#' @details
#' Use `dbricks_cluster` only with [future::plan()], for example:
#' `plan(dbricks_cluster, cluster_id = "...", volume_dir = "/Volumes/c/s/v/futures", workers = 4)`.
#' Do not call `dbricks_cluster()` directly.
#'
#' The cluster must be an existing interactive cluster with R available, access
#' to the Unity Catalog Volume through the `/Volumes` FUSE mount, and the
#' `future` package (and any package required by the futures) installed. If the
#' cluster is stopped (`TERMINATED`), it is started automatically and the
#' backend waits until it is running (`future.dbricks.auto_start = FALSE`
#' disables this; see `future.dbricks.start.timeout` and
#' `future.dbricks.start.poll.interval`).
#' Each execution context is an R process on the cluster driver, so `workers`
#' controls driver-side parallelism and does not use the cluster worker nodes.
#'
#' By default, packages are loaded from a versioned directory inside
#' `volume_dir`, such as `"/Volumes/main/default/futures/r-libs-DBR17.3-R4.6"`,
#' which is added to `.libPaths()` in each cluster context. Use
#' [dbricks_install_packages()] to install packages there. Before launching the first
#' future, the backend checks the local and cluster versions of R and `future`
#' and verifies that the packages required by the future are available.
#'
#' Conditions that inherit from `"immediateCondition"` are relayed while the
#' future is still running through a shared inbox directory in the volume. By
#' default the backend polls command status using an initial interval of 0.25
#' seconds, multiplying by 1.5 up to 5 seconds; see the `future.dbricks.wait.*`
#' options. Repeated calls to [future::resolved()] within 0.25 seconds use the
#' cached non-terminal status (`future.dbricks.resolved.throttle`).
#'
#' @param cluster_id Character scalar. The ID or exact name of an interactive
#'   Databricks cluster. If a name matches several clusters, an error lists the
#'   matching IDs.
#' @param volume_dir Character scalar. Path to an existing, writable directory
#'   in a Unity Catalog Volume (for example, `"/Volumes/main/default/futures"`),
#'   used to exchange inputs and results with the cluster.
#' @param workers Positive integer. Maximum number of concurrent R execution
#'   contexts on the cluster driver. Defaults to `2`.
#' @param lib_dir Character scalar or `NULL`. Base path in a Unity Catalog
#'   Volume for the package library. The suffix `"-DBR<version>-R<major.minor>"`
#'   is appended automatically based on the cluster runtime and R version, and
#'   the resulting directory is added to `.libPaths()` in every cluster
#'   context. Defaults to `file.path(volume_dir, "r-libs")`. Set to `NULL` to
#'   use only the cluster's installed libraries.
#' @param r_version_policy One of `"warning"`, `"error"` or `"ignore"` when
#'   local and cluster R major.minor versions differ. Defaults to `"warning"`.
#' @param future_version_policy One of `"error"`, `"warning"` or `"ignore"`
#'   when the \pkg{future} package is missing or differs between local and
#'   cluster. Defaults to `"error"`.
#' @param immediate_conditions Logical scalar. If `TRUE` (the default), relay
#'   `"immediateCondition"` conditions while futures are running through a
#'   shared inbox directory in the Unity Catalog Volume. Set to `FALSE` to avoid
#'   the extra volume listing during polling.
#' @param envir Environment from which globals are identified. Passed by
#'   [future::plan()].
#' @param ... Additional arguments passed to [future::FutureBackend()], or
#'   from [future::plan()] to the backend factory.
#'
#' @returns `dbricks_cluster` is a function with the `future` class, used
#'   as a [future::plan()] strategy. `DbricksFutureBackend()` returns a
#'   `DbricksFutureBackend` object.
#'
#' @examples
#' \dontrun{
#' library(future)
#' plan(
#'   future.dbricks::dbricks_cluster,
#'   cluster_id = "0123-456789-abcdef",
#'   volume_dir = "/Volumes/main/default/futures",
#'   lib_dir = "/Volumes/main/default/futures/r-libs",
#'   workers = 4
#' )
#'
#' f <- future({
#'   Sys.sleep(1)
#'   1 + 1
#' })
#' value(f)
#'
#' plan(sequential)
#' }
#'
#' @export
dbricks_cluster <- function(
  ...,
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
  immediate_conditions = TRUE,
  envir = parent.frame()
) {
  stop("INTERNAL ERROR: dbricks_cluster() must never be called directly")
}
class(dbricks_cluster) <- c("dbricks_cluster", "multiprocess", "future", "function")
attr(dbricks_cluster, "init") <- TRUE

# --- backend ---------------------------------------------------------------

#' @rdname dbricks_cluster
#' @export
DbricksFutureBackend <- function(
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
  immediate_conditions = TRUE,
  ...
) {
  stopifnot(
    is.character(cluster_id), length(cluster_id) == 1L,
    is.character(volume_dir), length(volume_dir) == 1L
  )
  if (is.function(workers)) workers <- workers()
  workers <- as.integer(workers)
  stopifnot(length(workers) == 1L, !is.na(workers), workers >= 1L)
  volume_dir <- sub("/+$", "", volume_dir)
  if (!is.null(lib_dir)) {
    lib_dir <- validate_volume_path(lib_dir, "lib_dir")
  }
  r_version_policy <- match.arg(r_version_policy)
  future_version_policy <- match.arg(future_version_policy)
  if (
    !is.logical(immediate_conditions) ||
      length(immediate_conditions) != 1L ||
      is.na(immediate_conditions)
  ) {
    stop("`immediate_conditions` must be TRUE or FALSE.", call. = FALSE)
  }
  poll <- resolve_poll_settings()
  throttle <- resolve_throttle_setting()
  timeout_value <- getOption("future.wait.timeout", 30 * 24 * 60 * 60)
  inbox_dir <- NULL
  if (isTRUE(immediate_conditions)) {
    inbox_id <- paste0(
      gsub("\\.", "", format(Sys.time(), "%Y%m%d%H%M%OS6")), "-",
      Sys.getpid()
    )
    inbox_dir <- file.path(
      volume_dir,
      paste0(".future-dbricks-conditions-", inbox_id)
    )
  }

  core <- FutureBackend(
    reg = "workers-databricks",
    workers = workers,
    cluster_id = cluster_id,
    volume_dir = volume_dir,
    lib_base = lib_dir,
    r_version_policy = r_version_policy,
    future_version_policy = future_version_policy,
    immediate_conditions = immediate_conditions,
    inbox_dir = inbox_dir,
    resolved.throttle = throttle,
    # Cached cluster environment and resolved library path
    cache = new.env(parent = emptyenv()),
    # Mutable pool of free execution contexts, shared by reference
    ctx_pool = new.env(parent = emptyenv()),
    timeout = timeout_value,
    delta = poll$interval,
    alpha = poll$alpha,
    wait.timeout = timeout_value,
    wait.interval = poll$interval,
    wait.alpha = poll$alpha,
    future.wait.timeout = timeout_value,
    future.wait.interval = poll$interval,
    future.wait.alpha = poll$alpha,
    future.wait.max.interval = poll$max_interval,
    ...
  )
  core[["ctx_pool"]][["free"]] <- character(0)
  core[["ctx_pool"]][["all"]] <- character(0)
  core[["futureClasses"]] <- c("DbricksFuture", core[["futureClasses"]])
  backend <- structure(core, class = c(
    "DbricksFutureBackend", "MultiprocessFutureBackend",
    "FutureBackend", class(core)
  ))
  reg.finalizer(backend, finalize_backend, onexit = TRUE)
  backend
}
attr(dbricks_cluster, "factory") <- DbricksFutureBackend

finalize_backend <- function(e) {
  try(
    {
      pool <- e[["ctx_pool"]]
      if (is.null(pool)) {
        return(invisible(NULL))
      }
      for (id in pool$all) {
        try(
          brickster::db_context_destroy(e[["cluster_id"]], id),
          silent = TRUE
        )
      }
      pool$all <- character(0)
      pool$free <- character(0)
      inbox_dir <- e[["inbox_dir"]]
      if (!is.null(inbox_dir)) {
        try(
          brickster::db_volume_dir_delete(inbox_dir, recursive = TRUE),
          silent = TRUE
        )
      }
    },
    silent = TRUE
  )
  invisible(NULL)
}

#' Close a Databricks future backend
#'
#' Cancel active futures and destroy all execution contexts created by a
#' Databricks future backend.
#'
#' @param backend A `DbricksFutureBackend` object. Defaults to the backend
#'   of the current [future::plan()].
#'
#' @returns Invisibly returns `backend`.
#' @seealso [dbricks_cluster()], [future::stopWorkers()]
#' @examples
#' \dontrun{
#' backend <- future::plan("backend")
#' dbricks_close(backend)
#' }
#' @export
dbricks_close <- function(backend = NULL) {
  if (is.null(backend)) {
    backend <- future::plan("backend")
  }
  if (!inherits(backend, "DbricksFutureBackend")) {
    stop("`backend` must be a DbricksFutureBackend object.", call. = FALSE)
  }
  future::stopWorkers(backend)
  invisible(backend)
}

# --- execution context pool -------------------------------------------------

context_is_alive <- function(backend, id) {
  status <- tryCatch(
    retry_api(
      brickster::db_context_status,
      cluster_id = backend[["cluster_id"]],
      context_id = id
    ),
    error = function(e) NULL
  )
  if (is.null(status)) {
    return(FALSE)
  }
  state <- status$status
  if (is.null(state)) {
    return(TRUE)
  }
  !tolower(state) %in% c(
    "error", "terminated", "closed", "not_found", "killed", "dead"
  )
}

acquire_context <- function(backend) {
  pool <- backend[["ctx_pool"]]
  while (length(pool$free) > 0L) {
    id <- pool$free[1L]
    pool$free <- pool$free[-1L]
    if (isTRUE(context_is_alive(backend, id))) {
      return(id)
    }
    drop_context(backend, id)
  }
  id <- brickster::db_context_create( # VERIFY: args/return
    cluster_id = backend[["cluster_id"]], language = "r"
  )$id
  pool$all <- c(pool$all, id)
  id
}

release_context <- function(backend, id) {
  pool <- backend[["ctx_pool"]]
  pool$free <- c(pool$free, id)
}

drop_context <- function(backend, id) {
  pool <- backend[["ctx_pool"]]
  pool$all <- setdiff(pool$all, id)
  pool$free <- setdiff(pool$free, id)
}

cleanup_run_dir <- function(run_dir) {
  if (!is.null(run_dir)) {
    try(
      brickster::db_volume_dir_delete(run_dir, recursive = TRUE),
      silent = TRUE
    )
  }
}

abort_remote_future <- function(
  future,
  backend,
  status = "Cancelled",
  cause = NULL
) {
  db <- future[["db"]]
  if (is.null(db) || isTRUE(db$terminal)) {
    return(invisible(FALSE))
  }
  try(
    retry_api(
      brickster::db_context_command_cancel,
      cluster_id = backend[["cluster_id"]],
      context_id = db$context_id,
      command_id = db$command_id
    ),
    silent = TRUE
  )
  try(
    retry_api(
      brickster::db_context_destroy,
      backend[["cluster_id"]],
      db$context_id
    ),
    silent = TRUE
  )
  drop_context(backend, db$context_id)
  db$terminal <- TRUE
  db$status <- status
  db$cause <- cause
  future[["db"]] <- db
  cleanup_future_conditions(future)
  cleanup_run_dir(db$run_dir)
  reg <- backend[["reg"]]
  if (registry(reg, action = "contains", future = future)) {
    registry(reg, action = "remove", future = future)
  }
  invisible(TRUE)
}

# --- cluster environment -----------------------------------------------------

refresh_backend_packages <- function(backend, packages = character()) {
  cache <- backend[["cache"]]
  info <- cache$env_info
  refreshed <- query_cluster_env(
    cluster_id = backend[["cluster_id"]],
    lib_dir = info$lib_dir,
    packages = packages
  )
  info$packages <- refreshed$packages
  cache$env_info <- info
  info
}

ensure_backend_env <- function(backend, future = NULL) {
  cache <- backend[["cache"]]
  if (!isTRUE(cache$cluster_resolved)) {
    backend[["cluster_id"]] <- resolve_cluster_id(backend[["cluster_id"]])
    cache$cluster_resolved <- TRUE
  }
  if (!isTRUE(cache$volume_checked)) {
    check_volume_dir(backend[["volume_dir"]])
    cache$volume_checked <- TRUE
  }
  if (
    isTRUE(backend[["immediate_conditions"]]) &&
      !isTRUE(cache$inbox_created)
  ) {
    retry_api(
      brickster::db_volume_dir_create,
      backend[["inbox_dir"]]
    )
    cache$inbox_created <- TRUE
  }
  if (is.null(cache$env_info)) {
    info <- cluster_library_info(
      cluster_id = backend[["cluster_id"]],
      lib_dir_base = backend[["lib_base"]],
      packages = character()
    )
    info$cluster_id <- backend[["cluster_id"]]
    check <- tryCatch(
      compare_env_versions(
        info,
        packages = character(),
        r_version_policy = backend[["r_version_policy"]],
        future_version_policy = backend[["future_version_policy"]]
      ),
      error = function(e) {
        stop(e)
      }
    )
    cache$env_info <- info
    cache$check <- check
  }
  info <- cache$env_info
  if (is.null(future)) {
    return(invisible(info))
  }
  required <- future_required_packages(future)
  if (length(required) > 0L) {
    missing <- required[
      is.na(info$packages[required]) | !(required %in% names(info$packages))
    ]
    if (length(missing) > 0L) {
      info <- refresh_backend_packages(backend, required)
      missing <- required[
        is.na(info$packages[required]) | !(required %in% names(info$packages))
      ]
    }
    if (length(missing) > 0L) {
      install_hint <- if (is.null(info$lib_dir)) {
        "Install them as cluster libraries."
      } else {
        sprintf(
          paste0(
            "Install them with dbricks_install_packages(cluster_id = \"%s\", ",
            "lib_dir = \"%s\", packages = %s)."
          ),
          backend[["cluster_id"]],
          or_else(info$lib_dir_base, info$lib_dir),
          r_vector_literal(missing)
        )
      }
      stop(
        FutureError(
          sprintf(
            "Missing R package(s) on the Databricks cluster: %s. %s",
            paste(missing, collapse = ", "),
            install_hint
          ),
          future = future
        )
      )
    }
    present <- setdiff(required, missing)
    if (length(present) > 0L) {
      warned <- or_else(cache$warned_packages, character())
      policy <- getOption(
        "future.dbricks.package_version_policy",
        "warning"
      )
      policy <- match.arg(policy, c("warning", "error", "ignore"))
      for (pkg in setdiff(present, warned)) {
        local_version <- local_package_version(pkg)
        cluster_version <- unname(info$packages[pkg])
        if (
          !is.na(local_version) &&
            !is.na(cluster_version) &&
            !identical(local_version, cluster_version)
        ) {
          cache$warned_packages <- c(warned, pkg)
          warned <- cache$warned_packages
          apply_version_policy(
            policy,
            sprintf(
              "Package '%s' local version %s differs from cluster version %s.",
              pkg, local_version, cluster_version
            )
          )
        }
      }
    }
  }
  invisible(info)
}

# --- launch -----------------------------------------------------------------

#' @export
launchFuture.DbricksFutureBackend <- function(backend, future, ...) {
  if (future[["state"]] != "created") {
    stop(FutureError("A future can only be launched once", future = future))
  }
  import_future("assertOwner")(future)
  tryCatch(
    ensure_backend_env(backend, future),
    error = function(e) {
      if (inherits(e, "FutureError")) {
        stop(e)
      }
      stop(FutureError(conditionMessage(e), future = future))
    }
  )
  cache <- backend[["cache"]]
  run_counter <- or_else(cache$run_counter, 0L) + 1L
  cache$run_counter <- run_counter
  run_id <- paste0(
    "fut-", gsub("\\.", "", format(Sys.time(), "%Y%m%d%H%M%OS6")), "-",
    Sys.getpid(), "-", run_counter
  )
  future[[".dbricks_future_id"]] <- run_id
  future[[".dbricks_inbox_dir"]] <- backend[["inbox_dir"]]
  future[[".dbricks_immediate"]] <- isTRUE(backend[["immediate_conditions"]])
  future[["backend"]] <- backend
  data <- import_future("getFutureData")(future, mc.cores = 1L)
  lib_dir <- backend[["cache"]]$env_info$lib_dir

  wait_for_worker(backend)

  reg <- backend[["reg"]]
  registry(reg, action = "add", future = future, earlySignal = FALSE)

  run_dir <- NULL
  ctx <- NULL
  tryCatch(
    {
      run_dir <- file.path(backend[["volume_dir"]], run_id)
      in_path <- file.path(run_dir, "input.rds")
      out_path <- file.path(run_dir, "output.rds")

      retry_api(brickster::db_volume_dir_create, run_dir) # VERIFY
      local_in <- tempfile(fileext = ".rds")
      on.exit(unlink(local_in), add = TRUE)
      saveRDS(data, local_in)
      retry_api(
        brickster::db_volume_write,
        in_path, local_in,
        overwrite = TRUE
      )

      ctx <- acquire_context(backend)
      lib_literal <- if (is.null(lib_dir)) {
        "NULL"
      } else {
        r_string_literal(lib_dir)
      }
      cmd <- sprintf(
        paste0(
          "local({ lib <- %s; if (!is.null(lib) && dir.exists(lib)) ",
          ".libPaths(c(lib, .libPaths())); data <- readRDS(%s); ",
          "res <- future:::evalFuture(data); saveRDS(res, %s); ",
          "invisible(NULL) })"
        ),
        lib_literal, r_string_literal(in_path), r_string_literal(out_path)
      )
      cmd_id <- brickster::db_context_command_run( # VERIFY: return $id
        cluster_id = backend[["cluster_id"]], context_id = ctx,
        language = "r", command = cmd
      )$id

      future[["db"]] <- list(
        context_id = ctx, command_id = cmd_id,
        run_dir = run_dir, out_path = out_path,
        terminal = FALSE, status = "Running", cause = NULL
      )
      future[["state"]] <- "running"
    },
    error = function(e) {
      registry(reg, action = "remove", future = future)
      if (!is.null(ctx)) {
        release_context(backend, ctx)
      }
      cleanup_run_dir(run_dir)
      stop(FutureError(sprintf(
        "Failed to launch future on Databricks: %s",
        conditionMessage(e)
      ), future = future))
    }
  )

  invisible(future)
}

wait_for_worker <- function(backend) {
  reg <- backend[["reg"]]
  workers <- backend[["workers"]]
  timeout <- backend[["future.wait.timeout"]]
  delta <- backend[["future.wait.interval"]]
  alpha <- backend[["future.wait.alpha"]]
  t_end <- Sys.time() + timeout
  i <- 1L
  repeat {
    futures <- registry(reg, action = "list", earlySignal = FALSE)
    if (length(futures) < workers) {
      return(invisible(TRUE))
    }
    # resolved() collects finished futures: releases context, drops registry entry
    for (f in futures) resolved(f, .signalEarly = FALSE)
    futures <- registry(reg, action = "list", earlySignal = FALSE)
    if (length(futures) < workers) {
      return(invisible(TRUE))
    }
    if (Sys.time() > t_end) {
      stop(FutureError("Timed out waiting for a free Databricks worker"))
    }
    Sys.sleep(poll_sleep_seconds(backend, i))
    i <- i + 1L
  }
}

# --- polling ----------------------------------------------------------------

# Query command status once; on terminal status release context + deregister.
refresh_status <- function(future, force = FALSE) {
  db <- future[["db"]]
  if (is.null(db)) {
    return(NA_character_)
  }
  if (isTRUE(db$terminal)) {
    return(db$status)
  }
  backend <- future[["backend"]]
  now <- Sys.time()
  throttle <- or_else(backend[["resolved.throttle"]], 0)
  last_poll <- future[[".dbricks_last_status_poll"]]
  if (!isTRUE(force) && throttle > 0 && !is.null(last_poll)) {
    elapsed <- as.numeric(difftime(now, last_poll, units = "secs"))
    if (elapsed < throttle) {
      cached <- future[[".dbricks_cached_status"]]
      if (!is.null(cached)) {
        return(cached)
      }
    }
  }
  future[[".dbricks_last_status_poll"]] <- now
  st <- retry_api(
    brickster::db_context_command_status, # VERIFY: arg order, fields
    cluster_id = backend[["cluster_id"]],
    context_id = db$context_id,
    command_id = db$command_id
  )
  status <- st$status
  future[[".dbricks_cached_status"]] <- status
  if (is_terminal_status(status)) {
    db$terminal <- TRUE
    db$status <- status
    # A command can end "Finished" yet carry an error result (e.g. missing 'future' pkg)
    if (identical(st$results$resultType, "error")) {
      db$status <- "Error"
      db$cause <- st$results$cause
    }
    future[["db"]] <- db
    release_context(backend, db$context_id)
    reg <- backend[["reg"]]
    if (registry(reg, action = "contains", future = future)) {
      registry(reg, action = "remove", future = future)
    }
  }
  if (isTRUE(future[[".dbricks_immediate"]])) {
    poll_immediate_conditions(future)
  }
  status
}

# --- Future API -------------------------------------------------------------

#' @export
resolved.DbricksFuture <- function(x, .signalEarly = TRUE, ...) {
  resolved <- NextMethod()
  if (isTRUE(resolved)) {
    return(TRUE)
  }
  if (x[["state"]] == "running") {
    resolved <- is_terminal_status(refresh_status(x))
  }
  if (.signalEarly && resolved) import_future("signalEarly")(x, ...)
  resolved
}

#' @export
cancel.DbricksFuture <- function(x, interrupt = TRUE, ...) {
  x <- NextMethod()
  backend <- x[["backend"]]
  if (!is.null(backend)) {
    try(
      abort_remote_future(x, backend, status = "Cancelled"),
      silent = TRUE
    )
  }
  x
}

#' @export
result.DbricksFuture <- function(future, ...) {
  res <- future[["result"]]
  if (!is.null(res)) {
    if (inherits(res, "FutureError")) stop(res)
    return(res)
  }
  if (identical(future[["state"]], "canceled")) {
    backend <- future[["backend"]]
    if (!is.null(backend)) {
      try(
        abort_remote_future(future, backend, status = "Cancelled"),
        silent = TRUE
      )
    }
    err <- import_future("canceledFutureError")(future)
    stop(err)
  }
  if (identical(future[["state"]], "interrupted")) {
    err <- import_future("FutureInterruptError")(
      "The Databricks future was interrupted",
      future = future
    )
    future[["result"]] <- err
    stop(err)
  }
  if (future[["state"]] == "created") future <- run(future)

  backend <- future[["backend"]]
  delta <- backend[["future.wait.interval"]]
  alpha <- backend[["future.wait.alpha"]]
  t_end <- Sys.time() + backend[["future.wait.timeout"]]
  i <- 1L
  while (!is_terminal_status(refresh_status(future, force = TRUE))) {
    if (Sys.time() > t_end) {
      err <- FutureError(
        "Timed out waiting for Databricks command",
        future = future
      )
      future[["result"]] <- err
      future[["state"]] <- "failed"
      try(
        abort_remote_future(
          future, backend,
          status = "Timed Out",
          cause = conditionMessage(err)
        ),
        silent = TRUE
      )
      stop(err)
    }
    Sys.sleep(poll_sleep_seconds(backend, i))
    i <- i + 1L
  }

  db <- future[["db"]]
  if (!identical(tolower(db$status), "finished")) {
    err <- FutureError(
      sprintf(
        "Databricks command ended with status '%s'%s", db$status,
        if (is.null(db$cause)) "" else paste0(": ", db$cause)
      ),
      future = future
    )
    future[["result"]] <- err
    future[["state"]] <- "failed"
    cleanup_run_dir(db$run_dir)
    stop(err)
  }

  local_out <- tempfile(fileext = ".rds")
  on.exit(unlink(local_out), add = TRUE)
  retry_api(
    brickster::db_volume_read, # VERIFY
    db$out_path,
    destination = local_out
  )
  res <- readRDS(local_out)
  if (!inherits(res, "FutureResult")) {
    ex <- UnexpectedFutureResultError(future)
    future[["result"]] <- ex
    future[["state"]] <- "failed"
    cleanup_run_dir(db$run_dir)
    stop(ex)
  }

  signaled <- future[[".signaledConditions"]]
  if (length(signaled) > 0L) {
    res[["conditions"]] <- c(
      or_else(res[["conditions"]], list()),
      signaled
    )
  }

  cleanup_run_dir(db$run_dir)

  future[["result"]] <- res
  future[["state"]] <- "finished"
  res
}

# --- backend management -------------------------------------------------------

#' @export
nbrOfWorkers.DbricksFutureBackend <- function(evaluator) evaluator[["workers"]]

#' @export
nbrOfFreeWorkers.DbricksFutureBackend <- function(evaluator = NULL, background = FALSE, ...) {
  used <- length(registry(evaluator[["reg"]], action = "list", earlySignal = FALSE))
  max(evaluator[["workers"]] - used, 0L)
}

#' @export
interruptFuture.DbricksFutureBackend <- function(backend, future, ...) {
  if (!isTRUE(backend[["interrupts"]])) {
    return(future)
  }
  abort_remote_future(future, backend, status = "Cancelled")
  future[["state"]] <- "interrupted"
  future
}

#' @export
stopWorkers.DbricksFutureBackend <- function(backend, ...) {
  reg <- backend[["reg"]]
  futures <- registry(reg, action = "list", earlySignal = FALSE)
  if (length(futures) > 0L) {
    if (!isTRUE(backend[["interrupts"]])) {
      backend[["interrupts"]] <- TRUE
      on.exit(backend[["interrupts"]] <- FALSE, add = TRUE)
    }
    lapply(futures, cancel, interrupt = TRUE)
    registry(reg, action = "reset")
  }
  # Destroy all execution contexts we created
  pool <- backend[["ctx_pool"]]
  for (id in pool$all) {
    try(
      retry_api(
        brickster::db_context_destroy,
        backend[["cluster_id"]], id
      ), # VERIFY
      silent = TRUE
    )
  }
  pool$all <- character(0)
  pool$free <- character(0)
  inbox_dir <- backend[["inbox_dir"]]
  if (!is.null(inbox_dir)) {
    cleanup_run_dir(inbox_dir)
  }
  backend
}
