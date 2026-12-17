# Persistent remote R sessions on a Databricks cluster driver.

session_resolve_timeout <- function(
  timeout = getOption("future.dbricks.session.timeout", 1800)
) {
  if (is.null(timeout)) {
    timeout <- Inf
  }
  if (
    !is.numeric(timeout) ||
      length(timeout) != 1L ||
      is.na(timeout) ||
      timeout <= 0
  ) {
    stop(
      "`timeout` must be a positive number, Inf, or NULL.",
      call. = FALSE
    )
  }
  as.numeric(timeout)
}

session_validate_name <- function(name, arg = "name") {
  if (
    !is.character(name) ||
      length(name) != 1L ||
      is.na(name) ||
      !nzchar(name)
  ) {
    stop(
      sprintf("`%s` must be a non-empty character scalar.", arg),
      call. = FALSE
    )
  }
  name
}

session_validate_env <- function(env) {
  if (is.null(env)) {
    return(list())
  }
  if (!is.list(env)) {
    stop("`env` must be a named list of local values.", call. = FALSE)
  }
  if (length(env) > 0L) {
    nm <- names(env)
    if (
      is.null(nm) ||
        anyNA(nm) ||
        any(!nzchar(nm)) ||
        anyDuplicated(nm) > 0L
    ) {
      stop(
        "`env` must be a list with unique, non-empty names.",
        call. = FALSE
      )
    }
  }
  env
}

session_validate_positive <- function(x, arg) {
  if (
    !is.numeric(x) ||
      length(x) != 1L ||
      is.na(x) ||
      !is.finite(x) ||
      x <= 0
  ) {
    stop(
      sprintf("`%s` must be a positive number.", arg),
      call. = FALSE
    )
  }
  as.numeric(x)
}

session_number_literal <- function(x) {
  format(x, scientific = FALSE, trim = TRUE)
}

run_session_command <- function(
  cluster_id,
  context_id,
  command,
  timeout = getOption("future.dbricks.session.timeout", 1800),
  poll_interval = NULL
) {
  timeout <- session_resolve_timeout(timeout)
  if (is.null(poll_interval)) {
    poll_interval <- getOption("future.dbricks.session.poll.interval", 0.2)
    if (
      !is.numeric(poll_interval) ||
        length(poll_interval) != 1L ||
        is.na(poll_interval) ||
        !is.finite(poll_interval) ||
        poll_interval <= 0
    ) {
      poll_interval <- 0.2
    }
  }
  command <- paste(command, collapse = "\n")
  cmd <- retry_api(
    brickster::db_context_command_run,
    cluster_id = cluster_id,
    context_id = context_id,
    language = "r",
    command = command
  )
  deadline <- if (is.finite(timeout)) Sys.time() + timeout else NULL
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
    if (!is.null(deadline) && Sys.time() > deadline) {
      try(
        retry_api(
          brickster::db_context_command_cancel,
          cluster_id = cluster_id,
          context_id = context_id,
          command_id = cmd$id
        ),
        silent = TRUE
      )
      stop(
        sprintf(
          paste0(
            "Timed out after %s seconds waiting for a Databricks ",
            "session command to finish."
          ),
          session_number_literal(timeout)
        ),
        call. = FALSE
      )
    }
    Sys.sleep(min(poll_interval * 1.5^(i - 1L), 2))
    i <- i + 1L
  }
  results <- st$results
  if (
    !identical(tolower(or_else(status, "")), "finished") ||
      identical(results$resultType, "error")
  ) {
    cause <- tryCatch(
      utils::getFromNamespace("handle_cmd_error", "brickster")(st, "r"),
      error = function(e) {
        or_else(
          or_else(results$cause, results$summary),
          sprintf(
            "Databricks command ended with status '%s'.",
            or_else(status, "unknown")
          )
        )
      }
    )
    stop(cause, call. = FALSE)
  }
  invisible(st)
}

session_run_script <- function(
  expr_code,
  input_path,
  output_path,
  remote_env_name
) {
  paste0(
    "(function() {\n",
    "  inp <- ", r_string_literal(input_path), "\n",
    "  out <- ", r_string_literal(output_path), "\n",
    "  sess_env <- get(", r_string_literal(remote_env_name),
    ", envir = .GlobalEnv, inherits = FALSE)\n",
    "  inputs <- readRDS(inp)\n",
    "  for (nm in names(inputs)) {\n",
    "    assign(nm, inputs[[nm]], envir = sess_env)\n",
    "  }\n",
    "  conditions <- list()\n",
    "  record <- function(type, cond) {\n",
    "    conditions[[length(conditions) + 1L]] <<- list(\n",
    "      type = type,\n",
    "      message = conditionMessage(cond),\n",
    "      call = if (is.null(conditionCall(cond))) NULL else ",
    "paste(deparse(conditionCall(cond)), collapse = \"\\n\"),\n",
    "      class = class(cond)\n",
    "    )\n",
    "  }\n",
    "  res <- tryCatch({\n",
    "    value <- withCallingHandlers(\n",
    "      eval(parse(text = ", r_string_literal(expr_code), "), ",
    "envir = sess_env),\n",
    "      warning = function(w) { record(\"warning\", w); ",
    "invokeRestart(\"muffleWarning\") },\n",
    "      message = function(m) { record(\"message\", m); ",
    "invokeRestart(\"muffleMessage\") }\n",
    "    )\n",
    "    list(status = \"ok\", value = value, conditions = conditions)\n",
    "  }, error = function(e) {\n",
    "    list(\n",
    "      status = \"error\",\n",
    "      message = conditionMessage(e),\n",
    "      call = if (is.null(conditionCall(e))) NULL else ",
    "paste(deparse(conditionCall(e)), collapse = \"\\n\"),\n",
    "      class = class(e),\n",
    "      conditions = conditions\n",
    "    )\n",
    "  })\n",
    "  saved <- tryCatch({ saveRDS(res, out); TRUE }, ",
    "error = function(e) e)\n",
    "  if (inherits(saved, \"error\")) {\n",
    "    fallback <- list(\n",
    "      status = \"error\",\n",
    "      message = paste0(\"Failed to serialize the remote result: \", ",
    "conditionMessage(saved)),\n",
    "      call = NULL,\n",
    "      class = \"dbricks_session_error\",\n",
    "      conditions = conditions\n",
    "    )\n",
    "    saveRDS(fallback, out)\n",
    "  }\n",
    "  invisible(NULL)\n",
    "})()"
  )
}

session_plot_script <- function(
  expr_code,
  output_path,
  format,
  width,
  height,
  dpi,
  remote_env_name
) {
  num <- session_number_literal
  device <- switch(
    format,
    png = sprintf(
      paste0(
        "grDevices::png(filename = %s, width = %s, height = %s, ",
        "units = \"in\", res = %s, bg = \"white\")"
      ),
      r_string_literal(output_path), num(width), num(height), num(dpi)
    ),
    pdf = sprintf(
      paste0(
        "grDevices::pdf(file = %s, width = %s, height = %s, ",
        "bg = \"white\")"
      ),
      r_string_literal(output_path), num(width), num(height)
    ),
    svg = sprintf(
      paste0(
        "grDevices::svg(filename = %s, width = %s, height = %s, ",
        "bg = \"white\")"
      ),
      r_string_literal(output_path), num(width), num(height)
    )
  )
  paste0(
    "(function() {\n",
    "  on.exit(try(grDevices::dev.off(), silent = TRUE), add = TRUE)\n",
    "  sess_env <- get(", r_string_literal(remote_env_name),
    ", envir = .GlobalEnv, inherits = FALSE)\n",
    "  ", device, "\n",
    "  value <- eval(parse(text = ", r_string_literal(expr_code), "), ",
    "envir = sess_env)\n",
    "  if (!is.null(value)) print(value)\n",
    "  invisible(NULL)\n",
    "})()"
  )
}

replay_session_conditions <- function(conditions) {
  if (length(conditions) == 0L) {
    return(invisible(NULL))
  }
  for (cond in conditions) {
    if (identical(cond$type, "warning")) {
      warning(cond$message, call. = FALSE)
    } else if (identical(cond$type, "message")) {
      message(sub("\n+$", "", cond$message))
    }
  }
  invisible(NULL)
}

session_stop_remote_error <- function(res) {
  msg <- or_else(res$message, "Remote session error.")
  if (!is.null(res$call)) {
    msg <- paste0(msg, "\nRemote call: ", res$call)
  }
  stop(msg, call. = FALSE)
}

session_env_expression <- function(remote_env_name) {
  paste0(
    "get(",
    r_string_literal(remote_env_name),
    ", envir = .GlobalEnv, inherits = FALSE)"
  )
}

#' Persistent R session on a Databricks cluster
#'
#' Create and control a persistent R execution context on a Databricks cluster
#' driver. Remote objects remain in the cluster context between calls, while
#' small results and plot files can be transferred to the local R session
#' through a Unity Catalog Volume.
#'
#' The session uses one R execution context of an existing interactive
#' Databricks cluster. The cluster is started automatically if it is stopped,
#' and the versioned package library in `lib_dir` is added to `.libPaths()` in
#' the remote context. Objects stay in the remote R process while the context
#' and cluster remain alive; use `sess$save()` and `sess$load()` to persist
#' objects in the volume across cluster restarts or new local sessions.
#'
#' @param cluster_id Character scalar. The ID or exact name of an interactive
#'   Databricks cluster. If a name matches several clusters, an error lists the
#'   matching IDs. A stopped (`TERMINATED`) cluster is started automatically
#'   unless `options(future.dbricks.auto_start = FALSE)` is set.
#' @param volume_dir Character scalar. Path to an existing, writable directory
#'   in a Unity Catalog Volume used for transferring inputs, results and plots.
#' @param lib_dir Character scalar or `NULL`. Base path in a Unity Catalog
#'   Volume for the package library. The suffix `"-DBR<version>-R<major.minor>"`
#'   is appended automatically based on the cluster runtime and R version, and
#'   the resulting directory is added to `.libPaths()` in the remote context.
#'   Defaults to `file.path(volume_dir, "r-libs")`. Set to `NULL` to use only
#'   the cluster's installed libraries.
#'
#' @returns A `dbricks_session` R6 object with methods:
#'   \describe{
#'     \item{`run(expr, env = list(), timeout = ...)`}{Evaluate `expr` in the
#'       remote context and return its value. `expr` is captured without being
#'       evaluated locally. Named local values in `env` are serialized to the
#'       remote context and assigned before evaluating `expr`.}
#'     \item{`get(name, timeout = ...)`}{Return the remote object `name`.}
#'     \item{`put(name, value, timeout = ...)`}{Assign a local R object to
#'       `name` in the remote context.}
#'     \item{`plot(expr, file = NULL, width = 7, height = 5, dpi = 150,
#'       env = list(), timeout = ...)`}{Evaluate and render a plot on the
#'       cluster, download it to the local path `file` (`.png`, `.pdf`, or
#'       `.svg`), and return the normalized local path. If `file` is `NULL`, a
#'       temporary `.png` file is used.}
#'     \item{`save(name, path, timeout = ...)`}{Save remote object `name` to the
#'       Unity Catalog Volume at `path` with `saveRDS()`.}
#'     \item{`load(path, name, timeout = ...)`}{Load an RDS file from `path` on
#'       the Unity Catalog Volume into the remote object `name`.}
#'     \item{`close()`}{Destroy the remote context and remove the session's
#'       temporary files from the volume.}
#'   }
#'
#'   The default timeout is 1800 seconds and can be configured with
#'   `options(future.dbricks.session.timeout = ...)`. Pass `timeout = Inf` or
#'   `timeout = NULL` (or set the option to `Inf` or `NULL`) to disable the
#'   timeout. Values returned by `run()` or `get()` are serialized with
#'   `saveRDS()` through the Unity Catalog Volume; large objects should stay
#'   remote and be saved to the volume instead of being transferred.
#'
#' @seealso [dbricks_cluster()], [dbricks_check_env()],
#'   [dbricks_install_packages()]
#' @examples
#' \dontrun{
#' sess <- dbricks_session(
#'   cluster_id = "0123-456789-abcdef",
#'   volume_dir = "/Volumes/main/default/futures",
#'   lib_dir = "/Volumes/main/default/futures/r-libs"
#' )
#'
#' sess$run({
#'   sc <- readRDS("/Volumes/main/default/futures/pbmc3k.rds")
#'   sc <- NormalizeData(sc, verbose = FALSE)
#'   invisible(NULL)
#' })
#'
#' sess$run(dim(sc))
#' markers <- sess$get("markers")
#' sess$put("labels", labels)
#' plot_path <- sess$plot(DimPlot(sc), file = "umap.png")
#' sess$close()
#' }
#' @export
dbricks_session <- function(
  cluster_id,
  volume_dir,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs")
) {
  DbricksSession$new(
    cluster_id = cluster_id,
    volume_dir = volume_dir,
    lib_dir = lib_dir
  )
}

DbricksSession <- R6::R6Class(
  "dbricks_session",
  cloneable = FALSE,
  public = list(
    cluster_id = NULL,
    volume_dir = NULL,
    lib_dir = NULL,
    context_id = NULL,

    initialize = function(cluster_id, volume_dir, lib_dir) {
      cluster_id <- resolve_cluster_id(cluster_id)
      volume_dir <- validate_volume_path(volume_dir, "volume_dir")
      if (!is.null(lib_dir)) {
        lib_dir <- validate_volume_path(lib_dir, "lib_dir")
      }
      check_volume_dir(volume_dir)
      cluster <- ensure_cluster_running(cluster_id)
      info <- cluster_library_info(
        cluster_id = cluster_id,
        lib_dir_base = lib_dir,
        packages = character()
      )
      self$cluster_id <- cluster_id
      self$volume_dir <- volume_dir
      self$lib_dir <- info$lib_dir
      private$cluster_state <- toupper(or_else(cluster[["state"]], "RUNNING"))
      session_id <- paste0(
        gsub("\\.", "", format(Sys.time(), "%Y%m%d%H%M%OS6")),
        "-",
        Sys.getpid()
      )
      private$scratch_dir <- file.path(
        volume_dir,
        paste0(".future-dbricks-session-", session_id)
      )
      private$remote_env_name <- paste0(
        ".future_dbricks_session_",
        gsub("[^A-Za-z0-9]", "_", session_id)
      )
      tryCatch(
        {
          retry_api(
            brickster::db_volume_dir_create,
            private$scratch_dir
          )
          context_id <- retry_api(
            brickster::db_context_create,
            self$cluster_id,
            language = "r"
          )$id
          if (
            !is.character(context_id) ||
              length(context_id) != 1L ||
              !nzchar(context_id)
          ) {
            stop(
              "Databricks did not return an execution context ID.",
              call. = FALSE
            )
          }
          self$context_id <- context_id
          lib_literal <- if (is.null(self$lib_dir)) {
            "NULL"
          } else {
            r_string_literal(self$lib_dir)
          }
          init_cmd <- paste0(
            "local({ lib <- ", lib_literal, "; ",
            "if (!is.null(lib) && dir.exists(lib)) ",
            ".libPaths(c(lib, .libPaths())); ",
            "assign(", r_string_literal(private$remote_env_name),
            ", new.env(parent = globalenv()), envir = .GlobalEnv); ",
            "invisible(NULL) })"
          )
          run_session_command(
            self$cluster_id,
            self$context_id,
            init_cmd,
            timeout = getOption("future.dbricks.command.timeout", 300),
            poll_interval = 0.2
          )
          private$closed <- FALSE
        },
        error = function(e) {
          if (!is.null(self$context_id)) {
            try(
              retry_api(
                brickster::db_context_destroy,
                self$cluster_id,
                self$context_id
              ),
              silent = TRUE
            )
          }
          try(
            retry_api(
              brickster::db_volume_dir_delete,
              private$scratch_dir,
              recursive = TRUE
            ),
            silent = TRUE
          )
          private$closed <- TRUE
          stop(e)
        }
      )
      invisible(self)
    },

    print = function(...) {
      if (isTRUE(private$closed)) {
        cat("<dbricks_session> (closed)\n")
      } else {
        cat("<dbricks_session>\n")
        cat(sprintf(
          "  cluster: %s (%s)\n",
          self$cluster_id,
          private$cluster_state
        ))
        cat(sprintf("  context: %s\n", self$context_id))
        cat(sprintf(
          "  library: %s\n",
          or_else(self$lib_dir, "<cluster libraries only>")
        ))
      }
      invisible(self)
    },

    run = function(
      expr,
      env = list(),
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      expr_code <- paste(
        deparse(substitute(expr), width.cutoff = 500L),
        collapse = "\n"
      )
      value <- private$execute(expr_code, inputs = env, timeout = timeout)
      if (is.null(value)) {
        return(invisible(NULL))
      }
      value
    },

    get = function(
      name,
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      name <- session_validate_name(name)
      code <- sprintf(
        "get(%s, envir = %s, inherits = FALSE)",
        r_string_literal(name),
        session_env_expression(private$remote_env_name)
      )
      private$execute(code, inputs = list(), timeout = timeout)
    },

    put = function(
      name,
      value,
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      name <- session_validate_name(name)
      inputs <- list(value)
      names(inputs) <- name
      private$execute("invisible(NULL)", inputs = inputs, timeout = timeout)
      invisible(name)
    },

    plot = function(
      expr,
      file = NULL,
      width = 7,
      height = 5,
      dpi = 150,
      env = list(),
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      expr_code <- paste(
        deparse(substitute(expr), width.cutoff = 500L),
        collapse = "\n"
      )
      if (is.null(file)) {
        file <- tempfile(fileext = ".png")
      }
      if (
        !is.character(file) ||
          length(file) != 1L ||
          is.na(file) ||
          !nzchar(file)
      ) {
        stop("`file` must be a non-empty local file path.", call. = FALSE)
      }
      ext <- tolower(tools::file_ext(file))
      if (!ext %in% c("png", "pdf", "svg")) {
        stop(
          "`file` must have a .png, .pdf, or .svg extension.",
          call. = FALSE
        )
      }
      width <- session_validate_positive(width, "width")
      height <- session_validate_positive(height, "height")
      dpi <- session_validate_positive(dpi, "dpi")
      parent <- dirname(file)
      if (!dir.exists(parent)) {
        dir.create(parent, recursive = TRUE, showWarnings = FALSE)
      }
      if (!dir.exists(parent)) {
        stop(
          sprintf("Could not create the local directory: %s", parent),
          call. = FALSE
        )
      }
      call_id <- private$next_call_id()
      remote_path <- file.path(
        private$scratch_dir,
        paste0(call_id, "-plot.", ext)
      )
      on.exit(
        try(brickster::db_volume_delete(remote_path), silent = TRUE),
        add = TRUE
      )
      plot_code <- session_plot_script(
        expr_code,
        remote_path,
        ext,
        width,
        height,
        dpi,
        private$remote_env_name
      )
      private$execute(plot_code, inputs = env, timeout = timeout)
      local_tmp <- tempfile(fileext = paste0(".", ext))
      on.exit(unlink(local_tmp), add = TRUE)
      retry_api(
        brickster::db_volume_read,
        remote_path,
        destination = local_tmp
      )
      if (!file.copy(local_tmp, file, overwrite = TRUE)) {
        stop(
          sprintf("Could not write the downloaded plot to %s", file),
          call. = FALSE
        )
      }
      normalizePath(file, winslash = "/", mustWork = TRUE)
    },

    save = function(
      name,
      path,
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      name <- session_validate_name(name)
      path <- validate_volume_path(path, "path")
      code <- sprintf(
        paste0(
          "local({ env <- %s; ",
          "obj <- get(%s, envir = env, inherits = FALSE); ",
          "saveRDS(obj, %s); invisible(NULL) })"
        ),
        session_env_expression(private$remote_env_name),
        r_string_literal(name),
        r_string_literal(path)
      )
      private$execute(code, inputs = list(), timeout = timeout)
      invisible(path)
    },

    load = function(
      path,
      name,
      timeout = getOption("future.dbricks.session.timeout", 1800)
    ) {
      if (isTRUE(private$closed)) {
        stop("This dbricks_session is closed.", call. = FALSE)
      }
      path <- validate_volume_path(path, "path")
      name <- session_validate_name(name)
      code <- sprintf(
        paste0(
          "local({ env <- %s; obj <- readRDS(%s); ",
          "assign(%s, obj, envir = env); invisible(NULL) })"
        ),
        session_env_expression(private$remote_env_name),
        r_string_literal(path),
        r_string_literal(name)
      )
      private$execute(code, inputs = list(), timeout = timeout)
      invisible(name)
    },

    close = function() {
      if (isTRUE(private$closed)) {
        return(invisible(self))
      }
      private$closed <- TRUE
      cleanup_cmd <- paste0(
        "local({ if (exists(",
        r_string_literal(private$remote_env_name),
        ", envir = .GlobalEnv, inherits = FALSE)) ",
        "rm(list = ", r_string_literal(private$remote_env_name),
        ", envir = .GlobalEnv); invisible(NULL) })"
      )
      try(
        run_session_command(
          self$cluster_id,
          self$context_id,
          cleanup_cmd,
          timeout = 30,
          poll_interval = 0.2
        ),
        silent = TRUE
      )
      try(
        retry_api(
          brickster::db_context_destroy,
          self$cluster_id,
          self$context_id
        ),
        silent = TRUE
      )
      try(
        retry_api(
          brickster::db_volume_dir_delete,
          private$scratch_dir,
          recursive = TRUE
        ),
        silent = TRUE
      )
      invisible(self)
    }
  ),
  private = list(
    closed = TRUE,
    scratch_dir = NULL,
    remote_env_name = NULL,
    call_counter = 0L,
    cluster_state = "UNKNOWN",

    next_call_id = function() {
      private$call_counter <- private$call_counter + 1L
      sprintf("call-%06d", private$call_counter)
    },

    execute = function(expr_code, inputs = list(), timeout = NULL) {
      timeout <- session_resolve_timeout(timeout)
      inputs <- session_validate_env(inputs)
      call_id <- private$next_call_id()
      in_path <- file.path(
        private$scratch_dir,
        paste0(call_id, "-input.rds")
      )
      out_path <- file.path(
        private$scratch_dir,
        paste0(call_id, "-output.rds")
      )
      local_in <- tempfile(fileext = ".rds")
      local_out <- tempfile(fileext = ".rds")
      on.exit({
        unlink(c(local_in, local_out))
        try(brickster::db_volume_delete(in_path), silent = TRUE)
        try(brickster::db_volume_delete(out_path), silent = TRUE)
      }, add = TRUE)
      saveRDS(inputs, local_in)
      retry_api(
        brickster::db_volume_write,
        in_path,
        local_in,
        overwrite = TRUE
      )
      script <- session_run_script(
        expr_code,
        in_path,
        out_path,
        private$remote_env_name
      )
      run_session_command(
        self$cluster_id,
        self$context_id,
        script,
        timeout = timeout
      )
      retry_api(
        brickster::db_volume_read,
        out_path,
        destination = local_out
      )
      res <- readRDS(local_out)
      if (!is.list(res) || is.null(res$status)) {
        stop(
          "Unexpected response from the remote session.",
          call. = FALSE
        )
      }
      replay_session_conditions(res$conditions)
      if (!identical(res$status, "ok")) {
        session_stop_remote_error(res)
      }
      res$value
    },

    finalize = function() {
      if (isTRUE(private$closed)) {
        return(invisible(NULL))
      }
      private$closed <- TRUE
      try(
        brickster::db_context_destroy(self$cluster_id, self$context_id),
        silent = TRUE
      )
      try(
        brickster::db_volume_dir_delete(
          private$scratch_dir,
          recursive = TRUE
        ),
        silent = TRUE
      )
      invisible(NULL)
    }
  )
)
