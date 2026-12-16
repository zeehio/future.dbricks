# future.databricks: Future API backend on the Databricks Command Execution API.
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

# --- placeholder used by plan() --------------------------------------------

#' Databricks cluster futures
#'
#' Evaluate futures on an existing interactive Databricks cluster using the
#' Databricks Command Execution API through \pkg{brickster}. Each future is run
#' in an R execution context of the cluster, and its payload and result are
#' exchanged as RDS files in a Unity Catalog Volume.
#'
#' @details
#' Use `databricks_cluster` only with [future::plan()], for example:
#' `plan(databricks_cluster, cluster_id = "...", volume_dir = "/Volumes/c/s/v/futures", workers = 4)`.
#' Do not call `databricks_cluster()` directly.
#'
#' The cluster must already be running and must have R available, access to
#' the Unity Catalog Volume through the `/Volumes` FUSE mount, and the
#' `future` package (and any package required by the futures) installed.
#' Each execution context is an R process on the cluster driver, so `workers`
#' controls driver-side parallelism and does not use the cluster worker nodes.
#'
#' By default, packages are loaded from a versioned directory inside
#' `volume_dir`, such as `"/Volumes/main/default/futures/r-libs-DBR17.3-R4.6"`,
#' which is added to `.libPaths()` in each cluster context. Use
#' [db_install_packages()] to install packages there. Before launching the first
#' future, the backend checks the local and cluster versions of R and `future`
#' and verifies that the packages required by the future are available.
#'
#' @param cluster_id Character scalar. The ID of an interactive Databricks
#'   cluster.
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
#' @param envir Environment from which globals are identified. Passed by
#'   [future::plan()].
#' @param ... Additional arguments passed to [future::FutureBackend()], or
#'   from [future::plan()] to the backend factory.
#'
#' @returns `databricks_cluster` is a function with the `future` class, used
#'   as a [future::plan()] strategy. `DatabricksFutureBackend()` returns a
#'   `DatabricksFutureBackend` object.
#'
#' @examples
#' \dontrun{
#' library(future)
#' plan(
#'   future.databricks::databricks_cluster,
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
databricks_cluster <- function(
  ...,
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
  envir = parent.frame()
) {
  stop("INTERNAL ERROR: databricks_cluster() must never be called directly")
}
class(databricks_cluster) <- c("databricks_cluster", "multiprocess", "future", "function")
attr(databricks_cluster, "init") <- TRUE

# --- backend ---------------------------------------------------------------

#' @rdname databricks_cluster
#' @export
DatabricksFutureBackend <- function(
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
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

  core <- FutureBackend(
    reg = "workers-databricks",
    workers = workers,
    cluster_id = cluster_id,
    volume_dir = volume_dir,
    lib_base = lib_dir,
    r_version_policy = r_version_policy,
    future_version_policy = future_version_policy,
    # Cached cluster environment and resolved library path
    cache = new.env(parent = emptyenv()),
    # Mutable pool of free execution contexts, shared by reference
    ctx_pool = new.env(parent = emptyenv()),
    future.wait.timeout = getOption("future.wait.timeout", 30 * 24 * 60 * 60),
    future.wait.interval = getOption("future.wait.interval", 1),
    future.wait.alpha = getOption("future.wait.alpha", 1.0),
    ...
  )
  core[["ctx_pool"]][["free"]] <- character(0)
  core[["ctx_pool"]][["all"]] <- character(0)
  core[["futureClasses"]] <- c("DatabricksFuture", core[["futureClasses"]])
  structure(core, class = c(
    "DatabricksFutureBackend", "MultiprocessFutureBackend",
    "FutureBackend", class(core)
  ))
}
attr(databricks_cluster, "factory") <- DatabricksFutureBackend

# --- execution context pool -------------------------------------------------

acquire_context <- function(backend) {
  pool <- backend[["ctx_pool"]]
  if (length(pool$free) > 0L) {
    id <- pool$free[1L]
    pool$free <- pool$free[-1L]
    return(id)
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
            "Install them with db_install_packages(cluster_id = \"%s\", ",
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
  }
  invisible(info)
}

# --- launch -----------------------------------------------------------------

#' @export
launchFuture.DatabricksFutureBackend <- function(backend, future, ...) {
  if (future[["state"]] != "created") {
    stop(FutureError("A future can only be launched once", future = future))
  }
  tryCatch(
    ensure_backend_env(backend, future),
    error = function(e) {
      if (inherits(e, "FutureError")) {
        stop(e)
      }
      stop(FutureError(conditionMessage(e), future = future))
    }
  )
  data <- import_future("getFutureData")(future, mc.cores = 1L)
  future[["backend"]] <- backend
  lib_dir <- backend[["cache"]]$env_info$lib_dir

  wait_for_worker(backend)

  reg <- backend[["reg"]]
  registry(reg, action = "add", future = future, earlySignal = FALSE)

  run_dir <- NULL
  ctx <- NULL
  tryCatch(
    {
      run_id <- paste0(
        "fut-", format(Sys.time(), "%Y%m%d%H%M%S"), "-",
        paste(sample(c(letters, 0:9), 8, replace = TRUE), collapse = "")
      )
      run_dir <- file.path(backend[["volume_dir"]], run_id)
      in_path <- file.path(run_dir, "input.rds")
      out_path <- file.path(run_dir, "output.rds")

      brickster::db_volume_dir_create(run_dir) # VERIFY
      local_in <- tempfile(fileext = ".rds")
      on.exit(unlink(local_in), add = TRUE)
      saveRDS(data, local_in)
      brickster::db_volume_write(in_path, local_in, overwrite = TRUE)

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
    Sys.sleep(min(delta * alpha^(i - 1L), 5))
    i <- i + 1L
  }
}

# --- polling ----------------------------------------------------------------

# Query command status once; on terminal status release context + deregister.
refresh_status <- function(future) {
  db <- future[["db"]]
  if (is.null(db)) {
    return(NA_character_)
  }
  if (isTRUE(db$terminal)) {
    return(db$status)
  }
  backend <- future[["backend"]]
  st <- brickster::db_context_command_status( # VERIFY: arg order, fields
    cluster_id = backend[["cluster_id"]],
    context_id = db$context_id,
    command_id = db$command_id
  )
  status <- st$status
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
  status
}

# --- Future API -------------------------------------------------------------

#' @export
resolved.DatabricksFuture <- function(x, .signalEarly = TRUE, ...) {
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
result.DatabricksFuture <- function(future, ...) {
  res <- future[["result"]]
  if (!is.null(res)) {
    if (inherits(res, "FutureError")) stop(res)
    return(res)
  }
  if (identical(future[["state"]], "canceled")) {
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
  while (!is_terminal_status(refresh_status(future))) {
    if (Sys.time() > t_end) {
      stop(FutureError("Timed out waiting for Databricks command", future = future))
    }
    Sys.sleep(min(delta * alpha^(i - 1L), 5))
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
  brickster::db_volume_read(db$out_path, destination = local_out) # VERIFY
  res <- readRDS(local_out)
  if (!inherits(res, "FutureResult")) {
    ex <- UnexpectedFutureResultError(future)
    future[["result"]] <- ex
    future[["state"]] <- "failed"
    cleanup_run_dir(db$run_dir)
    stop(ex)
  }

  cleanup_run_dir(db$run_dir)

  future[["result"]] <- res
  future[["state"]] <- "finished"
  res
}

# --- backend management -------------------------------------------------------

#' @export
nbrOfWorkers.DatabricksFutureBackend <- function(evaluator) evaluator[["workers"]]

#' @export
nbrOfFreeWorkers.DatabricksFutureBackend <- function(evaluator = NULL, background = FALSE, ...) {
  used <- length(registry(evaluator[["reg"]], action = "list", earlySignal = FALSE))
  max(evaluator[["workers"]] - used, 0L)
}

#' @export
interruptFuture.DatabricksFutureBackend <- function(backend, future, ...) {
  if (!isTRUE(backend[["interrupts"]])) {
    return(future)
  }
  db <- future[["db"]]
  if (!is.null(db) && !isTRUE(db$terminal)) {
    try(brickster::db_context_command_cancel( # VERIFY
      cluster_id = backend[["cluster_id"]],
      context_id = db$context_id, command_id = db$command_id
    ), silent = TRUE)
    try(
      brickster::db_context_destroy(backend[["cluster_id"]], db$context_id),
      silent = TRUE
    )
    drop_context(backend, db$context_id)
    db$terminal <- TRUE
    db$status <- "Cancelled"
    future[["db"]] <- db
    cleanup_run_dir(db$run_dir)
    reg <- backend[["reg"]]
    if (registry(reg, action = "contains", future = future)) {
      registry(reg, action = "remove", future = future)
    }
  }
  future[["state"]] <- "interrupted"
  future
}

#' @export
stopWorkers.DatabricksFutureBackend <- function(backend, ...) {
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
    try(brickster::db_context_destroy(backend[["cluster_id"]], id), silent = TRUE) # VERIFY
  }
  pool$all <- character(0)
  pool$free <- character(0)
  backend
}
