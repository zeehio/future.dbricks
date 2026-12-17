library(future)

new_fake_brickster <- function(
  polls = 1L,
  volume_dir = "/Volumes/test/vol/futures",
  status_transform = identity,
  spark_version = "17.3.x-scala2.12"
) {
  state <- new.env(parent = emptyenv())
  state$volume_dir <- sub("/+$", "", volume_dir)
  state$vol_root <- gsub("\\\\", "/", tempfile("fake-volume-"))
  dir.create(state$vol_root, recursive = TRUE)
  state$contexts <- character()
  state$context_envs <- list()
  state$contexts_created <- 0L
  state$contexts_destroyed <- 0L
  state$commands <- list()
  state$command_counter <- 0L
  state$polls <- as.integer(polls)
  state$status_transform <- status_transform
  state$active <- 0L
  state$max_active <- 0L
  state$cancelled <- character()
  state$inject_command_error <- FALSE
  state$spark_version <- spark_version
  state$cluster_state <- "RUNNING"
  state$cluster_id <- "cluster-test"
  state$cluster_name <- "test-cluster"
  state$clusters <- NULL
  state$cluster_starts <- 0L
  state$cluster_start_polls <- 0L
  state$status_calls <- 0L
  state
}

fake_volume_files <- function(state) {
  files <- list.files(
    state$vol_root,
    recursive = TRUE,
    all.files = TRUE,
    full.names = TRUE,
    no.. = TRUE
  )
  files[!dir.exists(files)]
}

fake_map_path <- function(state, path) {
  prefix <- state$volume_dir
  if (identical(path, prefix)) {
    return(state$vol_root)
  }
  if (startsWith(path, paste0(prefix, "/"))) {
    return(paste0(state$vol_root, "/", substring(path, nchar(prefix) + 2L)))
  }
  stop("Path is outside the fake volume: ", path)
}

fake_rewrite_future_data_paths <- function(state, command) {
  match <- regmatches(
    command,
    regexec('readRDS\\("([^"]+)"\\)', command)
  )[[1L]]
  if (length(match) < 2L || !file.exists(match[2L])) {
    return(invisible(FALSE))
  }
  data <- readRDS(match[2L])
  handlers <- data$capture$immediateConditionHandlers
  if (length(handlers) == 0L) {
    return(invisible(FALSE))
  }
  changed <- FALSE
  for (handler in handlers) {
    env <- environment(handler)
    inbox_dir <- env$inbox_dir
    if (
      is.character(inbox_dir) &&
        length(inbox_dir) == 1L &&
        startsWith(inbox_dir, state$volume_dir)
    ) {
      env$inbox_dir <- paste0(
        state$vol_root,
        substring(inbox_dir, nchar(state$volume_dir) + 1L)
      )
      changed <- TRUE
    }
  }
  if (changed) {
    saveRDS(data, match[2L])
  }
  invisible(changed)
}

fake_brickster_mocks <- function(state) {
  list(
    db_cluster_get = function(cluster_id, ...) {
      if (
        !identical(cluster_id, state$cluster_id) &&
          !identical(cluster_id, state$cluster_name)
      ) {
        stop("Cluster not found: ", cluster_id)
      }
      if (identical(state$cluster_state, "STARTING")) {
        if (
          is.infinite(state$cluster_start_polls) ||
            state$cluster_start_polls > 0L
        ) {
          if (is.finite(state$cluster_start_polls)) {
            state$cluster_start_polls <- state$cluster_start_polls - 1L
          }
        } else {
          state$cluster_state <- "RUNNING"
        }
      }
      list(
        cluster_id = state$cluster_id,
        cluster_name = state$cluster_name,
        spark_version = state$spark_version,
        state = state$cluster_state
      )
    },
    db_cluster_start = function(cluster_id, ...) {
      if (
        !identical(cluster_id, state$cluster_id) &&
          !identical(cluster_id, state$cluster_name)
      ) {
        stop("Cluster not found: ", cluster_id)
      }
      state$cluster_starts <- state$cluster_starts + 1L
      state$cluster_state <- "STARTING"
      list()
    },
    db_cluster_list = function(page_size = NULL, page_token = NULL, ...) {
      clusters <- state$clusters
      if (is.null(clusters)) {
        clusters <- list(list(
          cluster_id = state$cluster_id,
          cluster_name = state$cluster_name,
          spark_version = state$spark_version,
          state = state$cluster_state
        ))
      }
      list(clusters = clusters, next_page_token = NULL)
    },
    db_context_create = function(cluster_id, language = "r", ...) {
      state$contexts_created <- state$contexts_created + 1L
      id <- paste0("ctx-", state$contexts_created)
      state$contexts <- c(state$contexts, id)
      state$context_envs[[id]] <- new.env(parent = globalenv())
      list(id = id)
    },
    db_context_destroy = function(cluster_id, context_id, ...) {
      if (!context_id %in% state$contexts) {
        stop("Unknown execution context: ", context_id)
      }
      state$contexts <- setdiff(state$contexts, context_id)
      state$context_envs[[context_id]] <- NULL
      state$contexts_destroyed <- state$contexts_destroyed + 1L
      list()
    },
    db_context_status = function(cluster_id, context_id, ...) {
      if (!context_id %in% state$contexts) {
        stop("Unknown execution context: ", context_id)
      }
      list(id = context_id, status = "Running")
    },
    db_context_command_run = function(cluster_id,
                                      context_id,
                                      language,
                                      command,
                                      ...) {
      if (!context_id %in% state$contexts) {
        stop("Execution context does not exist: ", context_id)
      }
      state$command_counter <- state$command_counter + 1L
      id <- paste0("cmd-", state$command_counter)
      state$commands[[id]] <- list(
        status = "Running",
        results = NULL,
        polls_left = state$polls,
        command = command,
        context_id = context_id
      )
      state$active <- state$active + 1L
      state$max_active <- max(state$max_active, state$active)
      list(id = id, language = language)
    },
    db_context_command_status = function(cluster_id,
                                         context_id,
                                         command_id,
                                         ...) {
      state$status_calls <- state$status_calls + 1L
      cmd <- state$commands[[command_id]]
      if (is.null(cmd)) {
        stop("Unknown command: ", command_id)
      }
      if (identical(cmd$status, "Running")) {
        if (cmd$polls_left > 0L) {
          cmd$polls_left <- cmd$polls_left - 1L
          state$commands[[command_id]] <- cmd
          return(
            list(status = state$status_transform("Running"), results = NULL)
          )
        }
        if (!context_id %in% state$contexts) {
          cmd$status <- "Error"
          cmd$results <- list(
            resultType = "error",
            cause = "context destroyed"
          )
        } else if (isTRUE(state$inject_command_error)) {
          cmd$status <- "Error"
          cmd$results <- list(
            resultType = "error",
            cause = "injected command error"
          )
        } else {
          local_cmd <- gsub(
            state$volume_dir,
            state$vol_root,
            cmd$command,
            fixed = TRUE
          )
          if (grepl("future:::evalFuture", cmd$command, fixed = TRUE)) {
            fake_rewrite_future_data_paths(state, local_cmd)
          }
          result <- tryCatch(
            {
              ctx_env <- state$context_envs[[context_id]]
              if (is.null(ctx_env)) {
                ctx_env <- new.env(parent = globalenv())
              }
              output <- utils::capture.output(
                eval(parse(text = local_cmd), envir = ctx_env)
              )
              list(
                status = "Finished",
                results = list(
                  resultType = "text",
                  data = paste(output, collapse = "\n")
                )
              )
            },
            error = function(e) {
              list(
                status = "Error",
                results = list(
                  resultType = "error",
                  cause = conditionMessage(e)
                )
              )
            }
          )
          cmd$status <- result$status
          cmd$results <- result$results
        }
        state$active <- max(state$active - 1L, 0L)
        state$commands[[command_id]] <- cmd
      }
      list(
        status = state$status_transform(cmd$status),
        results = cmd$results
      )
    },
    db_context_command_cancel = function(cluster_id,
                                         context_id,
                                         command_id,
                                         ...) {
      cmd <- state$commands[[command_id]]
      if (!is.null(cmd) && identical(cmd$status, "Running")) {
        cmd$status <- "Cancelled"
        cmd$results <- NULL
        state$commands[[command_id]] <- cmd
        state$active <- max(state$active - 1L, 0L)
      }
      state$cancelled <- c(state$cancelled, command_id)
      list()
    },
    db_volume_dir_exists = function(path, ...) {
      dir.exists(fake_map_path(state, path))
    },
    db_volume_list = function(path,
                              page_size = NULL,
                              page_token = NULL,
                              ...) {
      local_path <- fake_map_path(state, path)
      if (!dir.exists(local_path)) {
        stop("Directory does not exist: ", path)
      }
      files <- list.files(
        local_path,
        all.files = TRUE,
        no.. = TRUE,
        full.names = FALSE
      )
      base <- sub("/+$", "", path)
      contents <- lapply(files, function(f) {
        list(
          path = paste0(base, "/", f),
          name = f,
          is_directory = dir.exists(file.path(local_path, f))
        )
      })
      list(contents = contents, next_page_token = NULL)
    },
    db_volume_dir_create = function(path, ...) {
      dir.create(
        fake_map_path(state, path),
        recursive = TRUE,
        showWarnings = FALSE
      )
      list()
    },
    db_volume_dir_delete = function(path,
                                    recursive = FALSE,
                                    verbose = FALSE,
                                    ...) {
      local_path <- fake_map_path(state, path)
      if (
        !recursive &&
          dir.exists(local_path) &&
          length(list.files(local_path, all.files = TRUE, no.. = TRUE)) > 0L
      ) {
        stop("Directory is not empty: ", path)
      }
      unlink(local_path, recursive = recursive)
      list()
    },
    db_volume_write = function(path,
                               file = NULL,
                               overwrite = FALSE,
                               ...) {
      if (is.null(file)) {
        stop("No file to write")
      }
      local_path <- fake_map_path(state, path)
      dir.create(dirname(local_path), recursive = TRUE, showWarnings = FALSE)
      file.copy(file, local_path, overwrite = overwrite)
      list()
    },
    db_volume_read = function(path, destination, ...) {
      local_path <- fake_map_path(state, path)
      if (!file.exists(local_path)) {
        stop("File does not exist: ", path)
      }
      file.copy(local_path, destination, overwrite = TRUE)
      list()
    },
    db_volume_delete = function(path, ...) {
      unlink(fake_map_path(state, path))
      list()
    }
  )
}

local_fake_brickster <- function(
  polls = 1L,
  status_transform = identity,
  volume_dir = "/Volumes/test/vol/futures",
  spark_version = "17.3.x-scala2.12",
  wait_timeout = 5,
  env = parent.frame()
) {
  state <- new_fake_brickster(
    polls = polls,
    volume_dir = volume_dir,
    status_transform = status_transform,
    spark_version = spark_version
  )
  mocks <- fake_brickster_mocks(state)
  do.call(
    testthat::local_mocked_bindings,
    c(mocks, list(.package = "brickster", .env = env))
  )
  old_options <- options(
    future.wait.interval = 0.01,
    future.wait.timeout = wait_timeout,
    future.dbricks.start.poll.interval = 0.01,
    future.dbricks.start.timeout = 5,
    future.dbricks.session.poll.interval = 0.01
  )
  withr::defer(options(old_options), envir = env)
  state
}

fake_databricks_plan <- function(
  workers = 2L,
  polls = 1L,
  status_transform = identity,
  volume_dir = "/Volumes/test/vol/futures",
  spark_version = "17.3.x-scala2.12",
  wait_timeout = 5,
  env = parent.frame()
) {
  state <- local_fake_brickster(
    polls = polls,
    status_transform = status_transform,
    volume_dir = volume_dir,
    spark_version = spark_version,
    wait_timeout = wait_timeout,
    env = env
  )
  withr::defer(future::plan(future::sequential), envir = env)
  future::plan(
    future.dbricks::dbricks_cluster,
    cluster_id = "cluster-test",
    volume_dir = volume_dir,
    workers = workers
  )
  state
}
