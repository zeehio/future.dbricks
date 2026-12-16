make_immediate_handler <- function(inbox_dir, future_id) {
  handler <- function(cond) {
    counter <<- counter + 1L
    dir.create(inbox_dir, recursive = TRUE, showWarnings = FALSE)
    obj <- list(
      time = Sys.time(),
      condition = cond,
      future_id = future_id
    )
    target <- file.path(
      inbox_dir,
      sprintf(
        "%s-%s-%d-%d.rds",
        future_id,
        format(Sys.time(), "%Y%m%d%H%M%OS6"),
        Sys.getpid(),
        counter
      )
    )
    tmp <- tempfile(
      pattern = ".tmp-",
      tmpdir = inbox_dir,
      fileext = ".rds"
    )
    saveRDS(obj, tmp)
    ok <- file.rename(tmp, target)
    if (!isTRUE(ok)) {
      file.copy(tmp, target, overwrite = FALSE)
      unlink(tmp)
    }
    FALSE
  }
  environment(handler) <- list2env(
    list(inbox_dir = inbox_dir, future_id = future_id, counter = 0L),
    parent = baseenv()
  )
  handler
}

#' @exportS3Method getFutureBackendConfigs DbricksFuture
getFutureBackendConfigs.DbricksFuture <- function(
  future,
  ...,
  debug = isTRUE(getOption("future.debug"))
) {
  conditionClasses <- future[["conditions"]]
  if (is.null(conditionClasses)) {
    return(list())
  }
  immediateConditionClasses <- attr(
    conditionClasses,
    "immediateConditionClasses",
    exact = TRUE
  )
  if (is.null(immediateConditionClasses)) {
    immediateConditionClasses <- "immediateCondition"
  }
  if (length(immediateConditionClasses) == 0L) {
    return(list())
  }
  inbox_dir <- future[[".dbricks_inbox_dir"]]
  future_id <- future[[".dbricks_future_id"]]
  if (is.null(inbox_dir) || is.null(future_id)) {
    return(list())
  }
  handler <- make_immediate_handler(inbox_dir, future_id)
  handlers <- lapply(immediateConditionClasses, function(cls) handler)
  names(handlers) <- immediateConditionClasses
  list(
    capture = list(
      immediateConditionHandlers = handlers
    )
  )
}

list_inbox_safely <- function(inbox_dir) {
  contents <- list()
  page_token <- NULL
  repeat {
    page <- tryCatch(
      retry_api(
        brickster::db_volume_list,
        inbox_dir,
        page_size = 1000L,
        page_token = page_token
      ),
      error = function(e) NULL
    )
    if (is.null(page)) {
      return(contents)
    }
    contents <- c(contents, page$contents)
    page_token <- page$next_page_token
    if (is.null(page_token) || !nzchar(page_token)) {
      break
    }
  }
  contents
}

poll_immediate_conditions <- function(future) {
  inbox_dir <- future[[".dbricks_inbox_dir"]]
  future_id <- future[[".dbricks_future_id"]]
  if (is.null(inbox_dir) || is.null(future_id)) {
    return(invisible(FALSE))
  }
  contents <- list_inbox_safely(inbox_dir)
  if (length(contents) == 0L) {
    return(invisible(FALSE))
  }
  paths <- vapply(
    contents,
    function(item) or_else(item$path, ""),
    character(1)
  )
  prefix <- paste0(future_id, "-")
  names <- basename(paths)
  candidates <- paths[
    startsWith(names, prefix) & endsWith(names, ".rds")
  ]
  seen <- or_else(future[[".seen_condition_files"]], character())
  candidates <- setdiff(candidates, seen)
  if (length(candidates) == 0L) {
    return(invisible(FALSE))
  }
  objs <- list()
  for (path in candidates) {
    local <- tempfile(fileext = ".rds")
    obj <- tryCatch(
      {
        retry_api(
          brickster::db_volume_read,
          path,
          destination = local
        )
        value <- readRDS(local)
        if (
          !is.list(value) ||
            is.null(value$condition) ||
            is.null(value$time)
        ) {
          stop("Invalid immediate condition file")
        }
        value
      },
      error = function(e) NULL
    )
    unlink(local)
    if (!is.null(obj)) {
      objs[[length(objs) + 1L]] <- obj
      seen <- c(seen, path)
      future[[".seen_condition_files"]] <- seen
      try(retry_api(brickster::db_volume_delete, path), silent = TRUE)
    }
  }
  if (length(objs) == 0L) {
    return(invisible(FALSE))
  }
  times <- vapply(
    objs,
    function(obj) as.numeric(obj$time),
    numeric(1)
  )
  objs <- objs[order(times, na.last = TRUE)]
  entries <- vector("list", length(objs))
  for (i in seq_along(objs)) {
    cond <- objs[[i]]$condition
    if (inherits(cond, "warning")) {
      warning(cond)
    } else if (inherits(cond, "message")) {
      message(cond)
    } else if (inherits(cond, "condition")) {
      signalCondition(cond)
    }
    entries[[i]] <- list(
      time = objs[[i]]$time,
      condition = cond,
      signaled = 1L
    )
  }
  future[[".signaledConditions"]] <- c(
    or_else(future[[".signaledConditions"]], list()),
    entries
  )
  invisible(TRUE)
}

cleanup_future_conditions <- function(future) {
  inbox_dir <- future[[".dbricks_inbox_dir"]]
  future_id <- future[[".dbricks_future_id"]]
  if (is.null(inbox_dir) || is.null(future_id)) {
    return(invisible(FALSE))
  }
  contents <- list_inbox_safely(inbox_dir)
  if (length(contents) == 0L) {
    return(invisible(FALSE))
  }
  paths <- vapply(
    contents,
    function(item) or_else(item$path, ""),
    character(1)
  )
  prefix <- paste0(future_id, "-")
  matches <- paths[startsWith(basename(paths), prefix)]
  if (length(matches) == 0L) {
    return(invisible(FALSE))
  }
  for (path in matches) {
    try(retry_api(brickster::db_volume_delete, path), silent = TRUE)
  }
  invisible(TRUE)
}
