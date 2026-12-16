test_that("immediate condition handler writes a self-contained RDS file", {
  inbox <- tempfile("inbox-")
  dir.create(inbox)
  on.exit(unlink(inbox, recursive = TRUE), add = TRUE)
  handler <- future.dbricks:::make_immediate_handler(inbox, "fut-test")
  cond <- structure(
    list(message = "progress 42\n", call = NULL),
    class = c("immediateCondition", "message", "condition")
  )
  set.seed(123)
  seed_before <- .Random.seed

  expect_false(handler(cond))
  expect_identical(.Random.seed, seed_before)

  files <- list.files(inbox, pattern = "^fut-test-.*\\.rds$")
  expect_length(files, 1L)
  obj <- readRDS(file.path(inbox, files))
  expect_s3_class(obj$condition, "immediateCondition")
  expect_equal(obj$future_id, "fut-test")
  expect_true(inherits(obj$time, "POSIXct"))
  expect_identical(parent.env(environment(handler)), baseenv())

  serialized <- tempfile(fileext = ".rds")
  on.exit(unlink(serialized), add = TRUE)
  saveRDS(handler, serialized)
  handler2 <- readRDS(serialized)
  expect_false(handler2(cond))
  expect_length(list.files(inbox, pattern = "^fut-test-.*\\.rds$"), 2L)
})

test_that("getFutureBackendConfigs registers immediate condition handlers", {
  future <- new.env(parent = emptyenv())
  future$conditions <- "condition"
  future$.dbricks_inbox_dir <- tempdir()
  future$.dbricks_future_id <- "fut-x"

  cfg <- future.dbricks:::getFutureBackendConfigs.DbricksFuture(future)
  expect_named(
    cfg$capture$immediateConditionHandlers,
    "immediateCondition"
  )

  future$conditions <- structure(
    "condition",
    immediateConditionClasses = "myCondition"
  )
  cfg_custom <- future.dbricks:::getFutureBackendConfigs.DbricksFuture(future)
  expect_named(
    cfg_custom$capture$immediateConditionHandlers,
    "myCondition"
  )

  future$conditions <- NULL
  expect_length(
    future.dbricks:::getFutureBackendConfigs.DbricksFuture(future),
    0L
  )
})

test_that("poll_immediate_conditions signals, records, and removes files", {
  state <- local_fake_brickster()
  inbox_rel <- ".conditions-test"
  inbox_volume <- paste0(state$volume_dir, "/", inbox_rel)
  inbox_local <- file.path(state$vol_root, inbox_rel)
  dir.create(inbox_local, recursive = TRUE)

  cond <- structure(
    list(message = "progress 99\n", call = NULL),
    class = c("immediateCondition", "message", "condition")
  )
  saveRDS(
    list(time = Sys.time(), condition = cond, future_id = "fut-abc"),
    file.path(inbox_local, "fut-abc-1.rds")
  )
  other <- structure(
    list(message = "other\n", call = NULL),
    class = c("immediateCondition", "message", "condition")
  )
  saveRDS(
    list(time = Sys.time(), condition = other, future_id = "fut-other"),
    file.path(inbox_local, "fut-other-1.rds")
  )

  future <- new.env(parent = emptyenv())
  future$.dbricks_inbox_dir <- inbox_volume
  future$.dbricks_future_id <- "fut-abc"

  expect_message(
    ok <- future.dbricks:::poll_immediate_conditions(future),
    "progress 99"
  )
  expect_true(ok)
  expect_length(future$.signaledConditions, 1L)
  expect_false(file.exists(file.path(inbox_local, "fut-abc-1.rds")))
  expect_true(file.exists(file.path(inbox_local, "fut-other-1.rds")))
  expect_false(
    isTRUE(future.dbricks:::poll_immediate_conditions(future))
  )
})

test_that("stopWorkers removes the shared inbox directory", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L)
  f <- future(1 + 1)
  expect_equal(future::value(f), 2)
  inbox_dirs <- list.files(
    state$vol_root,
    pattern = "^\\.future-dbricks-conditions-",
    all.files = TRUE,
    full.names = FALSE
  )
  expect_length(inbox_dirs, 1L)

  future::plan(future::sequential)
  expect_false(dir.exists(file.path(state$vol_root, inbox_dirs)))
})
