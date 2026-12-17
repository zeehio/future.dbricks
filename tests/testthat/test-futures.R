test_that("a future is evaluated on the fake Databricks cluster", {
  state <- fake_databricks_plan(workers = 2L, polls = 1L)
  x <- 41

  f <- future(x + 1)

  expect_false(future::resolved(f))
  expect_identical(future::value(f), 42)
  expect_true(future::resolved(f))
  expect_equal(state$contexts_created, 2L)
  expect_length(state$contexts, 1L)
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 2L)
  expect_length(
    fake_volume_files(state),
    0L
  )
})

test_that("errors and conditions from futures are relayed", {
  state <- fake_databricks_plan()

  f_err <- future(stop("boom"))
  expect_error(future::value(f_err), "boom")
  expect_true(future::resolved(f_err))

  f_warn <- future({
    warning("careful")
    42
  })
  expect_warning(value_warn <- future::value(f_warn), "careful")
  expect_equal(value_warn, 42)
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 2L)
  expect_length(
    fake_volume_files(state),
    0L
  )
})

test_that("futures respect the worker limit and reuse contexts", {
  state <- fake_databricks_plan(workers = 2L, polls = 3L)

  fs <- lapply(1:4, function(i) future(i * 2))
  values <- vapply(fs, future::value, numeric(1))

  expect_equal(values, c(2, 4, 6, 8))
  expect_equal(state$max_active, 2L)
  expect_equal(state$contexts_created, 3L)
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 2L)

  future::plan(future::sequential)
  expect_length(state$contexts, 0L)
  expect_equal(state$contexts_destroyed, state$contexts_created)
})

test_that("terminal command statuses are handled case-insensitively", {
  state <- fake_databricks_plan(status_transform = toupper)

  f <- future(1 + 1)
  expect_equal(future::value(f), 2)

  state$inject_command_error <- TRUE
  f_err <- future(1 + 1)
  expect_error(future::value(f_err), "injected command error")
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 2L)
  expect_length(
    fake_volume_files(state),
    0L
  )

  state$inject_command_error <- FALSE
  f_ok <- future(2 + 2)
  expect_equal(future::value(f_ok), 4)
})

test_that("cancelling a future releases its worker and context", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L)

  # Warm up the cached cluster environment before using slow commands
  f0 <- future(1 + 1)
  expect_equal(future::value(f0), 2)
  state$polls <- 100L

  f <- future(1 + 1)
  backend <- future::plan("backend")
  expect_false(future::resolved(f))
  expect_equal(future::nbrOfFreeWorkers(backend), 0L)

  f <- future::cancel(f, interrupt = TRUE)

  expect_identical(f[["state"]], "canceled")
  expect_equal(future::nbrOfFreeWorkers(backend), 1L)
  expect_length(state$contexts, 0L)
  expect_equal(state$contexts_destroyed, 2L)
  expect_error(future::value(f), class = "FutureCanceledError")
  expect_length(
    fake_volume_files(state),
    0L
  )

  state$polls <- 1L
  f2 <- future(2 + 2)
  expect_equal(future::value(f2), 4)
  expect_equal(state$contexts_created, 3L)
})

test_that("volume paths with spaces are passed safely to the cluster", {
  state <- fake_databricks_plan(
    volume_dir = "/Volumes/test/vol/futures with spaces"
  )

  f <- future(1 + 1)

  expect_equal(future::value(f), 2)
  expect_length(
    fake_volume_files(state),
    0L
  )
})

test_that("cancel(interrupt = FALSE) also releases the remote worker", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L)
  f0 <- future(1 + 1)
  expect_equal(future::value(f0), 2)
  state$polls <- 100L

  f <- future(1 + 1)
  f <- future::cancel(f, interrupt = FALSE)

  expect_identical(f[["state"]], "canceled")
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 1L)
  expect_length(state$contexts, 0L)
  expect_error(future::value(f), class = "FutureCanceledError")
  expect_length(
    fake_volume_files(state),
    0L
  )
})

test_that("timing out a future cleans up its command and context", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L, wait_timeout = 0.2)
  f0 <- future(1 + 1)
  expect_equal(future::value(f0), 2)
  state$polls <- 1000L

  f <- future(1 + 1)
  expect_error(future::value(f), "Timed out")
  expect_length(state$contexts, 0L)
  expect_equal(future::nbrOfFreeWorkers(future::plan("backend")), 1L)
  expect_length(
    fake_volume_files(state),
    0L
  )
})

test_that("dead execution contexts are replaced when reused", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L)
  f0 <- future(1 + 1)
  expect_equal(future::value(f0), 2)
  expect_equal(state$contexts_created, 2L)
  expect_length(state$contexts, 1L)

  state$contexts <- character()

  f1 <- future(2 + 2)
  expect_equal(future::value(f1), 4)
  expect_equal(state$contexts_created, 3L)
  expect_length(state$contexts, 1L)
})

test_that("backend checks that volume_dir exists", {
  state <- fake_databricks_plan()
  unlink(state$vol_root, recursive = TRUE)
  expect_error(
    future::value(future(1 + 1)),
    "does not exist"
  )
})

test_that("backend starts a stopped cluster automatically", {
  state <- fake_databricks_plan()
  state$cluster_state <- "TERMINATED"
  state$cluster_start_polls <- 1L
  expect_message(
    result <- future::value(future(1 + 1)),
    "starting it"
  )
  expect_equal(result, 2)
  expect_equal(state$cluster_starts, 1L)
  expect_equal(state$cluster_state, "RUNNING")
})

test_that("backend refuses to run when cluster is not running and auto_start is disabled", {
  state <- fake_databricks_plan()
  state$cluster_state <- "TERMINATED"
  withr::local_options(future.dbricks.auto_start = FALSE)
  expect_error(
    future::value(future(1 + 1)),
    "not running"
  )
  expect_equal(state$cluster_starts, 0L)
})

test_that("resolved() throttles repeated status queries", {
  state <- fake_databricks_plan(workers = 1L, polls = 1L)
  f0 <- future(1 + 1)
  expect_equal(future::value(f0), 2)
  state$polls <- 100L

  f <- future(1 + 1)
  state$status_calls <- 0L

  expect_false(future::resolved(f))
  expect_false(future::resolved(f))
  expect_equal(state$status_calls, 1L)
})
