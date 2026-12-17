test_that("backend passes the future.tests conformance subset", {
  skip_if_not_installed("future.tests", minimum_version = "1.0.0")
  fake_databricks_plan(workers = 2L, polls = 1L)
  titles <- c(
    "future() - conditions",
    "%<-% - conditions",
    "future() - muffle conditions",
    "Argument '...'",
    "Argument '...' from parent function",
    "Argument '...' - non existing",
    "Argument '...' - exception",
    "value() - visibility",
    "Random Number Generation (RNG) - seeds and preserving RNGkind"
  )
  db <- future.tests::test_db()
  tests <- Filter(function(test) test$title %in% titles, db)
  failures <- character()
  for (test in tests) {
    sets <- if (length(test$args) == 0L) {
      data.frame(row = 1L)
    } else {
      expand.grid(test$args, stringsAsFactors = FALSE)
    }
    for (j in seq_len(nrow(sets))) {
      args <- as.list(sets[j, , drop = FALSE])
      res <- tryCatch(
        suppressWarnings(suppressMessages(
          future.tests::run_test(
            test,
            args = args,
            defaults = list(),
            timeout = 15,
            envir = globalenv()
          )
        )),
        error = function(e) list(error = e)
      )
      if (inherits(res$error, "error")) {
        failures <- c(
          failures,
          sprintf(
            "%s [%s]: %s",
            test$title,
            paste(names(args), unlist(args), sep = "=", collapse = ","),
            conditionMessage(res$error)
          )
        )
      }
    }
  }
  expect_equal(failures, character())
})

test_that("seed = TRUE is reproducible and launching futures leaves RNG alone", {
  fake_databricks_plan(workers = 1L, polls = 1L)

  set.seed(1)
  seed_before <- .Random.seed
  f <- future(1 + 1)
  expect_identical(.Random.seed, seed_before)
  expect_equal(future::value(f), 2)
  expect_identical(.Random.seed, seed_before)

  set.seed(42)
  f1 <- future(stats::runif(3), seed = TRUE)
  r1 <- future::value(f1)
  set.seed(42)
  f2 <- future(stats::runif(3), seed = TRUE)
  r2 <- future::value(f2)
  expect_identical(r1, r2)
})

test_that("future.apply works with the backend", {
  skip_if_not_installed("future.apply")
  fake_databricks_plan(workers = 2L, polls = 1L)
  res <- future.apply::future_sapply(1:3, function(x) x * 2)
  expect_equal(res, c(2, 4, 6))
})

test_that("furrr works with the backend", {
  skip_if_not_installed("furrr")
  fake_databricks_plan(workers = 2L, polls = 1L)
  res <- furrr::future_map_dbl(1:3, function(x) x + 1)
  expect_equal(res, c(2, 3, 4))
})

test_that("progressr progress updates work with the backend", {
  skip_if_not_installed("progressr")
  fake_databricks_plan(workers = 1L, polls = 1L)
  res <- progressr::with_progress(
    {
      p <- progressr::progressor(steps = 2)
      future::value(future({
        p(message = "step a")
        p(message = "step b")
        42
      }))
    },
    handlers = progressr::handler_void(enable = TRUE)
  )
  expect_equal(res, 42)
})
