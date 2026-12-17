test_that("ensure_cluster_running starts stopped clusters and waits until running", {
  state <- local_fake_brickster()
  state$cluster_state <- "TERMINATED"
  state$cluster_start_polls <- 2L
  expect_message(
    future.dbricks:::ensure_cluster_running("cluster-test"),
    "starting it"
  )
  expect_equal(state$cluster_starts, 1L)
  expect_equal(state$cluster_state, "RUNNING")
})

test_that("ensure_cluster_running can be disabled with future.dbricks.auto_start", {
  state <- local_fake_brickster()
  state$cluster_state <- "TERMINATED"
  withr::local_options(future.dbricks.auto_start = FALSE)
  expect_error(
    future.dbricks:::ensure_cluster_running("cluster-test"),
    "not running"
  )
  expect_equal(state$cluster_starts, 0L)
})

test_that("ensure_cluster_running does not start a running cluster", {
  state <- local_fake_brickster()
  future.dbricks:::ensure_cluster_running("cluster-test")
  expect_equal(state$cluster_starts, 0L)
})

test_that("ensure_cluster_running errors on clusters that cannot be started", {
  state <- local_fake_brickster()
  state$cluster_state <- "ERROR"
  expect_error(
    future.dbricks:::ensure_cluster_running("cluster-test"),
    "cannot be started"
  )
  expect_equal(state$cluster_starts, 0L)
})

test_that("ensure_cluster_running times out while the cluster is starting", {
  state <- local_fake_brickster()
  state$cluster_state <- "TERMINATED"
  state$cluster_start_polls <- Inf
  withr::local_options(
    future.dbricks.start.timeout = 0.05,
    future.dbricks.start.poll.interval = 0.01
  )
  expect_error(
    suppressMessages(
      future.dbricks:::ensure_cluster_running("cluster-test")
    ),
    "Timed out"
  )
  expect_equal(state$cluster_starts, 1L)
})

test_that("DBR labels and versioned library suffixes are parsed", {
  expect_equal(
    future.dbricks:::parse_dbr_version("17.3.x-scala2.12"),
    "DBR17.3"
  )
  expect_equal(
    future.dbricks:::parse_dbr_version("18.x-scala2.13"),
    "DBR18.x"
  )
  expect_error(
    future.dbricks:::parse_dbr_version(""),
    "Could not determine"
  )
  expect_equal(future.dbricks:::r_major_minor("4.6.0"), "4.6")
  expect_equal(
    future.dbricks:::lib_dir_with_suffix(
      "/Volumes/main/default/r-libs",
      "DBR17.3",
      "4.6.0"
    ),
    "/Volumes/main/default/r-libs-DBR17.3-R4.6"
  )
  expect_equal(
    future.dbricks:::lib_dir_with_suffix(
      "/Volumes/main/default/r-libs-DBR17.3-R4.6",
      "DBR17.3",
      "4.6.0"
    ),
    "/Volumes/main/default/r-libs-DBR17.3-R4.6"
  )
  expect_error(
    future.dbricks:::lib_dir_with_suffix(
      "/Volumes/main/default/r-libs-DBR17.3-R4.5",
      "DBR17.3",
      "4.6.0"
    ),
    "Incompatible"
  )
})

test_that("environment query parsing keeps the first library version", {
  parsed <- future.dbricks:::parse_env_query(paste(
    "R_VERSION\t4.5.1",
    "FUTURE_VERSION\t1.83.0",
    "PKG\tfuture\t1.83.0",
    "PKG\tfuture\t1.68.0",
    sep = "\n"
  ))
  expect_equal(parsed$r_version, "4.5.1")
  expect_equal(parsed$future_version, "1.83.0")
  expect_equal(parsed$packages[["future"]], "1.83.0")
})

test_that("dbricks_check_env reports versions and packages from the cluster", {
  state <- local_fake_brickster()
  lib_base <- "/Volumes/test/vol/futures/r-libs"
  expected_lib <- paste0(
    lib_base,
    "-DBR17.3-R",
    future.dbricks:::r_major_minor(getRversion())
  )

  check <- dbricks_check_env(
    cluster_id = "cluster-test",
    lib_dir = lib_base,
    packages = c("future", "stats")
  )

  expect_s3_class(check, "future_dbricks_env_check")
  expect_equal(check$dbr, "DBR17.3")
  expect_equal(check$lib_dir, expected_lib)
  expect_true(check$r_match)
  expect_true(check$future_match)
  expect_true(all(check$packages$available))
  expect_true(all(check$packages$same_version))
  expect_output(print(check), "Databricks runtime: DBR17.3")
  expect_equal(state$contexts_created, 1L)
  expect_length(state$contexts, 0L)
})

test_that("dbricks_check_env rejects a library suffix from another runtime", {
  state <- local_fake_brickster()
  expect_error(
    dbricks_check_env(
      cluster_id = "cluster-test",
      lib_dir = "/Volumes/test/vol/futures/r-libs-DBR99.9-R4.5"
    ),
    "Incompatible"
  )
  expect_length(state$contexts, 0L)
})

test_that("launching a future with a missing package fails early", {
  state <- fake_databricks_plan()
  expect_error(
    future::value(future(notapkg::foo())),
    "Missing R package"
  )
})

test_that("dbricks_install_packages installs into a staging library and copies", {
  local_fake_brickster()
  calls <- character()
  env_output <- sprintf(
    "R_VERSION\t%s\nFUTURE_VERSION\t%s\n",
    getRversion(), packageVersion("future")
  )
  responses <- c(
    env_output,
    env_output,
    "INSTALLED\tfoo\t1.0.0\n"
  )
  i <- 0L
  testthat::local_mocked_bindings(
    run_cluster_command = function(cluster_id, command, ...) {
      i <<- i + 1L
      calls <<- c(calls, command)
      responses[[min(i, length(responses))]]
    },
    .package = "future.dbricks"
  )

  installed <- dbricks_install_packages(
    cluster_id = "cluster-test",
    lib_dir = "/Volumes/test/vol/futures/r-libs",
    packages = "foo",
    repos = "https://example.invalid/cran"
  )

  expect_equal(installed$package, "foo")
  expect_equal(installed$version, "1.0.0")
  expect_length(calls, 3L)
  install_cmd <- calls[[3L]]
  expect_match(
    install_cmd,
    paste0(
      "/Volumes/test/vol/futures/r-libs-DBR17.3-R",
      future.dbricks:::r_major_minor(getRversion())
    ),
    fixed = TRUE
  )
  expect_match(install_cmd, "tempfile(\"future-databricks-lib-\")", fixed = TRUE)
  expect_match(install_cmd, "install.packages", fixed = TRUE)
  expect_match(install_cmd, "file.copy", fixed = TRUE)
  expect_match(install_cmd, "staging", fixed = TRUE)
})

test_that("retry_api retries transient errors and gives up eventually", {
  old_options <- options(
    future.dbricks.retries = 3L,
    future.dbricks.retry.delay = 0
  )
  on.exit(options(old_options), add = TRUE)

  attempts <- 0L
  value <- future.dbricks:::retry_api(function() {
    attempts <<- attempts + 1L
    if (attempts < 3L) {
      stop("transient")
    }
    "ok"
  })
  expect_equal(value, "ok")
  expect_equal(attempts, 3L)

  attempts <- 0L
  expect_error(
    future.dbricks:::retry_api(function() {
      attempts <<- attempts + 1L
      stop("permanent")
    }),
    "permanent"
  )
  expect_equal(attempts, 3L)
})

test_that("dbricks_install_packages backs up packages and writes a manifest", {
  local_fake_brickster()
  calls <- character()
  env_output <- sprintf(
    "R_VERSION\t%s\nFUTURE_VERSION\t%s\n",
    getRversion(), packageVersion("future")
  )
  responses <- c(
    env_output,
    env_output,
    "INSTALLED\tfoo\t1.0.0\n"
  )
  i <- 0L
  testthat::local_mocked_bindings(
    run_cluster_command = function(cluster_id, command, ...) {
      i <<- i + 1L
      calls <<- c(calls, command)
      responses[[min(i, length(responses))]]
    },
    .package = "future.dbricks"
  )

  dbricks_install_packages(
    cluster_id = "cluster-test",
    lib_dir = "/Volumes/test/vol/futures/r-libs",
    packages = "foo",
    repos = "https://example.invalid/cran"
  )

  install_cmd <- calls[[3L]]
  expect_match(install_cmd, "backup", fixed = TRUE)
  expect_match(install_cmd, ".future-databricks-manifest.rds", fixed = TRUE)
  expect_match(install_cmd, "manifest$packages", fixed = TRUE)
})

test_that("polling settings have safe defaults and validate invalid options", {
  old <- options(
    future.dbricks.wait.interval = 0.25,
    future.dbricks.wait.alpha = 1.5,
    future.dbricks.wait.max.interval = 5,
    future.dbricks.resolved.throttle = 0.25
  )
  on.exit(options(old), add = TRUE)

  backend <- DbricksFutureBackend(
    "cluster-test",
    "/Volumes/test/vol/futures",
    workers = 1L
  )
  expect_equal(backend[["future.wait.interval"]], 0.25)
  expect_equal(backend[["future.wait.alpha"]], 1.5)
  expect_equal(backend[["future.wait.max.interval"]], 5)
  expect_equal(backend[["resolved.throttle"]], 0.25)
  expect_equal(backend[["timeout"]], backend[["future.wait.timeout"]])
  expect_equal(backend[["wait.timeout"]], backend[["timeout"]])
  expect_equal(backend[["delta"]], 0.25)
  expect_equal(backend[["alpha"]], 1.5)
  expect_equal(backend[["wait.interval"]], 0.25)
  expect_equal(backend[["wait.alpha"]], 1.5)
  expect_equal(future.dbricks:::poll_sleep_seconds(backend, 1L), 0.25)
  expect_equal(future.dbricks:::poll_sleep_seconds(backend, 20L), 5)

  options(future.dbricks.wait.interval = 0)
  expect_warning(
    DbricksFutureBackend(
      "cluster-test",
      "/Volumes/test/vol/futures",
      workers = 1L
    ),
    "Invalid future.dbricks.wait.interval"
  )
  options(
    future.dbricks.wait.interval = 0.25,
    future.dbricks.wait.alpha = 0.5
  )
  expect_warning(
    DbricksFutureBackend(
      "cluster-test",
      "/Volumes/test/vol/futures",
      workers = 1L
    ),
    "Invalid future.dbricks.wait.alpha"
  )
  options(
    future.dbricks.wait.alpha = 1.5,
    future.dbricks.wait.max.interval = -1
  )
  expect_warning(
    DbricksFutureBackend(
      "cluster-test",
      "/Volumes/test/vol/futures",
      workers = 1L
    ),
    "Invalid future.dbricks.wait.max.interval"
  )
  options(
    future.dbricks.wait.max.interval = 5,
    future.dbricks.resolved.throttle = -1
  )
  expect_warning(
    DbricksFutureBackend(
      "cluster-test",
      "/Volumes/test/vol/futures",
      workers = 1L
    ),
    "Invalid future.dbricks.resolved.throttle"
  )

  options(
    future.dbricks.wait.interval = 0,
    future.dbricks.wait.alpha = 0.5,
    future.dbricks.wait.max.interval = -1,
    future.dbricks.resolved.throttle = -1
  )
  backend_bad <- suppressWarnings(
    DbricksFutureBackend(
      "cluster-test",
      "/Volumes/test/vol/futures",
      workers = 1L
    )
  )
  expect_equal(backend_bad[["future.wait.interval"]], 0.25)
  expect_equal(backend_bad[["future.wait.alpha"]], 1.5)
  expect_equal(backend_bad[["future.wait.max.interval"]], 5)
  expect_equal(backend_bad[["resolved.throttle"]], 0.25)
})

test_that("dbricks_install_packages supports Bioconductor packages", {
  local_fake_brickster()
  calls <- character()
  env_output <- sprintf(
    "R_VERSION\t%s\nFUTURE_VERSION\t%s\n",
    getRversion(), packageVersion("future")
  )
  responses <- c(
    env_output,
    env_output,
    "INSTALLED\tBiocGenerics\t0.52.0\n"
  )
  i <- 0L
  testthat::local_mocked_bindings(
    run_cluster_command = function(cluster_id, command, ...) {
      i <<- i + 1L
      calls <<- c(calls, command)
      responses[[min(i, length(responses))]]
    },
    .package = "future.dbricks"
  )

  installed <- dbricks_install_packages(
    cluster_id = "cluster-test",
    lib_dir = "/Volumes/test/vol/futures/r-libs",
    packages = "BiocGenerics",
    repos = "https://example.invalid/cran",
    bioc = TRUE
  )

  expect_equal(installed$package, "BiocGenerics")
  expect_equal(installed$version, "0.52.0")
  expect_length(calls, 3L)
  install_cmd <- calls[[3L]]
  expect_match(install_cmd, "BiocManager::install", fixed = TRUE)
  expect_match(install_cmd, "update = FALSE", fixed = TRUE)
  expect_match(install_cmd, "ask = FALSE", fixed = TRUE)
  expect_match(install_cmd, "lib = staging", fixed = TRUE)
  expect_match(install_cmd, "options(repos = c(CRAN = repos))", fixed = TRUE)
  expect_match(install_cmd, "tempfile(\"future-databricks-lib-\")", fixed = TRUE)
})

test_that("dbricks_install_packages validates bioc", {
  expect_error(
    dbricks_install_packages(
      cluster_id = "cluster-test",
      lib_dir = "/Volumes/test/vol/futures/r-libs",
      packages = "foo",
      bioc = "yes"
    ),
    "`bioc` must be TRUE or FALSE"
  )
})

test_that("cluster can be resolved by ID or by exact name", {
  state <- local_fake_brickster()
  expect_equal(
    future.dbricks:::resolve_cluster_id("cluster-test"),
    "cluster-test"
  )
  expect_equal(
    future.dbricks:::resolve_cluster_id("test-cluster"),
    "cluster-test"
  )
  expect_error(
    future.dbricks:::resolve_cluster_id("no-such-cluster"),
    "No Databricks cluster"
  )

  state$clusters <- list(
    list(
      cluster_id = "c-1",
      cluster_name = "dup",
      state = "RUNNING",
      spark_version = "17.3.x-scala2.12"
    ),
    list(
      cluster_id = "c-2",
      cluster_name = "dup",
      state = "TERMINATED",
      spark_version = "17.3.x-scala2.12"
    )
  )
  expect_error(
    future.dbricks:::resolve_cluster_id("dup"),
    "Multiple Databricks clusters"
  )
})

test_that("dbricks_check_env accepts a cluster name", {
  state <- local_fake_brickster()
  check <- dbricks_check_env(
    cluster_id = "test-cluster",
    lib_dir = "/Volumes/test/vol/futures/r-libs",
    packages = "future"
  )
  expect_s3_class(check, "future_dbricks_env_check")
  expect_equal(check$dbr, "DBR17.3")
})

test_that("backend accepts a cluster name", {
  state <- local_fake_brickster()
  withr::defer(future::plan(future::sequential))
  future::plan(
    future.dbricks::dbricks_cluster,
    cluster_id = "test-cluster",
    volume_dir = "/Volumes/test/vol/futures",
    workers = 1L
  )
  f <- future::future(1 + 1)
  expect_equal(future::value(f), 2)
})
