test_that("real Databricks backend evaluates a future", {
  skip_if_not_installed("future")
  cluster_id <- Sys.getenv("DBX_CLUSTER_ID")
  volume_dir <- Sys.getenv("DBX_VOLUME_DIR")
  if (
    !nzchar(Sys.getenv("DATABRICKS_HOST")) ||
      !nzchar(Sys.getenv("DATABRICKS_TOKEN")) ||
      !nzchar(cluster_id) ||
      !nzchar(volume_dir)
  ) {
    skip("Databricks credentials are not configured")
  }

  old_plan <- future::plan()
  on.exit(future::plan(old_plan), add = TRUE)
  future::plan(future::sequential)
  future::plan(
    future.dbricks::dbricks_cluster,
    cluster_id = cluster_id,
    volume_dir = volume_dir,
    workers = 1L,
    r_version_policy = "ignore"
  )
  on.exit(future::plan(future::sequential), add = TRUE)

  f <- future::future(1 + 1)
  expect_equal(future::value(f), 2)
  future::plan(future::sequential)
})

test_that("real Databricks session keeps state and transfers plots", {
  cluster_id <- Sys.getenv("DBX_CLUSTER_ID")
  volume_dir <- Sys.getenv("DBX_VOLUME_DIR")
  if (
    !nzchar(Sys.getenv("DATABRICKS_HOST")) ||
      !nzchar(Sys.getenv("DATABRICKS_TOKEN")) ||
      !nzchar(cluster_id) ||
      !nzchar(volume_dir)
  ) {
    skip("Databricks credentials are not configured")
  }

  sess <- dbricks_session(
    cluster_id = cluster_id,
    volume_dir = volume_dir
  )
  on.exit(sess$close(), add = TRUE)

  expect_equal(sess$run(x <- 1 + 1), 2)
  expect_equal(sess$run(x + 1), 3)
  expect_equal(sess$get("x"), 2)

  sess$put("y", 10)
  expect_equal(sess$run(x + y), 12)

  saved_path <- file.path(volume_dir, "session-test-object.rds")
  on.exit(
    try(brickster::db_volume_delete(saved_path), silent = TRUE),
    add = TRUE
  )
  sess$save("x", saved_path)
  sess$run(rm(x))
  sess$load(saved_path, name = "x")
  expect_equal(sess$run(x), 2)

  plot_file <- tempfile(fileext = ".png")
  on.exit(unlink(plot_file), add = TRUE)
  plot_path <- sess$plot(
    {
      plot(1:10, (1:10)^2)
      NULL
    },
    file = plot_file,
    width = 4,
    height = 3,
    dpi = 72
  )
  expect_true(file.exists(plot_file))
  expect_gt(file.info(plot_file)$size, 0)
  expect_equal(plot_path, normalizePath(plot_file, winslash = "/"))

  sess$close()
  expect_error(sess$run(1 + 1), "closed")
})
