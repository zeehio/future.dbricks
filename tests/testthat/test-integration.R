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
