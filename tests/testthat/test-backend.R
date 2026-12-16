test_that("DbricksFutureBackend validates arguments and reports workers", {
  expect_error(
    DbricksFutureBackend(cluster_id = 1, volume_dir = "/Volumes/x"),
    "is.character"
  )
  expect_error(
    DbricksFutureBackend(cluster_id = "c", volume_dir = "/Volumes/x", workers = 0L),
    "workers"
  )

  backend <- DbricksFutureBackend(
    cluster_id = "cluster-1",
    volume_dir = "/Volumes/test/vol/futures/",
    workers = 3L
  )
  expect_s3_class(backend, "DbricksFutureBackend")
  expect_s3_class(backend, "FutureBackend")
  expect_equal(future::nbrOfWorkers(backend), 3L)
  expect_equal(future::nbrOfFreeWorkers(backend), 3L)
  expect_equal(backend[["volume_dir"]], "/Volumes/test/vol/futures")
})

test_that("dbricks_cluster() must not be called directly", {
  expect_error(
    dbricks_cluster(),
    "INTERNAL ERROR"
  )
})
