test_that("dbricks_install_common_r_system_libs sends safe Python apt script", {
  local_fake_brickster()
  captured <- list()
  testthat::local_mocked_bindings(
    run_cluster_command = function(cluster_id,
                                   command,
                                   language = "r",
                                   timeout = NULL,
                                   ...) {
      captured$cluster_id <<- cluster_id
      captured$command <<- command
      captured$language <<- language
      captured$timeout <<- timeout
      paste(
        "STATUS\tlibtiff5-dev\tlibtiff-dev\tinstalled",
        "STATUS\tlibxml2-dev\tlibxml2-dev\tinstalled",
        sep = "\n"
      )
    },
    .package = "future.dbricks"
  )

  expect_message(
    res <- dbricks_install_common_r_system_libs(
      cluster_id = "test-cluster",
      packages = c("libtiff5-dev", "libxml2-dev"),
      timeout = 60
    ),
    "libtiff5-dev -> libtiff-dev"
  )

  expect_equal(captured$cluster_id, "cluster-test")
  expect_equal(captured$language, "python")
  expect_equal(captured$timeout, 60)
  expect_match(captured$command, "apt-get", fixed = TRUE)
  expect_match(captured$command, "'libtiff5-dev'", fixed = TRUE)
  expect_match(captured$command, "'libtiff-dev'", fixed = TRUE)
  expect_match(captured$command, "--no-install-recommends", fixed = TRUE)
  expect_equal(
    res,
    data.frame(
      package = c("libtiff5-dev", "libxml2-dev"),
      apt_package = c("libtiff-dev", "libxml2-dev"),
      status = c("installed", "installed"),
      stringsAsFactors = FALSE
    )
  )
})

test_that("missing system packages follow on_missing", {
  local_fake_brickster()
  testthat::local_mocked_bindings(
    run_cluster_command = function(...) {
      "STATUS\tno-such-apt-pkg\t-\tmissing"
    },
    .package = "future.dbricks"
  )

  expect_warning(
    res <- dbricks_install_common_r_system_libs(
      cluster_id = "test-cluster",
      packages = c("no-such-apt-pkg", "pandoc"),
      on_missing = "warn"
    ),
    "Unavailable apt package"
  )
  expect_equal(res$status, "missing")

  expect_error(
    dbricks_install_common_r_system_libs(
      cluster_id = "test-cluster",
      packages = "no-such-apt-pkg",
      on_missing = "error"
    ),
    "Unavailable apt package"
  )

  expect_no_warning(
    res2 <- dbricks_install_common_r_system_libs(
      cluster_id = "test-cluster",
      packages = "no-such-apt-pkg",
      on_missing = "ignore"
    )
  )
  expect_equal(res2$status, "missing")
})

test_that("system library packages are validated", {
  expect_error(
    dbricks_install_common_r_system_libs(
      cluster_id = "cluster-test",
      packages = character()
    ),
    "non-empty character vector"
  )
  expect_error(
    dbricks_install_common_r_system_libs(
      cluster_id = "cluster-test",
      packages = "libxml2-dev; rm -rf /"
    ),
    "Invalid apt package name"
  )
  expect_error(
    dbricks_install_common_r_system_libs(
      cluster_id = "cluster-test",
      packages = "pandoc",
      timeout = 0
    ),
    "positive number"
  )
})

test_that("default system packages and aliases include common alternatives", {
  pkgs <- future.dbricks:::common_r_system_libs()
  expect_true(all(c("build-essential", "gfortran", "libgdal-dev", "pandoc") %in% pkgs))
  aliases <- future.dbricks:::system_lib_aliases()
  expect_true("libtiff-dev" %in% aliases[["libtiff5-dev"]])
  expect_true("libjpeg-dev" %in% aliases[["libjpeg62-turbo-dev"]])
})

test_that("generated Python script is syntactically valid", {
  python <- Sys.which("python3")
  skip_if_not(nzchar(python))
  script <- future.dbricks:::system_libs_python_script(c("pandoc", "libtiff5-dev"))
  path <- tempfile(fileext = ".py")
  on.exit(unlink(path), add = TRUE)
  writeLines(script, path)
  status <- system2(python, c("-m", "py_compile", path))
  expect_equal(status, 0L)
})
