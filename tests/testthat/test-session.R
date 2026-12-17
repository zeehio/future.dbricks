test_that("dbricks_session creates a persistent remote R session", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures",
    lib_dir = "/Volumes/test/vol/futures/r-libs"
  )
  on.exit(sess$close(), add = TRUE)

  expect_s3_class(sess, "dbricks_session")
  expect_equal(sess$cluster_id, "cluster-test")
  expect_equal(sess$volume_dir, "/Volumes/test/vol/futures")
  expect_true(grepl("r-libs-DBR17.3-R", sess$lib_dir, fixed = TRUE))
  expect_true(nzchar(sess$context_id))
  expect_length(state$contexts, 1L)
  expect_output(print(sess), "<dbricks_session>")

  expect_equal(sess$run(x <- 1 + 1), 2)
  expect_equal(sess$run(x + 1), 3)
  expect_equal(sess$get("x"), 2)

  sess$put("y", 10)
  expect_equal(sess$run(y * 2), 20)

  local_value <- 5
  expect_equal(
    sess$run(z <- x + res, env = list(res = local_value)),
    7
  )
  expect_equal(sess$get("z"), 7)
  expect_true(sess$run(exists("res", inherits = FALSE)))
})

test_that("dbricks_session relays remote errors, warnings and messages", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)

  expect_error(sess$run(stop("boom")), "boom")
  expect_equal(sess$run(1 + 1), 2)

  expect_warning(
    result <- sess$run({
      warning("remote warning")
      42
    }),
    "remote warning"
  )
  expect_equal(result, 42)

  expect_message(
    result <- sess$run({
      message("remote message")
      "ok"
    }),
    "remote message"
  )
  expect_equal(result, "ok")
})

test_that("dbricks_session save and load persist objects on the volume", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)

  path <- "/Volumes/test/vol/futures/saved-object.rds"
  sess$run(obj <- list(a = 1:3, b = "hello"))
  sess$save("obj", path)
  expect_true(file.exists(fake_map_path(state, path)))

  sess2 <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess2$close(), add = TRUE)
  sess2$load(path, name = "restored")
  expect_equal(sess2$get("restored"), list(a = 1:3, b = "hello"))
})

test_that("dbricks_session plots to local PNG, PDF and SVG files", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)

  png_file <- tempfile(fileext = ".png")
  pdf_file <- tempfile(fileext = ".pdf")
  on.exit(unlink(c(png_file, pdf_file)), add = TRUE)

  png_path <- sess$plot(
    {
      plot(1:10, (1:10)^2)
      NULL
    },
    file = png_file,
    width = 4,
    height = 3,
    dpi = 72
  )
  expect_equal(png_path, normalizePath(png_file, winslash = "/"))
  expect_true(file.exists(png_file))
  expect_gt(file.info(png_file)$size, 0)

  pdf_path <- sess$plot(
    {
      plot(1:10, (1:10)^2)
      NULL
    },
    file = pdf_file
  )
  expect_true(file.exists(pdf_file))
  expect_gt(file.info(pdf_file)$size, 0)
  expect_equal(pdf_path, normalizePath(pdf_file, winslash = "/"))

  if (capabilities("cairo")) {
    svg_file <- tempfile(fileext = ".svg")
    on.exit(unlink(svg_file), add = TRUE)
    svg_path <- sess$plot(
      {
        plot(1:10, (1:10)^2)
        NULL
      },
      file = svg_file
    )
    expect_true(file.exists(svg_file))
    expect_gt(file.info(svg_file)$size, 0)
    expect_equal(svg_path, normalizePath(svg_file, winslash = "/"))
  }
})

test_that("dbricks_session plot validates local file targets", {
  local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)

  expect_error(
    sess$plot(plot(1:3), file = tempfile(fileext = ".jpg")),
    "\\.png"
  )
  expect_error(
    sess$plot(plot(1:3), width = 0),
    "`width` must be a positive number"
  )
  expect_error(
    sess$plot(plot(1:3), dpi = -1),
    "`dpi` must be a positive number"
  )
})

test_that("dbricks_session timeout can be set, disabled and cancels commands", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)
  state$polls <- 1000L

  expect_error(
    sess$run(1 + 1, timeout = 0.05),
    "Timed out"
  )
  expect_gt(length(state$cancelled), 0L)

  expect_error(
    sess$run(1 + 1, timeout = -1),
    "`timeout` must be a positive number"
  )
  expect_error(
    sess$run(1 + 1, timeout = "fast"),
    "`timeout` must be a positive number"
  )
})

test_that("dbricks_session timeout disabled accepts Inf and NULL", {
  local_fake_brickster()
  timeout_fn <- future.dbricks:::session_resolve_timeout
  expect_equal(timeout_fn(Inf), Inf)
  expect_equal(timeout_fn(NULL), Inf)
  expect_equal(timeout_fn(2), 2)
  old <- options(future.dbricks.session.timeout = Inf)
  on.exit(options(old), add = TRUE)
  expect_equal(timeout_fn(), Inf)
})

test_that("dbricks_session close destroys context and removes scratch files", {
  state <- local_fake_brickster()
  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  expect_length(state$contexts, 1L)
  expect_length(fake_volume_files(state), 0L)

  sess$run(1 + 1)
  expect_equal(length(fake_volume_files(state)), 0L)

  sess$close()
  expect_length(state$contexts, 0L)
  expect_error(sess$run(1 + 1), "closed")
  expect_error(sess$get("x"), "closed")
  expect_error(sess$put("x", 1), "closed")
  expect_error(sess$plot(plot(1:3)), "closed")
  expect_error(
    sess$save("x", "/Volumes/test/vol/futures/x.rds"),
    "closed"
  )
  expect_error(
    sess$load("/Volumes/test/vol/futures/x.rds", "x"),
    "closed"
  )
  expect_silent(sess$close())
})

test_that("dbricks_session starts a stopped cluster", {
  state <- local_fake_brickster()
  state$cluster_state <- "TERMINATED"
  on.exit({
    try(sess$close(), silent = TRUE)
  }, add = TRUE)
  expect_message(
    sess <- dbricks_session(
      cluster_id = "cluster-test",
      volume_dir = "/Volumes/test/vol/futures"
    ),
    "starting it"
  )
  expect_equal(state$cluster_starts, 1L)
  expect_equal(state$cluster_state, "RUNNING")
})

test_that("dbricks_session validates arguments", {
  local_fake_brickster()
  expect_error(
    dbricks_session(
      cluster_id = "cluster-test",
      volume_dir = "not-a-volume"
    ),
    "/Volumes/"
  )
  expect_error(
    dbricks_session(
      cluster_id = "cluster-test",
      volume_dir = "/Volumes/test/vol/futures",
      lib_dir = "relative-lib"
    ),
    "`lib_dir`"
  )

  sess <- dbricks_session(
    cluster_id = "cluster-test",
    volume_dir = "/Volumes/test/vol/futures"
  )
  on.exit(sess$close(), add = TRUE)
  expect_error(sess$run(1, env = list(1)), "unique, non-empty names")
  expect_error(sess$run(1, env = list(a = 1, a = 2)), "unique")
  expect_error(sess$get(""), "non-empty")
  expect_error(sess$save("x", "/tmp/x.rds"), "/Volumes/")
  expect_error(sess$load("/tmp/x.rds", "x"), "/Volumes/")
})
