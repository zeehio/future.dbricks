# Using future.dbricks in Shiny apps

Shiny is single-threaded: a long computation blocks the R process and
the app stops responding to other users. `future.dbricks` lets you
offload that work to R sessions on a Databricks cluster driver while
Shiny keeps serving the UI. The
[promises](https://rstudio.github.io/promises/) package integrates
futures with Shiny’s async model using
[`future_promise()`](https://rstudio.github.io/promises/reference/future_promise.html).

## Setting up the plan

Configure the backend once at application startup, ideally in a file
sourced by `app.R`. Credentials should come from environment variables
or a secret store, never from the UI:

``` r

library(future)
library(future.dbricks)

cluster_id <- Sys.getenv("DBX_CLUSTER_ID") # cluster ID or exact cluster name
volume_dir <- Sys.getenv("DBX_VOLUME_DIR") # e.g. /Volumes/main/default/futures
lib_dir <- file.path(volume_dir, "r-libs")

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = cluster_id,
  volume_dir = volume_dir,
  lib_dir = lib_dir,
  workers = 2
)
```

Choose `workers` according to how many long-running tasks the app should
run at once on the cluster driver. They are shared by all Shiny sessions
in the app, not one pool per user. The first future starts the cluster
if it is stopped, checks that the volume is writable, the local/cluster
R and `future` versions, and that the packages required by each future
are installed. Install missing packages ahead of time with
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
(including `bioc = TRUE` for Bioconductor packages and
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md)
to verify the environment).

## A minimal app with future_promise

[`future_promise()`](https://rstudio.github.io/promises/reference/future_promise.html)
returns a promise that resolves when the future finishes; Shiny can
render promises directly in outputs. The example below runs a slow
computation on Databricks and shows the result without blocking the
session:

``` r

library(shiny)
library(promises)
library(future)
library(future.dbricks)

ui <- fluidPage(
  titlePanel("future.dbricks in Shiny"),
  actionButton("run", "Run on Databricks"),
  tableOutput("result")
)

server <- function(input, output, session) {
  result <- eventReactive(input$run, {
    future_promise({
      Sys.sleep(2)
      data.frame(
        x = 1:5,
        square = (1:5)^2
      )
    })
  })

  output$result <- renderTable({
    req(result())
    result()
  })
}

shinyApp(ui, server)
```

Because the plan uses the Databricks cluster, the
[`future_promise()`](https://rstudio.github.io/promises/reference/future_promise.html)
expression is serialized and evaluated in a cluster R context. Packages
referenced in the expression must be installed in the cluster library
(see
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
in the getting-started vignette).

## Handling errors and user feedback

Errors inside the future reject the promise; handle them so the user
sees a useful message instead of a broken output:

``` r

server <- function(input, output, session) {
  status <- reactiveVal("idle")

  result <- eventReactive(input$run, {
    status("running on Databricks...")
    future_promise({
      stop("spark job failed")
    })
  })

  output$result <- renderTable({
    tryCatch(
      {
        req(result())
        result()
      },
      error = function(e) {
        data.frame(error = conditionMessage(e))
      }
    )
  })
}
```

For a newer Shiny app you can also use `ExtendedTask` together with
[`future_promise()`](https://rstudio.github.io/promises/reference/future_promise.html)
(or `future` + `promises`) to show a busy indicator and prevent
duplicate submissions with `bind_task_button()`.

## Progress updates and immediate conditions

Conditions that inherit from `"immediateCondition"` are relayed while
the future is still running, so progress messages can update the UI
before the result is ready. This works with
[`future_promise()`](https://rstudio.github.io/promises/reference/future_promise.html)
just like with regular futures; `progressr` or a custom immediate
condition can be used inside the expression:

``` r

future_promise({
  message(structure(
    list(message = "halfway there\n", call = NULL),
    class = c("immediateCondition", "message", "condition")
  ))
  Sys.sleep(2)
  42
})
```

Immediate conditions are enabled by default and use a shared inbox
directory in `volume_dir`; pass `immediate_conditions = FALSE` to
disable them if you do not need live updates. Polling starts at 0.25 s
with 1.5x backoff up to 5 s, and repeated
[`resolved()`](https://future.futureverse.org/reference/resolved.html)
calls are throttled for 0.25 s by default to avoid excessive API calls.
With several Shiny users, keep an eye on the API call volume and tune
`future.dbricks.wait.*` options if needed.

## Timeouts, cancellation, and cleanup

Long-running tasks can be bounded with
`options(future.wait.timeout = ...)`; on timeout the remote command is
cancelled, its context destroyed, and its run directory and pending
condition files cleaned up. Cancelling a future with `cancel(f)` also
releases its worker and context.

Contexts are pooled and reused across Shiny sessions. Do not call
`plan(sequential)` from a single user’s session if other sessions may
still be running; instead close the backend when the app stops:

``` r

onStop(function() {
  dbricks_close(future::plan("backend"))
})
```

If the app runs multiple workers, remember that all contexts share the
driver’s CPU and memory. Keep tasks reasonably sized, avoid passing
large objects between the app and the cluster for every request, and
destroy contexts with
[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md)
or `plan(sequential)` when the app stops.
