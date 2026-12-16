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

cluster_id <- Sys.getenv("DBX_CLUSTER_ID")
volume_dir <- Sys.getenv("DBX_VOLUME_DIR") # e.g. /Volumes/main/default/futures

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = cluster_id,
  volume_dir = volume_dir,
  workers = 2
)
```

Choose `workers` according to how many long-running tasks the app should
run at once on the cluster driver. They are shared by all Shiny sessions
in the app, not one pool per user.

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
[`db_install_packages()`](https://zeehio.github.io/future.dbricks/reference/db_install_packages.md)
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

## Lifecycle and cleanup

Contexts are pooled and reused across Shiny sessions. Do not call
`plan(sequential)` from a single user’s session if other sessions may
still be running; instead close the backend when the app stops:

``` r

onStop(function() {
  db_close(future::plan("backend"))
})
```

If the app runs multiple workers, remember that all contexts share the
driver’s CPU and memory. Keep tasks reasonably sized, and avoid passing
large objects between the app and the cluster for every request.
