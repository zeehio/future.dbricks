# Close a Databricks future backend

Cancel active futures and destroy all execution contexts created by a
Databricks future backend.

## Usage

``` r
dbricks_close(backend = NULL)
```

## Arguments

- backend:

  A `DbricksFutureBackend` object. Defaults to the backend of the
  current
  [`future::plan()`](https://future.futureverse.org/reference/plan.html).

## Value

Invisibly returns `backend`.

## See also

[`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md),
[`future::stopWorkers()`](https://future.futureverse.org/reference/FutureBackend-class.html)

## Examples

``` r
if (FALSE) { # \dontrun{
backend <- future::plan("backend")
dbricks_close(backend)
} # }
```
