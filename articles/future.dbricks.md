# Getting started with future.dbricks

[future.dbricks](https://github.com/zeehio/future.dbricks) implements
the [Future API](https://future.futureverse.org/) on top of the
Databricks Command Execution API using
[`{brickster}`](https://databrickslabs.github.io/brickster/). Each
future runs in an R execution context on the **driver** of an existing
interactive Databricks cluster. The future payload and result are
exchanged as RDS files through a Unity Catalog Volume. Spark is not
involved.

This is an unofficial community project, not affiliated with or endorsed
by Databricks, Inc.

## Requirements

You need an existing, running, interactive (all-purpose) Databricks
cluster with R available (a Databricks Runtime LTS is recommended),
access to a writable directory in a Unity Catalog Volume, Databricks
credentials configured for
[brickster](https://github.com/databrickslabs/brickster) (for example
`DATABRICKS_HOST` and `DATABRICKS_TOKEN`), and the `future` package
installed on the cluster with the same version as locally.

The cluster R version should match your local R version in
`major.minor`. By default the backend warns if they differ
(`r_version_policy = "warning"`), while a missing or different `future`
package is an error (`future_version_policy = "error"`).

## Launching a future

Use `dbricks_cluster` with
[`future::plan()`](https://future.futureverse.org/reference/plan.html).
`workers` is the maximum number of concurrent R contexts on the cluster
driver:

``` r

library(future)
library(future.dbricks)

volume_dir <- "/Volumes/main/default/futures"

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = volume_dir,
  workers = 2
)

f <- future({
  Sys.sleep(2)
  mean(c(1, 2, 3, 4))
})

value(f)
```

The first future checks the cluster and volume environment, resolves the
versioned package library, and verifies that the packages needed by the
future are available. Contexts are pooled and reused between futures.

Errors, warnings, messages, and stdout produced inside a future are
relayed by `future` as with any other backend. Conditions that inherit
from `"immediateCondition"` are signaled while the future is still
running, which allows progress messages to reach the main R session
before [`value()`](https://future.futureverse.org/reference/value.html)
returns:

``` r

f <- future({
  message(structure(
    list(message = "step 1 done\n", call = NULL),
    class = c("immediateCondition", "message", "condition")
  ))
  Sys.sleep(2)
  warning("careful")
  stop("something failed")
})

tryCatch(value(f), error = function(e) conditionMessage(e))
```

When you are done, destroy the execution contexts with
`plan(sequential)` or `db_close(backend)`:

``` r

plan(sequential)
```

## Managing dependencies

Packages needed by futures must be installed on the cluster. The backend
uses a versioned library directory inside the volume, with a suffix
derived from the cluster Databricks Runtime and R versions, for example
`r-libs-DBR17.3-R4.6` or `r-libs-DBR18.x-R4.5`. This prevents mixing
packages compiled for incompatible environments.

`lib_dir` is the base path of that library. It defaults to
`file.path(volume_dir, "r-libs")`; set `lib_dir = NULL` to use only
cluster libraries, or pass another base path in the volume.

Install packages with
[`db_install_packages()`](https://zeehio.github.io/future.dbricks/reference/db_install_packages.md).
They are compiled in a temporary directory on the cluster driver (the
Unity Catalog Volume FUSE mount does not support append operations used
while building packages) and then copied into the versioned library:

``` r

lib_dir <- "/Volumes/main/default/futures/r-libs"

db_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite"),
  repos = "https://p3m.dev/cran/latest"
)
```

Check the environment and package availability before running futures:

``` r

db_check_env(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite")
)
```

The automatic checks before a future use the same rules: missing
packages fail with an install hint, package version differences produce
a warning (see `future.databricks.package_version_policy`), and
`future`/R version checks are controlled by `future_version_policy` and
`r_version_policy`.

## Parallel maps with furrr

[furrr](https://github.com/futureverse/furrr) works with any Future API
backend. With two workers, two tasks run at the same time on the cluster
driver:

``` r

library(furrr)

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = volume_dir,
  lib_dir = lib_dir,
  workers = 2
)

slow_square <- function(x) {
  Sys.sleep(1)
  x^2
}

future_map_dbl(1:4, slow_square)
```

Remember to restore a local plan with `plan(sequential)` when finished.
