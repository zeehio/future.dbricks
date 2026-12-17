# dbricks cluster futures

Evaluate futures on an existing interactive Databricks cluster using the
Databricks Command Execution API through brickster. Each future is run
in an R execution context of the cluster, and its payload and result are
exchanged as RDS files in a Unity Catalog Volume.

## Usage

``` r
dbricks_cluster(
  ...,
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
  immediate_conditions = TRUE,
  envir = parent.frame()
)

DbricksFutureBackend(
  cluster_id,
  volume_dir,
  workers = 2L,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs"),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore"),
  immediate_conditions = TRUE,
  ...
)
```

## Arguments

- ...:

  Additional arguments passed to
  [`future::FutureBackend()`](https://future.futureverse.org/reference/FutureBackend-class.html),
  or from
  [`future::plan()`](https://future.futureverse.org/reference/plan.html)
  to the backend factory.

- cluster_id:

  Character scalar. The ID or exact name of an interactive Databricks
  cluster. If a name matches several clusters, an error lists the
  matching IDs.

- volume_dir:

  Character scalar. Path to an existing, writable directory in a Unity
  Catalog Volume (for example, `"/Volumes/main/default/futures"`), used
  to exchange inputs and results with the cluster.

- workers:

  Positive integer. Maximum number of concurrent R execution contexts on
  the cluster driver. Defaults to `2`.

- lib_dir:

  Character scalar or `NULL`. Base path in a Unity Catalog Volume for
  the package library. The suffix `"-DBR<version>-R<major.minor>"` is
  appended automatically based on the cluster runtime and R version, and
  the resulting directory is added to
  [`.libPaths()`](https://rdrr.io/r/base/libPaths.html) in every cluster
  context. Defaults to `file.path(volume_dir, "r-libs")`. Set to `NULL`
  to use only the cluster's installed libraries.

- r_version_policy:

  One of `"warning"`, `"error"` or `"ignore"` when local and cluster R
  major.minor versions differ. Defaults to `"warning"`.

- future_version_policy:

  One of `"error"`, `"warning"` or `"ignore"` when the future package is
  missing or differs between local and cluster. Defaults to `"error"`.

- immediate_conditions:

  Logical scalar. If `TRUE` (the default), relay `"immediateCondition"`
  conditions while futures are running through a shared inbox directory
  in the Unity Catalog Volume. Set to `FALSE` to avoid the extra volume
  listing during polling.

- envir:

  Environment from which globals are identified. Passed by
  [`future::plan()`](https://future.futureverse.org/reference/plan.html).

## Value

`dbricks_cluster` is a function with the `future` class, used as a
[`future::plan()`](https://future.futureverse.org/reference/plan.html)
strategy. `DbricksFutureBackend()` returns a `DbricksFutureBackend`
object.

## Details

Use `dbricks_cluster` only with
[`future::plan()`](https://future.futureverse.org/reference/plan.html),
for example:
`plan(dbricks_cluster, cluster_id = "...", volume_dir = "/Volumes/c/s/v/futures", workers = 4)`.
Do not call `dbricks_cluster()` directly.

The cluster must be an existing interactive cluster with R available,
access to the Unity Catalog Volume through the `/Volumes` FUSE mount,
and the `future` package (and any package required by the futures)
installed. If the cluster is stopped (`TERMINATED`), it is started
automatically and the backend waits until it is running
(`future.dbricks.auto_start = FALSE` disables this; see
`future.dbricks.start.timeout` and
`future.dbricks.start.poll.interval`). Each execution context is an R
process on the cluster driver, so `workers` controls driver-side
parallelism and does not use the cluster worker nodes.

By default, packages are loaded from a versioned directory inside
`volume_dir`, such as
`"/Volumes/main/default/futures/r-libs-DBR17.3-R4.6"`, which is added to
[`.libPaths()`](https://rdrr.io/r/base/libPaths.html) in each cluster
context. Use
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
to install packages there. Before launching the first future, the
backend checks the local and cluster versions of R and `future` and
verifies that the packages required by the future are available.

Conditions that inherit from `"immediateCondition"` are relayed while
the future is still running through a shared inbox directory in the
volume. By default the backend polls command status using an initial
interval of 0.25 seconds, multiplying by 1.5 up to 5 seconds; see the
`future.dbricks.wait.*` options. Repeated calls to
[`future::resolved()`](https://future.futureverse.org/reference/resolved.html)
within 0.25 seconds use the cached non-terminal status
(`future.dbricks.resolved.throttle`).

## Examples

``` r
if (FALSE) { # \dontrun{
library(future)
plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs",
  workers = 4
)

f <- future({
  Sys.sleep(1)
  1 + 1
})
value(f)

plan(sequential)
} # }
```
