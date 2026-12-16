# future.dbricks

*Unofficial community project; not affiliated with or endorsed by
Databricks, Inc.*

[![R-CMD-check](https://github.com/zeehio/future.dbricks/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/zeehio/future.dbricks/actions/workflows/R-CMD-check.yaml)

[future.dbricks](https://github.com/zeehio/future.dbricks) implements
the [Future API](https://future.futureverse.org/) on top of the
Databricks Command Execution API, using
[`{brickster}`](https://databrickslabs.github.io/brickster/).

Each future is evaluated in an R execution context of an existing
interactive Databricks cluster. The future payload and result are
exchanged as RDS files through a directory in a Unity Catalog Volume.
Execution contexts are R processes on the cluster **driver**: the
`workers` argument controls driver-side parallelism and does not use the
worker nodes of the cluster. Spark is not involved.

## Requirements

- An existing, running, interactive (all-purpose) Databricks cluster
  with R available. A Databricks Runtime LTS is recommended.
- Access to a writable directory in a Unity Catalog Volume from the
  cluster (through the `/Volumes` FUSE mount), and from the local R
  session.
- Local and cluster R versions should match in `major.minor`. The
  package checks this before running futures and warns (or stops,
  depending on `r_version_policy`) when they differ.
- The `future` package must be available on the cluster with the same
  version as locally. Use
  [`db_install_packages()`](https://zeehio.github.io/future.dbricks/reference/db_install_packages.md)
  to install it into the volume library, or install it as a cluster
  library.
- Databricks credentials available to
  [brickster](https://github.com/databrickslabs/brickster) (for example,
  `DATABRICKS_HOST` and `DATABRICKS_TOKEN`).

## Installation

``` r

# The repository is currently private; use remotes or devtools with a
# configured GitHub token.
remotes::install_github("zeehio/future.dbricks")
```

## Package library on the volume

Packages needed by futures can be installed in a versioned directory on
a Unity Catalog Volume. The suffix combines the Databricks Runtime
version and the cluster R version, for example `r-libs-DBR17.3-R4.6` or
`r-libs-DBR18.x-R4.5`. This prevents mixing packages compiled for
incompatible environments. If a path already ends in a suffix, it is
used as is when it matches the cluster; a mismatching suffix is an
error.

Package installation is done in a temporary directory on the cluster
driver (the Unity Catalog Volume FUSE mount does not support the append
operations used during compilation), and the installed package
directories are then copied into the volume library.

``` r

lib_dir <- "/Volumes/main/default/futures/r-libs"

db_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite"),
  repos = "https://p3m.dev/cran/latest"
)

db_check_env(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite")
)
```

[`db_check_env()`](https://zeehio.github.io/future.dbricks/reference/db_check_env.md)
reports the local and cluster versions of R and `future`, the resolved
library path, and the availability of requested packages. The same
version checks run automatically before the first future is launched.

## Usage

``` r

library(future)

lib_dir <- "/Volumes/main/default/futures/r-libs"

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = lib_dir,
  workers = 4
)

f <- future({
  Sys.sleep(1)
  1 + 1
})
value(f)

plan(sequential)
```

If `lib_dir` is not supplied, it defaults to
`file.path(volume_dir, "r-libs")`, again with the runtime/R version
suffix. Set `lib_dir = NULL` to use only the cluster’s installed
libraries.

With [furrr](https://github.com/futureverse/furrr):

``` r

library(furrr)

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs",
  workers = 4
)

future_map(1:4, \(x) x + 1)
plan(sequential)
```

`volume_dir` must already exist and be writable. Each future creates a
temporary subdirectory in it that is removed after the result is
collected; make sure the volume has appropriate access controls because
payloads and results pass through it as RDS files.

Execution contexts are destroyed by `plan(sequential)` or explicitly
with `db_close(backend)`. The backend checks that the cluster is running
and that `volume_dir` is writable, replaces dead execution contexts,
cleans up remote commands and run directories on timeout or
cancellation, and retries transient Databricks API errors without
re-running a future that may have started.

Conditions that inherit from `"immediateCondition"` (for example
progress messages) are relayed while the future is still running through
a shared inbox directory in the volume. This is enabled by default; pass
`immediate_conditions = FALSE` to disable it. Command status polling
starts at 0.25 seconds and backs off by a factor of 1.5 up to 5 seconds,
configurable with `options(future.dbricks.wait.interval = ...)`,
`future.dbricks.wait.alpha`, `future.dbricks.wait.max.interval`, and
`future.dbricks.resolved.throttle` for repeated
[`resolved()`](https://future.futureverse.org/reference/resolved.html)
calls.

## Status

This package is an early prototype. The backend API is modelled on
[`{future.callr}`](https://github.com/HenrikBengtsson/future.callr).

## License

Apache License (\>= 2).
