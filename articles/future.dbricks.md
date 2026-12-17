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

You need an existing, interactive (all-purpose) Databricks cluster with
R available (a Databricks Runtime LTS is recommended), access to a
writable directory in a Unity Catalog Volume, Databricks credentials
configured for [brickster](https://github.com/databrickslabs/brickster)
(for example `DATABRICKS_HOST` and `DATABRICKS_TOKEN`), and the `future`
package (\>= 1.83.0) installed on the cluster with the same version as
locally.

If the cluster is stopped (`TERMINATED`), `future.dbricks` starts it
automatically and waits until it is running. Set
`options(future.dbricks.auto_start = FALSE)` to disable this (starting a
cluster may incur cloud costs). The wait timeout and polling interval
are controlled by `future.dbricks.start.timeout` (default 1800 seconds)
and `future.dbricks.start.poll.interval` (default 5 seconds).

The cluster R version should match your local R version in
`major.minor`. By default the backend warns if they differ
(`r_version_policy = "warning"`), while a missing or different `future`
package is an error (`future_version_policy = "error"`). Each policy
accepts `"warning"`, `"error"` or `"ignore"`.

## Launching a future

Use `dbricks_cluster` with
[`future::plan()`](https://future.futureverse.org/reference/plan.html).
`cluster_id` accepts either the cluster ID or its exact cluster name (if
a name matches several clusters, an error lists the matching IDs).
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

The first future starts the cluster if it is stopped, checks that
`volume_dir` is writable, resolves the versioned package library, and
verifies that the packages needed by the future are available. Contexts
are pooled and reused between futures; dead contexts are replaced when
detected. Check the environment at any time with
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md):

``` r

dbricks_check_env(
  cluster_id = "0123-456789-abcdef",
  lib_dir = file.path(volume_dir, "r-libs"),
  packages = c("future", "jsonlite")
)
```

Errors, warnings, messages, and stdout produced inside a future are
relayed by `future` as with any other backend.

### Immediate conditions and progress messages

Conditions that inherit from `"immediateCondition"` are signaled while
the future is still running, before
[`value()`](https://future.futureverse.org/reference/value.html)
returns. This is what [progressr](https://progressr.futureverse.org)
uses to display live progress across futures:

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

Internally, workers write conditions to a shared inbox directory
`.future-dbricks-conditions-*` in `volume_dir`; the client collects,
signals, and removes them while polling. The inbox is cleaned up by
`plan(sequential)` /
[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md),
and pending condition files for a future are removed when it is
cancelled or times out.

Immediate conditions are enabled by default. Pass
`immediate_conditions = FALSE` to disable them and skip the extra volume
listing during polling.

With [progressr](https://progressr.futureverse.org):

``` r

library(progressr)

with_progress({
  p <- progressor(steps = 2)
  value(future({
    p(message = "step 1")
    p(message = "step 2")
    42
  }))
})
```

## Managing dependencies

Packages needed by futures must be installed on the cluster. The backend
uses a versioned library directory inside the volume, with a suffix
derived from the cluster Databricks Runtime and R versions, for example
`r-libs-DBR17.3-R4.6` or `r-libs-DBR18.x-R4.5`. This prevents mixing
packages compiled for incompatible environments. If the path already
ends with the matching suffix it is used as is; a mismatching suffix is
an error.

`lib_dir` is the base path of that library. It defaults to
`file.path(volume_dir, "r-libs")`; set `lib_dir = NULL` to use only
cluster libraries, or pass another base path in the volume.

Install packages with
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md).
Packages are compiled in a temporary directory on the cluster driver
(the Unity Catalog Volume FUSE mount does not support append operations
used while building packages), backed up if replacing an existing
version, copied into the versioned library, validated by loading them
from the volume, and recorded in `.future-databricks-manifest.rds`.

CRAN or Posit Package Manager packages:

``` r

lib_dir <- "/Volumes/main/default/futures/r-libs"

dbricks_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite"),
  repos = "https://p3m.dev/cran/latest"
)
```

Bioconductor packages use `bioc = TRUE`. `BiocManager` selects the
Bioconductor release matching the cluster R version; `repos` is used as
the CRAN repository for CRAN dependencies. Extra arguments in `...` are
forwarded to `BiocManager::install()`:

``` r

dbricks_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = "BiocGenerics",
  repos = "https://p3m.dev/cran/latest",
  bioc = TRUE
)
```

Bioconductor packages with compiled code may require system libraries on
the cluster nodes.
[`dbricks_install_system_libs()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_system_libs.md)
installs a broad set of apt build tools and development libraries on the
running cluster driver; pass `packages = c(...)` to install other apt
packages. Common Ubuntu name variants are resolved automatically and
unavailable packages are reported. For persistence across cluster
restarts, add the same `apt-get` commands to a cluster init script or
custom container image.

``` r

# Install the common apt build tools and development libraries
dbricks_install_system_libs(cluster_id = "0123-456789-abcdef")

# Or install specific apt packages
dbricks_install_system_libs(
  cluster_id = "0123-456789-abcdef",
  packages = c("pandoc", "libtiff5-dev")
)
```

Check the environment and package availability with
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md).
The automatic checks use the same rules: missing packages fail with an
install hint, package version differences produce a warning (see
`future.dbricks.package_version_policy`, default `"warning"`), and
`future`/R version checks are controlled by `future_version_policy` and
`r_version_policy`.

## Polling, timeouts, cancellation, and retries

Command status polling starts at 0.25 seconds, multiplies by 1.5 each
round, and is capped at 5 seconds. Repeated calls to
[`resolved()`](https://future.futureverse.org/reference/resolved.html)
within 0.25 seconds reuse the cached non-terminal status
(`future.dbricks.resolved.throttle`), and
[`result()`](https://future.futureverse.org/reference/result.html) keeps
its own backoff. The relevant options are:

- `future.dbricks.wait.interval`, `future.dbricks.wait.alpha`, and
  `future.dbricks.wait.max.interval`;
- `future.dbricks.resolved.throttle` (`0` disables throttling);
- `future.wait.timeout` (default 30 days) for the maximum wait in
  [`result()`](https://future.futureverse.org/reference/result.html);
- `future.dbricks.retries` and `future.dbricks.retry.delay` for
  transient API retries (idempotent calls only; a future is never
  automatically re-executed);
- `future.dbricks.auto_start` (default `TRUE`),
  `future.dbricks.start.timeout` (default `1800` seconds), and
  `future.dbricks.start.poll.interval` (default `5` seconds) for
  starting a stopped cluster;
- `future.dbricks.package_version_policy`.

Invalid values fall back to safe defaults with a warning. On timeout,
the remote command is cancelled, the context destroyed, and the run
directory cleaned up. `cancel(f)` works with both `interrupt = TRUE` and
`interrupt = FALSE`, freeing the worker and context.

## Parallel maps with furrr

[furrr](https://github.com/futureverse/furrr) and
[future.apply](https://future.apply.futureverse.org) work with any
Future API backend. With two workers, two tasks run at the same time on
the cluster driver:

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

## Lifecycle and cleanup

Execution contexts are pooled and reused between futures. When you are
done, destroy the contexts with `plan(sequential)` or explicitly with
[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md):

``` r

backend <- future::plan("backend")
dbricks_close(backend)
```

[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md)
cancels active futures, destroys all execution contexts created by the
backend, and removes the shared immediate-conditions inbox. A finalizer
also cleans up contexts if the R session exits without closing the
backend.

Remember to restore a local plan with `plan(sequential)` when finished.
