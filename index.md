# future.dbricks

[![R-CMD-check](https://github.com/zeehio/future.dbricks/actions/workflows/R-CMD-check.yaml/badge.svg)](https://github.com/zeehio/future.dbricks/actions/workflows/R-CMD-check.yaml)
[![Coverage
report](https://zeehio.github.io/future.dbricks/coverage/badge.svg)](https://zeehio.github.io/future.dbricks/coverage/index.html)
[![pkgdown
documentation](https://img.shields.io/badge/docs-pkgdown-blue.svg)](https://zeehio.github.io/future.dbricks/index.html)

[future.dbricks](https://github.com/zeehio/future.dbricks) implements
the [Future API](https://future.futureverse.org/) on top of the
Databricks Command Execution API, on an interactive cluster, using
[`{brickster}`](https://databrickslabs.github.io/brickster/).

## Disclaimer

This is not an official databricks package. I, the author of this
package, am not affiliated to Databricks. My capacity to support this
package is very limited or none. I may review issues and pull requests
but I won’t commit to timelines or features.

## Introduction

Each future is evaluated in an R execution context of an existing
interactive Databricks cluster. The future payload and result are
exchanged as RDS files through a directory in a Unity Catalog Volume.
Execution contexts are R processes on the cluster **driver**: the
`workers` argument controls driver-side parallelism and does not use the
Spark worker nodes of the cluster. Spark is not involved to have full
flexibility on the R code being executed.

## Requirements

- An existing, interactive (all-purpose) Databricks cluster with R
  available. A Databricks Runtime LTS is recommended. `cluster_id`
  accepts either the cluster ID or its exact cluster name; if a name
  matches several clusters, an error lists the matching IDs. If the
  cluster is stopped (`TERMINATED`), `future.dbricks` starts it
  automatically and waits until it is running; disable this with
  `options(future.dbricks.auto_start = FALSE)`. Starting a cluster may
  incur cloud costs.
- Access to a writable directory in a Unity Catalog Volume from the
  Databricks cluster (through `/Volumes`), and from the local R session
  (through the Databricks API, via brickster).
- Local and cluster R versions should match in `major.minor`. The
  package checks this before running futures and warns (or stops,
  depending on `r_version_policy`) when they differ.
- The `future` package (\>= 1.83.0) must be available on the cluster
  with the same version as locally. Use
  [`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
  to install it into the volume library, or install it as a cluster
  library.
- Databricks credentials available to
  [brickster](https://github.com/databrickslabs/brickster) (for example,
  `DATABRICKS_HOST` and `DATABRICKS_TOKEN`, or through Posit Workbench
  Databricks integration).

## Installation

``` r

remotes::install_github("zeehio/future.dbricks")
```

## Quick start

Execute a simple addition on a remote cluster:

``` r

library(future)

volume_dir <- "/Volumes/main/default/futures"
lib_dir <- file.path(volume_dir, "r-libs")

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = volume_dir,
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

`volume_dir` must already exist and be writable. On first use the
backend starts the cluster if it is stopped, checks that `volume_dir` is
writable, and checks local/cluster R (major.minor), `future`, and the
packages required by each future. `lib_dir` defaults to
`file.path(volume_dir, "r-libs")`; set it to `NULL` to use only cluster
libraries.

## Package library on the UC volume

Packages needed by futures can be installed in a versioned directory on
a Unity Catalog Volume. The suffix combines the Databricks Runtime
version and the cluster R version, for example `r-libs-DBR17.3-R4.6` or
`r-libs-DBR18.x-R4.5`. This prevents mixing packages compiled for
incompatible environments. If a path already ends in a suffix, it is
used as is when it matches the cluster; a mismatching suffix is an
error. The same resolver is used by
[`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md),
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md),
and
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md).

Packages are compiled in a temporary directory on the cluster driver
(the Unity Catalog Volume FUSE mount does not support the append
operations used during compilation), backed up if replacing an existing
version, copied into the versioned library, validated by loading them
from the volume, and recorded in `.future-databricks-manifest.rds`. If a
requested package is already present in the volume library it does not
need to be re-downloaded.

### CRAN and Posit Package Manager

``` r

lib_dir <- "/Volumes/main/default/futures/r-libs"

dbricks_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite"),
  repos = "https://p3m.dev/cran/latest"
)
```

### Bioconductor

Use `bioc = TRUE` to install Bioconductor packages and their
Bioconductor/CRAN dependencies through `BiocManager::install()`.
`BiocManager` selects the Bioconductor release matching the cluster R
version; `repos` is used as the CRAN repository for CRAN dependencies.
Extra arguments in `...` are forwarded to `BiocManager::install()` (for
example `version = "..."`).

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
the cluster nodes. Use
[`dbricks_install_system_libs()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_system_libs.md)
to install a broad set of apt build tools and development libraries on a
running cluster driver (pass `packages` to install your own apt
packages). It resolves common Ubuntu package-name aliases (for example
`libtiff5-dev` to `libtiff-dev`) and reports unavailable packages
instead of failing the whole install. For persistence across cluster
restarts, put the `apt-get` commands in a cluster init script or custom
container image.

``` r

# Install the common apt build tools and development libraries
dbricks_install_system_libs(cluster_id = "0123-456789-abcdef")

# Or install specific apt packages
dbricks_install_system_libs(
  cluster_id = "0123-456789-abcdef",
  packages = c("pandoc", "libtiff5-dev")
)
```

### Checking the environment

``` r

dbricks_check_env(
  cluster_id = "0123-456789-abcdef",
  lib_dir = lib_dir,
  packages = c("future", "jsonlite", "BiocGenerics")
)
```

[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md)
reports the local and cluster versions of R and `future`, the resolved
library path, and the availability of requested packages. The same
version checks run automatically before the first future is launched.
`r_version_policy` and `future_version_policy` control whether
mismatches warn, error, or are ignored; package version differences
during launch warn by default and can be configured with
`options(future.dbricks.package_version_policy = "warning")` (`"error"`
or `"ignore"` are also accepted).

## Persistent remote R sessions

For large objects such as a Seurat dataset on a high-memory cluster
driver, use
[`dbricks_session()`](https://zeehio.github.io/future.dbricks/reference/dbricks_session.md)
to keep a persistent R execution context on the cluster and retrieve
only small results or plots:

``` r

sess <- dbricks_session(
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs"
)

sess$run({
  library(Seurat)
  sc <- readRDS("/Volumes/main/default/futures/pbmc3k.rds")
  sc <- NormalizeData(sc, verbose = FALSE)
  invisible(NULL)
})

sess$run(dim(sc))
plot_path <- sess$plot(DimPlot(sc), file = "umap.png")
sess$save("sc", "/Volumes/main/default/futures/pbmc3k_processed.rds")
sess$close()
```

The session supports
[`run()`](https://future.futureverse.org/reference/run.html),
[`get()`](https://rdrr.io/r/base/get.html), `put()`,
[`plot()`](https://rdrr.io/r/graphics/plot.default.html) (PNG, PDF, or
SVG downloaded to a local file),
[`save()`](https://rdrr.io/r/base/save.html)/[`load()`](https://rdrr.io/r/base/load.html)
to the volume, and [`close()`](https://rdrr.io/r/base/connections.html).
Calls time out after 1800 seconds by default; use `timeout = Inf` or
`NULL` (or set `future.dbricks.session.timeout`) to disable the timeout.
See the “Remote persistent R sessions” vignette for a complete Seurat
workflow.

## Parallel maps with furrr / future.apply

``` r

library(furrr)

plan(
  future.dbricks::dbricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs",
  workers = 4
)

# parallelize 1+1, 2+1, 3+1, 4+1:
future_map(1:4, \(x) x + 1)
plan(sequential)
```

`future.apply`, `progressr`, and other Future API consumers work the
same way.

## Advanced

### Progress updates and immediate conditions

Conditions that inherit from `"immediateCondition"` (for example
progress messages from `progressr`) are relayed while the future is
still running, before
[`value()`](https://future.futureverse.org/reference/value.html)
returns. The worker writes them through a shared inbox directory
`.future-dbricks-conditions-*` inside `volume_dir`; the client collects,
signals, and removes them during polling. This is enabled by default;
set `immediate_conditions = FALSE` to disable it and avoid the extra
volume listing calls. The inbox is removed by
`plan(sequential)`/[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md),
and pending files for a future are removed when it is cancelled or times
out.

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

### Polling, timeouts, cancellation, and retries

Command status polling starts at 0.25 seconds and backs off by a factor
of 1.5 up to 5 seconds. Repeated
[`resolved()`](https://future.futureverse.org/reference/resolved.html)
calls within 0.25 seconds reuse the cached non-terminal status instead
of hitting the API again. These are configurable:

- `future.dbricks.wait.interval` (default `0.25`),
  `future.dbricks.wait.alpha` (default `1.5`),
  `future.dbricks.wait.max.interval` (default `5`). If unset,
  `future.wait.interval`/`future.wait.alpha` are used as fallbacks.
- `future.dbricks.resolved.throttle` (default `0.25`; `0` disables
  throttling).
- `future.wait.timeout` (default 30 days) controls how long
  [`result()`](https://future.futureverse.org/reference/result.html)
  waits before timing out. On timeout the remote command is cancelled,
  the context is destroyed, and the run directory is cleaned up.
- `future.dbricks.retries` (default `3`) and
  `future.dbricks.retry.delay` (default `0.5`) control retries with
  exponential backoff for idempotent API calls. A future that may have
  started is never re-executed automatically.
- `future.dbricks.auto_start` (default `TRUE`),
  `future.dbricks.start.timeout` (default `1800` seconds), and
  `future.dbricks.start.poll.interval` (default `5` seconds) control
  automatic starting of a stopped cluster.
- `future.dbricks.session.timeout` (default `1800` seconds; `Inf` or
  `NULL` disables it) controls the maximum wait for a
  [`dbricks_session()`](https://zeehio.github.io/future.dbricks/reference/dbricks_session.md)
  call.

Invalid values fall back to the defaults with a warning. `cancel(f)`
releases the worker and context for both `interrupt = TRUE` and
`interrupt = FALSE`. Dead execution contexts are detected when reused
and replaced. `future` timeout, cancellation, and
[`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md)
all release the associated contexts and clean up temporary volume files.

### Lifecycle and cleanup

Execution contexts are pooled and reused between futures. Destroy them
with `plan(sequential)` or explicitly:

``` r

backend <- future::plan("backend")
dbricks_close(backend)
```

The backend also registers a finalizer to destroy its contexts on exit.

### Compliance and tests

The test suite includes simulated Databricks tests, ecosystem tests for
`future.apply`, `furrr`, `progressr`, `seed = TRUE`, and a conformance
subset of `future.tests`. A real integration test runs only when
`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DBX_CLUSTER_ID`, and
`DBX_VOLUME_DIR` are set, and is skipped otherwise.

## Status

This package is an early prototype. The backend API is modelled on
[`{future.callr}`](https://github.com/HenrikBengtsson/future.callr).

## License

MIT License.
