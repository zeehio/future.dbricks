# future.databricks

`{future.databricks}` implements the [Future API](https://future.futureverse.org/)
on top of the Databricks Command Execution API, using
[`{brickster}`](https://databrickslabs.github.io/brickster/).

Each future is evaluated in an R execution context of an existing interactive
Databricks cluster. The future payload and result are exchanged as RDS files
through a directory in a Unity Catalog Volume.

## Requirements

- An existing, running, interactive (all-purpose) Databricks cluster with R
  available.
- Access to a writable directory in a Unity Catalog Volume from the cluster
  (through the `/Volumes` FUSE mount), and from the local R session.
- The `future` package and any packages used by the futures installed on the
  cluster.
- Databricks credentials available to `{brickster}` (for example,
  `DATABRICKS_HOST` and `DATABRICKS_TOKEN`).

Execution contexts are R processes on the cluster **driver**. The `workers`
argument controls driver-side parallelism and does not use the worker nodes of
the cluster.

## Installation

```r
# The repository is currently private; use remotes or devtools with a
# configured GitHub token.
remotes::install_github("zeehio/future.databricks")
```

## Usage

```r
library(future)

plan(
  future.databricks::databricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  workers = 4
)

f <- future({
  Sys.sleep(1)
  1 + 1
})
value(f)

plan(sequential)
```

With `{furrr}`:

```r
library(furrr)

plan(
  future.databricks::databricks_cluster,
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  workers = 4
)

future_map(1:4, \(x) x + 1)
plan(sequential)
```

`volume_dir` must already exist and be writable. Each future creates a
temporary subdirectory in it; make sure the volume has appropriate access
controls because payloads and results are stored there temporarily as RDS
files.

## Status

This package is an early prototype and has not yet been tested against a
Databricks workspace. The backend API is modelled on
[`{future.callr}`](https://github.com/HenrikBengtsson/future.callr).

## License

Apache License (>= 2).
