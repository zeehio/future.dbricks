# Persistent R session on a Databricks cluster

Create and control a persistent R execution context on a Databricks
cluster driver. Remote objects remain in the cluster context between
calls, while small results and plot files can be transferred to the
local R session through a Unity Catalog Volume.

## Usage

``` r
dbricks_session(
  cluster_id,
  volume_dir,
  lib_dir = file.path(sub("/+$", "", volume_dir), "r-libs")
)
```

## Arguments

- cluster_id:

  Character scalar. The ID or exact name of an interactive Databricks
  cluster. If a name matches several clusters, an error lists the
  matching IDs. A stopped (`TERMINATED`) cluster is started
  automatically unless `options(future.dbricks.auto_start = FALSE)` is
  set.

- volume_dir:

  Character scalar. Path to an existing, writable directory in a Unity
  Catalog Volume used for transferring inputs, results and plots.

- lib_dir:

  Character scalar or `NULL`. Base path in a Unity Catalog Volume for
  the package library. The suffix `"-DBR<version>-R<major.minor>"` is
  appended automatically based on the cluster runtime and R version, and
  the resulting directory is added to
  [`.libPaths()`](https://rdrr.io/r/base/libPaths.html) in the remote
  context. Defaults to `file.path(volume_dir, "r-libs")`. Set to `NULL`
  to use only the cluster's installed libraries.

## Value

A `dbricks_session` R6 object with methods:

- `run(expr, env = list(), timeout = ...)`:

  Evaluate `expr` in the remote context and return its value. `expr` is
  captured without being evaluated locally. Named local values in `env`
  are serialized to the remote context and assigned before evaluating
  `expr`.

- `get(name, timeout = ...)`:

  Return the remote object `name`.

- `put(name, value, timeout = ...)`:

  Assign a local R object to `name` in the remote context.

- `plot(expr, file = NULL, width = 7, height = 5, dpi = 150, env = list(), timeout = ...)`:

  Evaluate and render a plot on the cluster, download it to the local
  path `file` (`.png`, `.pdf`, or `.svg`), and return the normalized
  local path. If `file` is `NULL`, a temporary `.png` file is used.

- `save(name, path, timeout = ...)`:

  Save remote object `name` to the Unity Catalog Volume at `path` with
  [`saveRDS()`](https://rdrr.io/r/base/readRDS.html).

- `load(path, name, timeout = ...)`:

  Load an RDS file from `path` on the Unity Catalog Volume into the
  remote object `name`.

- [`close()`](https://rdrr.io/r/base/connections.html):

  Destroy the remote context and remove the session's temporary files
  from the volume.

The default timeout is 1800 seconds and can be configured with
`options(future.dbricks.session.timeout = ...)`. Pass `timeout = Inf` or
`timeout = NULL` (or set the option to `Inf` or `NULL`) to disable the
timeout. Values returned by
[`run()`](https://future.futureverse.org/reference/run.html) or
[`get()`](https://rdrr.io/r/base/get.html) are serialized with
[`saveRDS()`](https://rdrr.io/r/base/readRDS.html) through the Unity
Catalog Volume; large objects should stay remote and be saved to the
volume instead of being transferred.

## Details

The session uses one R execution context of an existing interactive
Databricks cluster. The cluster is started automatically if it is
stopped, and the versioned package library in `lib_dir` is added to
[`.libPaths()`](https://rdrr.io/r/base/libPaths.html) in the remote
context. Objects stay in the remote R process while the context and
cluster remain alive; use `sess$save()` and `sess$load()` to persist
objects in the volume across cluster restarts or new local sessions.

## See also

[`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md),
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md),
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)

## Examples

``` r
if (FALSE) { # \dontrun{
sess <- dbricks_session(
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs"
)

sess$run({
  sc <- readRDS("/Volumes/main/default/futures/pbmc3k.rds")
  sc <- NormalizeData(sc, verbose = FALSE)
  invisible(NULL)
})

sess$run(dim(sc))
markers <- sess$get("markers")
sess$put("labels", labels)
plot_path <- sess$plot(DimPlot(sc), file = "umap.png")
sess$close()
} # }
```
