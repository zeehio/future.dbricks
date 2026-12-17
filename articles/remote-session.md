# Remote persistent R sessions

The code chunks on this page are not executed when the vignette is built
because they connect to a Databricks workspace.

## Motivation

A Seurat analysis of a large single-cell dataset may need a lot of
memory on the Databricks cluster driver, while the laptop only needs to
send instructions and receive small results or plots. Instead of copying
the whole Seurat object back and forth, the object can stay in a
persistent R execution context on the cluster:

1.  The R context stays alive between calls, so objects created in one
    call are available in the next call.
2.  Large objects remain in the cluster driver memory (or are read from
    and written to a Unity Catalog Volume).
3.  Small results (vectors, data frames, model summaries) can be
    returned to the local R session through an RDS file in the Unity
    Catalog Volume.
4.  Plots can either be returned as small R objects (for example a
    `ggplot`) or rendered remotely to PNG/PDF/SVG and downloaded as
    files.

This builds on the same Databricks execution context and Unity Catalog
Volume mechanisms used by the `future.dbricks` backend.

## Creating a session

Create a session against an existing interactive cluster. The versioned
package library is added to
[`.libPaths()`](https://rdrr.io/r/base/libPaths.html) in the remote
context, and a stopped cluster is started automatically (see
`future.dbricks.auto_start`).

``` r

library(future.dbricks)

sess <- dbricks_session(
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs"
)

sess
#> <dbricks_session>
#>   cluster: 0123-456789-abcdef (RUNNING)
#>   context: ctx-1234
#>   library: /Volumes/main/default/futures/r-libs-DBR18.x-R4.5
```

### Evaluating code remotely

`sess$run(expr)` captures `expr` locally and evaluates it in the remote
R context. The expression is **not** evaluated locally, so it can refer
to objects that only exist on the cluster.

``` r

sess$run({
  library(Seurat)
  library(ggplot2)

  sc <- readRDS("/Volumes/main/default/futures/pbmc3k.rds")
  sc <- NormalizeData(sc, verbose = FALSE)
  sc <- FindVariableFeatures(sc, verbose = FALSE)
  sc <- ScaleData(sc, verbose = FALSE)
  sc <- RunPCA(sc, verbose = FALSE)
  invisible(NULL)
})
```

Only the value of the expression is transferred back by default; in this
case, the last value is `NULL`. Avoid ending the expression with the
Seurat object (or with a function that returns your large Seurat
object), because that would transfer the large object back to your local
session, where you do not want it. Values are serialized with
[`saveRDS()`](https://rdrr.io/r/base/readRDS.html) in the Unity Catalog
Volume and read locally, so they must be compatible with the local R and
package versions.

``` r

sess$run(dim(sc))
#> [1] 2700 13714

sess$run(Embeddings(sc, "pca")[1:3, 1:4])
#>            PC_1      PC_2       PC_3       PC_4
#> AAAC...  -0.1234    0.5678    -0.9012     0.3456
#> ...

sess$run({
  sc <- FindClusters(sc, resolution = 0.5, verbose = FALSE)
  sc <- RunUMAP(sc, dims = 1:10, verbose = FALSE)
  markers <- FindAllMarkers(sc, only.pos = TRUE, verbose = FALSE)
  invisible(NULL)
})

markers <- sess$get("markers")
head(markers)
```

Local values can be sent explicitly for a call. They are serialized
locally and made available as variables in the remote evaluation
environment:

``` r

resolution <- 0.8

sess$run(
  {
    sc <- FindClusters(sc, resolution = res, verbose = FALSE)
    invisible(NULL)
  },
  env = list(res = resolution)
)
```

Each session call waits up to
`getOption("future.dbricks.session.timeout", 1800)` seconds (1800 by
default). Pass `timeout = Inf` or `timeout = NULL` to disable the
timeout for a long-running call, or set the option to `NULL`/`Inf` to
disable it globally:

``` r

# Wait indefinitely for a long-running computation
sess$run(FindClusters(sc, resolution = 0.8, verbose = FALSE), timeout = Inf)
```

### Retrieving objects

`sess$get(name)` is shorthand for evaluating `name` remotely and reading
the result back. Small objects are cheap to retrieve; large objects
(such as the full Seurat object) should stay on the cluster and be saved
to the Volume when needed.

``` r

small_df <- sess$get("markers")

sess$put("cluster_labels", cluster_labels)
sess$run(table(sc$seurat_clusters, cluster_labels))
```

### Plots

A plot can be returned as a `ggplot` object when the local R session has
the needed plotting packages installed:

``` r

p <- sess$run(DimPlot(sc, reduction = "umap", label = TRUE))
p
```

Alternatively, render the plot on the cluster and download an image file
to a local destination path. PNG, PDF, and SVG are supported (the format
is chosen from the file extension). This keeps the local machine free of
the Seurat/plotting dependencies and avoids serialization differences:

``` r

plot_path <- sess$plot(
  DimPlot(sc, reduction = "umap", label = TRUE),
  file = "umap.png",
  width = 7,
  height = 5,
  dpi = 150
)
plot_path
#> [1] "/path/to/project/umap.png"
```

### Persistence and lifecycle

The remote context keeps its objects in memory while the context and
cluster remain alive. To survive cluster auto-stop, restarts, or a new
local R session, save important objects to the Unity Catalog Volume:

``` r

sess$save("sc", "/Volumes/main/default/futures/pbmc3k_processed.rds")

# In a later session:
sess2 <- dbricks_session(
  cluster_id = "0123-456789-abcdef",
  volume_dir = "/Volumes/main/default/futures",
  lib_dir = "/Volumes/main/default/futures/r-libs"
)
sess2$load("/Volumes/main/default/futures/pbmc3k_processed.rds", name = "sc")
sess2$run(dim(sc))
```

Close the context explicitly when finished (a finalizer provides a
fallback on normal R exit):

``` r

sess$close()
```

## Design notes and trade-offs

- **Explicit remote expressions.** A transparent local proxy that
  behaves like a Seurat object (`sc$NormalizeData()`, `sc[["RNA"]]`,
  etc.) is fragile because R’s copy-on-modify semantics and S4 dispatch
  would have to be emulated across the network. Evaluating an explicit
  expression with `sess$run()` is simpler and predictable, and the local
  object can still be a small `data.frame`, vector, or `ggplot`.
- **Memory.** The Seurat object lives in the R process of the cluster
  **driver**, so the driver node must have enough RAM. Each additional
  session creates another R execution context.
- **Persistence.** Databricks can stop idle clusters, and cluster
  restarts destroy execution contexts. Objects that must survive this
  should be saved to the Volume explicitly with `sess$save()`; objects
  are not auto-saved.
- **Serialization.** Returning R objects via RDS works best when local
  and cluster R packages are compatible. Remote-rendered plot files or
  plain data frames are more portable.
- **Concurrency.** One execution context runs commands sequentially.
  Parallel or asynchronous work would use multiple contexts or the
  existing `future.dbricks` backend.
