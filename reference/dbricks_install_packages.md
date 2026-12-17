# Install R packages into the volume library

Install packages on the Databricks cluster and copy them into the
versioned package library in a Unity Catalog Volume.

## Usage

``` r
dbricks_install_packages(
  cluster_id,
  lib_dir,
  packages,
  repos = NULL,
  dependencies = NA,
  bioc = FALSE,
  timeout = getOption("future.dbricks.install.timeout", 1800),
  ...
)
```

## Arguments

- cluster_id:

  Character scalar. The ID or exact name of an interactive Databricks
  cluster. If a name matches several clusters, an error lists the
  matching IDs. A stopped (`TERMINATED`) cluster is started
  automatically unless `options(future.dbricks.auto_start = FALSE)` is
  set.

- lib_dir:

  Character scalar. Base path in a Unity Catalog Volume where packages
  are installed. The version suffix is appended automatically (for
  example, `"-DBR17.3-R4.6"`). A path already ending with the matching
  suffix is also accepted; a mismatching suffix is an error.

- packages:

  Character vector of package names to install.

- repos:

  Character scalar. CRAN or Posit Package Manager repository URL.
  Defaults to the local `CRAN` repository option, or CRAN if unset.

- dependencies:

  Passed to
  [`utils::install.packages()`](https://rdrr.io/r/utils/install.packages.html)
  (or to `BiocManager::install()` when `bioc = TRUE`). Defaults to `NA`.

- bioc:

  Logical scalar. If `TRUE`, install packages and their dependencies
  with `BiocManager::install()`. Defaults to `FALSE`.

- timeout:

  Numeric scalar. Maximum time in seconds to wait for the installation
  command. Defaults to 1800 seconds.

- ...:

  Additional arguments passed to
  [`utils::install.packages()`](https://rdrr.io/r/utils/install.packages.html)
  (or to `BiocManager::install()` when `bioc = TRUE`) on the cluster.
  They must be simple R values that can be embedded in the command.

## Value

A data frame with the installed package names and versions.

## Details

Packages are compiled and installed in a temporary directory on the
cluster driver first (the Unity Catalog Volume FUSE mount does not
support the append operations used during package installation), and the
installed package directories are then copied into the volume library.

Set `bioc = TRUE` to install Bioconductor packages through
`BiocManager::install()`. `BiocManager` chooses the Bioconductor release
matching the cluster R version, and `repos` is used as the CRAN
repository for CRAN dependencies. Bioconductor packages with compiled
code may require system libraries on the cluster nodes.

## See also

[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md),
[`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md)

## Examples

``` r
if (FALSE) { # \dontrun{
dbricks_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = "/Volumes/main/default/r-libs",
  packages = c("future", "jsonlite")
)

dbricks_install_packages(
  cluster_id = "0123-456789-abcdef",
  lib_dir = "/Volumes/main/default/r-libs",
  packages = "BiocGenerics",
  bioc = TRUE
)
} # }
```
