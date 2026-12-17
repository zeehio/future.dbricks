# Check the Databricks cluster environment

Compare the local and cluster versions of R and the future package, and
check which requested packages are available in the cluster and in the
versioned package library on the Unity Catalog Volume.

## Usage

``` r
dbricks_check_env(
  cluster_id,
  lib_dir = NULL,
  packages = character(),
  r_version_policy = c("warning", "error", "ignore"),
  future_version_policy = c("error", "warning", "ignore")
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

  Character scalar or `NULL`. Base path in a Unity Catalog Volume where
  R packages are installed, for example
  `"/Volumes/main/default/r-libs"`. A version suffix such as
  `"-DBR17.3-R4.6"` is appended automatically based on the cluster
  runtime and R version. If `NULL`, no volume library is used.

- packages:

  Optional character vector of package names to check.

- r_version_policy:

  One of `"warning"`, `"error"` or `"ignore"` when local and cluster R
  major.minor versions differ. Defaults to `"warning"`.

- future_version_policy:

  One of `"error"`, `"warning"` or `"ignore"` when the future package is
  missing or differs between local and cluster. Defaults to `"error"`.

## Value

An object of class `future_dbricks_env_check` with the resolved library
path and version comparisons. It has a
[`print()`](https://rdrr.io/r/base/print.html) method.

## See also

[`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md),
[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)

## Examples

``` r
if (FALSE) { # \dontrun{
dbricks_check_env(
  cluster_id = "0123-456789-abcdef",
  lib_dir = "/Volumes/main/default/r-libs",
  packages = c("future", "dplyr")
)
} # }
```
