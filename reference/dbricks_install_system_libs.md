# Install system libraries on a Databricks cluster

Install apt packages on the Databricks cluster driver so that R packages
(including Bioconductor packages for bulk, single-cell, and spatial
RNA-seq) can be compiled. By default, installs a broad set of build
tools and development libraries; pass `packages` to install other apt
packages using the same availability checks and common Ubuntu
package-name aliases.

## Usage

``` r
dbricks_install_system_libs(
  cluster_id,
  packages = common_r_system_libs(),
  timeout = getOption("future.dbricks.system.timeout", 900),
  on_missing = c("warn", "error", "ignore")
)
```

## Arguments

- cluster_id:

  Character scalar. The ID or exact name of an interactive Databricks
  cluster. If a name matches several clusters, an error lists the
  matching IDs. A stopped (`TERMINATED`) cluster is started
  automatically unless `options(future.dbricks.auto_start = FALSE)` is
  set.

- packages:

  Character vector of apt package names. Defaults to
  `common_r_system_libs()`. Package names must contain only letters,
  digits, `.`, `+`, and `-`.

- timeout:

  Numeric scalar. Maximum time in seconds to wait for the installation
  command. Defaults to 900 seconds.

- on_missing:

  One of `"warn"`, `"error"`, or `"ignore"`. What to do when a requested
  package is not available after trying known aliases. Defaults to
  `"warn"`; available packages are still installed.

## Value

A data frame with columns `package` (requested name), `apt_package`
(resolved apt package name), and `status` (`"installed"` or
`"missing"`).

## Details

The packages are installed on the running cluster driver with `apt-get`.
They persist while that cluster instance is running; for persistence
across cluster restarts, add the installation to a cluster init script
or use a custom container image. Unavailable package names are mapped to
known alternatives (for example `libtiff5-dev` to `libtiff-dev`) and
otherwise reported according to `on_missing` instead of aborting the
whole install.

If the cluster is stopped (`TERMINATED`), it is started automatically
unless `options(future.dbricks.auto_start = FALSE)` is set.

## See also

[`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md),
[`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md)

## Examples

``` r
if (FALSE) { # \dontrun{
dbricks_install_system_libs(cluster_id = "0123-456789-abcdef")

# Install your own apt packages using the same safe resolution
dbricks_install_system_libs(
  cluster_id = "0123-456789-abcdef",
  packages = c("pandoc", "libtiff5-dev")
)
} # }
```
