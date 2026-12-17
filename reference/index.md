# Package index

## Backend

Future API backend that evaluates futures on a Databricks cluster.

- [`dbricks_cluster()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md)
  [`DbricksFutureBackend()`](https://zeehio.github.io/future.dbricks/reference/dbricks_cluster.md)
  : dbricks cluster futures
- [`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md)
  : Close a Databricks future backend

## Cluster environment and packages

Check cluster versions and install packages into the volume library.

- [`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md)
  : Check the Databricks cluster environment
- [`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
  : Install R packages into the volume library
- [`dbricks_install_system_libs()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_system_libs.md)
  : Install system libraries on a Databricks cluster

## Persistent R sessions

Keep large R objects on the cluster and retrieve small results or plots.

- [`dbricks_session()`](https://zeehio.github.io/future.dbricks/reference/dbricks_session.md)
  : Persistent R session on a Databricks cluster
