# future.dbricks: A Future API backend for Databricks

Implements the Future API on top of the Databricks Command Execution
API, using the brickster package. Each future is evaluated in an R
execution context of an existing interactive Databricks cluster, and the
future and its result are exchanged through a Unity Catalog Volume.

## See also

Useful links:

- <https://github.com/zeehio/future.dbricks>

- <https://zeehio.github.io/future.dbricks/index.html>

- Report bugs at <https://github.com/zeehio/future.dbricks/issues>

## Author

**Maintainer**: Sergio Oller <sergioller@gmail.com>

Authors:

- Sergio Oller <sergioller@gmail.com>
