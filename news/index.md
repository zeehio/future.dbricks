# Changelog

## future.dbricks 0.0.0.9000

- Initial development version.
- Implements the Future API backend using Databricks execution contexts
  on the cluster driver, with results exchanged through a Unity Catalog
  Volume.
- Supports versioned package libraries on Unity Catalog Volumes, package
  installation, environment checks, cancellation, timeouts, retries, and
  immediate conditions through a shared inbox.
