# Changelog

## future.dbricks 0.1.0

- Initial development version.
- Implements the Future API backend using Databricks execution contexts
  on the cluster driver, with payloads and results exchanged through a
  Unity Catalog Volume.
- Supports versioned package libraries on Unity Catalog Volumes with
  automatic DBR/R suffixes, package installation with staging on the
  driver and copy to the volume, backups when replacing packages, load
  validation, and a manifest.
- [`dbricks_install_packages()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_packages.md)
  supports CRAN/Posit repositories and Bioconductor via `bioc = TRUE`
  (`BiocManager::install()`).
- [`dbricks_check_env()`](https://zeehio.github.io/future.dbricks/reference/dbricks_check_env.md)
  reports local/cluster R and `future` versions, the resolved library
  path, and package availability; the backend checks the cluster is
  running, the volume is writable, required packages are present, and
  package version mismatches warn by default
  (`future.dbricks.package_version_policy`).
- Execution contexts are pooled, health-checked when reused, and
  destroyed by `plan(sequential)`,
  [`dbricks_close()`](https://zeehio.github.io/future.dbricks/reference/dbricks_close.md),
  or a finalizer.
- Timeouts and both cancellation modes clean up remote commands,
  contexts, run directories, and pending immediate-condition files.
  Transient API calls retry with backoff without re-executing a future
  that may have started.
- Conditions inheriting from `immediateCondition` are relayed while
  futures are running through a shared inbox directory in the volume,
  enabled by default (`immediate_conditions = FALSE` disables it).
- Command status polling backs off from 0.25 s by 1.5x up to 5 s,
  configurable with `future.dbricks.wait.*`; repeated
  [`resolved()`](https://future.futureverse.org/reference/resolved.html)
  calls are throttled (`future.dbricks.resolved.throttle`).
- Standard Future backend fields (`timeout`, `delta`, `alpha`,
  `wait.timeout`, `wait.interval`, `wait.alpha`) are exposed alongside
  `future.wait.*`.
- Tests cover the conformance subset of `future.tests`, `future.apply`,
  `furrr`, `progressr`, `seed = TRUE`, simulated Databricks behavior,
  and an opt-in real integration test skipped without Databricks
  credentials.
- Documentation includes two vignettes (getting started and Shiny), a
  pkgdown site configuration and workflow, and an R-CMD-check GitHub
  Actions workflow.
- [`dbricks_install_system_libs()`](https://zeehio.github.io/future.dbricks/reference/dbricks_install_system_libs.md)
  installs common apt build libraries on a running cluster driver (or
  user-supplied apt packages) with alias resolution for Ubuntu name
  variants and `on_missing` handling.
- Stopped (`TERMINATED`) clusters are started automatically when used,
  waiting until they are running (`future.dbricks.auto_start = FALSE`
  disables this; `future.dbricks.start.timeout` and
  `future.dbricks.start.poll.interval` configure the wait).
- [`dbricks_session()`](https://zeehio.github.io/future.dbricks/reference/dbricks_session.md)
  creates a persistent remote R session (R6 object) on the cluster
  driver, with
  [`run()`](https://future.futureverse.org/reference/run.html),
  [`get()`](https://rdrr.io/r/base/get.html), `put()`,
  [`plot()`](https://rdrr.io/r/graphics/plot.default.html),
  [`save()`](https://rdrr.io/r/base/save.html),
  [`load()`](https://rdrr.io/r/base/load.html) and
  [`close()`](https://rdrr.io/r/base/connections.html) methods for
  keeping large objects remote and retrieving small results or
  PNG/PDF/SVG plots. The session timeout defaults to 1800 seconds
  (`future.dbricks.session.timeout`) and can be disabled with `Inf` or
  `NULL`.
- `cluster_id` accepts either a Databricks cluster ID or its exact
  cluster name; ambiguous names fail with a list of matching IDs.
- Package license is MIT.
