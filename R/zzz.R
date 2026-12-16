getFutureBackendConfigs <- NULL

.onLoad <- function(libname, pkgname) {
  getFutureBackendConfigs <<- utils::getFromNamespace(
    "getFutureBackendConfigs",
    "future"
  )
  registerS3method(
    "getFutureBackendConfigs",
    "DbricksFuture",
    getFutureBackendConfigs.DbricksFuture,
    envir = asNamespace("future")
  )
}
