#' future.dbricks: A Future API backend for Databricks
#'
#' Implements the Future API on top of the Databricks Command Execution API,
#' using the \pkg{brickster} package. Each future is evaluated in an R execution
#' context of an existing interactive Databricks cluster, and the future and
#' its result are exchanged through a Unity Catalog Volume.
#'
#' @keywords internal
#' @importFrom future FutureBackend FutureError UnexpectedFutureResultError
#'   launchFuture resolved result run cancel stopWorkers nbrOfWorkers
#'   nbrOfFreeWorkers interruptFuture
#' @importFrom R6 R6Class
"_PACKAGE"
