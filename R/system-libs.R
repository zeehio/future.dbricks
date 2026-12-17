common_r_system_libs <- function() {
  c(
    "build-essential", "gfortran", "make", "cmake", "pkg-config",
    "libblas-dev", "liblapack-dev", "libgsl-dev", "libglpk-dev",
    "libgmp-dev", "libmpfr-dev",
    "libcurl4-openssl-dev", "libssl-dev", "libxml2-dev", "libxslt1-dev",
    "libgit2-dev", "zlib1g-dev", "libbz2-dev", "liblzma-dev",
    "libsqlite3-dev", "libuv1-dev", "libhdf5-dev", "libnetcdf-dev",
    "libfftw3-dev", "libpng-dev", "libjpeg-dev", "libwebp-dev",
    "libtiff-dev", "libmagick++-dev", "libcairo2-dev",
    "libfontconfig1-dev", "libfreetype6-dev", "libharfbuzz-dev",
    "libfribidi-dev", "libgdal-dev", "libgeos-dev", "libproj-dev",
    "libudunits2-dev", "libicu-dev", "libzstd-dev", "pandoc"
  )
}

system_lib_aliases <- function() {
  list(
    "libtiff-dev" = c("libtiff-dev", "libtiff5-dev"),
    "libtiff5-dev" = c("libtiff5-dev", "libtiff-dev"),
    "libjpeg-dev" = c("libjpeg-dev", "libjpeg62-turbo-dev", "libjpeg-turbo8-dev"),
    "libjpeg62-turbo-dev" = c("libjpeg62-turbo-dev", "libjpeg-dev"),
    "libjpeg-turbo8-dev" = c("libjpeg-turbo8-dev", "libjpeg-dev"),
    "libjpeg62-dev" = c("libjpeg-dev", "libjpeg62-turbo-dev"),
    "libuv1-dev" = c("libuv1-dev", "libuv-dev"),
    "libuv-dev" = c("libuv-dev", "libuv1-dev"),
    "libhdf5-dev" = c("libhdf5-dev", "libhdf5-serial-dev"),
    "libcurl4-openssl-dev" = c("libcurl4-openssl-dev", "libcurl4-gnutls-dev"),
    "libcurl4-gnutls-dev" = c("libcurl4-gnutls-dev", "libcurl4-openssl-dev"),
    "libssl-dev" = c("libssl-dev", "libssl1.1-dev", "libssl1.0-dev")
  )
}

system_libs_python_script <- function(packages, on_missing = "warn") {
  py_literal <- function(x) {
    if (length(x) == 0L) {
      return("[]")
    }
    paste0("[", paste0("'", x, "'", collapse = ", "), "]")
  }
  aliases <- system_lib_aliases()
  alias_lines <- vapply(names(aliases), function(name) {
    sprintf("'%s': %s", name, py_literal(aliases[[name]]))
  }, character(1))
  alias_literal <- paste0("{\n    ", paste(alias_lines, collapse = ",\n    "), "\n}")
  paste(
    c(
      "import os",
      "import shutil",
      "import subprocess",
      "import sys",
      paste0("requested = ", py_literal(packages)),
      paste0("aliases = ", alias_literal),
      paste0("on_missing = '", on_missing, "'"),
      "def run(args):",
      "    try:",
      "        p = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)",
      "        return p.returncode, p.stdout",
      "    except Exception as e:",
      "        return 1, str(e)",
      "def emit(kind, *parts):",
      "    print('\\t'.join([kind] + [str(x).replace('\\t', ' ').replace('\\n', ' ') for x in parts]))",
      "if os.geteuid() == 0:",
      "    sudo = []",
      "elif shutil.which('sudo'):",
      "    sudo = ['sudo', '-n']",
      "else:",
      "    emit('ERROR', 'apt-get requires root or passwordless sudo')",
      "    sys.exit(0)",
      "rc, out = run(sudo + ['apt-get', 'update', '-qq'])",
      "if rc != 0:",
      "    emit('ERROR', 'apt-get update failed: ' + out[-2000:])",
      "    sys.exit(0)",
      "def available(pkg):",
      "    rc, out = run(['apt-cache', 'show', pkg])",
      "    if rc == 0:",
      "        return True",
      "    rc, out = run(sudo + ['apt-get', '-s', 'install', pkg])",
      "    return rc == 0",
      "resolved = []",
      "mapping = []",
      "missing = []",
      "for p in requested:",
      "    candidates = aliases.get(p, [p])",
      "    if p not in candidates:",
      "        candidates = [p] + candidates",
      "    found = None",
      "    for c in candidates:",
      "        if available(c):",
      "            found = c",
      "            break",
      "    if found is None:",
      "        missing.append(p)",
      "        emit('STATUS', p, '-', 'missing')",
      "    else:",
      "        mapping.append((p, found))",
      "        if found not in resolved:",
      "            resolved.append(found)",
      "if missing and on_missing == 'error':",
      "    emit('ERROR', 'Unavailable package(s): ' + ', '.join(missing))",
      "    sys.exit(0)",
      "if resolved:",
      "    rc, out = run(sudo + ['apt-get', 'install', '-y', '--no-install-recommends'] + resolved)",
      "    if rc != 0:",
      "        emit('ERROR', 'apt-get install failed: ' + out[-3000:])",
      "        sys.exit(0)",
      "for p, found in mapping:",
      "    emit('STATUS', p, found, 'installed')"
    ),
    collapse = "\n"
  )
}

parse_system_libs_output <- function(output) {
  lines <- strsplit(as.character(output), "\r?\n", perl = TRUE)[[1L]]
  rows <- list()
  for (line in lines) {
    fields <- strsplit(line, "\t", fixed = TRUE)[[1L]]
    if (length(fields) < 2L) {
      next
    }
    if (identical(fields[1L], "ERROR")) {
      stop(paste(fields[-1L], collapse = " "), call. = FALSE)
    }
    if (identical(fields[1L], "STATUS") && length(fields) >= 4L) {
      rows[[length(rows) + 1L]] <- data.frame(
        package = fields[2L],
        apt_package = fields[3L],
        status = fields[4L],
        stringsAsFactors = FALSE
      )
    }
  }
  if (length(rows) == 0L) {
    return(data.frame(
      package = character(),
      apt_package = character(),
      status = character(),
      stringsAsFactors = FALSE
    ))
  }
  do.call(rbind, rows)
}

#' Install system libraries on a Databricks cluster
#'
#' Install apt packages on the Databricks cluster driver so that R packages
#' (including Bioconductor packages for bulk, single-cell, and spatial RNA-seq)
#' can be compiled. By default, installs a broad set of build tools and
#' development libraries; pass `packages` to install other apt packages using the
#' same availability checks and common Ubuntu package-name aliases.
#'
#' The packages are installed on the running cluster driver with `apt-get`.
#' They persist while that cluster instance is running; for persistence across
#' cluster restarts, add the installation to a cluster init script or use a
#' custom container image. Unavailable package names are mapped to known
#' alternatives (for example `libtiff5-dev` to `libtiff-dev`) and otherwise
#' reported according to `on_missing` instead of aborting the whole install.
#'
#' @inheritParams dbricks_check_env
#' @details If the cluster is stopped (`TERMINATED`), it is started
#'   automatically unless `options(future.dbricks.auto_start = FALSE)` is set.
#' @param packages Character vector of apt package names. Defaults to
#'   `common_r_system_libs()`. Package names must contain only letters, digits,
#'   `.`, `+`, and `-`.
#' @param timeout Numeric scalar. Maximum time in seconds to wait for the
#'   installation command. Defaults to 900 seconds.
#' @param on_missing One of `"warn"`, `"error"`, or `"ignore"`. What to do when
#'   a requested package is not available after trying known aliases. Defaults
#'   to `"warn"`; available packages are still installed.
#'
#' @returns A data frame with columns `package` (requested name), `apt_package`
#'   (resolved apt package name), and `status` (`"installed"` or `"missing"`).
#' @seealso [dbricks_install_packages()], [dbricks_check_env()]
#' @examples
#' \dontrun{
#' dbricks_install_system_libs(cluster_id = "0123-456789-abcdef")
#'
#' # Install your own apt packages using the same safe resolution
#' dbricks_install_system_libs(
#'   cluster_id = "0123-456789-abcdef",
#'   packages = c("pandoc", "libtiff5-dev")
#' )
#' }
#' @export
dbricks_install_system_libs <- function(
  cluster_id,
  packages = common_r_system_libs(),
  timeout = getOption("future.dbricks.system.timeout", 900),
  on_missing = c("warn", "error", "ignore")
) {
  if (
    !is.character(packages) ||
      length(packages) == 0L ||
      anyNA(packages) ||
      any(!nzchar(packages))
  ) {
    stop("`packages` must be a non-empty character vector.", call. = FALSE)
  }
  invalid <- packages[!grepl("^[A-Za-z0-9][A-Za-z0-9+.-]*$", packages)]
  if (length(invalid) > 0L) {
    stop(
      sprintf(
        "Invalid apt package name(s): %s",
        paste(invalid, collapse = ", ")
      ),
      call. = FALSE
    )
  }
  if (
    !is.numeric(timeout) ||
      length(timeout) != 1L ||
      is.na(timeout) ||
      !is.finite(timeout) ||
      timeout <= 0
  ) {
    stop("`timeout` must be a positive number.", call. = FALSE)
  }
  on_missing <- match.arg(on_missing)
  cluster_id <- resolve_cluster_id(cluster_id)
  ensure_cluster_running(cluster_id)
  message(
    sprintf(
      "Installing %d system package(s) on cluster %s (driver)",
      length(unique(packages)), cluster_id
    )
  )
  output <- run_cluster_command(
    cluster_id = cluster_id,
    command = system_libs_python_script(
      unique(packages),
      on_missing = on_missing
    ),
    language = "python",
    timeout = timeout
  )
  result <- parse_system_libs_output(output)
  installed <- result[result$status == "installed", , drop = FALSE]
  if (nrow(installed) > 0L) {
    renamed <- installed[installed$apt_package != installed$package, , drop = FALSE]
    if (nrow(renamed) > 0L) {
      message(
        sprintf(
          "Using apt package replacement(s): %s",
          paste(
            sprintf("%s -> %s", renamed$package, renamed$apt_package),
            collapse = ", "
          )
        )
      )
    }
  }
  missing <- result[result$status == "missing", , drop = FALSE]
  if (nrow(missing) > 0L) {
    msg <- sprintf(
      "Unavailable apt package(s): %s",
      paste(missing$package, collapse = ", ")
    )
    if (on_missing == "error") {
      stop(msg, call. = FALSE)
    }
    if (on_missing == "warn") {
      warning(msg, call. = FALSE)
    }
  }
  invisible(result)
}
