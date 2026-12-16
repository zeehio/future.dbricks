# Manual smoke test. Needs DATABRICKS_HOST/TOKEN, a dedicated interactive cluster
# with R and 'future' installed, and a writable UC Volume directory.
library(future)
plan(future.databricks::databricks_cluster,
     cluster_id = Sys.getenv("DBX_CLUSTER_ID"),
     volume_dir = Sys.getenv("DBX_VOLUME_DIR"),   # e.g. /Volumes/cat/schema/vol/futures
     workers = 4)

slow <- function(x) { Sys.sleep(10); x + 1 }

# 1. single future
f <- future(slow(1:3))
stopifnot(identical(value(f), 2:4))

# 2. errors and conditions are relayed
f <- future({ message("hi from the cluster"); stop("boom") })
r <- try(value(f), silent = TRUE); stopifnot(inherits(r, "try-error"))

# 3. parallelism: 4 x 10 s should take ~10 s plus overhead, not ~40 s
t <- system.time(y <- furrr::future_map(1:4, slow))
print(t); stopifnot(identical(unlist(y), 2:5))

plan(sequential)  # also triggers stopWorkers() -> destroys contexts
