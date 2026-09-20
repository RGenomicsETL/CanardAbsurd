# Where does claim contention start to dominate?
#
#   Rscript tools/contention.R OUTPUT.csv [max_workers] [tasks_per_worker]
#
# Every worker races the others for the same task rows, so the claim statement
# is the only thing under test: the handler does nothing, and each task costs
# one contended claim plus one uncontended completion. Workers are separate R
# processes reaching the database through Quack, which is the topology a real
# fleet uses, so the figure includes the server's own serialisation and is an
# end-to-end claim rate rather than DuckDB's raw row-conflict rate.
#
# Metadata is written next to the CSV as OUTPUT.csv.meta.
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 1L) stop("Usage: Rscript tools/contention.R OUTPUT.csv [max_workers] [tasks_per_worker]")
output <- args[[1L]]
max_workers <- if (length(args) >= 2L) as.integer(args[[2L]]) else 32L
per_worker <- if (length(args) >= 3L) as.integer(args[[3L]]) else 25L
library(CanardAbsurd)
for (package in c("callr", "parallelly", "ps")) {
  if (!requireNamespace(package, quietly = TRUE)) stop("The benchmark requires ", package)
}
dir.create(dirname(output), recursive = TRUE, showWarnings = FALSE)
root <- tempfile("canard-contention-")
dir.create(root)
token <- "contention-token"

open_fixture <- function() {
  path <- tempfile(tmpdir = root, fileext = ".duckdb")
  uri <- sprintf("quack:127.0.0.1:%d", parallelly::freePort())
  ready <- paste0(path, ".ready")
  server <- callr::r_bg(function(path, uri, token, ready) {
    db <- CanardAbsurd::ca_serve(path, uri, token = token)
    on.exit(CanardAbsurd::ca_close(db))
    file.create(ready)
    while (file.exists(ready)) Sys.sleep(0.05)
  }, list(path, uri, token, ready), libpath = .libPaths(), supervise = TRUE)
  while (!file.exists(ready)) {
    if (!server$is_alive()) server$get_result()
    Sys.sleep(0.05)
  }
  list(db = ca_connect(uri, token), path = path, uri = uri,
    close = function() {
      unlink(ready)
      server$wait(10000)
    })
}

# The handler returns immediately: claim and completion are the whole workload.
work <- function(input, ctx) TRUE

measure <- function(workers) {
  tasks <- workers * per_worker
  fixture <- open_fixture()
  on.exit({
    try(ca_close(fixture$db), silent = TRUE)
    try(fixture$close(), silent = TRUE)
  }, add = TRUE)
  for (i in seq_len(tasks)) ca_spawn(fixture$db, "work", NULL, id = paste0("task-", i))

  barrier <- tempfile("barrier-", tmpdir = root)
  dir.create(barrier)
  processes <- lapply(seq_len(workers), function(i) callr::r_bg(function(uri, token, work, barrier, i) {
    db <- CanardAbsurd::ca_connect(uri, token)
    on.exit(CanardAbsurd::ca_close(db))
    file.create(file.path(barrier, i))
    while (!file.exists(file.path(barrier, "go"))) Sys.sleep(0.005)
    retries <- 0L
    # Claim latency is measured per task, so saturation shows up as a tail.
    latencies <- numeric(0)
    count <- withCallingHandlers(
      CanardAbsurd::ca_work(db, list(work = function(input, ctx) {
        latencies[[length(latencies) + 1L]] <<- proc.time()[["elapsed"]]
        TRUE
      }), idle_timeout = 2, poll_seconds = 0.005),
      canard_conflict_retry = function(retry) retries <<- retries + 1L)
    list(count = count, retries = retries, latencies = latencies,
      rss = ps::ps_memory_info(ps::ps_handle())[["rss"]])
  }, list(fixture$uri, token, work, barrier, i), libpath = .libPaths(), supervise = TRUE))

  deadline <- Sys.time() + 120
  while (!all(file.exists(file.path(barrier, seq_len(workers))))) {
    if (!all(vapply(processes, function(p) p$is_alive(), logical(1L)))) break
    if (Sys.time() > deadline) break
    Sys.sleep(0.01)
  }
  started <- Sys.time()
  file.create(file.path(barrier, "go"))
  for (process in processes) process$wait(600000)
  results <- lapply(processes, function(p) tryCatch(p$get_result(), error = identity))
  exited <- vapply(results, inherits, logical(1L), "error")
  finished <- results[!exited]
  # A worker exit count is not a finding without the reason for it.
  # An exit count is not a finding without the reason. callr wraps the
  # subprocess condition, and CanardAbsurd wraps the driver's, so record the
  # whole chain: the outermost class says whether the package classified the
  # failure, the innermost says what the engine actually raised.
  failure <- if (any(exited)) {
    error <- results[exited][[1L]]$parent
    chain <- character(0)
    while (!is.null(error)) {
      chain <- c(chain, sprintf("[%s] %s",
        paste(setdiff(class(error), c("condition", "error", "rlang_error")), collapse = "/"),
        sub("\n.*", "", conditionMessage(error))))
      error <- error$parent
    }
    paste(chain, collapse = "  <<  ")
  } else {
    NA_character_
  }

  done <- ca_tasks(fixture$db, state = "completed", id = paste0("task-", seq_len(tasks)), limit = tasks)
  completed <- nrow(done)
  elapsed <- as.numeric(difftime(max(done$updated_at), started, units = "secs"))
  retries <- sum(vapply(finished, `[[`, integer(1L), "retries"))
  claimed <- vapply(finished, `[[`, integer(1L), "count")
  data.frame(
    workers, tasks, completed, worker_exits = sum(exited),
    elapsed_seconds = elapsed,
    claims_per_second = completed / elapsed,
    conflict_retries = retries,
    retries_per_task = retries / max(1L, completed),
    # A fair share means every worker got the same number of tasks; the spread
    # shows whether contention starves some workers.
    min_tasks_per_worker = if (length(claimed)) min(claimed) else NA_integer_,
    max_tasks_per_worker = if (length(claimed)) max(claimed) else NA_integer_,
    max_worker_rss_mb = max(0, vapply(finished, `[[`, numeric(1L), "rss")) / 2^20,
    first_failure = failure)
}

counts <- unique(c(1L, 2L, 4L, 8L, 12L, 16L, 24L, 32L, 48L, 64L))
counts <- counts[counts <= max_workers]
rows <- lapply(counts, function(workers) {
  message("workers = ", workers, " (", workers * per_worker, " tasks)")
  row <- measure(workers)
  utils::write.csv(do.call(rbind, c(list(row))), paste0(output, ".", workers), row.names = FALSE)
  print(row)
  row
})
utils::write.csv(do.call(rbind, rows), output, row.names = FALSE)

runtime_db <- ca_open()
runtime <- ca_runtime(runtime_db)
ca_close(runtime_db)
cpu <- if (file.exists("/proc/cpuinfo")) {
  sub(".*: ", "", grep("^model name", readLines("/proc/cpuinfo"), value = TRUE)[1L])
} else {
  Sys.info()[["machine"]]
}
git <- function(...) {
  tryCatch(system2("git", c(...), stdout = TRUE, stderr = FALSE),
    error = function(e) NA_character_, warning = function(w) NA_character_)
}
revision <- git("rev-parse", "HEAD")
if (length(git("status", "--porcelain", "--untracked-files=no")) > 0L) {
  revision <- paste(revision, "with uncommitted changes")
}
writeLines(c(
  paste("date:", format(Sys.time(), tz = "UTC", usetz = TRUE)),
  paste("revision:", revision),
  paste("CanardAbsurd:", packageVersion("CanardAbsurd")),
  paste("R:", R.version.string),
  paste("duckdb R:", packageVersion("duckdb"), "engine", runtime$duckdb_version),
  paste("tasks per worker:", per_worker),
  paste("os:", utils::osVersion),
  paste("cpu:", cpu, "cores", parallel::detectCores())
), paste0(output, ".meta"))
unlink(root, recursive = TRUE)
message("Wrote ", output)
