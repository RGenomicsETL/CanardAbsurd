# Positioning: what being inside the database actually buys

Recorded 2026-09-20. Resonate facts verified against `resonatehq/resonate` on
that date; re-check before relying on them.

## What Resonate is, precisely

A Rust server — one binary, `resonate serve` — built around a core that never
runs user code, with three pluggable dimensions. From the crate list:

```
resonate-server-{blob,mysql,postgres,scylladb,sqlite}   storage engines
resonate-transport-{gcps,http-poll,http-push}           transports
resonate-worker-bash                                    workers
resonate-gateway-{http,web,metrics}                     surfaces
resonate-core, resonate-sql, resonate-timer-wheel, resonate-oracle, resonate-auth
```

SDKs live in separate repositories: `ts`, `py`, `java`, `rs`, `go`,
`wasm-as`. Their pitch is "your existing database is the state store".

Three things there are worth internalising:

- **Transport is a plugin dimension.** Only possible because correctness never
  depends on which transport is loaded — the same conclusion as "a notification
  is never a fact" in [02-substrate.md](02-substrate.md).
- **Bash is a *worker* plugin,** not a core primitive. Independent confirmation
  that `ca_process()` belongs at the edge.
- **`resonate-timer-wheel` is a whole crate.** A timer wheel is what one builds
  when a single process owns every timeout. Ours is a predicate on a timestamp
  column that the coordinator polls: no wheel, no process, just a query. That
  asymmetry runs through everything below.

## The gap, verified

There is **no DuckDB storage engine** among the five, and **no R SDK** among the
six. Neither gap is being filled by anyone. That is the opening; it is not, by
itself, a reason.

## The two advantages that are categorical

These are not maturity gaps in other systems. They are unavailable to any
coordination service whose state lives in a different database than the user's
data.

### 1. Exactly-once for effects inside the database

Every durable execution framework instructs users to make side effects
idempotent. That is not laziness: their coordination state is in Postgres and
the user's data is elsewhere, so "record the step" and "write the rows" span two
systems and cannot commit atomically without two-phase commit. At-least-once is
forced on them.

When the effect is a write to the same DuckDB that holds the step record, both
go in **one transaction**. Either the rows landed and the step is recorded, or
neither happened. Replay finds the step complete and the data present. No
idempotency key, no dedup table, no compensation.

Stated precisely: *exactly-once for in-database effects; at-least-once for
everything else.* In data-parallel analytics, "write these rows" is most of the
effects.

This obliges the API to expose it, or the advantage is invisible — see the
transactional step in [01-first-principles.md](01-first-principles.md). It
should be the first thing the README demonstrates, ahead of leases and retries.

### 2. A call's input can be a query rather than a value

Against an HTTP coordination server, input is a serialized payload: encoded,
shipped, stored, shipped back. Hence the payload-size warnings in every such
system's documentation.

In-database, input can be a *reference into the data* — a predicate, a view, a
row range, a set of identifiers. The handler runs SQL where the data already
sits; nothing is serialized and nothing moves. Fan-out over 40M rows becomes a
call carrying `WHERE chrom = '7'`, not 40M rows in a request body.

The corollary is larger than the point: **call generation is a query.** One
`INSERT ... SELECT ... GROUP BY` creates ten thousand calls partitioned by the
data's own distribution and sized by real row counts. A client loop against a
REST API structurally cannot do that.

## The four that are strong but not categorical

- **No clock skew.** Fact 6 says clocks differ between machines. Every deadline
  here is computed and compared inside one engine, so skew is absent rather than
  managed.
- **One failure domain.** Work, checkpoints, results and data are one file.
  `cp` is a consistent snapshot of the entire system. Two systems means two
  backups and a consistency question between them.
- **Observability with no surface.** `ca_tasks()` is a view; anything already
  pointed at the database sees work state joined to data. Resonate ships three
  gateway crates to supply what a `SELECT` gives us.
- **No second process.** `install.packages()` and durable execution is present:
  no binary, no port, no certificate, no operations. That is the line between a
  package and a platform.

## The scaling ceiling, and what is actually known about it

An earlier draft of this note asserted "tens of workers, not thousands". That
figure was invented. Replacing it with what is measured, because three
different numbers get conflated here and only one of them governs us.

**Bulk append is not a bottleneck.** `~/ducknng/bench/rpc_bulk_compare.md`
writes 100,000 rows per operation in roughly 1 ms of in-worker time — 80–100M
rows/second over `ipc` and `tcp`. Reads reach 8.5M rows/second. Whatever limits
this design, it is not write throughput.

**Independent transaction rate is far lower.** The Quack announcement measures
single-row `INSERT` transactions at roughly 5,500/second, and states that
scaling plateaus beyond 8 parallel threads — a DuckDB limitation they name and
intend to fix. That is 20,000× below the bulk figure, on the same engine, and
the difference is entirely transactions versus rows.

**Our workload is neither, and is harder than both.** Claim, heartbeat,
checkpoint and completion are single-row `UPDATE`s, one transaction each, and
the claim path has several workers racing for *the same row*. The Quack
benchmark's inserts contend for a table; ours contend for a row, which under
optimistic concurrency means genuine write-write conflicts, aborts and retries.

So the governing question is: **at how many workers does conflict-retry on the
claim statement begin to dominate?** Measured with `tools/contention.R`, where
the handler returns immediately so that a claim and a completion are the entire
workload — the worst case, and the one that isolates the claim path.

20-core i5-13500, R 4.6.0, duckdb R 1.5.5 / engine v1.5.5, workers as separate
processes over Quack, 40 tasks per worker:

| workers | claims/s | retries/task | worker exits | tasks lost |
|--------:|---------:|-------------:|-------------:|-----------:|
| 1 | 14.4 | 0.00 | 0 | 0 |
| 2 | 39.3 | 0.14 | 0 | 0 |
| 4 | 61.5 | 0.59 | 0 | 0 |
| 8 | 65.1 | 1.03 | 0 | 0 |
| 12 | 58.8 | 0.84 | 6 | 0 |
| 16 | 70.0 | 1.31 | 6 | 0 |
| 24 | 63.4 | 1.05 | 16 | 0 |
| 32 | 74.0 | 0.86 | 25 | 0 |
| 48 | 63.8 | 0.75 | 42 | 0 |
| 64 | 62.0 | 0.48 | 60 | 0 |

Four findings, none of which was the one predicted.

**Throughput saturates at 4 workers and never improves.** Roughly 65 claims per
second, flat from 4 workers to 64 — a sixteenfold increase in workers buying
nothing. Claim rate, not worker count, is the resource.

**Workers die from 8 upward, and the rate scales with the fleet.** At 64
workers, 60 of 64 died and the surviving 4 completed all 2,560 tasks. The cause
is recorded rather than guessed: the outermost condition is
`canard_conflict / canard_storage_error / canard_error` wrapping DuckDB's
`Conflict on tuple deletion!`. The package classifies the conflict correctly and
retries it; the default `conflict_retries = 8L` with backoff capped at 0.5 s is
simply not enough budget past about 8 concurrent claimers.

**No task was ever lost.** `completed == tasks` in all ten runs. The system
degrades by shedding workers, not by dropping work — the lease and fencing layer
behaving as designed under conditions it was never measured against.

**The floor is not durability.** A single in-process worker runs 45.2 claims/s
against an in-memory database and 39.1 against a file — 22.1 versus 25.6 ms per
task. Only 14% of the per-task cost is persistence; the rest is the statement
path itself. Quack adds roughly 44 ms per task for a single worker (14.4/s), and
recovers it through concurrency, reaching the same ~65/s plateau.

### What the numbers actually license us to say

About **65 claims per second through one Quack server**, reached at 4 workers.
Worker count is derivative: a fleet of N workers is sustainable when
`N / task_duration` stays under that rate. Minute-long tasks make thousands of
workers unremarkable; 100 ms tasks exhaust it at six. Quoting a worker count
without a task duration is meaningless, which is why the earlier "tens of
workers" was not merely unmeasured but the wrong shape of claim.

### The defect this exposes

The retry budget is a workaround, not a fix, and raising it only moves the
cliff. Every worker contending for the same row is the actual problem, and the
structural answers are to claim a batch per round trip, or to partition the
queue so workers do not collide by construction. This belongs in the redesign
rather than in a tuning constant.

What still holds without measurement: DuckDB is optimistically concurrent with
no `SKIP LOCKED`, so contention costs retries rather than queueing; it is one
file on one machine unless served remotely; and where effects live mostly in
external systems, Resonate is the right answer and this design is not.

## The resulting position

**The coordination plane belongs beside the data when the work is data-parallel
analytics and the fleet fits within the claim-contention ceiling** — a ceiling
that is currently unmeasured, see above.

The cheap alternative is real and should stay on the table: `resonate serve`
against Postgres plus an R SDK speaking their HTTP API is a fraction of the work
and inherits a maintained server. The case for not doing that rests on the two
categorical advantages above — chiefly that for the genomics work, tasks,
checkpoints and outputs being queryable in the same engine as the data is the
actual thesis, not durability. If the honest goal were only "durable execution
for R jobs", Resonate already sells it and this would be rebuilding a Rust
server in C for no gain.
