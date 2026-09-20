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

## Where this design is simply wrong

Tens of workers, not thousands. DuckDB is optimistically concurrent and
single-writer-per-file, there is no `SKIP LOCKED`, and it is an OLAP engine
performing row-level updates. One machine, unless served remotely — which
reintroduces the network the design just avoided.

At thousands of workers with effects in external systems, Resonate is correct
and this design is not. Do not argue otherwise in documentation.

## The resulting position

**The coordination plane belongs beside the data when the work is data-parallel
analytics on a fleet of tens.**

The cheap alternative is real and should stay on the table: `resonate serve`
against Postgres plus an R SDK speaking their HTTP API is a fraction of the work
and inherits a maintained server. The case for not doing that rests on the two
categorical advantages above — chiefly that for the genomics work, tasks,
checkpoints and outputs being queryable in the same engine as the data is the
actual thesis, not durability. If the honest goal were only "durable execution
for R jobs", Resonate already sells it and this would be rebuilding a Rust
server in C for no gain.
