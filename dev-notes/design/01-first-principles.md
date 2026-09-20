# The model, derived from the substrate

Recorded 2026-09-20. **Status: proposed, not implemented.** The shipped package
still exposes `ca_spawn`/`ca_claim`/`ca_run`/`ca_complete`. Nothing below has
been built.

The purpose of this note is to record *why* the model has the shape it has, so
that a future change is argued against the substrate rather than against taste.
Every concept here is traced back to a physical fact. A concept that cannot be
traced back to one does not belong in the core.

## The six facts

1. There is one durable store: a DuckDB file, or the same database reached
   remotely. Nothing else survives.
2. DuckDB is optimistically concurrent. There are no row locks and no
   `SKIP LOCKED`. A conflict aborts a transaction; it never blocks it.
3. R is single-threaded and synchronous. A blocked handler costs a whole
   process slot.
4. A process can cease to exist between any two statements and never run
   another line.
5. An acknowledgement can be lost after the write it acknowledges has landed.
6. Clocks differ between machines, and `current_timestamp` is transaction
   start.

## What each fact forces

### Fact 4 gives the only durable noun

If only writes are facts, the sole durable object is a written record of a
request together with its eventual answer. Request and answer are one row, not
two. Systems that separate a "durable promise" from a "task" do so because they
have two services; we have one table, and the split would buy nothing.

The row is a **call**.

### Fact 5 makes the caller name the call

A create that may be duplicated is only safe if identity comes from the caller:
the handler plus its input, or an explicit key. Deduplication and caching are
not features chosen for convenience — they are the shape an idempotent create
has.

The consequence must be stated loudly in user documentation: **same identity,
same answer.** Two independent executions require two keys.

### Facts 2 and 4 force leases with fencing tokens

Execution must be exclusive, revocable without the holder's cooperation, and
verifiable on every write. We cannot block a competitor (fact 2) and we cannot
trust a heartbeat to keep arriving (fact 4), so a time-bounded claim carrying a
token that every write asserts is the only available construction.

The consequence the model must expose rather than hide: **a worker discovers it
lost its claim at its next write, not when the loss happened.** Every write
point is therefore a place where "you are no longer the executor" is an ordinary
outcome, not an exception.

This layer is already implemented and was derived correctly the first time.

### Fact 4 forces replay, and replay forces steps

Re-running a handler from the top after a crash is only sound if completed work
is not repeated. That requires an identified, recorded sub-result: a **step**.

A step is not a call, and the distinction survives scrutiny for exactly one
reason: nothing outside can await a step. It is memoized, never scheduled. No
lease, no policy, no dispatch — one cheap row.

Replay also imposes the real burden on users, and it should be documented
rather than buried: **a handler's control flow must be deterministic up to its
steps.** Time, randomness, and environment reads go through steps, or replay is
unsound.

### Fact 3 makes awaiting a suspension, not a block

This is the load-bearing decision.

If a handler blocks while waiting for another call, one process is consumed per
outstanding wait, and the pool deadlocks whenever the awaited work needs the
same pool. Absurd concedes this by *refusing* same-queue waits.

The alternative: record "resume when that call settles", release the worker,
and re-enter the handler when the answer exists. Work already done replays from
step records — which is precisely why steps exist.

This holds even with real concurrency available through mirai: a pool is still
finite, so blocking still deadlocks. Suspension removes the bug class instead of
bounding it, and lets a single worker carry unbounded fan-out.

In R this is a non-local exit. `ca_await()` returns the value on the run where
it is present and signals a suspend condition on the run where it is not, so
handler code reads as straight-line.

### Facts 4 and 5 separate outcome from cause

"The handler rejected the input", "the process died", "the lease expired" and
"the write failed" need different retry policies and have different audiences.

- The **outcome** — `success`, `failure`, `cancelled` — is what awaiters read.
- The **cause** of each attempt is what the retry policy reads.

One field cannot serve both.

### Fact 1 makes retry policy data

Whoever re-arms a call after a crash is a different process, possibly the
coordinator, possibly plain SQL. A closure is unreadable to them. The policy is
a stored value.

### Fact 4 abolishes finalizers

A dead process runs nothing: not `on.exit`, not `defer`, not scope teardown.
The only construction that survives is writing the undo down *with* the thing it
undoes, for someone else to run later as ordinary durable work.

Compensation is not a fancier cleanup. It is the only cleanup that exists.

The ergonomic form is worth taking from Cordis, whose `ctx.effect()` has the
setup callback return its own disposer, collected by the owning scope and
unwound in reverse. The mechanism does not port — those are in-memory closures —
but the discipline does: **declare the undo in the same statement as the do**,
so the two cannot drift apart.

See [02-substrate.md](02-substrate.md) for how the unwind is scheduled.

### "Parent" is two things, and must be named as two

Durably, a parent's process is absent almost all of the time, so *parent cannot
mean lifetime*. What remains are two independent properties that deserve
separate names:

- **Provenance** — which call caused this one to exist. A fact, always
  recorded, immutable, for debugging and observation.
- **Authority** — does cancelling A cancel B, and does B failing fail A. A
  choice, made per call, and genuinely two independent booleans.

Collapsing these into one "parent" field is how structured-concurrency
vocabulary misleads in a durable setting.

### The core cannot know how to run anything

In-process R, a mirai, a subprocess, a Slurm submission: all are "something
happens outside the store and eventually reports an outcome". One extension
point, an **executor**, covers them.

This settles the standing question about `ca_process()`: it is an executor plus
a recorded compensation for the external effect, not a core primitive.
Resonate reached the same conclusion independently — `resonate-worker-bash` is
a transport plugin in their tree, not part of their core.

## The model that falls out

**Nouns:** call, step, executor, policy.

| Verb | Meaning |
|:--|:--|
| `ca_call()` | declare a call; idempotent by identity; returns a handle |
| `ca_await()` | need an answer: return it, or suspend |
| `ca_step()` | memoize work within a call, optionally with a recorded undo |
| `ca_settle()` | supply an outcome from outside |
| `ca_sleep()` | suspend until a time |
| `ca_cancel()` | request cancellation; unwind recorded undos in reverse |

Two concepts collapsed under this derivation and should not be reintroduced:

- **`ca_expect()` is unnecessary.** A call awaiting an external decision is just
  a call with no executor: created, never claimed, settled by whoever knows the
  answer. Same row, same await, same observability.
- **Sleep is not a call.** It is a suspension carrying a wake time, so
  re-arming on a clock and re-arming on a settle are one mechanism with two
  triggers.

## The one verb the substrate gives us that nobody else has

A step whose callback receives the connection, so its writes commit in the same
transaction as the step record:

```r
ca_step(task, "write-variants", transactional = TRUE, function(con) {
  DBI::dbExecute(con, "INSERT INTO variants SELECT * FROM read_parquet(?)", list(path))
})
```

Either the rows landed and the step is recorded, or neither happened. This is
exactly-once for in-database effects, and it is unavailable to any coordination
service that stores its state in a different database.

See [03-positioning.md](03-positioning.md) for why this is the thesis rather
than a feature.

## What this costs, honestly

To be stated in user documentation rather than discovered:

- Handlers run many times, so logging from a handler repeats.
- Effects outside the database are at-least-once, and compensations are
  best-effort, not rollback.
- Some effects are irreversible; for those, a declared `undo` is a
  notification, not an undo.
- Identity-based deduplication surprises people the first time they meet it.

## What this deletes from the shipped package

`ca_spawn`, `ca_claim`, `ca_run`, `ca_work`, `ca_complete`, `ca_fail` and
`ca_heartbeat` as public surface, along with the task/queue vocabulary — 22
exports to roughly 10. `inst/sql/` loses `spawn`, `claim`, `complete`, `fail`,
`enter` and `checkpoint` in favour of call, step and wait statements.
`ca_process()` becomes an executor adapter.

The lease, fencing, conflict-retry and value-encoding layers survive unchanged.
