# Design notes

Working notes on why CanardAbsurd is shaped the way it is. They are not package
documentation: hand-written, excluded from the build, and free to disagree with
the code while a redesign is being argued.

Each note states its date and whether it describes shipped behaviour or a
proposal. Keep that marking accurate — a reader six months from now cannot tell
otherwise.

| Note | Subject | Status |
|:--|:--|:--|
| [01-first-principles.md](01-first-principles.md) | Six facts about the substrate, the model they force, and what that model costs | Proposed; not implemented |
| [02-substrate.md](02-substrate.md) | Why coordination and execution must be separate processes; what we need from `~/ducknng`; C API v1.2.0 versus v2 | Analysis; no code |
| [03-positioning.md](03-positioning.md) | Resonate's architecture, the verified gaps, and what being inside the database actually buys | Analysis |

## The short version

The durable noun is a **call**: one row holding a request and its eventual
answer, named by the caller so that creating it twice is safe. Exclusive
execution is a **lease with a fencing token**, because DuckDB cannot block a
competitor and a worker can die without saying so. Crash recovery is **replay**,
which is only sound if completed work is memoized as **steps**. Waiting is
**suspension**, never blocking, because a blocked R process is a lost process.
There are no finalizers, so cleanup is a **compensation recorded with the effect
it undoes**.

Coordination lives in a native extension; handlers run in R. Those cannot be the
same process, so CanardAbsurd is an **SDK** against a coordination server that
happens to sit inside the database.

The thesis is not durability — Resonate sells that already. It is that for
data-parallel analytics, work state and data belong in the same engine, which
buys **exactly-once for in-database effects** and lets a call's input be a query
rather than a payload. The measured cost is about **65 claims/second** through
one Quack server, reached at 4 workers and flat to 64; past 8 workers, workers
begin dying on an exhausted conflict-retry budget, though no task is lost. See
the scaling section of `03-positioning.md` — and never quote a worker count
without a task duration.
