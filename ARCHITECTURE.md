# Architecture

What the package is made of, and where the reasoning behind it is written down.

The design rationale lives in [`dev-notes/design/`](dev-notes/design/) and is
the authority on *why*. This file is the authority on *what exists today*. Where
the two disagree, the notes are describing a proposal; check their status line.

## Shape

CanardAbsurd is a workflow state machine expressed as SQL, plus an R client that
drives it. The database is the only durable component; everything else is a
process that may vanish between statements.

```
R worker process            DuckDB (file, or served)         native extension
──────────────────          ────────────────────────         ────────────────
ca_claim / ca_step   ──────▶ canard_absurd.tasks      ◀────── canard_coordinator
handler (user code)          single-statement                  reaps expired
ca_complete / ca_fail        transitions, leases,              leases on a
                             fencing tokens                    background thread
        │
        └── Quack ──────────▶ same database, remotely
```

- **`inst/sql/`** owns every state transition. Each is one server-side
  statement, so a transition is atomic without a client-held transaction.
- **`R/`** owns connection lifecycle, input admission, SQL interpolation, value
  encoding and handler replay. No handler runs inside a transaction.
- **`tools/canard-coordinator/`** is a loadable DuckDB extension holding a
  background thread, because R cannot. It marks abandoned tasks failed across
  queues nobody polls, and does nothing else.
- **Quack** carries remote SQL. Its token grants arbitrary SQL, which makes it a
  trusted-worker perimeter rather than tenant isolation.

## Load-bearing invariants

- Claim, checkpoint, heartbeat, completion and cancellation contend on one task
  row, and DuckDB resolves that optimistically — conflicts abort, they never
  block.
- Every worker write asserts the current lease token against an unexpired lease.
  A worker therefore learns it lost its claim at its *next write*, not when the
  loss occurred.
- Values are stored as `VARIANT` with a type descriptor alongside, and are read
  through a typed projection inside a `MATERIALIZED` CTE — never through the
  driver's generic VARIANT decoder. See `vignettes/native-values.Rmd` for the
  upstream defects that force this.
- Loading the package never installs an extension or starts a service.

## Why it is shaped this way

Every structural choice above is derived from six physical facts about the
substrate — one durable store, optimistic concurrency, single-threaded R,
silent process death, lost acknowledgements, and divergent clocks. The
derivation is in
[`dev-notes/design/01-first-principles.md`](dev-notes/design/01-first-principles.md),
which also records the model those facts point to and the concepts they rule
out.

Two consequences of that derivation shape everything else:

- **Coordination and execution cannot share a process.** A native thread cannot
  call into R without violating R's threading and GC contract, so the extension
  may own scheduling, expiry and notification, but never handler invocation.
  CanardAbsurd is consequently an SDK against a coordination server that happens
  to live inside the database process —
  [`dev-notes/design/02-substrate.md`](dev-notes/design/02-substrate.md).
- **The thesis is co-location, not durability.** Work state and data in one
  engine gives exactly-once for in-database effects and lets a call's input be a
  query instead of a payload; the price is a ceiling of tens of workers —
  [`dev-notes/design/03-positioning.md`](dev-notes/design/03-positioning.md).

## Status

The package is experimental and has no users outside itself. The API, the SQL
schema and the stored format change without deprecation cycles or migrations.
The model recorded in the design notes is a proposal that the shipped code does
not yet implement.
