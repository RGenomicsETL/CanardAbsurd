# Substrate: DuckDB, the coordinator, and ducknng

Recorded 2026-09-20. **Status: analysis, no code written.** Findings about
`~/ducknng` were read from that checkout at the dates below; re-verify before
acting on them.

## The division that is forced

A durable execution system has a **coordination plane** (who owns what, when
does a lease expire, what is due) and an **execution plane** (run the user's
function). The two cannot live in the same place here.

A native thread inside the DuckDB process cannot call into R. R is
single-threaded, non-reentrant, requires ownership of its main thread, and its
garbage collector must not run concurrently with foreign access to R objects —
which is the exact bug class already encountered in `duckdb-r`'s unprotected
VARIANT conversion ([duckdb-r #2750](https://github.com/duckdb/duckdb-r/issues/2750)).
A background thread reaching into R would be unsound at the deepest level, not
merely awkward.

So the boundary is: **the extension can own everything except the handler
invocation.** Scheduling, lease expiry, wake notification and SQL state
transitions are all native; running user code never is.

Resonate makes the same split, and it is the clearest available evidence that
the split is structural rather than a matter of implementation convenience:
their server owns promises, tasks, fencing, timeouts and dispatch, and never
invokes a user function; six per-language SDKs do that in the user's own
process. See [03-positioning.md](03-positioning.md).

Read against that architecture:

| Resonate | Here |
|:--|:--|
| Rust server: promises, tasks, fencing, timeouts, dispatch | a DuckDB extension plus the SQL schema |
| SDKs (ts, py, java, rs, go): run handlers, record steps, apply policy | CanardAbsurd, the R SDK |
| HTTP push / long-poll / GCPS transports | ducknng RPC over `ipc`, `tcp`, `tls+tcp` |

CanardAbsurd is therefore **an SDK against a coordination server that happens to
live inside the database process**. The six verbs are the SDK surface; the
statement set is the protocol; the extension is the server. This is why the
model in [01-first-principles.md](01-first-principles.md) came out unchanged by
every transport question: the transport was never in the model.

## What we need from ducknng

`~/ducknng` is a pure-C DuckDB extension binding NNG, already registered under
`community-extensions/extensions/ducknng/`. Four things, ranked by what R
fundamentally cannot do for itself:

1. **A thread running one parameterized statement on a timer.** Reaping expired
   leases and firing due sleeps. This is `tools/canard-coordinator/` today.
2. **A `pub` socket publishing transitions.** Pure NNG; touches no DuckDB API.
3. **A long-poll claim.** The worker asks for work and waits up to N seconds;
   the service runs the claim statement, finds nothing, and parks the request on
   an NNG `rep` aio context until a publish or the timeout. This collapses poll
   traffic to zero while the store stays authoritative, and it is the single
   thing an R process cannot do for itself. Quack cannot do it either — it is
   strictly client-driven request-response.
4. **Remote SQL for off-host workers.** This one Quack already does well; see
   the correction below before assuming ducknng should replace it.

All four are reachable on the stable C API.

### The rule that makes notification safe

> **A notification is never a fact.**

NNG pub/sub is lossy by design, and fact 5 says an acknowledgement can vanish
regardless. The store remains the only truth; a signal only ever means "poll
now". A worker parks with a timeout equal to the poll interval and wakes on
either trigger through the same code path, so a dropped message costs latency
and never a lost call.

Resonate reached the same layering: transports are a *plugin dimension* in their
tree (`resonate-transport-http-poll`, `-http-push`, `-gcps`), which is only
possible because correctness never depends on which one is loaded.

## The coordinator is a degenerate ducknng service

`tools/canard-coordinator/` is a native thread in the database-owning process,
waking on a timer to run one statement, because R cannot hold a background
thread. ducknng is a native runtime with threads, sockets, a service registry
and a bounded event ring, in the same process.

They want the same thing, and the reap transition (lease expired, budget
exhausted → failed) is exactly a moment awaiters want to hear about. **So
maintenance and wake-up are one component**, and ducknng already has the runtime
for it.

Cost, stated plainly: a local-file deployment without ducknng would lose reaping
of queues nobody polls. That was always the coordinator's only job — workers
already reap what they poll — so the dependency lands on a component that is
optional by construction.

## C API versions

`canard_coordinator` targets the stable extension C API v1.2.0 and drives its
statement with `duckdb_pending_prepared()` and `duckdb_pending_execute_task()`,
specifically so it survives DuckDB upgrades without a backport dance.

`duckdb_capi/duckdb_extension.h` in the ducknng checkout carries **546 function
pointers, 189 of them behind `DUCKDB_EXTENSION_API_VERSION_UNSTABLE`**.

### ducknng's unstable surface is three call sites

| Site | Unstable API | On our path? |
|:--|:--|:--|
| `src/ducknng_sql_api.c:108` | `duckdb_valid_utf8_check` | No — a pure function, replaceable by a hand-written validator in ~30 lines |
| `src/ducknng_ipc_out.c:486` | `unstable_new_prepared_statement_functions` (column metadata before execution) | Arrow upload lane |
| `src/ducknng_ipc_out.c:487` | `unstable_new_open_connect_functions` (Arrow options) | Arrow upload lane |

The slice CanardAbsurd wants — thread runtime, a `pub` socket, a `rep` aio
context, one parameterized statement on a timer — touches the Arrow upload lane
not at all. **The C API v2 wait is a ducknng completeness question, not a
CanardAbsurd blocker.**

### What C API v2 would actually buy

Not the model — the coordinator's lifecycle and the ergonomics:

- **`duckdb_create_instance_cache` / `duckdb_get_or_create_from_cache`** — the
  one that fixes a real defect. The coordinator currently borrows the host's
  database handle while loading, opens its connection there, and *cannot start
  again on that handle*. With the instance cache it would attach by path and own
  its lifetime: restartable, independent of the R session's handle.
- **`duckdb_client_context_get_connection_id`** — real connection identity
  inside the extension, for attributing leases and for the SQL authorizer.
- **`duckdb_register_config_option`** — `SET canard_poll_ms = 500` instead of
  function arguments.
- **`duckdb_scalar_function_set_bind` / `_set_init` / `_set_state`** — proper
  per-function state, replacing the global handle registry that forces
  `ducknng_aio_drop()` on users today.
- **`duckdb_file_system_*` / `duckdb_file_handle_*`** — DuckDB's own VFS, so
  staged artefacts could reach S3 through the database rather than through R.
- **`duckdb_data_chunk_to_arrow` / `_from_arrow`** — cheaper result transport.

## ducknng versus Quack for remote access

**Correction, 2026-09-20.** An earlier draft claimed Quack lacks an
authorization layer. That is wrong. Quack's *default* authorization permits
everything, but both the authentication and authorization callbacks are
overridable by user-supplied code, and the authorization callback sees each
query a client attempts along with the authenticating token — the callbacks may
even be plain SQL macros. For CanardAbsurd that means a token can be restricted
to exactly our statement set, in Quack, today. The trusted-worker concern is a
matter of *configuring* Quack, not a missing capability.

Nor does ducknng win on throughput. Its own benchmark
(`~/ducknng/bench/rpc_bulk_compare.md`) puts its HTTP Arrow path at 1.12–1.33×
*slower* than Quack's native HTTP path, and only its `quack_batch` mode ahead at
0.77–0.94×. Quack moves 60M rows in under 5 seconds and beats Arrow Flight SQL
at bulk and PostgreSQL at small writes up to 8 threads.

So the honest remaining case for ducknng is narrow, and is the same three items
that were always the point:

- **A background thread in the database-owning process.** Quack has no
  equivalent; this is the coordinator's whole reason to exist.
- **Long-poll claim and pub/sub wake-up.** Quack is strictly request-response,
  client-driven. It cannot hold a claim open or push a settle notification.
- **mTLS with exact peer identity and per-principal limits**, where Quack
  expects a reverse proxy to terminate TLS.

Parameterized RPC (`ducknng_run_rpc_params`) matching our one-statement shape,
and dropping the httpfs dependency, are conveniences rather than arguments.

Note that the "unsigned extension" objection applies to neither: ducknng is
already a community extension, and we ship `canard_coordinator` unsigned
ourselves.

## Overlap to resolve: `~/ducknng/examples/durable_workflows/`

That directory holds a second implementation of CanardAbsurd's *current* model —
tasks, leases, checkpoints, sleeps, retries, first-write-wins events, conflict
retry — in Python and in R (DBI + duckdb + jsonlite), with its own `schema.sql`.

If CanardAbsurd moves to the model in `01-first-principles.md`, that example
becomes a rival and more primitive design for the same substrate, in a repo we
also own.

Recommended resolution: keep it, but reframe it as the **portable protocol
reference** — the artefact proving a non-R worker can participate — and track
the new schema. A reference implementation in more than one language also forces
the interop contract to be something other than R type descriptors, which is a
question worth settling before the schema is rewritten rather than after.
