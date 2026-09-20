# CanardAbsurd

CanardAbsurd ships a DuckDB workflow state machine and a thin R client. Quack owns remote SQL transport. R handlers execute in worker processes.

`ARCHITECTURE.md` describes what exists. `dev-notes/design/` records why, and is the authority on design questions: the six substrate facts every structural choice is derived from, the coordination/execution split that forbids calling R from a native thread, and the co-location thesis that makes exactly-once for in-database effects the point of the package. Read those before proposing a model change, and update them when one lands — each note carries a status line saying whether it describes shipped behaviour or a proposal, and that marking must stay accurate.

## Authorities

- `inst/sql/`: state transitions and schema. Every task transition is a single server-side SQL statement.
- `R/`: lifecycle, input admission, SQL interpolation, JSON conversion, and handler replay.
- `inst/tinytest/`: local and real Quack behavior, including competing R processes. Use `s7contract` for behavioral laws where appropriate.
- Roxygen comments generate `man/` and `NAMESPACE`.
- `README.Rmd` is evaluated into `README.md`; litedown renders that Markdown as the site landing page. Do not edit the generated README.
- `vignettes/*.Rmd` are evaluated offline package guides. `vignettes/articles/*.Rmd` are evaluated Quack-dependent site articles. All R chunks execute; no disabled demonstrations or invented results.
- `_pkgdown.yml` owns the API/reference site; `tools/build-site.R` composes pkgdown and the litedown landing page.
- `ARCHITECTURE.md` and `dev-notes/design/*.md` are hand-written and excluded from the build. They are the exception to the rule that Markdown is generated.

## Invariants

- Claim, checkpoint, heartbeat, completion, and cancellation contend on the same task row.
- Mutation results put numeric `changed` first: DuckDB's R driver sums the first result column to compute affected rows.
- Worker writes require the current lease token and an unexpired lease.
- SQL transaction conflicts can be retried; ambiguous transport failures are surfaced.
- No R handler runs inside a database transaction or a Quack server callback.
- Loading the package never installs extensions or starts services.
- Quack installation is explicit. Tests skip remote cases only when Quack is unavailable; `CANARDABSURD_REQUIRE_QUACK=true` makes absence a failure.

## Engineering judgment

- Start with a concrete failure mode or user need, then choose the simplest adequate safeguard. Do not add checksums, receipts, manifests, validation layers, or audit trails merely to signal rigor.
- Use hashes when byte identity answers a relevant question, not as a default completion ritual. Reproducibility requires usable inputs and an understood procedure; a digest alone supplies neither.
- Judge correctness, usefulness, scope, and readability directly. Passing tests, traceability, and accumulated verification artifacts are not substitutes for that judgment.
- Keep verification proportional to the change. Meet the required gates without repeatedly checking unaffected work, and stop when the requested task is complete. Do not promote task-specific precautions into universal policy.

## Validation

Run affected tests while developing. Run `make document`, `make test`, `make check`, and the Tree-sitter anti-slop audit for behavioral, release, dependency, schema, or broad documentation changes. Isolated prose or configuration changes require their relevant render, lint, or check. Install Quack explicitly with `make quack` when needed; integration tests must exercise installed package artifacts and independent R processes. Keep build output under `artifacts/`. Preserve the separately developed examples in `~/ducknng`.
