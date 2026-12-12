# Hand-off: T19 trace generator and replay (parked)

This is the original November hand-off. The current replay CLI and Lean verification
commands are in [the benchmark instructions](../bench/README.md).

Status on 2026-11-28. The work is in commit `fa5469f` ("Purgegaurd memharness") on the fork's
`main`. It never reached `froth-labs/BAiD`. Since the change of direction (ADR-013, Guard first)
T19 is **parked**: keep it, do not finish it now. See `docs/guard-build-plan.md`, task R1.

## Why CI failed on that push

| Check | Cause | State |
| --- | --- | --- |
| fmt | `crates/memharness/src/replay.rs` and `report.rs` were never run through rustfmt | Fixed locally on 2026-11-28 (`cargo fmt --all`), not committed |
| layer and spawn rules | `replay.rs` `set.spawn(fut)`: the `spawn-ok:` marker was two lines above the spawn; the rule reads only the spawn line and the line above it | Fixed locally (marker moved), not committed |
| clippy, test | `crates/memharness/src/main.rs` declares `Cmd::Replay(Box<ReplayArgs>)` and `Cmd::Report { .. }` and calls `replay_cmd` and `report_cmd`, but none of the three exist, so the `memharness` binary does not compile | **Open.** The library and its tests compile (`cargo check -p memharness --lib --test tracegen --test purge`) |
| deny | RUSTSEC-2026-0592 (`url` 2.5.8), the same as upstream `main` and PRs #15 and #16 | Open, plan task R3 |

The CI log also warns about unused workspace dependencies (`ahash`, `mcp`, `predict`, `rmcp`,
`tiktoken-rs` and others) and about Node.js 20 actions. Both are warnings only, not failures.

## What was done

- **Trace model (G30):** `memharness/src/trace.rs` and `tracegen.rs` (four locality
  profiles, manifests, realised rates). Tests are in `tests/tracegen.rs`. The `tracegen`
  subcommand is wired up in `main.rs`.
- **Replay library (G31):** `replay.rs` has `pass`, `replay`, `purge_and_check` and the
  `Target` trait for Bolt, S3 and `Resilient`. `stats.rs` has integer percentiles.
  `report.rs` has run summaries, the spread over runs, the Markdown report and
  `check_against_raw`.
- **Purge (G32):** `adapters/src/purge.rs` (`PurgeGuard`) plus the `purge`/`counts` methods
  on `BoltBackend` and `S3Backend`, behind the `harness` cargo feature. xtask enforces that
  only memharness enables `harness` and only adapters/memharness name the purge API. Tests
  are in `tests/purge.rs`.
- **Token counting (G33):** `estimate_tokens` moved to `baid-core/src/tokens.rs`. `pack`
  re-exports it.
- **S3 storage change:** stored items now carry `idempotency_key`. It's optional, and older
  items still read. This affects BAiD's real write path, not just the harness.
- `docs/build-plan.md` has G30-G33 decided, but its status line still says T19 is "not
  started".

## What is missing

1. `ReplayArgs`, `replay_cmd` and `report_cmd` in `memharness/src/main.rs`. They need
   connection arguments (reuse `LoadArgs`/`Conn`), the call to `replay::replay`, writing
   the report through `report::write_report`, and `report --check` through
   `report::check_against_raw`.
2. No trace manifests are committed under `bench/traces/`, and no report exists.
3. No end-to-end replay has been run. `tests/live.rs` covers loading and the G29 timeout
   storm, not replay.
4. `docs/build-plan.md` status line for T19.

## What comes next

Parked. When T19 is picked up again (the plan keeps it for when prefetch returns as a speed
feature), start from the parked branch, write the three missing items, run
`just check` and one `small` replay against the local stack, then update the build plan.

Until then, the fork's `main` must not hold the CLI arms that point at missing code. Plan
task R1 moves all of this to a parked branch and leaves `main` with the G29 fix only.
