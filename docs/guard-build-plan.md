# BAiD build plan

Written 2026-11-28 after the change of direction (ADR-013): BAiD is fast, safe shared memory
for teams of agents. Memory safety comes first, memory acceleration stays and follows, and
BAiD Engine is built only after teams pay. Build work only; outreach, launch and admin are the owner's
and are not here. `docs/build-plan.md` keeps the history (T01-T18, gaps G1-G33).

Status key: `[ ]` todo, `[~]` in progress (prepared, waiting on the owner), `[x]` done.
Size: **S** fits in part of a session, **M** about one session, **L** several.

## Rules

- **Names.** The product is **BAiD**, written exactly so. There is no separately named
  safety product: stale-write detection is a capability of BAiD, set by the `guard` setting.
  The later stage is **BAiD Engine**. The company is **Froth Labs**. Anything a person reads (docs, ADRs, README,
  OpenAPI text, CLI help, log messages, metric help, comments, SDK docs, error messages,
  examples) uses those names, never GraphCache, BAID, Baid or "BAiD Guard". Code identifiers keep their
  language's convention (`baid-core`, the `baid` binary, `baid_stale_writes_total`,
  `BAID_*`). Crates, binaries, env vars, config keys and repositories are renamed only with
  the owner's approval.
- **Git.** All commits, pushes, issues and pull requests are made under the SanmayAnand
  account only. A finished task is committed and pushed to the fork; changes reach
  `froth-labs/BAiD` through an issue and a pull request that closes it.
- **Every task ends ready to merge or not started.** One branch per task. Nothing lands with
  code that points at missing code. Unfinished work goes to `wip/<task>` with a
  `docs/handoff-<task>.md`.

## Decisions (owner, 2026-11-28)

| # | Decision |
| --- | --- |
| 1 | **ADR-014: a ledger-only API for store wrappers.** The wrapper reads and writes the team's store itself and tells BAiD what it read and what it is about to write. The proxy path stays for HTTP and MCP users. TG5 (Postgres adapter) is deferred until a team needs the proxy. In wrapper mode BAiD is never inline on production writes, and the check-to-write window is wider. Future work: a Postgres wrapper that checks inside the database transaction (ADR-018). |
| 2 | **C1 amends PR #16**, so `retryable: true` never ships. No follow-up PR. PR #17 picks it up when rebased. |
| 3 | **C2:** a counter plus an `unchecked` entity list on the remember response, left out when empty. Additive only. |
| 4 | **G29:** one PR, size explained in its description. Split exactly as the appendix. |
| 5 | **R3:** `cargo update -p url` first; a scoped ignore only if no fixed version exists. (A fixed version exists: `url` 2.5.9.) |
| 6 | **SDK tooling:** Python 3.10+, hatchling, httpx, pydantic v2, ruff, mypy, async first with a sync wrapper, hand-written models, contract test against `openapi.yaml`. Import name **`baid`**; distribution name **`baid-sdk`** (the fallback: PyPI refused `baid` on 2026-12-10 as too close to the existing `bald`). Never `baid-guard`: the SDK outlives Stage 1. |
| 7 | **Fork `main`** = upstream `main` + the G29 fix. T19 (trace generator, replay, purge) lives only on its own branch until track A resumes. |
| 8 | **ADR-016 (audit):** events go in an append-only per-tenant log on the BAiD host, with an admin export. Never written into the customer's store. |
| 9 | **SDK location:** this repo, `python/`, built as its own package (own `pyproject.toml`, own CI job, contract test pinned to a copy of `openapi.yaml`). |
| 10 | **BAiD down:** the plain SDK client raises `BaidUnavailable`; store wrappers fall back to the wrapped store and count unguarded writes (ADR-015). |
| 11 | **Name:** just BAiD. Not "BAiD Guard" (owner, 2026-11-28). |
| 12 | **Acceleration is kept** (owner, 2026-11-28): the cache stays, and prefetch, packing and their benchmark (T19-T31) remain planned as track A, after the memory-safety work. ADR-003 stands. |
| 13 | **ADR-017, record the write on check** (owner, 2026-12-03): the wrapper-mode window between a passing check and the write's report is the main gap left in protect mode (I3: 19-32 of 100 updates lost at 0-40 ms think times, 2-7 at 400 ms). An ADR decides how to close it (an opt-in reservation on check, or version tokens checked at report time); it is written after S7 and built later, tested against a real BAiD in CI. |
| 14 | **After C8** (owner, 2026-12-09): a `remember` the backend rejects keeps its assumed write; restoring the previous writer is not built (the cost is one needless refusal and re-read, and a rollback could undo a teammate's write recorded in between). It is counted (`baid_remembers_rejected_total`) and documented in ADR-017; if the count shows it is common, restoring is reconsidered. Two write numbers per `remember` are accepted and documented. The reservation counters get a `source` label (`wrapper`, `proxy`) so the wrapper numbers keep their meaning. The two `openapi.yaml` description edits proposed in #64 are approved. |

## Where things stand (2026-12-18, T28 updated 2027-01-02)

- Memory safety is built: stale-write detection TG1-TG4 (#15-#17), C1-C9, the Python SDK and
  LangGraph wrapper (S0-S9, I1-I5), the audit log (P1), the MCP server (P3), the overhead
  benchmark (P4), and "why" and "undo" (P5-P8, #109-#118). TG5/I2 stay deferred.
- Track A: T19-T27 are done (#107, #119, #120, #122, #124, #127, #128, #130, #141).
  T27 covers batched reads (#146). [T28 replay](../bench/reports/t28-prefetch.md) cut the wait by 50% on one of four profiles (#150). The [January 2027 rerun](../bench/reports/t28-rerun/README.md) passed only uniform under the per-profile goals. Low, medium and high exceeded their p50 limits by 231.5665, 104.109 and 84.074 ms respectively. Sleep interrupted low-prefetch and medium-off. T28 stays open (#186).
- Fork `main` is level with upstream. `park/t19` and `backup/main-2026-11-28` keep old work.

## ADR numbers

| ADR | Subject | State |
| --- | --- | --- |
| 012 | Stale writes: shadow and protect mode, stale reads (in #15-#17) | limits added in D5 |
| 013 | Memory safety first, acceleration kept; scope of fail open (amends 009) | written |
| 014 | Proxy for HTTP/MCP, ledger-only API for wrappers | written |
| 015 | SDK behaviour: sessions, errors, no silent retry of 409, BAiD unreachable | written (S0) |
| 016 | Audit log: append-only file per tenant and day on the BAiD host, admin export and report | accepted 2026-12-11, built in P1, `docs/adr/016-audit-log.md` |
| 017 | Record the write on check: reservations close the wrapper's check-to-report window (amends 014) | accepted (C6), built in C7 |
| 018 | In-transaction check for a Postgres wrapper | future |
| 019 | MCP server: tools over stdio, one session per client, a note on stale writes; addendum: stateless `/mcp` | proposed 2026-12-11 with P3, addendum 2026-12-19 with T32, `docs/adr/019-mcp-server.md` |
| 020 | "Why" and "undo": write history, why per entity, undo for proxy writes | accepted 2026-12-15 (P5), `docs/adr/020-why-and-undo.md`; built in P6-P8 |

TG4 was built in #17 under ADR-012, so it needs no ADR of its own.

## The SDK/core boundary

The SDK and the server share **one artefact**: `api/openapi.yaml`.

- Rust side: `crates/server/tests/contract.rs` checks the live router against it (exists).
- Python side: `python/tests/test_contract.py` checks every hand-written model against a
  **pinned copy** (`python/contract/openapi.yaml` and its hash in `python/contract/PIN`): field
  names, required fields, enums, error codes. A CI step fails if the copy differs from
  `api/openapi.yaml`. Moving the SDK to its own repo means copying `python/`.
- Any `openapi.yaml` change is a C-track task and lands before the SDK task that uses it.

## Tracks and tasks

### R: repo health

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| R1 | Split `fa5469f` into (a) G29 and (b) parked T19 | patches in `.notes/patches/` | none | fork `main` = upstream + G29; T19 on its own branch | S | [x] fork CI green |
| R2 | Verify each piece | none | R1 | (a): fmt, clippy, xtask, 241 tests green; (b) on top of (a) reproduces `fa5469f` plus the two fixes | S | [x] |
| R3 | Clear RUSTSEC-2026-0592 | `Cargo.lock` (`url` 2.5.9, `form_urlencoded` 1.2.3) | none | `cargo deny check` green | S | [x] #20 |
| R3b | Open the G29 PR upstream (a), size explained | owner's git | R1 | merged upstream | S | [x] #20 |
| R4 | Land #15/#16/#17 | — | — | merged | S | [x] merged 2026-11-28 |
| R5 | Run the Neo4j stale-write demo live on the fixed adapter; record results | `docs/demo-neo4j.md` | R4 | bolt rows come from a real run | S | [x] **Done (2026-12-10):** live on Neo4j 5.26, 5 and 50 agents, each mode: protect lost 0 in every run (in memory too); waiting on pending refusals (the SDK's rule, now in the demo; `--retry-at-once` for the old behaviour) cut give-ups from ~290 to 17 of 500, but its wait-to-expiry step made some runs take 30 s longer; the Neo4j audit edges record whose change was missed |
| R6 | Remove unused workspace dependencies (CI warnings) | `Cargo.toml` | R4 | no `unused workspace dependency` warnings | S | [x] **Done (2026-12-13):** 11 entries removed (9 external, plus the `predict` and `telemetry` path entries; both crates stay members); each comes back with the crate that first uses it |

### D: direction and docs

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| D0 | Naming sweep | prose, CLI help, comments | none | no wrong spelling in anything a person reads; identifier renames listed for the owner | S | [x] |
| D1 | ADR-013 (direction, scope of fail open) | `docs/adr/013-*`, index, 003, 009 status | none | written | S | [x] |
| D1b | ADR-014 (proxy vs ledger) | `docs/adr/014-*`, index | none | written | S | [x] |
| D2 | README for both parts (safety and acceleration); correct the fail-open claims | `README.md`, `docs/adr/009-fail-open.md` | #15-#17 (README describes them) | safety and acceleration both described; fail open stated with its limit | M | [x] |
| D3 | OpenAPI summary, CLI help, `python/README.md`, root `Cargo.toml` comment | those files | D1 | no "accelerator" outside history | S | [x] |
| D4 | `docs/build-plan.md`: refresh status, mark phases 3-5 as track A here, link here; reword G8 so it no longer names the old project | `docs/build-plan.md` | R4 (avoids the conflict) | status matches reality | S | [x] |
| D5 | ADR-012 limits: ledger in process memory, lost on restart, one BAiD per tenant, protect not atomic | `docs/adr/012-*` | #17 merged | limits in Consequences | S | [x] |

### C: core contract (server and `openapi.yaml`)

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| C1 | 409 `stale_write` gets `retryable: false` | `server/src/http/error.rs`, `api/openapi.yaml` | none | error-table test says `false`; openapi says "recall, rebuild, write again" | S | [x] #20 |
| C2 | Count unchecked writes: writes naming no entities, and entities (in `entities` or `based_on`) another session wrote that this session never saw | `session/src/guard.rs`, `server/src/engine.rs`, `failopen.rs`, `http/api.rs`, `api/openapi.yaml`, tests | — | counters `baid_unchecked_writes_total` and `baid_unchecked_entities_total`; `unchecked` list on the remember response, omitted when empty; counted only after the ack | M | [x] |
| C3 | Export counters on the admin listener's `/metrics` (slice of T21) | `server` admin router, `failopen.rs`, `deploy/` | none | `GET :7071/metrics` serves every counter in Prometheus text format; `crates/server/tests/metrics.rs` drives stale and unchecked writes through the API and scrapes it | M | [x] |
| C4 | Stale writes over real HTTP: 409 body, `stale_writes`, `stale_reads` through the router | `server/tests/api.rs` | C1 | protect-mode tests drive two sessions through axum: 409 with `retryable: false`, nothing written, retry succeeds after a recall; `based_on` refusal | S | [x] |
| C5 | Ledger-only endpoints (ADR-014): record reads, check a write, record an applied write | `api/openapi.yaml`, `server/src/http/api.rs`, `engine.rs`, `session`, tests | C1, C2 | contract test plus engine tests; ADR-012 limits restated for wrapper mode | M | [x] |
| C6 | ADR-017: close the wrapper-mode check-to-report window (opt-in reservation on check vs. version tokens; phantom writes; ADR-014 amended or superseded; before/after measurement with `langgraph_team.py` at 0-40 ms). Design only | `docs/adr/017-*`, ADR-014 | S7 | owner accepts; build is a separate task | M | [x] accepted |
| C7 | Build ADR-017 in the server: `reserve` on check returning `reservation` (`id`, `expires_in_ms`), `reservation` on writes (late reports counted; retried reports recognised as duplicates for 2× `reservation_ttl`, capped per tenant), `/v1/ledger/release`, `pending`/`expires_in_ms`/`assumed` on findings, reads held below pending reservations, session end leaves reservations to expire, per-tenant `reservation_ttl` in `baid.toml` (default 30s, 1s-10m), counters by ending, duplicate reports and reservation evictions | `api/openapi.yaml`, `session/src/guard.rs`, `engine.rs`, `http/api.rs`, `core` config, tests | C6 accepted | **the `api/openapi.yaml` diff is shown to the owner on its own and approved before anything else is built**; engine and contract tests for each ending (report, release, expiry), late reports, assumed findings and two checks racing | M | [x] |
| C8 | Proxy mode (ADR-017 "Proxy mode"): a test that races two `remember` calls on one entity confirms or rules out a check-to-write window; only if it exists, close it inside the engine (internal reservation or per-entity lock), no API change. **Required cases**, proxy sessions in a tenant whose wrappers reserve (ADR-017 "What it doesn't fix"): (a) a recall that records its read between a reservation taking its number and recording itself passes its next `remember` (the recall takes no ledger lock); (b) a result cached while a reservation was pending is served after the reservation ends unreported (assumed, no new number), so the proxy overwrites the wrapper's write | `server/src/engine.rs`, `server/tests/` | C7 | the race test, and either the fix or a note in ADR-012 that proxy mode has no window; both ignored tests in `server/tests/mixed_tenant.rs` un-ignored and passing. **Done (2026-12-07):** the window exists (`server/tests/proxy_race.rs`); `remember` now reserves its write for its backend call; loads take their write number and recalls record their reads under the tenant's lock, a load capped below any pending reservation (ADR-017 "Proxy mode") | M | [x] |
| C9 | C8 follow-ups (decision 14): count rejected `remember` calls; split the reservation counters by `source`; the two `openapi.yaml` descriptions; ADR-017 and the README brought up to date | `session/src/guard.rs`, `server/src/failopen.rs`, `engine.rs`, `api/openapi.yaml`, ADR-017, `README.md`, tests | C8 | `baid_remembers_rejected_total`; `baid_reservations_total`, `_skipped_total` and `_ended_total` labelled `source="wrapper"` or `"proxy"`, expiries included (the ledger keeps each reservation's source); tests for each ending by source, mutation-checked | S | [x] |

C1 blocks the SDK's error layer (S3, S6). C5 blocks the LangGraph wrapper (I1).

### S: SDK (`python/`, its own package)

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| S0 | ADR-015: SDK behaviour | `docs/adr/015-*` | D1 | owner accepts | S | [x] |
| S1 | Package skeleton: `python/pyproject.toml` (hatchling, name `baid`, Python 3.10+), `src/baid/`, ruff, mypy, pytest; `.github/workflows/python.yml` with a path filter | `python/`, workflow | none | CI job green on an empty test; skips on Rust-only changes | S | [x] |
| S2 | Hand-written pydantic v2 models and the pinned contract test | `python/src/baid/models.py`, `python/contract/`, `python/tests/test_contract.py` | S1, C1 | renaming a field in `openapi.yaml` fails the test (mutation-checked) | M | [x] |
| S3 | Async client: `recall`, `remember`, `end_session`; auth; timeouts; typed errors (`BaidUnavailable`, `StaleWriteError`, `RateLimited`, ...); jittered retry only when `retryable` | `client.py`, `errors.py` | S2 | every error code maps to one exception; 409 never auto-retried | M | [x] |
| S4 | Sessions: `client.session("planner")`, generated id if none, `async with` ends it | `session.py` | S3 | tests for generated id, close on exit and on error | S | [x] |
| S5 | Sync wrapper | `sync.py` | S4 | same suite passes on both | S | [x] |
| S6 | Protect helper: `remember_or_rebuild(fact, rebuild)`, bounded attempts | `guard.py` | S3 | succeeds after one rebuild; gives up after N with the last error | S | [x] |
| S7 | Integration tests against a real `baid` (memory adapter) in CI | `python/tests/integration/`, workflow | S4, C4 | 409 in protect and `stale_writes` in shadow, end to end | M | [x] |
| S8 | Package readiness: version, README quick start, sdist and wheel (publishing is the owner's) | `python/` | S5 | `python -m build` works; quick start runs | S | [x] **Done (2026-12-10):** version 0.1.0; README rewritten as the PyPI page with a quick start (`examples/quickstart.py`, run against a real BAiD in both modes by the integration tests); `LICENSE`/`NOTICE` copies in both builds; CI job `sdist and wheel` builds, runs `twine check --strict` and the unit tests from the sdist against the installed wheel; `RELEASING.md` for the owner. **Published 2026-12-10** as `baid-sdk` 0.1.0 (PyPI refused `baid`, too close to `bald`), tag and GitHub release `python-v0.1.0` |
| S9 | SDK 0.1.1, the next SDK release: when nothing answers at `BAID_URL` (connection refused or connect timeout), `BaidUnavailable` says so and asks whether BAiD is running at that URL, instead of only "timed out" (on Windows a closed loopback port times out rather than refusing); other SDK fixes found meanwhile go in the same release | `python/src/baid/client.py`, `sync.py`, `CHANGELOG.md` | S8 | unit tests for refused and connect-timeout messages in both clients; released as 0.1.1 by the owner (`RELEASING.md`) | S | [x] **Built (2026-12-10), released by the owner:** the connection message, and the backoff fix from R5 (owner's OK): past 1 s, wait for expiry only when the same reservation blocks again (`backoff(attempt, previous)`; ADR-017 amended); Neo4j demo with 50 agents 63-92 s -> 8-9 s, 0 lost; a dead agent still blocks teammates until expiry (crash run: 30.1 s, 0 lost) |

### I: integrations

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| I0 | Decide how BAiD reaches the store | ADR-014 | — | decided: ledger for wrappers, proxy for HTTP/MCP | S | [x] |
| I1 | LangGraph `BaseStore` wrapper (`baid[langgraph]` extra): wraps the team's store, entity ids from namespace and key, reports reads and writes through C5, falls back and counts unguarded writes when BAiD is unreachable | `python/src/baid/langgraph.py`, tests | C5, S4, S0 | LangGraph's store tests pass on the wrapper; a stale write shows in shadow | L | [x] |
| I2 | TG5 Postgres adapter for the proxy path | `adapters/src/postgres.rs`, compose, `contract.yml` | a team asks | deferred | L | deferred |
| I3 | Example: five LangGraph agents on one store, stale writes shown | `python/examples/` | I1 | runs in under a minute | M | [x] |
| I4 | Fallback test: BAiD stopped, the wrapper keeps writing, unguarded count rises | `python/tests/integration/` | I1, S7 | test stops the server mid-run | S | [x] |
| I5 | Wrappers reserve on check (ADR-017): clients get `reserve` and `release`; `StaleWrite.pending`/`assumed`/`expires_in_ms`, `StaleWriteError.pending` and `backoff(attempt)`; `BaidStore` reserves by default (`reserve=False` to opt out), bounds its store write (`store_timeout`, default 10 s, at most half the reservation's time left), releases when the store call errors, raises `TimeoutError` without releasing on timeout (`stats.store_timeouts`); shadow warning names assumed writes; example backs off on `pending`; `python/CHANGELOG.md` started, the default change in the release notes; README tables re-measured | `python/`, `python/examples/` | C7 | `langgraph_team.py` protect: 0 lost in six runs each at `--think-ms` 0, 40 and 400, recording refusals (pending among them), max refusals and longest wait per update, give-ups and time; one run with an agent killed between check and store write, session left open: 0 lost, teammates' blocked time recorded; live tests: teammate refused with `pending` while a wrapper is held, an expired reservation reported `assumed`, a timed-out store write keeps its reservation. **Done (2026-12-09):** 0 lost in all 18 protect runs (refusals, pending, worst update and time per think time in ADR-017 and `python/examples/README.md`); killed agent: 0 lost, teammates blocked 30.1 s at the default `reservation_ttl`; 4 live tests (plus a released store failure); a reserving check is retried only when BAiD never got it | M | [x] |

### P: product

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | TG6 audit report v0 (ADR-016): append-only per-tenant event log on the BAiD host, admin export, report of stale and unchecked writes per day by entity and session | `server`, `session`, admin API | C2, C3 | report from a demo run matches the demo's ground truth | L | [x] |
| P2 | TG4 stale reads across several entities | — | — | built in PR #17 | — | [x] in #17 |
| P3 | MCP server (T32, ADR-019): recall and remember tools, a short note when a write was stale | `crates/mcp`, `server` | C1, D1 | stdio bridge works from an MCP client | L | [x] stdio; `/mcp` over Streamable HTTP (T32) |
| P4 | Stale-write overhead benchmark: added p50/p99 per call, memory per session, 5 and 50 agents; proxy and wrapper mode separately | `examples/guard_overhead.rs` (new; `guard_demo.rs` measures lost updates) | R5, C5 | numbers in `docs/demo-neo4j.md` | M | [x] **Done (2026-12-14):** the three modes run side by side, in process and over loopback HTTP; proxy: about 20 to 35 µs per `remember` in process (25 to 110 µs over HTTP), nothing measurable on `recall` or on Neo4j; wrapper: the round trips themselves (about 0.6 ms per read, 2 ms per write over loopback), of which the guard's work is about 50 µs per write; p99 tail at 50 agents in process, most likely the tenant's ledger lock; memory about 300 bytes per session plus 65 to 85 per entity seen, at most about 330 KB per session |
| P5 | "why" and "undo": design only (needs write history the ledger doesn't keep) | ADR draft | P1 | draft for the owner | M | [x] ADR-020 accepted (2026-12-15): delete with a dry run, admin only, refuse on later writes built on it unless forced, memory only (disk opt-in), no wrapper undo, MCP `why` only |
| P6 | Write history (ADR-020 part 1): one record per applied write in memory per tenant, `history_max_records` per tenant (default 65,536, 0 off), oldest evicted first, `[audit] writes` opt-in, `baid_history_records`/`_bytes`/`_evictions_total` | `session`, `server`, `core` config | P5 | records match the ledger in tests; P4 benchmark reports time per write and memory at the default cap | M | [x] built in #111; measured 2026-12-16: +10 to 13 µs per `remember` in process (12 to 25 over HTTP), +13 to 20 µs per wrapper write, 0 on `recall`; 580 bytes per record, 36 MiB at the default cap (51 MiB before sorted deques replaced the B-trees) |
| P7 | Why (ADR-020 part 2): `GET /v1/entities/{entity}/history`, `GET /v1/writes/{seq}` in `api/openapi.yaml`; SDK `why`/`write`; MCP `why` tool; `complete` false after eviction | `server`, `api`, `python`, `mcp` | P6 | contract tests pass; eviction test marks the chain incomplete | M | [x] built: both routes, `EntityHistory`/`WriteRecord` schemas, SDK `why`/`write`, MCP `why` (read-only); `tests/why.rs`, contract and SDK tests |
| P8 | Undo (ADR-020 part 3): `POST /undo/{tenant}` on the admin listener with `dry_run` and `force`; `Backend::item`/`retract` on memory, Neo4j and S3; `undo_conflict` (dependents, history_incomplete, write_in_flight), `not_supported`; `baid_undos_total{outcome}` | `core`, `adapters`, `server` | P7 | refusal on dependents and after eviction tested, force works; undo brings back a buried fact in the demo | L | [x] built: `Backend::item`/`retract` (memory, Neo4j, S3, behind `retract`), admin `POST /undo/{tenant}`, `baid_undos_total`, `path:"undo"` audit lines (counted as `undos` in the report); `tests/undo.rs`, adapter contract test, `guard_demo --undo` |

### A: memory acceleration (kept; after the safety sessions)

The old phases 3-5 of `docs/build-plan.md`, kept as one track. Detailed decisions G30-G33 for
T19 are in `docs/build-plan.md` on the T19 branch.

| ID | Goal | Touches | Depends on | Done when | Size | State |
| --- | --- | --- | --- | --- | --- | --- |
| A1 | T19: finish trace replay mode `off` from the T19 branch (`ReplayArgs`, `replay_cmd`, `report_cmd`) and publish a baseline | `crates/memharness`, `bench/traces/` | patch (b) | `just check` green; one `small` replay report per locality profile | M | [x] four real-time Neo4j profiles in `bench/reports/` |
| A2 | T20: replay mode `cache-only` (BAiD's cache against `off`) | `crates/memharness` | A1 | report shows memory wait and accuracy against `off` | M | [x] paired replay and Lean verification |
| A3 | T21: telemetry (metrics, `/metrics`, tracing, OTLP) | `crates/telemetry`, `server` | C3 (its first slice) | every counter exported; dashboards read them | M | [x] Prometheus, operation spans, OTLP/gRPC and engine dashboard |
| A4 | T22-T26: session window and think time, neighbour predictor, executor with deadlines, budget governor, speculative entries | `session`, `predict`, `exec`, `cache` | A2, A3 | prefetch precision and waste measured | L | [x] T22 session window (#122), T23 neighbour predictor (#124), T24 executor (#127, #128), T25 budget governor (#130) and T26 fill outcomes (#141) |
| A5 | T27-T28: batched reads (Bolt `UNWIND`, S3 coalescing); replay mode `prefetch`, target: median memory wait cut by at least 50% on low, medium and high, at most 10% worse on uniform | `adapters`, `memharness` | A4 | report across all four locality profiles | L | [~] T27 reads implemented (#146). [T28 rerun](../bench/reports/t28-rerun/README.md) used 3,424 of 62,123 fills. Uniform passed. Low was 43.34% slower than off. Medium and high cut wait by 13.07% and 17.81%, short of 50%. Sleep affected low and medium. Open (#186). |
| A6 | T29-T31: ranked packing with dedupe and tiktoken counts; transition and popularity predictors; partial hits | `pack`, `predict` | A5 | tokens per task measured against `off` | L | [x] [T29 measured](../bench/reports/t29/README.md) (#166), T30 predictors (#168, #169) and T31 partial hits (#171, #172, #173) |
| A7 | T36: NVMe tier | `cache` | A2 | hit rate and latency with the disk tier | M | [~] Tested mixed replay and a read-only working set larger than RAM. See [configuration and hit counter](../README.md#optional-nvme-cache). Performance acceptance is open (T36 in `build-plan.md`). |

## What runs in parallel, what blocks

```text
R1 (a) + R3          -> fork main green; upstream PRs for each
C1 into #16          -> #17 rebased -> docs patch -> R4 -> D4, D5, R5, R6
C1                   -> S2 -> S3 -> S4 -> S5 -> S8
S3                   -> S6
S1                   -> S2
#17 merged           -> C2 -> C5 -> I1 -> I3, I4
C2 + C3              -> P1
sessions 2-3 done    -> A1 -> A2 -> A4 -> A5 -> A6
C3                   -> A3
```

- Can start now, independent: S1, C3, S0.
- Hard blockers: **C1 for the SDK's errors**, **C5 for every wrapper**, **R4 for anything
  that edits `docs/build-plan.md`**.

## Patch stack (session 1 output)

Apply in this order. Paths are under `.notes/patches/`.

| Patch | Base | Content |
| --- | --- | --- |
| `a-g29-bolt.patch` | upstream `main` (`b220aa3`) | G29 fix only |
| `b-t19-parked.patch` | `b220aa3` + (a) | trace generator, replay, purge, two CI fixes, `docs/handoff-t19-replay.md` |
| `r3-url-2.5.9.patch` | any of the branches | `Cargo.lock` only |
| `c1-pr16-retryable.patch` | #16 head (`bcb27b4`) | amend #16 |
| `c1-pr17-after-rebase.patch` | #17 head (`96dcd6f`) | what #17's error.rs and openapi.yaml look like after rebasing on the amended #16 |
| `docs-session1.patch` | #17 head | naming sweep, ADR-013, ADR-014, README, fail-open fixes, this plan |

## Recommended order for the next three sessions

**Session 1 (2026-11-28): done.** Naming sweep, R1-R3, C1, ADR-013, ADR-014, the README and
fail-open fixes, this plan (merged in #20 and #24).

**Session 2 (2026-11-28/29): done.** C2 (#22), C4 (#26), C3 (#28), D4 and D5. The contract the
SDK builds on is fixed: `stale_write` 409 with `retryable: false`, `stale_writes`,
`stale_reads`, `unchecked`.

**Session 3: SDK client.** S0, S1, S2, S3, S4, S5, S6 if time allows. Stop point: an
installable `baid` package with sessions, typed errors and the protect helper, tested against
a mock.

After that: C5, then I1, I3, I4, then P1. Since 2026-12-03: I3, then S7, C6 (ADR only), I4. After C6 is accepted: C7 (openapi diff first), then C8 and I5. Then S8, R5, P1, P3.

## Appendix: splitting `fa5469f`

**(a) G29 Bolt fix**, about 1,400 lines; one PR with the size explained.

- `crates/adapters/src/bolt.rs`: everything except the `#[cfg(feature = "harness")]` block
  (`PURGE_BATCH` … `one_count`, about 110 lines after `query_batch`).
- `crates/adapters/Cargo.toml`: tokio `rt`, dev `net` (not `[features] harness`).
- `crates/adapters/src/registry.rs`, `tests/contract.rs`, `tests/bolt_fresh_schema.rs`,
  `crates/memharness/src/main.rs` (the Bolt call in `load_cmd` only):
  `..BoltConfig::new(url)`.
- `crates/adapters/tests/bolt_live.rs`: all.
- `crates/memharness/tests/live.rs`: all; `crates/memharness/Cargo.toml`: dev `neo4rs`;
  `Cargo.lock`: the matching line.
- `deploy/docker-compose.yml`, `deploy/README.md`: `db.transaction.timeout`.
- `docs/build-plan.md`: status line, the neo4rs follow-up, G18 and G29 rows.

**(b) T19, on its own branch until track A.** Purge (`adapters/src/purge.rs`, the harness blocks in `bolt.rs` and
`s3.rs`, the S3 `idempotency_key` field, `[features] harness`, `lib.rs` exports, xtask
restriction checks, `tests/purge.rs`), the trace generator (`trace.rs`, `tracegen.rs`,
`rng.rs`, `datagen.rs`, `tests/tracegen.rs`), replay and report (`replay.rs`, `report.rs`,
`stats.rs`, `lib.rs`, the rest of `main.rs`, `core/src/tokens.rs`, `pack/src/lib.rs`),
G30-G33 in `docs/build-plan.md`, the two 2026-11-28 CI fixes, and the hand-off note. Still
missing: `ReplayArgs`, `replay_cmd`, `report_cmd` (`docs/handoff-t19-replay.md`).
