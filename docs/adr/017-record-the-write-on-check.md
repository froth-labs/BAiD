# ADR-017: Record the write on check: a reservation closes the wrapper's check-to-report window

## Context

In wrapper mode (ADR-014) a write takes three steps: the wrapper asks BAiD to check it
(`POST /v1/ledger/check`), writes the team's store, then reports the write
(`POST /v1/ledger/writes`). BAiD learns that the entity changed only at the third step. Two
agents that read the same version and write it at about the same time both pass the check
if both checks run before either report arrives:

```text
A: read v1 ─ check ✓ ─────────── write store ─ report
B: read v1 ───────── check ✓ ─────────────────────────── write store ─ report   (A's line lost)
```

Each check sees no newer write, because none has been reported yet. The window is the
wrapper's store write plus one round trip to BAiD, a few milliseconds, and the faster the
agents, the more falls into it:

- `python/examples/langgraph_team.py` in protect mode (5 agents, 3 tasks, 100 updates,
  2026-12-03): with think times of 0 to 400 ms, 2 to 7 updates are lost; with 0 to 40 ms,
  **19 to 32 are lost** over six runs, against 44 to 47 with no BAiD at all. Protect stops
  about half. Each remaining loss traced in I3 was two checks answered before either
  write was reported.
- Shadow mode misses the same writes. While building the I4 test, five agents in lockstep
  (read, wait 2 ms, write) on three keys got no stale writes reported at all: every check
  ran before any write was reported.

This is the main gap left in protect mode (plan decision 13). Three ways to close it were
considered.

1. **Version tokens checked at report time.** The check returns the version it checked
   against; the report sends it back and BAiD compares. By then the write is in the store:
   BAiD can say a teammate's change was lost but cannot stop it. LangGraph's `BaseStore` has
   no undo, and undoing a write races with the next one. Tokens make shadow more precise but
   leave protect where it is.
2. **Compare-and-set in the store.** The store applies the write only if the row is still at
   the version read. This closes the window completely, including for search results, but
   `BaseStore.put` has no condition, so it is per store, not per framework. For Postgres it
   is the in-transaction check ADR-014 lists as future work (ADR-018, not written).
3. **Record the write when it is checked.** The check that lets a write through also tells
   the ledger the write is coming, so the next check on that entity finds it, before the
   store is written.

## Decision

Option 3. A check can **reserve** the write it lets through. The ledger then treats the
reserved entities as written by that session from the moment of the check, and the
wrapper's report confirms the reservation. This ADR covers wrapper mode only.

### API, opt-in (additive to `api/openapi.yaml`)

- `POST /v1/ledger/check` takes `reserve: true`. If the check lets the write through
  (always in shadow, when nothing is stale in protect) BAiD reserves it and returns
  `reservation`: its `id` and `expires_in_ms`, the time it has left. A refused check
  reserves nothing. Without `reserve`, a check behaves as today and records nothing, so a
  check made only to ask stays harmless.
- `POST /v1/ledger/writes` takes the optional `reservation` (the id). The report is recorded
  exactly as today (a new write number, cache invalidation, read-your-writes floor,
  unchecked entities counted, ADR-012) and confirms the reservation. A report naming a
  reservation that ended without a report (released or expired, so assumed), or one BAiD
  does not know (another session's, forgotten, lost in a restart), is recorded the same way
  and counted as a late report. A report naming a reservation this session has already
  reported is a retry whose answer was lost: answered 204, counted as a duplicate, and
  nothing is recorded again (below).
- `POST /v1/ledger/release` (`session_id`, `reservation`) → 204: the store write failed. An
  unknown or already ended reservation is not an error, so a release can be retried.
- Findings (`stale_writes`, `stale_reads`, the 409 body) say what kind of write they are
  stale against. Both fields are left out for a confirmed write:
  - `pending: true` with `expires_in_ms`: a reservation not yet confirmed. The teammate's
    write has not reached the store yet. The agent can back off for a bounded time instead
    of re-reading at once, or against a crashed agent's reservation, over and over.
  - `assumed: true`: a reservation that ended without a report (below).

### What a reservation means to the ledger

- **For checks.** Reserving gives the entities a write number from the tenant's sequence
  (ADR-011) with the reserving session as their newest writer, as a reported write would.
  Another session's check then finds them stale (refused in protect, reported in shadow),
  marked `pending`. The check and the reservation are one step: a lock per tenant around
  them, so two checks on one entity cannot both pass. A read report takes its number under
  the same lock, so it never gets a reservation's number without seeing the reservation.
  The same session's later writes are never stale against its own reservation.
- **For reads.** While a reservation is pending, another session's read of its entities is
  recorded as seen only up to just *below* the reservation's number, even if the read
  arrives later. Without this, a teammate refused because of the pending write would read
  the store again before the write lands, get the old value, be recorded as having seen
  the new one, and pass its next check: the same loss, one step later. With it, the
  teammate is refused until a read made after the reservation ended. A read made between
  the store write and its report did see the change and is refused once more anyway, the
  same kind of over-report shadow has today. Reads of entities without a pending
  reservation are recorded as today.
- **How it ends.** A reservation ends in one of three ways:
  - **Report** (the normal case): confirmed, recorded as a write as above.
  - **Release**: the wrapper's store call returned an error.
  - **Expiry**: no report or release within the tenant's `reservation_ttl`.

  Ending a session (`DELETE /v1/sessions/{id}`) does not end its reservations, and neither
  does dropping it as idle: they run to their expiry. This is deliberate. A wrapper can end
  its session with a reservation pending only after a store call that timed out (below),
  and that write may still land; ending the reservation then would stop holding teammates'
  reads while it can still land, the loss this ADR closes. A crashed process never ends its
  session at all, so ending reservations with the session would not cover it either. The
  cost is bounded by the TTL: a dead session's reservation blocks teammates' writes to its
  entities for at most `reservation_ttl` after its check (30 s by default, 10 min at the
  most), then it is an assumed write. A teammate backing off with `backoff()` gets through
  within about `reservation_ttl` plus 1.3 s.
- **Unreported means assumed.** After a release or an expiry the entities keep the reserved
  number as their newest write, marked **assumed** instead of confirmed, and reads stop
  being held back. BAiD does not restore the previous writer. A store call that raised (a
  timeout after the commit, for example) may still have written. A reservation that
  expires usually means the report was lost after the write. Assuming the write happened
  costs a teammate who read the old version one needless refusal and re-read. Restoring
  the previous writer would reopen the loss whenever the write landed and only its report
  was lost. Assumed writes stay visible:
  - findings against them carry `assumed: true`, so shadow mode reports a stale write
    against an assumed write as such, in the response, the SDK's warning and BAiD's log;
  - `/metrics` counts reservations by how they ended
    (`baid_reservations_ended_total{source,ending="confirmed|released|expired"}`) and
    counts late reports (`baid_late_reports_total`), along with reservations made
    (`baid_reservations_total{source}`), checks that could not reserve
    (`baid_reservations_skipped_total{source}`) and retried reports
    (`baid_duplicate_reports_total`). `source` is `wrapper` for a store wrapper's check
    and `proxy` for a `remember`'s own reservation (C8, "Proxy mode"), so the wrapper
    series keep the meaning they had before C8;
  - a late report turns the assumed write into a confirmed one with a new write number.
- **Retried reports.** A wrapper whose report's answer was lost sends it again. BAiD
  remembers each ended reservation (its id, its session, and whether it was reported) for
  twice `reservation_ttl` after it ended. A report naming one this session already
  reported, on time or late, is a duplicate: answered 204, counted, and not recorded again,
  so the write keeps its number and teammates who read it since are not refused. Only the
  reporting session's own reports count: another session naming the id is late. Past that
  time, or once the record is full, a retried report is late, as for an unknown id.
- **Timeout.** `reservation_ttl` is a per-tenant setting in `baid.toml`, default `30s`,
  bounded to `1s` to `10m` like the other durations there.
- **Bounds.** One record per pending reservation, gone when it ends. At most 4,096 pending
  entities per tenant (like `MAX_SEEN_PER_SESSION`). Past that, the check answers without
  reserving, with no `reservation`, and the write is reported plainly as today. Ended
  reservations are remembered for twice `reservation_ttl`, at most 16,384 per tenant; past
  that the oldest is forgotten early.
- **Failure.** Reservations live in the ledger and are best effort like it (ADR-012). If
  reserving fails, the check answers as today with no `reservation`. Never a reason for
  cache bypass.

### SDK

- **The store wrappers reserve by default.** This changes behaviour for anyone using
  `BaidStore` today. Their writes now hold teammates' writes to the same entities until
  reported, and teammates see `pending` refusals they did not see before. The SDK
  changelog (`python/CHANGELOG.md`, started by I5) and the release notes state this. A
  constructor flag (`reserve=False`) restores today's behaviour. The plain clients expose
  `reserve` on `check_write` and add `release`.
- **Store-write timeout.** After a reservation, the wrapper bounds its own store write.
  The bound is its `store_timeout` (default 10 s), and never more than half the
  `expires_in_ms` the check returned. If the store call returns an error in time, the
  wrapper releases and re-raises. If the timeout hits, it raises `TimeoutError` and does
  **not** release. The write may still be in flight, and releasing would stop holding
  teammates' reads while it can still land. The reservation then runs to expiry, so a
  write that lands late is still covered for at least the other half of its life. Such
  timeouts are counted in `stats.store_timeouts`.
- **Backoff on `pending`.** The SDK still never retries a refusal on its own (ADR-015).
  `StaleWriteError` gains `pending` (every finding is pending) and `backoff(attempt)`, the
  wait before the caller re-reads and tries again:
  - Not pending: zero, re-read at once.
  - Pending: a jittered wait starting at 10 ms and doubling each attempt, up to 1 s.
  - From then on (about 1.3 s of waits in all), `backoff(attempt, previous)` waits until
    the longest `expires_in_ms` among the findings has passed only if the same reservation
    (entity and write number, still pending) refused the previous attempt too: its holder
    has had over half a second to write and most likely stopped. Otherwise each refusal
    is a different teammate's write, which lands in a moment, and the wait stays between
    0.5 and 1 s.

  Amended 2026-12-10 (S9, SDK 0.1.1). The first rule waited for expiry at that point
  whatever the reservation. In the Neo4j demo (R5) under contention every holder was
  alive, yet one update would hit the step and wait the full `reservation_ttl` (30 s):
  2 of 3 runs with 5 agents took 32 s instead of 3 s, and runs with 50 agents 63 to 92 s.
  With `previous` they take 3.3 to 4.8 s and 8 to 9 s, with no update lost. The cost: more
  updates use up their tries under heavy contention (65 to 69 of 500 instead of 16 to 17 on
  Neo4j with 50 agents on 5 tasks, 10 tries each). An agent that died still blocks its
  teammates until expiry, as before (the LangGraph example's `--crash-at`: blocked
  30.1 s, 0 lost).

  A wrapper user's retry loop calls it, and the example does.

### Proxy mode

Built in C8. In proxy mode BAiD makes the write itself (`remember`): it checks, calls the
backend, then records the write. The check and the backend call were not serialised per
entity: a test that holds one `remember` inside its backend call shows a teammate's
`remember` on the same entity passing its check on the same version, and a wrapper's
check too (`crates/server/tests/proxy_race.rs`). That is the window ADR-012 measured: 23 of
484 losses in the Neo4j demo.

C8 closes it inside the engine, with no API change: a `remember` reserves its write the way
a wrapper's check does, under the tenant's lock, for the length of its backend call.

- Teammates' checks, through `remember` or the ledger API, find the write `pending` until
  it is recorded; protect refuses them, shadow reports them. Their reads meanwhile are
  held below it, as for a wrapper's reservation.
- The reservation lasts the tenant's `reservation_ttl` or its backend timeout (plus the
  engine's margin), whichever is longer, so it outlives the backend call.
- It ends confirmed when the write is recorded: on the backend's acknowledgement, or on a
  failure that may have applied it (a timeout, a dropped connection), which BAiD already
  treated as written. A rejection was certainly not applied, but the reservation is
  released and leaves an assumed write, the rule for every reservation: teammates who read
  before it re-read once. BAiD does not restore the previous newest writer on a rejection
  (owner, 2026-12-09): the cost is the safe one this ADR already accepts (a needless
  refusal and one re-read), and rolling the entity back could undo a teammate's write
  recorded in between. Rejected `remember` calls are counted
  (`baid_remembers_rejected_total`, with the guard on or off) and the reservations they
  released are `baid_reservations_ended_total{source="proxy",ending="released"}`; if
  the count shows rejections are common, restoring is reconsidered.
- A request dropped during its backend call (a client that hung up) used to leave a write
  that may have landed unrecorded. Its reservation now stands for it: it has already
  invalidated BAiD's cached results and holds teammates' reads until it expires, then
  stays an assumed write.
- Cost: two write numbers per `remember` instead of one (one at the reservation, one
  when the write is recorded), one reservation each, and the tenant's lock around the
  check. Write numbers are only ever compared, never counted, so the gaps mean nothing;
  clients see them only as a finding's `latest`. The reservations are counted apart from the wrappers'
  (`source="proxy"` on `baid_reservations_total`, `baid_reservations_skipped_total` and
  `baid_reservations_ended_total`). Nothing is reserved with the guard off, for a
  `remember` naming no entities, or once the tenant's pending limit is reached (the write
  then goes ahead unreserved, as before). Entities the backend links to the write that
  the client did not name are recorded, not reserved.

C8 and its follow-up address three races for proxy sessions that read through `/v1/recall` in a
tenant whose wrappers reserve. The first two have regressions in `crates/server/tests/mixed_tenant.rs`.

- *A recall's read was recorded outside the tenant's lock.* Reserving takes the entities'
  write number and then records the reservation, both under the lock. A recall that read
  the new number and recorded its read between the two steps counted as having seen a
  write not yet in the store, and its next `remember` passed. A recall now records its
  read under the lock, so the reservation is recorded by then and the read is held below
  it.
- *A result cached while a reservation was pending outlived it.* A load that started after
  the reservation took its number was cached as including the reserved write, though it
  read the backend before that write landed. If the reservation then ended without a report
  (released, or expired after the write landed), nothing invalidated it: the proxy was
  served the old version as a hit, counted as having seen the write, and overwrote it.
  A load now takes its write number under the lock, capped just below the lowest
  reservation pending in the tenant. A result read while a reservation is pending is then
  invalid for every entity the reservation stamped, and is never cached as current for
  them. Results that depend on none of the reserved entities stay valid; nothing changes
  in a tenant without pending reservations.
- *The direct reply can outlive the reservation.* A proxy reads the old ticket while
  the wrapper's write is pending. The write lands, its report is lost and the
  reservation expires before the reply is packed. The old engine refused to cache
  that result but credited the session with seeing the assumed write. Its next
  protected `remember` passed. Releasing after an ambiguous store error has the same
  effect. Each backend load now carries its initial write number and sorted list
  of active reservation numbers through to packing, including in cache bypass.
  The ledger caps an entity's read below its newest writer if that write was pending
  at the start. A pending write to some other entity leaves its read unchanged.
  This borrows the active-transaction list from
  [PostgreSQL snapshots](https://www.postgresql.org/docs/14/functions-info.html#FUNCTIONS-PG-SNAPSHOT).
  It adds no store transaction or lock across I/O. The list is kept only for an
  in-flight load and has at most 4,096 numbers under the existing tenant limit.

The `reservation_read_schedules` Rust test gates the reply after the backend reads.
It exercises all ten orderings of the reader's two steps and the wrapper's three
steps, for release, expiry and confirmation. This approach draws on the
[CHESS paper on deterministic scheduling](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/osdi2008-CHESS.pdf).
The Lean model checks the write-number rule and compares its predictions with the
actual Rust verdicts and payloads. Run from the repository root with Lean 4.8.0.

```sh
cargo test -p server --test singleflight reservation_read_schedules -- --nocapture > recall-view.log
lean --run crates/server/tests/lean/RecallView.lean recall-view.log
```

## Consequences

- **Protect closes the window for key reads.** With an atomic check-and-reserve, of two
  writes on one entity whose sessions saw the same version, the second to check is refused,
  whatever the order of the store writes and reports. A session passes only on a view made
  after the other's write ended. The LangGraph example reads with `get`, which the wrapper
  reports before reading the store (ADR-012), so the target is **no lost updates** at any
  think time.
- **No extra round trip on the happy path.** Check, write, report as today; the id rides on
  the check's answer and on the report. Release costs one call, only when the store write
  fails.
- **Reservations cost cache misses, accepted.** Reserving takes a write number for the
  entities, so BAiD's cached recall results that depend on them are evicted at the check,
  as a report evicts them, and reload from the backend on their next recall. That is one
  load per result per write, earlier than without a reservation, plus extra ones: a result
  reloaded while the reservation is pending is not cached as current for its entities
  (since C8, "Proxy mode"), and a reservation released or expired without a write evicts
  results that were still correct.
  Only recalls use BAiD's cache (proxy mode); readers through a store wrapper read their
  store. `/metrics` counts the results a reservation evicted
  (`baid_reservation_evictions_total`), so the reloads it causes are visible beside the
  reservations made. Results the entity index no longer tracks (past its per-entity bound)
  are still refused on read but not counted.
- **Writers of one entity are briefly serialised, with a bound.** A teammate's write is
  refused until the reservation ends. Normally that takes one store write plus one round
  trip. It is never longer than `reservation_ttl` after the check, whether the writer
  crashed, timed out or lost its report. An agent backing off with `backoff()` is
  therefore through at most about `reservation_ttl` plus 1.3 s of backoff after the
  blocking reservation was made. The exception is another session's write getting in
  first, and then each further refusal is a teammate's write landing. The team keeps
  making progress. One agent can still lose repeatedly under heavy contention, which the
  caller's retry limit bounds and the measurement below records. Agents that write the
  same entity many times a second see more refusals than today. That is the trade protect
  makes.
- **A phantom costs a re-read, never a lost update.** A reservation whose write never
  happened makes teammates who read the old version re-read once, and shows up as an
  assumed write. A wrapper that crashes between check and write holds the entity for up to
  `reservation_ttl`. Teammates' writes to it are refused with `pending` until then.
- **Unreported writes become visible.** Today a write applied but never reported (BAiD
  unreachable after the store write) is invisible to the ledger (ADR-014). With a
  reservation it was recorded at the check and becomes an assumed write on expiry. It is
  still counted as unguarded by the SDK (ADR-015), since its report failed.
- **Shadow gets the same precision.** In shadow, the second writer's check finds the first
  writer's reservation and reports the stale write, instead of missing it.
- **The API grows by one endpoint, two optional request fields and optional response
  fields** (`reservation` on the check answer; `pending`, `assumed`, `expires_in_ms` on
  findings). Clients that do not send `reserve` see no change except `assumed` on findings
  against other sessions' assumed writes.
- **How it is accepted.** The build (C7 server and contract, I5 SDK) reruns the example
  against a real BAiD with the flags of the 2026-12-03 runs, six protect runs each at
  `--think-ms` 0, 40 and 400. Before:

  | `--think-ms` | Updates lost | Refused | Time |
  | --- | --- | --- | --- |
  | 400 | 2 to 7 | 58 to 76 | 10 to 12 s |
  | 40 | 19 to 32 | 27 to 43 | 4.5 s |

  After: 0 lost in every run. Each run also records:
  - total refusals, and how many were `pending`;
  - the most refusals any single update took, and its longest wait;
  - give-ups (`--tries 10`) and run time.

  So the cost and the worst case are visible, not just totals. One more run kills an agent
  between its check and its store write, leaving its session open as a crashed process
  would, at the default `reservation_ttl`. It records lost updates (target 0), how long
  teammates were blocked on that task (expected just over `reservation_ttl`), their
  refusals meanwhile, and the `expired` counter. The integration suite (S7) gets tests
  that:
  - hold one wrapper between its check and its store write and show the teammate refused
    with `pending`;
  - let a reservation expire and show the write reported as `assumed`;
  - time out a store write and show the reservation kept until expiry.

  Measured in I5 (2026-12-09, release build, same flags, details in
  `python/examples/README.md`): 0 lost in all 18 protect runs.

  | `--think-ms` | Updates lost | Refused (pending) | Worst update | Give-ups | Time |
  | --- | --- | --- | --- | --- | --- |
  | 400 | 0 | 70 to 83 (7 to 16) | 4 to 7 refusals, 0.8 to 2.1 s | 0 | 10 to 13 s |
  | 40 | 0 | 56 to 84 (28 to 48) | 5 to 9 refusals, 0.2 to 0.6 s | 0 | 3 to 5 s |
  | 0 | 0 | 60 to 96 (26 to 43) | 5 to 10 refusals, 0.3 to 0.8 s | 1 in one run | 4 to 6 s |

  The killed-agent run (400 ms, `reservation_ttl` 30 s): 0 lost; teammates blocked on the
  task for 30.1 s and refused 38 times meanwhile; `expired` up by one; two of their updates
  gave up after 10 refusals. The four integration tests above pass against a real BAiD.
- ADR-014 is amended, not superseded: the ledger-only API stands, and its "wider window" is
  closed for key reads when the wrapper reserves. ADR-012's limit on two checks before
  either write is recorded applies in wrapper mode only to writes made without a
  reservation, and in proxy mode (since C8) only with the guard off or past the pending
  limit.

## What it doesn't fix

- Search results are reported as read only after the store returns them (ADR-012), so a
  write reported in between still counts as seen. Closing that needs compare-and-set in
  the store (ADR-018).
- A write that lands after its reservation expired lands on reads no longer held back.
  The wrapper's store-write timeout leaves at least half the reservation's life as
  margin, but a sync store call cannot be cancelled. A call abandoned at its timeout
  that completes even later is not covered. A late report counts it, so it shows on
  `/metrics`.
- Writes that bypass the wrapper, or are made while BAiD is unreachable, are not reserved.
- Reservations are in process memory like the rest of the ledger: lost on restart, one
  BAiD per tenant (ADR-012).
- A `remember` the backend rejected leaves an assumed write like any released reservation,
  though it was certainly not applied: a teammate who read before it is refused (or, in
  shadow, reported) once, and re-reads. Restoring the previous writer was not built
  ("Proxy mode"); `baid_remembers_rejected_total` shows how often this happens.

## Status

Accepted (2026-12-06). Amends ADR-014. Proposed on 2026-12-05 and built in C7 (server and
contract) and I5 (2026-12-09, the SDK: wrappers reserve by default, `backoff()`, the
store-write bound; measured above). This text matches the build: session end leaves reservations
to expire, a late report turns an assumed write into a confirmed one, and a retried report
is a duplicate, not a late report. C8 (2026-12-07) added "Proxy mode": `remember` reserves
its own write, and recalls take the tenant's lock to number their loads and record their
reads. The C8 follow-up (2026-12-09) split the reservation counters by `source` and added
`baid_remembers_rejected_total`; a rejected `remember` keeps its assumed write. S9
(2026-12-10, SDK 0.1.1) amended the backoff: past 1 s it waits for expiry only when the same
reservation blocks again ("Backoff on `pending`").
