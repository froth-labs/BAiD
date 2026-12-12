# ADR-012: Report stale writes between sessions, shadow mode first

## Context

When several agents share one memory, an agent can `remember` something about an entity
that a teammate changed after this agent last read it. Nothing tells it: the write lands,
and the newer change is quietly built on or contradicted. Developers report this in public
(one test of 5 agents on one repo lost about 24% of intended changes; requests for
optimistic locking on the LangGraph store). BAiD already sits on the recall and remember
path and already numbers every write (ADR-011), so it can see this happen without any new
storage.

Refusing such writes would change what agents experience, and teams will not put a new
vendor's layer in charge of their writes before they have seen what it finds. So the first
step only reports.

## Decision

The session tracker keeps a **ledger** per tenant:

- for each session, the write number of the newest version of each entity it has seen: the
  entities it asked about and the ones it was shown on each recall, and those it wrote;
- for each entity, the write number of its newest write through BAiD and which session made
  it.

What a recall counts as seen: for a cache hit (or a stale-if-error answer), the entry's
`loaded_at`, since the write log guarantees none of its entities was written later; for a
load, the tenant's write number when the backend load starts, capped for each entity
whose write was pending then (ADR-017). That second number can be
lower than what the session really saw, so detection may over-report a write as stale; it
never under-reports one it could see.

Before forwarding a `remember`, the engine checks each entity of the fact: if its newest
write is newer than what this session had seen, and another session made it, the write is
**stale** for that entity. In shadow mode the write goes ahead unchanged; the stale entities
are logged (count at `warn`, details at `debug`), counted (`baid_stale_writes_total`) and
returned in the response as `stale_writes`.

The ledger is best effort and outside the correctness path: a tracker failure means "none
found", and never puts a tenant into cache bypass.

## Consequences

- Agents (and the people running them) see when a write was made on an outdated view, with
  which entity and which session changed it, at no cost to the write.
- Not seen: entities the session never read; writes that bypass BAiD; two writes whose checks
  both run before either is recorded (within one backend round trip; closed in C8, see
  below); entities beyond `MAX_SEEN_PER_SESSION` (4,096) for one session.
- Memory: one map per live session (bounded) and one entry per written entity per tenant
  (like the write log). Ending or expiring a session frees its map.
- Per-tenant `guard` setting: `off`, `shadow` (default) or `protect`. Protect (TG3) refuses a
  stale write with `409 stale_write` and the entities that changed, before the backend is
  called; the agent recalls them and retries. If the check fails, the write goes ahead.
- Measured with `guard_demo` (TG2, `docs/demo-neo4j.md`): 50 agents on 5 tasks, shadow
  reported all 482 lost updates with none missed; protect cut lost updates from 484 to 23,
  the rest falling inside the round-trip window above.
- Stale reads (TG4): `remember` takes an optional `based_on`, the entities a fact relied on
  without being about them (the policy a fix follows, the ticket a plan cites). Each is
  checked with the same ledger rule; hits come back in `stale_reads` (shadow, counted in
  `baid_stale_reads_total`) or refuse the write with `stale_write` and `error.stale_reads`
  (protect). An entity in both lists is checked once, as a write. Not seen: what an agent
  relied on but did not name, and entities it never read through BAiD.
- Unchecked writes (C2): an entity another session wrote through BAiD that this session
  never saw (never read, or past `MAX_SEEN_PER_SESSION`) cannot be checked, so a write about
  it may overwrite a teammate's change unreported. In `shadow` and `protect` modes such
  entities come back in `unchecked` (never refused) and are counted
  (`baid_unchecked_writes_total`, `baid_unchecked_entities_total`); a write that names no
  entities is counted as unchecked too. An entity nobody else wrote is not unchecked. Counted
  only once the backend acknowledges the write, so refused and failed writes do not count.
- Where the ledger lives: in the BAiD process's memory, like the write numbers it uses
  (ADR-011). After a restart both start empty, so a stale write whose earlier read happened
  before the restart is not reported; sessions re-establish their view on their next recall.
  Each tenant must be served by one BAiD process: two replicas would keep two ledgers and two
  sets of write numbers, and neither would see the other's writes.
- Protect is a check before the write, not part of the backend's transaction. Two writes
  about the same entity could both pass when both checks ran before either write was
  recorded (within one backend round trip); that is the remainder the demo measures above.
  Since C8 (ADR-017, "Proxy mode") a `remember` reserves its write for the length of its
  backend call, so the second check finds it; the window remains with the guard off or
  when the tenant's pending limit is reached. A store wrapper (ADR-014) widens the window to
  include its own write and its report back, unless its check reserves the write.
- Wrapper mode (ADR-014, the `/v1/ledger/*` endpoints, C5): a store wrapper reports reads,
  checks each write and reports it once applied, with the rules above and the same ledger
  as the proxy path, so the two can share a tenant. Its limits, beyond the proxy's:
  - A reported read counts as seen at BAiD's write number when the *report* arrives, not
    when the store was read. A write another session reports in between counts as seen,
    and a later write on the older view passes unreported. Reporting a read before reading
    the store closes this (it can then only over-report); a wrapper can do that when it
    knows the entities in advance (a key lookup), not for search results.
  - The check-to-write window covers the wrapper's own store write and its report back,
    not one backend round trip (ADR-014), unless the check reserves the write (ADR-017).
  - BAiD sees only what the wrapper reports: a write applied but never reported (BAiD
    unreachable, or a client that bypasses the wrapper) is invisible to every check; the
    SDK counts such writes as unguarded (ADR-015). Detection is also only as precise as the
    entity ids the wrapper derives (for LangGraph, from namespace and key).
  - Unchecked entities (C2) are counted when the write is reported applied, as the proxy
    counts them once the backend acknowledges.
- Next: the audit report (TG6), whose events go in an append-only per-tenant log on the
  BAiD host (decided; to be written up as ADR-016). The TG5 Postgres adapter is deferred.

## Status

Accepted
