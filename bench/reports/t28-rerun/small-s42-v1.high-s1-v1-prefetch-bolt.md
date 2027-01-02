# small-s42-v1.high-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T06:34:34.160194Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.high-s1-v1` (blake3 `0348f88747295590`) |
| profile | `high` v1: accounts Popularity, repeat 40, neighbour 50, account 10, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.35 |
| client: transport | loopback HTTP |
| client: BAiD executable blake3 | 5fa2452285adc36f12126d7a3e3629bf1f5df88c7e7de5587722ac66cea63b38 |
| client: RAM / TTL per tenant | 256 MiB / 300 s |
| client: backend timeout | 30 s |

## Cache responses

| measured run | hits | partials | misses |
|---|---|---|---|
| 1 | 471 | 246 | 1819 |
| 2 | 471 | 263 | 1802 |
| 3 | 475 | 262 | 1799 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 5095 | 5087 | 343 | 3828 | 916 |
| 2 | 5129 | 5122 | 360 | 3849 | 913 |
| 3 | 5103 | 5090 | 362 | 3811 | 917 |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 214.6 ms | 212.1 ms – 218.5 ms | 214.6 ms, 218.5 ms, 212.1 ms |
| memory wait per task, p95 | 384.4 ms | 383.0 ms – 396.0 ms | 396.0 ms, 384.4 ms, 383.0 ms |
| memory wait per task, mean | 228.6 ms | 226.4 ms – 230.6 ms | 228.6 ms, 230.6 ms, 226.4 ms |
| recall wait per task, p50 | 191.5 ms | 184.4 ms – 192.4 ms | 191.5 ms, 192.4 ms, 184.4 ms |
| recall wait per task, p95 | 364.1 ms | 357.1 ms – 367.5 ms | 367.5 ms, 364.1 ms, 357.1 ms |
| recall wait per task, mean | 204.6 ms | 202.7 ms – 206.9 ms | 204.6 ms, 206.9 ms, 202.7 ms |
| tokens per task, p50 | 4030 | 4030 – 4030 | 4030, 4030, 4030 |
| tokens per task, p95 | 9639 | 9639 – 9639 | 9639, 9639, 9639 |
| tokens per task, mean | 4494 | 4494 – 4495 | 4494, 4495, 4494 |
| recall latency, p50 | 21.9 ms | 21.7 ms – 22.0 ms | 22.0 ms, 21.9 ms, 21.7 ms |
| recall latency, p95 | 55.9 ms | 54.6 ms – 56.0 ms | 55.9 ms, 56.0 ms, 54.6 ms |
| recall latency, p99 | 82.2 ms | 79.1 ms – 85.9 ms | 85.9 ms, 82.2 ms, 79.1 ms |
| remember latency, p50 | 10.2 ms | 9.9 ms – 10.5 ms | 10.5 ms, 9.9 ms, 10.2 ms |
| remember latency, p95 | 24.4 ms | 24.0 ms – 24.7 ms | 24.7 ms, 24.0 ms, 24.4 ms |
| remember latency, p99 | 40.6 ms | 35.7 ms – 42.3 ms | 40.6 ms, 42.3 ms, 35.7 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 203.2 ms / 385.9 ms | 21.2 ms / 51.3 ms / 70.9 ms | 4030 | 211531.8 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 214.6 ms / 396.0 ms | 22.0 ms / 55.9 ms / 85.9 ms | 4030 | 211614.8 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 218.5 ms / 384.4 ms | 21.9 ms / 56.0 ms / 82.2 ms | 4030 | 211663.8 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 212.1 ms / 383.0 ms | 21.7 ms / 54.6 ms / 79.1 ms | 4030 | 211501.0 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 57 |
| run 1 | 578 | 578 | 106 |
| run 2 | 578 | 578 | 110 |
| run 3 | 578 | 578 | 114 |
| end | 578 | 578 | 111 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
