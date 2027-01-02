# small-s42-v1.low-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T18:17:05.545715Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.low-s1-v1` (blake3 `28997a3092d4d75d`) |
| profile | `low` v1: accounts Popularity, repeat 10, neighbour 20, account 40, anywhere 30 |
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
| 1 | 112 | 238 | 2186 |
| 2 | 109 | 247 | 2180 |
| 3 | 111 | 228 | 2197 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 5569 | 5562 | 258 | 3882 | 1422 |
| 2 | 5420 | 5391 | 260 | 3781 | 1350 |
| 3 | 5441 | 5410 | 249 | 3749 | 1412 |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 355.6 ms | 220.2 ms – 516.9 ms | 220.2 ms, 355.6 ms, 516.9 ms |
| memory wait per task, p95 | 4101.4 ms | 358.9 ms – 4180.3 ms | 358.9 ms, 4101.4 ms, 4180.3 ms |
| memory wait per task, mean | 1047.2 ms | 230.9 ms – 1138.1 ms | 230.9 ms, 1138.1 ms, 1047.2 ms |
| recall wait per task, p50 | 301.3 ms | 199.8 ms – 391.3 ms | 199.8 ms, 301.3 ms, 391.3 ms |
| recall wait per task, p95 | 3773.7 ms | 345.2 ms – 3902.4 ms | 345.2 ms, 3902.4 ms, 3773.7 ms |
| recall wait per task, mean | 886.8 ms | 211.0 ms – 948.8 ms | 211.0 ms, 948.8 ms, 886.8 ms |
| tokens per task, p50 | 3518 | 3518 – 3518 | 3518, 3518, 3518 |
| tokens per task, p95 | 7512 | 7512 – 7512 | 7512, 7512, 7512 |
| tokens per task, mean | 3881 | 3881 – 3881 | 3881, 3881, 3881 |
| recall latency, p50 | 27.4 ms | 21.9 ms – 30.6 ms | 21.9 ms, 27.4 ms, 30.6 ms |
| recall latency, p95 | 328.8 ms | 49.0 ms – 593.7 ms | 49.0 ms, 593.7 ms, 328.8 ms |
| recall latency, p99 | 1849.3 ms | 74.3 ms – 2432.2 ms | 74.3 ms, 1849.3 ms, 2432.2 ms |
| remember latency, p50 | 11.8 ms | 8.3 ms – 12.8 ms | 8.3 ms, 11.8 ms, 12.8 ms |
| remember latency, p95 | 345.0 ms | 19.9 ms – 389.0 ms | 19.9 ms, 345.0 ms, 389.0 ms |
| remember latency, p99 | 1925.0 ms | 27.5 ms – 2517.8 ms | 27.5 ms, 2517.8 ms, 1925.0 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 223.9 ms / 361.6 ms | 22.2 ms / 49.2 ms / 68.2 ms | 3518 | 211567.1 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 220.2 ms / 358.9 ms | 21.9 ms / 49.0 ms / 74.3 ms | 3518 | 211708.7 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 355.6 ms / 4101.4 ms | 27.4 ms / 593.7 ms / 1849.3 ms | 3518 | 218941.6 ms | 333 s |
| 3 | 300 | 2536 | 578 | 0 | 516.9 ms / 4180.3 ms | 30.6 ms / 328.8 ms / 2432.2 ms | 3518 | 219940.6 ms | 332 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 47 |
| run 1 | 578 | 578 | 82 |
| run 2 | 578 | 578 | 105 |
| run 3 | 578 | 578 | 281 |
| end | 578 | 578 | 161 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
