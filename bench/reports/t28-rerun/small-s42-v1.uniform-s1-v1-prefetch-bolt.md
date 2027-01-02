# small-s42-v1.uniform-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T17:11:59.042071Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.uniform-s1-v1` (blake3 `7be1eb73fea9fda5`) |
| profile | `uniform` v1: accounts Uniform, repeat 0, neighbour 0, account 0, anywhere 100 |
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
| 1 | 3 | 202 | 2331 |
| 2 | 3 | 205 | 2328 |
| 3 | 3 | 200 | 2333 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 4913 | 4911 | 194 | 2489 | 2228 |
| 2 | 4891 | 4888 | 199 | 2459 | 2230 |
| 3 | 4928 | 4926 | 191 | 2486 | 2249 |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 233.7 ms | 231.9 ms – 238.6 ms | 233.7 ms, 238.6 ms, 231.9 ms |
| memory wait per task, p95 | 393.0 ms | 383.9 ms – 398.1 ms | 393.0 ms, 383.9 ms, 398.1 ms |
| memory wait per task, mean | 245.9 ms | 242.7 ms – 247.6 ms | 242.7 ms, 247.6 ms, 245.9 ms |
| recall wait per task, p50 | 214.1 ms | 209.7 ms – 220.6 ms | 209.7 ms, 220.6 ms, 214.1 ms |
| recall wait per task, p95 | 372.8 ms | 369.4 ms – 373.4 ms | 373.4 ms, 369.4 ms, 372.8 ms |
| recall wait per task, mean | 225.0 ms | 221.7 ms – 226.4 ms | 221.7 ms, 226.4 ms, 225.0 ms |
| tokens per task, p50 | 3222 | 3222 – 3222 | 3222, 3222, 3222 |
| tokens per task, p95 | 6713 | 6713 – 6713 | 6713, 6713, 6713 |
| tokens per task, mean | 3471 | 3471 – 3471 | 3471, 3471, 3471 |
| recall latency, p50 | 23.1 ms | 22.3 ms – 23.2 ms | 22.3 ms, 23.1 ms, 23.2 ms |
| recall latency, p95 | 52.7 ms | 52.3 ms – 53.1 ms | 52.3 ms, 53.1 ms, 52.7 ms |
| recall latency, p99 | 75.3 ms | 69.3 ms – 78.6 ms | 78.6 ms, 69.3 ms, 75.3 ms |
| remember latency, p50 | 9.3 ms | 9.0 ms – 9.3 ms | 9.3 ms, 9.3 ms, 9.0 ms |
| remember latency, p95 | 20.9 ms | 20.4 ms – 21.1 ms | 20.4 ms, 20.9 ms, 21.1 ms |
| remember latency, p99 | 28.7 ms | 28.3 ms – 29.1 ms | 28.7 ms, 28.3 ms, 29.1 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 244.0 ms / 419.7 ms | 23.6 ms / 54.4 ms / 76.8 ms | 3222 | 211762.9 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 233.7 ms / 393.0 ms | 22.3 ms / 52.3 ms / 78.6 ms | 3222 | 211684.7 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 238.6 ms / 383.9 ms | 23.1 ms / 53.1 ms / 69.3 ms | 3222 | 211764.6 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 231.9 ms / 398.1 ms | 23.2 ms / 52.7 ms / 75.3 ms | 3222 | 211930.7 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 50 |
| run 1 | 578 | 578 | 90 |
| run 2 | 578 | 578 | 92 |
| run 3 | 578 | 578 | 73 |
| end | 578 | 578 | 74 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
