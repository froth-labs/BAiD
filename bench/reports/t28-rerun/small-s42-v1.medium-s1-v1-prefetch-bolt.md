# small-s42-v1.medium-s1-v1 — mode `prefetch` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T05:29:28.257516Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.medium-s1-v1` (blake3 `1d85c8acdbaf5c92`) |
| profile | `medium` v1: accounts Popularity, repeat 25, neighbour 50, account 25, anywhere 0 |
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
| 1 | 281 | 290 | 1965 |
| 2 | 275 | 284 | 1977 |
| 3 | 273 | 280 | 1983 |

## Speculative reads after draining each pass

| measured run | starts | fills | used | wasted | pending |
|---|---|---|---|---|---|
| 1 | 5254 | 5239 | 345 | 3936 | 958 |
| 2 | 5256 | 5247 | 336 | 3952 | 959 |
| 3 | 5258 | 5250 | 327 | 3960 | 963 |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 245.0 ms | 241.6 ms – 247.9 ms | 245.0 ms, 241.6 ms, 247.9 ms |
| memory wait per task, p95 | 422.5 ms | 407.2 ms – 433.5 ms | 433.5 ms, 407.2 ms, 422.5 ms |
| memory wait per task, mean | 256.9 ms | 250.3 ms – 258.5 ms | 256.9 ms, 250.3 ms, 258.5 ms |
| recall wait per task, p50 | 222.0 ms | 211.6 ms – 222.3 ms | 222.0 ms, 211.6 ms, 222.3 ms |
| recall wait per task, p95 | 395.6 ms | 377.5 ms – 404.4 ms | 404.4 ms, 377.5 ms, 395.6 ms |
| recall wait per task, mean | 231.9 ms | 225.3 ms – 232.4 ms | 231.9 ms, 225.3 ms, 232.4 ms |
| tokens per task, p50 | 4052 | 4052 – 4052 | 4052, 4052, 4052 |
| tokens per task, p95 | 8899 | 8891 – 8899 | 8899, 8891, 8899 |
| tokens per task, mean | 4426 | 4426 – 4426 | 4426, 4426, 4426 |
| recall latency, p50 | 23.8 ms | 23.3 ms – 24.8 ms | 23.8 ms, 23.3 ms, 24.8 ms |
| recall latency, p95 | 59.4 ms | 58.9 ms – 59.7 ms | 58.9 ms, 59.4 ms, 59.7 ms |
| recall latency, p99 | 87.9 ms | 86.3 ms – 89.8 ms | 89.8 ms, 86.3 ms, 87.9 ms |
| remember latency, p50 | 10.5 ms | 10.0 ms – 10.7 ms | 10.5 ms, 10.0 ms, 10.7 ms |
| remember latency, p95 | 27.2 ms | 26.8 ms – 28.8 ms | 26.8 ms, 27.2 ms, 28.8 ms |
| remember latency, p99 | 39.6 ms | 36.6 ms – 47.0 ms | 36.6 ms, 39.6 ms, 47.0 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 232.6 ms / 387.9 ms | 22.7 ms / 56.9 ms / 84.6 ms | 4052 | 211771.8 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 245.0 ms / 433.5 ms | 23.8 ms / 58.9 ms / 89.8 ms | 4052 | 211916.1 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 241.6 ms / 407.2 ms | 23.3 ms / 59.4 ms / 86.3 ms | 4052 | 211820.9 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 247.9 ms / 422.5 ms | 24.8 ms / 59.7 ms / 87.9 ms | 4052 | 211904.3 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 49 |
| run 1 | 578 | 578 | 99 |
| run 2 | 578 | 578 | 117 |
| run 3 | 578 | 578 | 101 |
| end | 578 | 578 | 90 |

## Assumptions

- Loopback HTTP with tenant prefetch and --execute-prefetch enabled. The stale-write guard and stale-if-error are disabled. Background reads drain after the final request, outside memory wait.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
