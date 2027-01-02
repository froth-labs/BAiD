# small-s42-v1.low-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T17:55:23.201785Z |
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

| measured run | hits | misses |
|---|---|---|
| 1 | 75 | 2461 |
| 2 | 75 | 2461 |
| 3 | 75 | 2461 |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 258.7 ms | 256.0 ms – 263.5 ms | 256.0 ms, 263.5 ms, 258.7 ms |
| memory wait per task, p95 | 444.5 ms | 424.3 ms – 453.7 ms | 424.3 ms, 444.5 ms, 453.7 ms |
| memory wait per task, mean | 270.6 ms | 266.7 ms – 273.4 ms | 266.7 ms, 270.6 ms, 273.4 ms |
| recall wait per task, p50 | 234.0 ms | 232.3 ms – 235.8 ms | 232.3 ms, 235.8 ms, 234.0 ms |
| recall wait per task, p95 | 417.0 ms | 403.9 ms – 423.6 ms | 403.9 ms, 423.6 ms, 417.0 ms |
| recall wait per task, mean | 248.2 ms | 245.1 ms – 251.4 ms | 245.1 ms, 248.2 ms, 251.4 ms |
| tokens per task, p50 | 3518 | 3518 – 3518 | 3518, 3518, 3518 |
| tokens per task, p95 | 7512 | 7512 – 7512 | 7512, 7512, 7512 |
| tokens per task, mean | 3881 | 3881 – 3881 | 3881, 3881, 3881 |
| recall latency, p50 | 26.3 ms | 26.2 ms – 26.7 ms | 26.3 ms, 26.2 ms, 26.7 ms |
| recall latency, p95 | 58.9 ms | 57.5 ms – 59.2 ms | 57.5 ms, 58.9 ms, 59.2 ms |
| recall latency, p99 | 81.1 ms | 76.8 ms – 83.1 ms | 76.8 ms, 83.1 ms, 81.1 ms |
| remember latency, p50 | 10.0 ms | 9.8 ms – 10.1 ms | 9.8 ms, 10.1 ms, 10.0 ms |
| remember latency, p95 | 21.3 ms | 20.6 ms – 22.2 ms | 20.6 ms, 22.2 ms, 21.3 ms |
| remember latency, p99 | 30.0 ms | 27.2 ms – 31.0 ms | 27.2 ms, 31.0 ms, 30.0 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 248.0 ms / 436.4 ms | 25.6 ms / 57.5 ms / 84.5 ms | 3518 | 211776.2 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 256.0 ms / 424.3 ms | 26.3 ms / 57.5 ms / 76.8 ms | 3518 | 211970.3 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 263.5 ms / 444.5 ms | 26.2 ms / 58.9 ms / 83.1 ms | 3518 | 211953.3 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 258.7 ms / 453.7 ms | 26.7 ms / 59.2 ms / 81.1 ms | 3518 | 212094.2 ms | 325 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 52 |
| run 1 | 578 | 578 | 78 |
| run 2 | 578 | 578 | 93 |
| run 3 | 578 | 578 | 110 |
| end | 578 | 578 | 66 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
