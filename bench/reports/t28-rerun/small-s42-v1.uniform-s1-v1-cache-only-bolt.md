# small-s42-v1.uniform-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T16:50:15.834041Z |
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

| measured run | hits | misses |
|---|---|---|
| 1 | 2 | 2534 |
| 2 | 2 | 2534 |
| 3 | 2 | 2534 |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 274.8 ms | 262.4 ms – 282.9 ms | 274.8 ms, 282.9 ms, 262.4 ms |
| memory wait per task, p95 | 489.7 ms | 468.1 ms – 503.8 ms | 503.8 ms, 489.7 ms, 468.1 ms |
| memory wait per task, mean | 294.5 ms | 275.9 ms – 298.1 ms | 298.1 ms, 294.5 ms, 275.9 ms |
| recall wait per task, p50 | 250.9 ms | 239.4 ms – 259.5 ms | 250.9 ms, 259.5 ms, 239.4 ms |
| recall wait per task, p95 | 453.1 ms | 443.0 ms – 484.7 ms | 484.7 ms, 453.1 ms, 443.0 ms |
| recall wait per task, mean | 270.8 ms | 253.6 ms – 274.3 ms | 274.3 ms, 270.8 ms, 253.6 ms |
| tokens per task, p50 | 3222 | 3222 – 3222 | 3222, 3222, 3222 |
| tokens per task, p95 | 6713 | 6713 – 6713 | 6713, 6713, 6713 |
| tokens per task, mean | 3471 | 3471 – 3471 | 3471, 3471, 3471 |
| recall latency, p50 | 26.9 ms | 26.6 ms – 27.9 ms | 26.9 ms, 27.9 ms, 26.6 ms |
| recall latency, p95 | 64.8 ms | 57.5 ms – 66.8 ms | 66.8 ms, 64.8 ms, 57.5 ms |
| recall latency, p99 | 94.0 ms | 85.6 ms – 112.3 ms | 112.3 ms, 94.0 ms, 85.6 ms |
| remember latency, p50 | 10.4 ms | 9.9 ms – 10.9 ms | 10.4 ms, 10.9 ms, 9.9 ms |
| remember latency, p95 | 23.2 ms | 21.4 ms – 24.1 ms | 24.1 ms, 23.2 ms, 21.4 ms |
| remember latency, p99 | 34.9 ms | 31.9 ms – 39.3 ms | 39.3 ms, 34.9 ms, 31.9 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 265.8 ms / 438.0 ms | 26.2 ms / 59.1 ms / 84.0 ms | 3222 | 212027.2 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 274.8 ms / 503.8 ms | 26.9 ms / 66.8 ms / 112.3 ms | 3222 | 212112.2 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 282.9 ms / 489.7 ms | 27.9 ms / 64.8 ms / 94.0 ms | 3222 | 212018.2 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 262.4 ms / 468.1 ms | 26.6 ms / 57.5 ms / 85.6 ms | 3222 | 211848.8 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 108 |
| run 1 | 578 | 578 | 59 |
| run 2 | 578 | 578 | 128 |
| run 3 | 578 | 578 | 79 |
| end | 578 | 578 | 84 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
