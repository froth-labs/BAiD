# small-s42-v1.medium-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T05:07:44.891383Z |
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

| measured run | hits | misses |
|---|---|---|
| 1 | 208 | 2328 |
| 2 | 210 | 2326 |
| 3 | 208 | 2328 |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 290.0 ms | 273.0 ms – 290.2 ms | 290.0 ms, 290.2 ms, 273.0 ms |
| memory wait per task, p95 | 508.8 ms | 465.5 ms – 532.7 ms | 532.7 ms, 508.8 ms, 465.5 ms |
| memory wait per task, mean | 305.1 ms | 289.6 ms – 307.4 ms | 307.4 ms, 305.1 ms, 289.6 ms |
| recall wait per task, p50 | 261.4 ms | 248.0 ms – 267.7 ms | 261.4 ms, 267.7 ms, 248.0 ms |
| recall wait per task, p95 | 471.2 ms | 454.2 ms – 477.5 ms | 471.2 ms, 477.5 ms, 454.2 ms |
| recall wait per task, mean | 277.9 ms | 262.6 ms – 278.2 ms | 277.9 ms, 278.2 ms, 262.6 ms |
| tokens per task, p50 | 4052 | 4052 – 4052 | 4052, 4052, 4052 |
| tokens per task, p95 | 8899 | 8891 – 8899 | 8899, 8891, 8899 |
| tokens per task, mean | 4426 | 4426 – 4426 | 4426, 4426, 4426 |
| recall latency, p50 | 28.5 ms | 28.2 ms – 30.1 ms | 28.5 ms, 30.1 ms, 28.2 ms |
| recall latency, p95 | 71.6 ms | 66.0 ms – 72.6 ms | 71.6 ms, 72.6 ms, 66.0 ms |
| recall latency, p99 | 100.1 ms | 93.4 ms – 102.3 ms | 102.3 ms, 100.1 ms, 93.4 ms |
| remember latency, p50 | 11.4 ms | 11.3 ms – 11.8 ms | 11.4 ms, 11.8 ms, 11.3 ms |
| remember latency, p95 | 28.1 ms | 26.6 ms – 28.9 ms | 28.1 ms, 28.9 ms, 26.6 ms |
| remember latency, p99 | 50.3 ms | 40.7 ms – 50.4 ms | 50.3 ms, 40.7 ms, 50.4 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 278.0 ms / 498.0 ms | 28.1 ms / 65.2 ms / 88.4 ms | 4052 | 212136.4 ms | 325 s |
| 1 | 300 | 2536 | 578 | 0 | 290.0 ms / 532.7 ms | 28.5 ms / 71.6 ms / 102.3 ms | 4052 | 212217.8 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 290.2 ms / 508.8 ms | 30.1 ms / 72.6 ms / 100.1 ms | 4052 | 212303.5 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 273.0 ms / 465.5 ms | 28.2 ms / 66.0 ms / 93.4 ms | 4052 | 212027.0 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 148 |
| run 1 | 578 | 578 | 102 |
| run 2 | 578 | 578 | 124 |
| run 3 | 578 | 578 | 72 |
| end | 578 | 578 | 120 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
