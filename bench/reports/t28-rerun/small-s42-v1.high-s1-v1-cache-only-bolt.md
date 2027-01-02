# small-s42-v1.high-s1-v1 — mode `cache-only` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T06:12:52.826456Z |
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

| measured run | hits | misses |
|---|---|---|
| 1 | 350 | 2186 |
| 2 | 351 | 2185 |
| 3 | 352 | 2184 |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 248.8 ms | 246.0 ms – 261.9 ms | 248.8 ms, 246.0 ms, 261.9 ms |
| memory wait per task, p95 | 445.6 ms | 429.8 ms – 454.0 ms | 454.0 ms, 429.8 ms, 445.6 ms |
| memory wait per task, mean | 265.7 ms | 263.5 ms – 268.2 ms | 265.7 ms, 263.5 ms, 268.2 ms |
| recall wait per task, p50 | 227.5 ms | 221.2 ms – 231.1 ms | 227.5 ms, 221.2 ms, 231.1 ms |
| recall wait per task, p95 | 419.0 ms | 408.8 ms – 430.2 ms | 430.2 ms, 408.8 ms, 419.0 ms |
| recall wait per task, mean | 240.7 ms | 239.3 ms – 242.4 ms | 240.7 ms, 239.3 ms, 242.4 ms |
| tokens per task, p50 | 4030 | 4030 – 4030 | 4030, 4030, 4030 |
| tokens per task, p95 | 9639 | 9639 – 9639 | 9639, 9639, 9639 |
| tokens per task, mean | 4495 | 4494 – 4495 | 4494, 4495, 4495 |
| recall latency, p50 | 26.3 ms | 25.8 ms – 27.0 ms | 25.8 ms, 26.3 ms, 27.0 ms |
| recall latency, p95 | 62.8 ms | 61.9 ms – 63.3 ms | 62.8 ms, 61.9 ms, 63.3 ms |
| recall latency, p99 | 87.5 ms | 80.6 ms – 87.6 ms | 87.5 ms, 87.6 ms, 80.6 ms |
| remember latency, p50 | 11.4 ms | 10.9 ms – 11.8 ms | 11.4 ms, 10.9 ms, 11.8 ms |
| remember latency, p95 | 25.0 ms | 23.1 ms – 27.4 ms | 25.0 ms, 23.1 ms, 27.4 ms |
| remember latency, p99 | 38.2 ms | 35.6 ms – 38.3 ms | 38.2 ms, 35.6 ms, 38.3 ms |
| HTTP calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 240.1 ms / 429.2 ms | 26.1 ms / 58.9 ms / 76.7 ms | 4030 | 211828.9 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 248.8 ms / 454.0 ms | 25.8 ms / 62.8 ms / 87.5 ms | 4030 | 211829.4 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 246.0 ms / 429.8 ms | 26.3 ms / 61.9 ms / 87.6 ms | 4030 | 211926.9 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 261.9 ms / 445.6 ms | 27.0 ms / 63.3 ms / 80.6 ms | 4030 | 211873.6 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 51 |
| run 1 | 578 | 578 | 93 |
| run 2 | 578 | 578 | 78 |
| run 3 | 578 | 578 | 71 |
| end | 578 | 578 | 87 |

## Assumptions

- Cache-only requests use the public recall and remember APIs over loopback HTTP. Prefetch, the stale-write guard and stale-if-error are disabled.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- A fresh BAiD process starts each pass with an empty RAM cache and idempotency table.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens are the packed token counts returned by BAiD. Calls count HTTP requests issued by the replay client. Concurrent misses can share a backend load.
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
