# small-s42-v1.low-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T17:33:41.79421Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.low-s1-v1` (blake3 `28997a3092d4d75d`) |
| profile | `low` v1: accounts Popularity, repeat 10, neighbour 20, account 40, anywhere 30 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.35 |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 8.48%, across sessions 0.12%; neighbour moves 28.31%; distinct entities per session 8.82 (p95 13); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 248.0 ms | 246.9 ms – 255.3 ms | 248.0 ms, 246.9 ms, 255.3 ms |
| memory wait per task, p95 | 418.7 ms | 416.3 ms – 427.4 ms | 418.7 ms, 427.4 ms, 416.3 ms |
| memory wait per task, mean | 258.3 ms | 258.0 ms – 261.8 ms | 258.3 ms, 258.0 ms, 261.8 ms |
| recall wait per task, p50 | 229.3 ms | 225.8 ms – 237.1 ms | 225.8 ms, 229.3 ms, 237.1 ms |
| recall wait per task, p95 | 403.1 ms | 392.0 ms – 412.3 ms | 403.1 ms, 412.3 ms, 392.0 ms |
| recall wait per task, mean | 238.0 ms | 237.5 ms – 240.7 ms | 238.0 ms, 237.5 ms, 240.7 ms |
| tokens per task, p50 | 3518 | 3518 – 3518 | 3518, 3518, 3518 |
| tokens per task, p95 | 7512 | 7512 – 7512 | 7512, 7512, 7512 |
| tokens per task, mean | 3881 | 3881 – 3881 | 3881, 3881, 3881 |
| recall latency, p50 | 25.0 ms | 24.8 ms – 25.5 ms | 24.8 ms, 25.0 ms, 25.5 ms |
| recall latency, p95 | 56.1 ms | 55.7 ms – 56.2 ms | 56.2 ms, 55.7 ms, 56.1 ms |
| recall latency, p99 | 75.4 ms | 73.6 ms – 76.5 ms | 73.6 ms, 75.4 ms, 76.5 ms |
| remember latency, p50 | 9.0 ms | 8.7 ms – 9.4 ms | 9.0 ms, 8.7 ms, 9.4 ms |
| remember latency, p95 | 19.8 ms | 19.1 ms – 20.2 ms | 19.1 ms, 20.2 ms, 19.8 ms |
| remember latency, p99 | 28.2 ms | 27.7 ms – 32.1 ms | 28.2 ms, 32.1 ms, 27.7 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 238.7 ms / 394.9 ms | 24.1 ms / 52.1 ms / 71.7 ms | 3518 | 211917.0 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 248.0 ms / 418.7 ms | 24.8 ms / 56.2 ms / 73.6 ms | 3518 | 211954.5 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 246.9 ms / 427.4 ms | 25.0 ms / 55.7 ms / 75.4 ms | 3518 | 211899.8 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 255.3 ms / 416.3 ms | 25.5 ms / 56.1 ms / 76.5 ms | 3518 | 212042.0 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 47 |
| run 1 | 578 | 578 | 90 |
| run 2 | 578 | 578 | 109 |
| run 3 | 578 | 578 | 88 |
| end | 578 | 578 | 104 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
