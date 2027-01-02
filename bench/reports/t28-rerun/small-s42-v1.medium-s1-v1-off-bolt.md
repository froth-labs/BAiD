# small-s42-v1.medium-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T01:36:05.6369Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.medium-s1-v1` (blake3 `1d85c8acdbaf5c92`) |
| profile | `medium` v1: accounts Popularity, repeat 25, neighbour 50, account 25, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.35 |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 22.16%, across sessions 0.51%; neighbour moves 64.80%; distinct entities per session 7.25 (p95 11); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 281.9 ms | 266.9 ms – 291.7 ms | 291.7 ms, 281.9 ms, 266.9 ms |
| memory wait per task, p95 | 482.1 ms | 466.4 ms – 531.2 ms | 531.2 ms, 482.1 ms, 466.4 ms |
| memory wait per task, mean | 293.8 ms | 282.0 ms – 313.5 ms | 313.5 ms, 293.8 ms, 282.0 ms |
| recall wait per task, p50 | 255.2 ms | 241.9 ms – 268.9 ms | 268.9 ms, 255.2 ms, 241.9 ms |
| recall wait per task, p95 | 455.2 ms | 443.0 ms – 495.7 ms | 495.7 ms, 455.2 ms, 443.0 ms |
| recall wait per task, mean | 269.0 ms | 257.8 ms – 286.8 ms | 286.8 ms, 269.0 ms, 257.8 ms |
| tokens per task, p50 | 4052 | 4052 – 4052 | 4052, 4052, 4052 |
| tokens per task, p95 | 8899 | 8899 – 8899 | 8899, 8899, 8899 |
| tokens per task, mean | 4426 | 4426 – 4426 | 4426, 4426, 4426 |
| recall latency, p50 | 27.7 ms | 26.6 ms – 29.7 ms | 29.7 ms, 27.7 ms, 26.6 ms |
| recall latency, p95 | 65.1 ms | 63.3 ms – 71.6 ms | 71.6 ms, 65.1 ms, 63.3 ms |
| recall latency, p99 | 89.8 ms | 88.5 ms – 95.0 ms | 95.0 ms, 89.8 ms, 88.5 ms |
| remember latency, p50 | 11.1 ms | 10.3 ms – 11.1 ms | 11.1 ms, 11.1 ms, 10.3 ms |
| remember latency, p95 | 25.6 ms | 25.5 ms – 28.8 ms | 28.8 ms, 25.6 ms, 25.5 ms |
| remember latency, p99 | 36.3 ms | 34.7 ms – 50.4 ms | 50.4 ms, 36.3 ms, 34.7 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 363.0 ms / 4690.9 ms | 31.1 ms / 187.7 ms / 1134.7 ms | 4052 | 217391.7 ms | 329 s |
| 1 | 300 | 2536 | 578 | 0 | 291.7 ms / 531.2 ms | 29.7 ms / 71.6 ms / 95.0 ms | 4052 | 212388.0 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 281.9 ms / 482.1 ms | 27.7 ms / 65.1 ms / 89.8 ms | 4052 | 212096.7 ms | 325 s |
| 3 | 300 | 2536 | 578 | 0 | 266.9 ms / 466.4 ms | 26.6 ms / 63.3 ms / 88.5 ms | 4052 | 211882.2 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 79 |
| run 1 | 578 | 578 | 138 |
| run 2 | 578 | 578 | 107 |
| run 3 | 578 | 578 | 92 |
| end | 578 | 578 | 90 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
