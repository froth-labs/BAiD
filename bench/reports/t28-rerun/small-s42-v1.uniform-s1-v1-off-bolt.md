# small-s42-v1.uniform-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-01T16:28:32.71347Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.uniform-s1-v1` (blake3 `7be1eb73fea9fda5`) |
| profile | `uniform` v1: accounts Uniform, repeat 0, neighbour 0, account 0, anywhere 100 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.35 |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 0.00%, across sessions 0.12%; neighbour moves 0.36%; distinct entities per session 10.55 (p95 15); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 269.2 ms | 257.2 ms – 307.2 ms | 307.2 ms, 257.2 ms, 269.2 ms |
| memory wait per task, p95 | 445.3 ms | 422.9 ms – 536.3 ms | 536.3 ms, 422.9 ms, 445.3 ms |
| memory wait per task, mean | 279.2 ms | 260.0 ms – 319.9 ms | 319.9 ms, 260.0 ms, 279.2 ms |
| recall wait per task, p50 | 250.5 ms | 232.7 ms – 279.9 ms | 279.9 ms, 232.7 ms, 250.5 ms |
| recall wait per task, p95 | 424.2 ms | 398.6 ms – 516.3 ms | 516.3 ms, 398.6 ms, 424.2 ms |
| recall wait per task, mean | 256.5 ms | 237.9 ms – 293.9 ms | 293.9 ms, 237.9 ms, 256.5 ms |
| tokens per task, p50 | 3222 | 3222 – 3222 | 3222, 3222, 3222 |
| tokens per task, p95 | 6713 | 6713 – 6713 | 6713, 6713, 6713 |
| tokens per task, mean | 3471 | 3471 – 3471 | 3471, 3471, 3471 |
| recall latency, p50 | 27.0 ms | 24.7 ms – 29.3 ms | 29.3 ms, 24.7 ms, 27.0 ms |
| recall latency, p95 | 62.7 ms | 55.8 ms – 76.4 ms | 76.4 ms, 55.8 ms, 62.7 ms |
| recall latency, p99 | 84.7 ms | 80.2 ms – 112.4 ms | 112.4 ms, 80.2 ms, 84.7 ms |
| remember latency, p50 | 10.4 ms | 9.9 ms – 10.9 ms | 10.9 ms, 9.9 ms, 10.4 ms |
| remember latency, p95 | 22.9 ms | 21.6 ms – 31.5 ms | 31.5 ms, 21.6 ms, 22.9 ms |
| remember latency, p99 | 33.2 ms | 32.9 ms – 51.8 ms | 51.8 ms, 33.2 ms, 32.9 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 301.4 ms / 552.1 ms | 30.5 ms / 76.7 ms / 119.6 ms | 3222 | 212315.0 ms | 325 s |
| 1 | 300 | 2536 | 578 | 0 | 307.2 ms / 536.3 ms | 29.3 ms / 76.4 ms / 112.4 ms | 3222 | 212524.5 ms | 325 s |
| 2 | 300 | 2536 | 578 | 0 | 257.2 ms / 422.9 ms | 24.7 ms / 55.8 ms / 80.2 ms | 3222 | 211964.5 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 269.2 ms / 445.3 ms | 27.0 ms / 62.7 ms / 84.7 ms | 3222 | 211921.1 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 30 |
| run 1 | 578 | 578 | 173 |
| run 2 | 578 | 578 | 101 |
| run 3 | 578 | 578 | 122 |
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
