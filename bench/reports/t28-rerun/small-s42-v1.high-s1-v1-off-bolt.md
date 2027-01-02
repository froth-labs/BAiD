# small-s42-v1.high-s1-v1 — mode `off` on `bolt`

## Setup

| | |
|---|---|
| git | `d9720b8c0e7afcd907f8c6534552a70429298a41` |
| os | macos aarch64 |
| started | 2027-01-02T05:51:11.148915Z |
| dataset | `small-s42-v1` (blake3 `13b104714478f79e`) |
| trace | `small-s42-v1.high-s1-v1` (blake3 `0348f88747295590`) |
| profile | `high` v1: accounts Popularity, repeat 40, neighbour 50, account 10, anywhere 0 |
| runs | 3 measured, after one discarded warm-up pass |
| time scale | 1.000x |
| sessions at once | 32 |
| backend: version | 5.26.35 |
| client: deadline | 30 s |
| client: driver timeout | 10 s |

## Realised locality (measured on the trace)

Exact repeats within a session 34.70%, across sessions 0.16%; neighbour moves 65.56%; distinct entities per session 6.59 (p95 10); 8.45 recalls and 1.93 remembers per session; think time p50 2055 ms, p95 8238 ms.

## Results (median over runs, [min – max])

| metric | median | min – max | runs |
|---|---|---|---|
| memory wait per task, p50 | 261.1 ms | 252.2 ms – 261.5 ms | 252.2 ms, 261.1 ms, 261.5 ms |
| memory wait per task, p95 | 454.0 ms | 428.8 ms – 461.3 ms | 428.8 ms, 461.3 ms, 454.0 ms |
| memory wait per task, mean | 273.0 ms | 260.9 ms – 273.3 ms | 260.9 ms, 273.0 ms, 273.3 ms |
| recall wait per task, p50 | 238.3 ms | 228.7 ms – 238.8 ms | 228.7 ms, 238.3 ms, 238.8 ms |
| recall wait per task, p95 | 438.5 ms | 415.2 ms – 438.9 ms | 415.2 ms, 438.9 ms, 438.5 ms |
| recall wait per task, mean | 249.6 ms | 239.2 ms – 250.4 ms | 239.2 ms, 250.4 ms, 249.6 ms |
| tokens per task, p50 | 4030 | 4030 – 4030 | 4030, 4030, 4030 |
| tokens per task, p95 | 9639 | 9639 – 9639 | 9639, 9639, 9639 |
| tokens per task, mean | 4494 | 4494 – 4495 | 4494, 4494, 4495 |
| recall latency, p50 | 26.1 ms | 25.3 ms – 26.7 ms | 25.3 ms, 26.7 ms, 26.1 ms |
| recall latency, p95 | 59.1 ms | 55.8 ms – 60.7 ms | 55.8 ms, 60.7 ms, 59.1 ms |
| recall latency, p99 | 84.0 ms | 80.3 ms – 85.1 ms | 80.3 ms, 85.1 ms, 84.0 ms |
| remember latency, p50 | 10.0 ms | 9.9 ms – 10.0 ms | 9.9 ms, 10.0 ms, 10.0 ms |
| remember latency, p95 | 24.1 ms | 21.2 ms – 24.5 ms | 21.2 ms, 24.1 ms, 24.5 ms |
| remember latency, p99 | 38.4 ms | 28.9 ms – 40.9 ms | 28.9 ms, 40.9 ms, 38.4 ms |
| backend calls per task, mean | 10 | 10 – 10 | 10, 10, 10 |
| errors (all tasks) | 0 | 0 – 0 | 0, 0, 0 |

## Runs

| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |
|---|---|---|---|---|---|---|---|---|---|
| warm-up (discarded) | 300 | 2536 | 578 | 0 | 249.9 ms / 424.0 ms | 24.7 ms / 55.1 ms / 78.0 ms | 4030 | 211875.3 ms | 324 s |
| 1 | 300 | 2536 | 578 | 0 | 252.2 ms / 428.8 ms | 25.3 ms / 55.8 ms / 80.3 ms | 4030 | 211947.6 ms | 324 s |
| 2 | 300 | 2536 | 578 | 0 | 261.1 ms / 461.3 ms | 26.7 ms / 60.7 ms / 85.1 ms | 4030 | 212055.9 ms | 324 s |
| 3 | 300 | 2536 | 578 | 0 | 261.5 ms / 454.0 ms | 26.1 ms / 59.1 ms / 84.0 ms | 4030 | 212074.5 ms | 324 s |

## Purges (G32)

| before | scanned | deleted | ms |
|---|---|---|---|
| warm-up | 0 | 0 | 73 |
| run 1 | 578 | 578 | 73 |
| run 2 | 578 | 578 | 96 |
| run 3 | 578 | 578 | 102 |
| end | 578 | 578 | 93 |

## Assumptions

- Mode `off`: the agent calls the backend itself, through the adapters and `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss (`RecallRequest::backend_query`). BAiD is not involved.
- Backend caches are warm: one full pass of the trace ran first and was discarded.
- BAiD's cache is not involved in mode `off`; in later modes it is cold at the start of every run.
- Before every run the trace's own writes were purged and each tenant's memory and entity counts were checked against the dataset (G32).
- Sessions start uniformly over the trace's ramp, at most 32 at once; a session past the cap waits. Each awaits every call, as an agent would.
- Think time is slept in real time.
- Tokens count ordinary `cl100k_base` tokens separately for every item returned, with no packing or chat framing (G33).
- Percentiles are nearest-rank over integer microseconds; `memharness report --check` recomputes this report from the raw files.
