# T28 prefetch replay on Neo4j

**Uniform passed. Low, medium and high missed the 50% reduction required by [#186](https://github.com/froth-labs/BAiD/issues/186).** T28 remains open. Of 62,123 speculative fills, 3,424 were used. The [earlier run](../t28-prefetch.md) recorded zero uses.

## Timing caveat

The Mac recorded lid sleep on battery at 00:00 IST on January 2 and a full wake at 10:20 IST, with intermittent wakes in between. This overlaps low-prefetch and medium-off. Treat both comparisons as interrupted measurements. All passes are retained.

The replay script ran at 1× throughout, with about 4 hours 20 minutes of reported replay time over 14 hours 28 minutes elapsed. The Mac initially reported AC power with a discharging battery. It ran on battery during sleep. Exclusive use by the benchmark was not verified.

## Task memory wait

Each cell shows **p50 / p95 in milliseconds**, including recalls and remembers. Each number is the median of three per-run percentiles. The target uses the unrounded p50. Uniform allows up to 110% of off. The other profiles allow at most 50%. Positive reductions mean less wait.

| Profile | Off | Cache only | Prefetch | Prefetch reduction vs off | p50 limit (ms) | Result vs limit (ms) |
|---|---:|---:|---:|---:|---:|---:|
| [uniform](small-s42-v1.uniform-s1-v1-prefetch-comparison-bolt.json) | 269.275 / 445.368 | 274.823 / 489.747 | 233.724 / 393.025 | +13.20% | 296.2025 | Pass, 62.4785 below |
| [low](small-s42-v1.low-s1-v1-prefetch-comparison-bolt.json) | 248.087 / 418.761 | 258.701 / 444.596 | 355.610 / 4101.417 | −43.34% | 124.0435 | Miss, 231.5665 above |
| [medium](small-s42-v1.medium-s1-v1-prefetch-comparison-bolt.json) | 281.910 / 482.101 | 290.020 / 508.877 | 245.064 / 422.595 | +13.07% | 140.955 | Miss, 104.109 above |
| [high](small-s42-v1.high-s1-v1-prefetch-comparison-bolt.json) | 261.186 / 454.015 | 248.853 / 445.665 | 214.667 / 384.491 | +17.81% | 130.593 | Miss, 84.074 above |

## What cache alone contributed

Positive savings mean faster responses. The two millisecond columns add up to the total reduction against off. Percentages use the indicated baseline and cannot be added.

| Profile | Cache reduction vs off | Off − cache (ms) | Cache − prefetch (ms) | Prefetch reduction vs cache |
|---|---:|---:|---:|---:|
| [uniform](small-s42-v1.uniform-s1-v1-comparison-bolt.json) | −2.06% | -5.548 | 41.099 | +14.95% |
| [low](small-s42-v1.low-s1-v1-comparison-bolt.json) | −4.28% | -10.614 | -96.909 | −37.46% |
| [medium](small-s42-v1.medium-s1-v1-comparison-bolt.json) | −2.88% | -8.110 | 44.956 | +15.50% |
| [high](small-s42-v1.high-s1-v1-comparison-bolt.json) | +4.72% | 12.333 | 34.186 | +13.74% |

Only high benefited from cache alone at p50. It accounts for 12.333 ms of the 46.519 ms reduction against off (26.5%). The further 34.186 ms is the observed difference with prefetch enabled. Run order was fixed, so these differences do not isolate a causal effect.

## Cache and speculative reads

Counts sum three measured passes. Each mode saw 7,608 recalls per profile. Hits and partials are demand responses in prefetch mode. Cache-only hits are shown separately. Each fill is counted once as used, wasted or still pending after the pass.

| Profile | Starts | Fills | Used | Wasted | Pending | Hits | Partials | Cache-only hits | Used / fills |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| uniform | 14,732 | 14,725 | 584 | 7,434 | 6,707 | 9 | 607 | 6 | 3.97% |
| low | 16,430 | 16,363 | 767 | 11,412 | 4,184 | 332 | 713 | 225 | 4.69% |
| medium | 15,768 | 15,736 | 1,008 | 11,848 | 2,880 | 829 | 854 | 626 | 6.41% |
| high | 15,327 | 15,299 | 1,065 | 11,488 | 2,746 | 1,417 | 771 | 1,053 | 6.96% |
| All | 62,257 | 62,123 | 3,424 | 42,182 | 16,517 | 2,587 | 2,945 | 1,910 | 5.51% |

- **Low** used 767 fills, but the three prefetch p95 values were 358.953, 4,101.417 and 4,180.386 ms. Promotions stayed close at 258, 260 and 249. The counters cannot explain the latency spike independently of sleep. Even the fastest p50 exceeded the limit.
- **Medium and high** used more fills than low, with 854 and 771 partial responses. Over 93% of their fills were wasted or still pending. The measured improvements fell short of halving wait. Medium's interrupted direct baseline limits attribution.
- **Uniform** had no within-session exact repeats. It still recorded 584 used fills and 607 partial responses. A partial response and the first use of a fill count different events.

## Spread and failures

Minimum–maximum per-run percentiles, in milliseconds. All 112,104 measured foreground calls and 37,368 warm-up calls succeeded. The script exited 1 after reporting three missed targets. No measured profile was repeated.

| Profile | Report | p50 range | p95 range |
|---|---|---:|---:|
| uniform | [off](small-s42-v1.uniform-s1-v1-off-bolt.json) | 257.284–307.232 | 422.909–536.366 |
| uniform | [cache-only](small-s42-v1.uniform-s1-v1-cache-only-bolt.json) | 262.410–282.993 | 468.101–503.833 |
| uniform | [prefetch](small-s42-v1.uniform-s1-v1-prefetch-bolt.json) | 231.981–238.686 | 383.934–398.162 |
| low | [off](small-s42-v1.low-s1-v1-off-bolt.json) | 246.913–255.333 | 416.353–427.496 |
| low | [cache-only](small-s42-v1.low-s1-v1-cache-only-bolt.json) | 256.014–263.545 | 424.305–453.757 |
| low | [prefetch](small-s42-v1.low-s1-v1-prefetch-bolt.json) | 220.240–516.973 | 358.953–4180.386 |
| medium | [off](small-s42-v1.medium-s1-v1-off-bolt.json) | 266.979–291.759 | 466.472–531.219 |
| medium | [cache-only](small-s42-v1.medium-s1-v1-cache-only-bolt.json) | 273.011–290.201 | 465.555–532.703 |
| medium | [prefetch](small-s42-v1.medium-s1-v1-prefetch-bolt.json) | 241.658–247.934 | 407.218–433.567 |
| high | [off](small-s42-v1.high-s1-v1-off-bolt.json) | 252.212–261.592 | 428.849–461.373 |
| high | [cache-only](small-s42-v1.high-s1-v1-cache-only-bolt.json) | 246.089–261.987 | 429.818–454.085 |
| high | [prefetch](small-s42-v1.high-s1-v1-prefetch-bolt.json) | 212.136–218.563 | 383.004–396.016 |

### Ordered recall matches against off

Each column has 7,608 comparable recall pairs per profile. Equal timing inputs do not guarantee identical ordered answers. These counts alone cannot diagnose stale data.

| Profile | Cache IDs | Cache text | Prefetch IDs | Prefetch text |
|---|---:|---:|---:|---:|
| uniform | 4945 | 7313 | 5009 | 7414 |
| low | 4714 | 7258 | 4769 | 7303 |
| medium | 4767 | 7516 | 4731 | 7462 |
| high | 4765 | 7486 | 4699 | 7369 |

## Reproduction

- January 1–2, 2027 (IST), Apple M4 MacBook Air (Mac16,12, 10 CPU cores, 16 GB), macOS arm64, Docker, Neo4j Community 5.26.35 over Bolt.
- Clean upstream [d9720b8](https://github.com/froth-labs/BAiD/commit/d9720b8c0e7afcd907f8c6534552a70429298a41), Rust 1.100.0, Lean 4.8.0 through elan. Same dataset, server build and backend for all profiles. Local Kubernetes clusters were paused during measurement.
- [T28 protocol](../../README.md#t28-prefetch-replay) with the four fixed small-s42-v1 traces, 300 sessions per pass and at most 32 concurrent. Each mode ran one discarded warm-up then three measured passes. The smoke test ran separately and is excluded. An earlier smoke attempt encountered Bolt errors while other services recovered. The setup passed all 12 smoke replays with zero errors before measurement.
- Rust and Lean checked 12 reports against the raw traces and counters. Both comparisons per profile covered 9,342 measured steps each. The 32 generated files here are unchanged. Raw data stays local.

```sh
just up
caffeinate -i bench/t28.sh --smoke
BACKEND_VERSION=5.26.35 caffeinate -i bench/t28.sh 2>&1 | tee ~/t28.log
```
