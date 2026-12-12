# bench/

Benchmark datasets, traces and published memharness reports. Raw run output goes in
`bench/raw/`, which is not committed.

## Datasets

`memharness datagen` writes a synthetic agent memory into `bench/datasets/<name>/`:

- `memories.jsonl`: one memory per line (tenant, text, entities, label, `as_of`, and a
  letters-only word unique to that memory). **Not committed**: it is regenerated from its
  seed.
- `manifest.json`: scale, seed, generator version, counts, and the blake3 hash of the JSONL.
  **Committed.** `datagen` refuses to overwrite a manifest with different output, and
  `memharness load` refuses a JSONL that does not match its manifest.

The name is `<scale>-s<seed>-v<generator version>`, and tenant ids are `<name>-<n>`, so
datasets never share tenants. Generation is a pure function of scale and seed on every
platform (SplitMix64, integer-only sampling); `crates/memharness/tests/datagen.rs` pins the
hash of the `tiny` dataset.

| Scale | Tenants | Memories per tenant | Entities | JSONL size | Generation |
|---|---|---|---|---|---|
| tiny | 2 | 100 | 160 | 52 KB | instant (tests) |
| small | 2 | 5,000 | 3,693 | 2.6 MB | 0.1 s |
| medium | 4 | 50,000 | 76,674 | 53 MB | 1.3 s |
| large | 8 | 250,000 | 788,480 | 526 MB | 18 s |

What the data looks like, and why, is documented in `crates/memharness/src/datagen.rs`.

## Loading

With the local stack up (`just up`) and **BAiD stopped**:

```sh
just load               # small, seed 42, into Neo4j and SeaweedFS, then --verify
just load medium 7      # another scale or seed
```

Loading writes straight to the backends through the adapters, bypassing BAiD's write log,
so a running BAiD could keep serving results it cached before the load. `memharness load`
refuses while anything listens on BAiD's ports (127.0.0.1:7070 and :7071); after flushing
BAiD's caches for the dataset's tenants, pass `--allow-running-baid`.

Each fact carries the idempotency key `load:<dataset>:<n>`: re-running a load, or resuming
one that failed, stores nothing twice. `--verify` samples rows and entities per tenant and
checks neighbourhoods, entity lookups, unique-word searches and tenant isolation against the
dataset, then prints what it checked.

Measured load rates (local Docker on Windows, 16 writes in flight, one transaction per fact):

| Backend | small (10,000) | medium (200,000), extrapolated | large (2,000,000), extrapolated |
|---|---|---|---|
| Neo4j | 108 rows/s, 93 s | ~31 min | ~5 h |
| SeaweedFS | 333 rows/s, 30 s | ~10 min | ~1.7 h |

Extrapolations are linear and therefore optimistic for Neo4j. More writes in flight do not
help Neo4j (64 in flight gave ~117 rows/s with a p99 of 8 s: writes queue on the locks of hub
entities). Bulk loading is a T27 follow-up (plan G26).

## T19 direct-backend replay

Generate the dataset and all four traces, then load the synthetic dataset into a dedicated
benchmark backend with BAiD stopped. This example uses the local Neo4j instance and the
credentials from `deploy/docker-compose.yml`.

```sh
cargo build --release -p memharness
bench=target/release/memharness
export BAID_LOAD_NEO4J_URL=bolt://127.0.0.1:7687
export BAID_LOAD_NEO4J_PASSWORD=baid-dev-password
"$bench" datagen --scale small
"$bench" tracegen --scale small
"$bench" load --scale small --target bolt --verify
for profile in uniform low medium high; do
  trace=small-s42-v1.$profile-s1-v1
  "$bench" replay --scale small --target bolt --trace "bench/traces/$trace" \
    --backend-version 5.26 --backend-setting db.transaction.timeout=30s
  report="bench/reports/$trace-off-bolt.json"
  "$bench" report --check "$report" > /dev/null
  lean --run crates/memharness/tests/lean/ReplayReport.lean bench "$report"
done
```

Use `--target s3` with the URL and credentials from `load` for SeaweedFS. The trace manifest
pins the dataset and trace hashes. Replay purges only that trace's writes in the loaded
dataset's tenants, checks memory and entity counts, discards a warm-up and measures three
passes at real think time by default. Run profiles serially on a dedicated backend so their
writes and load do not interfere. The reports show memory wait and tokens per task, and
the Lean checker recomputes those metrics from the raw JSONL files.

For a smoke run, pass `--time-scale 0.005 --runs 1 --no-warmup --out <directory>`.
The report records those settings as unsuitable for publication. Pass `--root <directory>`
to `report --check` when using a custom output directory.

On Apple Silicon macOS, all four `small` profiles completed an accelerated smoke pass on
Neo4j 5.26.0 with 3,114 steps each and zero failed calls. A `tiny` high-locality trace also
completed a warm-up and three measured passes on Neo4j and SeaweedFS 3.97. The Rust report
command and the Lean check agreed with the raw results in every case.
