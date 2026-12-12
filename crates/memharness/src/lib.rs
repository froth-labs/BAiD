//! Benchmark harness: datagen, load, tracegen, replay and report. Talks to BAiD over HTTP
//! only; loads backends directly through the adapters crate (G26).
//!
//! - [`datagen`]: a synthetic memory graph, a pure function of scale and seed (G27).
//! - [`dataset`]: the files (`manifest.json`, `memories.jsonl`) and their hash check (G28).
//! - [`load`]: writes a dataset into a backend, idempotently.
//! - [`verify`]: checks what a backend returns against the dataset.
//! - [`probe`]: refuses to load while a local BAiD is running.
//! - [`tracegen`]: agent sessions with think time and four locality profiles (G30).
//! - [`trace`]: the trace files and their checks (G33).
//! - [`stats`]: integer percentiles and rates, so results are exactly reproducible.
//! - [`replay`]: runs a trace against a backend, purging between runs (G31, G32).
//! - [`report`]: raw output, summaries over runs and the published report.

pub mod datagen;
pub mod dataset;
pub mod load;
pub mod probe;
pub mod replay;
pub mod report;
pub mod rng;
pub mod stats;
pub mod trace;
pub mod tracegen;
pub mod verify;
