//! Backend adapters and the registry that maps each tenant to its backend.
//!
//! - [`BoltBackend`]: Neo4j (or any Bolt server).
//! - [`MemoryBackend`]: in-process, non-durable (re-exported from `baid-core`).
//! - [`S3Backend`]: S3 and S3-compatible object stores.
//! - [`Resilient`]: retries and a circuit breaker; the registry wraps every backend in it.
//!
//! Zep and Mem0 come after launch.

mod bolt;
#[cfg(feature = "harness")]
mod purge;
mod registry;
mod resilient;
mod s3;

pub use baid_core::MemoryBackend;
pub use bolt::{lucene_query, BoltBackend, BoltConfig};
#[cfg(feature = "harness")]
pub use purge::{
    is_dataset_tenant, is_trace_prefix, PurgeError, PurgeGuard, PurgeReport, StoredCounts,
};
pub use registry::{BreakerProbe, BuildError, Credentials, Registry, S3_SCAN_LIMIT};
pub use resilient::{BreakerPolicy, BreakerState, Resilient, RetryPolicy};
pub use s3::{S3Backend, S3Config};
