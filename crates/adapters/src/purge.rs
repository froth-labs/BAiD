//! Deleting a benchmark trace's own writes (G32).
//!
//! Only with the `harness` cargo feature, which only `memharness` enables (`cargo xtask
//! layers` checks it), and never on the [`baid_core::Backend`] trait, so BAiD itself has no
//! way to call it.
//!
//! Every purge takes a [`PurgeGuard`], and the only way to get one is [`PurgeGuard::new`]:
//!
//! - the idempotency-key prefix must be `trace:<name>:`, with `<name>` non-empty and made of
//!   `[a-z0-9.-]` only. So it never matches a dataset load (`load:...`), a client's own
//!   keys, or another trace's (the name holds no `:`, and the prefix ends with one).
//! - every tenant given, the loaded dataset manifest's tenants, must have the benchmark
//!   dataset pattern `<scale>-s<seed>-v<generator>-<n>`.
//!
//! Then [`PurgeGuard::admit`] lets a purge touch only one of those tenants. Each check
//! exists once, so removing any one of them fails a test (`memharness/tests/purge.rs`).
//! Both adapters call `admit` before anything else, so a refused purge deletes nothing.

use std::collections::BTreeSet;

use baid_core::{BackendError, TenantId};

/// Permission to purge one trace's writes from one dataset's tenants. See the module docs.
#[derive(Clone, Debug)]
pub struct PurgeGuard {
    prefix: String,
    tenants: BTreeSet<TenantId>,
}

/// Why a purge did not happen.
#[derive(Debug, thiserror::Error)]
pub enum PurgeError {
    /// A guard check failed; nothing was deleted.
    #[error("purge refused: {0}")]
    Refused(String),
    /// The backend failed partway. Purging again is safe: it finds what is left.
    #[error(transparent)]
    Backend(#[from] BackendError),
}

/// What a purge did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PurgeReport {
    /// Memories examined. S3 reads every memory of the tenant; Neo4j selects by key, so
    /// there it equals `deleted`.
    pub scanned: u64,
    /// Memories deleted.
    pub deleted: u64,
}

/// How much a tenant holds, to compare with the dataset after a purge.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredCounts {
    /// Memories.
    pub memories: u64,
    /// Distinct entities with at least one stored mention (S3: entity marker prefixes;
    /// Neo4j: entity nodes).
    pub entities: u64,
}

/// Dataset scales, as in `memharness`'s dataset names.
const SCALES: [&str; 4] = ["tiny", "small", "medium", "large"];

/// True for `trace:<name>:` with a non-empty `<name>` of `[a-z0-9.-]`.
pub fn is_trace_prefix(prefix: &str) -> bool {
    let Some(name) = prefix
        .strip_prefix("trace:")
        .and_then(|rest| rest.strip_suffix(':'))
    else {
        return false;
    };
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')
}

/// True for a benchmark dataset tenant: `<scale>-s<digits>-v<digits>-<digits>`.
pub fn is_dataset_tenant(tenant: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let mut parts = tenant.split('-');
    let (Some(scale), Some(seed), Some(generator), Some(n), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    SCALES.contains(&scale)
        && seed.strip_prefix('s').is_some_and(digits)
        && generator.strip_prefix('v').is_some_and(digits)
        && digits(n)
}

impl PurgeGuard {
    /// A guard for the writes whose idempotency key starts with `prefix`, in the tenants of
    /// the loaded dataset (`dataset_tenants`, from its manifest).
    pub fn new(prefix: &str, dataset_tenants: &[TenantId]) -> Result<Self, PurgeError> {
        if !is_trace_prefix(prefix) {
            return Err(PurgeError::Refused(format!(
                "{prefix:?} is not a trace prefix (trace:<name>: with [a-z0-9.-] in the name)"
            )));
        }
        if dataset_tenants.is_empty() {
            return Err(PurgeError::Refused("no dataset tenants given".into()));
        }
        if let Some(t) = dataset_tenants
            .iter()
            .find(|t| !is_dataset_tenant(t.as_str()))
        {
            return Err(PurgeError::Refused(format!(
                "{t} is not a benchmark dataset tenant (<scale>-s<seed>-v<generator>-<n>)"
            )));
        }
        Ok(PurgeGuard {
            prefix: prefix.to_owned(),
            tenants: dataset_tenants.iter().cloned().collect(),
        })
    }

    /// Refuses unless `tenant` is one of the dataset's tenants.
    pub fn admit(&self, tenant: &TenantId) -> Result<(), PurgeError> {
        if self.tenants.contains(tenant) {
            Ok(())
        } else {
            Err(PurgeError::Refused(format!(
                "{tenant} is not a tenant of the loaded dataset"
            )))
        }
    }

    /// The idempotency-key prefix.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// True when a memory with this idempotency key is one of the trace's writes.
    pub fn owns(&self, key: Option<&str>) -> bool {
        key.is_some_and(|k| k.starts_with(&self.prefix))
    }
}
