//! The recall engine: recall, remember and session end, over the cache, the tenant's
//! backend and the packer.
//!
//! # Guarantees
//!
//! - **Tenant isolation.** The tenant comes from the API key; every key, cache tier,
//!   backend call and session is scoped by it.
//! - **A session always sees its own writes.** Each session remembers the write sequence
//!   number of its last `remember`; a cached entry loaded before that is a miss for that
//!   session.
//! - **No session sees data a write changed.** A write stamps the entities it touched;
//!   the cache refuses any entry that depends on them and was loaded earlier.
//! - **Results a write would *add* to someone else's cached search** appear within the
//!   tenant's TTL, the same bound as writes made outside BAiD.
//! - **One backend call per key at a time.** Concurrent misses on the same key share one
//!   load. Followers then re-read through the cache, so sharing never weakens the
//!   guarantees above.
//! - **Fail open** (ADR-009, [`crate::failopen`]). A panic in the cache, index, packer or
//!   session tracker is caught and the request carries on without it: a cache failure is a
//!   miss, a packer failure uses [`fallback_pack`]. A failure that would lose a write record
//!   puts the tenant into cache bypass until its cache is flushed (G24).
//! - **Stale writes** (ADR-012). Each recall records which entities the session
//!   saw and as of which write number; a `remember` about an entity a different session
//!   wrote after that is a stale write. In `shadow` mode (the default) it is logged, counted
//!   and returned in [`Remembered::stale_writes`], and the write goes ahead. In `protect`
//!   mode it is refused with [`ApiError::StaleWrite`] before the backend is called. If the
//!   check fails, the write goes ahead (fail open).
//! - **Store wrappers** (ADR-014, [`Engine::ledger_read`], [`Engine::ledger_check`],
//!   [`Engine::ledger_written`]). A wrapper reads and writes the team's own store and only
//!   reports to BAiD: what a session read, the check before a write (the same rules as
//!   `remember`), and the write once applied. An applied write is recorded exactly like a
//!   `remember`'s, so it also invalidates BAiD's own cache for those entities.
//! - **Reservations** (ADR-017, [`Engine::ledger_check`] with `reserve`). A check that lets
//!   a wrapper's write through can reserve it: its entities get a write number at once, so
//!   other sessions' checks find the write before it is reported. One lock per tenant
//!   makes the check and the reservation one step, and covers a read report's write
//!   number, so a read never gets a reservation's number without seeing the reservation.
//!   A reservation ends when the write is reported, released ([`Engine::ledger_release`])
//!   or when the tenant's `reservation_ttl` runs out; unreported, its write is assumed.
//! - **Proxy writes are reserved too** (C8, ADR-017 "Proxy mode"). A `remember` reserves its
//!   write for the length of its backend call, so a teammate's check in that window finds
//!   it. While any reservation is pending, a recall's read of its entities is held below it
//!   and a result loaded then is never cached as current for them: loads take their write
//!   number, and recalls record their reads, under the tenant's lock.
//! - **Audit log** (ADR-016, [`crate::audit`]). With `[audit] dir` set, every write the
//!   check found something about (stale writes, stale reads, unchecked entities, a refusal)
//!   is queued as one line for the tenant's day file. Never waits and never fails a request.
//! - **Stale-if-error** (G23). When the backend times out, is unavailable or its breaker is
//!   open, an entry that expired less than the tenant's `stale_if_error` ago may be served,
//!   marked `stale`. Only the TTL is relaxed: write invalidation, read-your-writes and the
//!   caller's `max_staleness` all still apply, and a tenant in bypass never gets one.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use adapters::{BreakerState, Registry};
use baid_core::{
    Backend, BackendError, BackendQuery, CacheEntry, CacheOutcome, CacheStore, EntityId, Fact,
    FlushScope, GuardMode, Invalidator, Key, LoadInfo, MemoryItem, NodeId, PackedContext, Packer,
    PutOutcome, RecallRequest, SessionId, TenantId, WriteSeq,
};
use dashmap::DashMap;
use exec::{Role, SingleFlight};
use futures::FutureExt;
use invalidate::EntityIndex;
use session::{Ending, ReadView, Report, ReservationId, Sessions, Source, StaleWrite};
use tracing::{debug, error, warn};

use crate::audit::{AuditLog, Event, Outcome, WritePath};
use crate::auth::Tenant;
use crate::failopen::{fallback_pack, Component, ComponentPolicy, FailOpen, TenantEpochs};
use crate::http::error::ApiError;

/// What a recall returns.
#[derive(Clone, Debug)]
pub struct Recall {
    /// The packed items.
    pub packed: PackedContext,
    /// Hit, miss or stale.
    pub outcome: CacheOutcome,
    /// Age of the cached entry served (hit or stale); `None` when loaded for this call.
    pub age: Option<Duration>,
}

/// Why a tenant shows as degraded in `/readyz` (G25).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DegradedReason {
    /// The backend's circuit breaker is open: calls fail fast.
    CircuitOpen,
    /// The breaker is letting a probe through.
    CircuitHalfOpen,
    /// The tenant's cache is bypassed after a failed write record (G24).
    CacheBypass,
}

impl DegradedReason {
    /// Lower-case name, for `/readyz`.
    pub fn as_str(self) -> &'static str {
        match self {
            DegradedReason::CircuitOpen => "circuit_open",
            DegradedReason::CircuitHalfOpen => "circuit_half_open",
            DegradedReason::CacheBypass => "cache_bypass",
        }
    }
}

/// What is degraded right now, for `/readyz`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Degraded {
    /// Tenants with something wrong, sorted, each with its reasons.
    pub tenants: Vec<(TenantId, Vec<DegradedReason>)>,
    /// Internal components bypassed by their breaker.
    pub components: Vec<Component>,
}

impl Degraded {
    /// True if nothing is degraded.
    pub fn is_empty(&self) -> bool {
        self.tenants.is_empty() && self.components.is_empty()
    }
}

/// What one housekeeping pass cleaned up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Housekeeping {
    /// Idle sessions forgotten.
    pub sessions_expired: usize,
    /// Idempotency keys past their TTL.
    pub idempotency_keys_expired: usize,
    /// Index references to keys the cache no longer holds.
    pub index_refs_pruned: usize,
    /// Store wrappers' reservations removed after expiring (ADR-017).
    pub reservations_expired: usize,
}

impl Housekeeping {
    /// True if nothing was cleaned up.
    pub fn is_empty(&self) -> bool {
        *self == Housekeeping::default()
    }
}

/// What a remember returns.
#[derive(Clone, Debug, PartialEq)]
pub struct Remembered {
    /// The backend's id for the stored fact.
    pub node: NodeId,
    /// Every entity the write touched (client-named plus backend-linked).
    pub entities: Vec<EntityId>,
    /// The item's version, if the backend tracks versions.
    pub version: Option<u64>,
    /// True when this answer was replayed for a repeated idempotency key.
    pub replayed: bool,
    /// Entities another session wrote after this session last saw them (shadow mode:
    /// reported, not refused). Empty if none, or if the session tracker failed.
    pub stale_writes: Vec<StaleWrite>,
    /// Entities the write was `based_on` (read, not written) that another session wrote
    /// after this session last saw them (TG4). Same rules as `stale_writes`.
    pub stale_reads: Vec<StaleWrite>,
    /// Entities of the write (in `entities` or `based_on`) that the stale check could not
    /// cover: another session wrote them through BAiD and this session never saw them.
    /// Reported, never refused. Empty if none, with `guard = "off"`, or if the session
    /// tracker failed.
    pub unchecked: Vec<EntityId>,
}

/// What a ledger check found for a write a store wrapper is about to make (ADR-014). The
/// same findings a `remember` reports, without the write.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checked {
    /// Entities of the write another session wrote after this session last saw them.
    pub stale_writes: Vec<StaleWrite>,
    /// `based_on` entities another session wrote after this session last saw them.
    pub stale_reads: Vec<StaleWrite>,
    /// Entities the check could not cover: another session wrote them, this one never saw
    /// them. Reported, never refused; counted when the write is reported applied.
    pub unchecked: Vec<EntityId>,
    /// The write's reservation (ADR-017), when the check was asked to reserve and could.
    pub reservation: Option<Reservation>,
}

/// A reservation a ledger check made (ADR-017).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reservation {
    /// Its id, for the write report or the release.
    pub id: ReservationId,
    /// Time left before it expires if the write is neither reported nor released.
    pub expires_in: Duration,
}

/// Most entities one ledger read report may name (a store search can return many).
pub const MAX_LEDGER_READ_ENTITIES: usize = 256;

/// What the stale check could not cover for one write (C2).
struct Unchecked {
    /// Entities written by another session and never seen by this one.
    entities: Vec<EntityId>,
    /// The write named no entities, so nothing about it could be checked.
    named_none: bool,
}

/// The engine's "now". Tokio's clock, which is the system clock except under a paused test
/// runtime, so tests can age cache entries deterministically.
pub fn clock_now() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// Extra time the engine allows beyond the tenant's backend timeout. The adapter layer
/// (`adapters::Resilient`) enforces the real deadline and records the failure for its
/// circuit breaker; this outer bound only catches a backend that ignores it.
pub const BACKSTOP_MARGIN: Duration = Duration::from_millis(250);

fn backstop(t: &Tenant) -> Duration {
    t.config.backend_timeout.get() + BACKSTOP_MARGIN
}

/// The entities a write relied on but does not write, sorted, without repeats: an entity in
/// both lists is checked once, as a write (TG4).
fn basis(entities: &[EntityId], based_on: &[EntityId]) -> Vec<EntityId> {
    let mut basis: Vec<EntityId> = based_on
        .iter()
        .filter(|e| !entities.contains(e))
        .cloned()
        .collect();
    basis.sort_unstable();
    basis.dedup();
    basis
}

/// The limits on a write reported through the ledger API: `remember`'s, and it must name at
/// least one entity (a store write is always about something).
fn validate_ledger_write(entities: &[EntityId], based_on: &[EntityId]) -> Result<(), ApiError> {
    if entities.is_empty() || entities.len() > Fact::MAX_ENTITIES {
        return Err(ApiError::InvalidArgument(format!(
            "entities must name 1 to {} entities",
            Fact::MAX_ENTITIES
        )));
    }
    if based_on.len() > Fact::MAX_ENTITIES {
        return Err(ApiError::InvalidArgument(format!(
            "based_on names at most {} entities",
            Fact::MAX_ENTITIES
        )));
    }
    Ok(())
}

/// Longest accepted idempotency key.
pub const MAX_IDEMPOTENCY_KEY: usize = 128;
/// How long an idempotency key is remembered.
pub const IDEMPOTENCY_TTL: Duration = Duration::from_secs(24 * 3600);
/// Above this many remembered keys, expired ones are pruned on insert.
const IDEMPOTENCY_PRUNE_AT: usize = 100_000;

/// Recent `remember` results by idempotency key, so a retried write is applied once.
///
/// Two *concurrent* requests with the same new key may both reach the backend; this guards
/// against retries, which are sequential.
#[derive(Debug, Default)]
struct Idempotency {
    map: DashMap<(TenantId, String), (Remembered, Instant)>,
}

impl Idempotency {
    fn get(&self, tenant: &TenantId, key: &str, now: Instant) -> Option<Remembered> {
        let hit = self.map.get(&(tenant.clone(), key.to_owned()))?;
        let (r, at) = hit.value();
        (now.saturating_duration_since(*at) < IDEMPOTENCY_TTL).then(|| r.clone())
    }

    fn insert(&self, tenant: TenantId, key: String, r: Remembered, now: Instant) {
        if self.map.len() >= IDEMPOTENCY_PRUNE_AT {
            self.prune(now);
        }
        self.map.insert((tenant, key), (r, now));
    }

    fn prune(&self, now: Instant) -> usize {
        let before = self.map.len();
        self.map
            .retain(|_, (_, at)| now.saturating_duration_since(*at) < IDEMPOTENCY_TTL);
        before.saturating_sub(self.map.len())
    }
}

/// Keep a load's visibility with its items through the cache put and packing.
struct Loaded {
    items: Vec<MemoryItem>,
    view: Option<ReadView>,
}

type LoadResult = Result<Arc<Loaded>, BackendError>;

/// Calls the backend under `deadline`. A panic in an adapter that is not wrapped in
/// `Resilient` (which catches its own) becomes `Unavailable`; it is not retried here, so
/// `Resilient` stays the only retry layer.
async fn call_backend<T>(
    fo: &FailOpen,
    deadline: Duration,
    call: impl Future<Output = Result<T, BackendError>>,
) -> Result<T, BackendError> {
    match tokio::time::timeout(deadline, AssertUnwindSafe(call).catch_unwind()).await {
        Err(_) => Err(BackendError::Timeout(deadline)),
        Ok(Ok(r)) => r,
        Ok(Err(_panic)) => {
            fo.panicked(Component::Adapter);
            Err(BackendError::Unavailable("adapter panicked".into()))
        }
    }
}

/// Backend failures that stale-if-error answers. `Rejected` is not one: the backend did
/// answer, and serving old data would hide a real error.
fn stale_eligible(e: &BackendError) -> bool {
    matches!(
        e,
        BackendError::Timeout(_) | BackendError::Unavailable(_) | BackendError::CircuitOpen
    )
}

/// One backend call plus the cache put, owning everything it needs so concurrent misses can
/// share it (see [`SingleFlight`]).
struct Load {
    cache: Arc<dyn CacheStore>,
    index: Arc<EntityIndex>,
    fo: Arc<FailOpen>,
    sessions: Arc<Sessions>,
    /// The tenant's ledger lock, unless its guard is off (then it has no reservations).
    ledger_lock: Option<Arc<Mutex<()>>>,
    /// The tenant's cache epoch when the request began (G24). Odd: do not cache.
    epoch: u64,
    backend: Arc<dyn Backend>,
    tenant: TenantId,
    key: Key,
    query: BackendQuery,
    ttl: Duration,
    deadline: Duration,
    now: Instant,
}

impl Load {
    async fn run(self) -> LoadResult {
        // Even in cache bypass the ledger needs the view from before the call.
        let view = self.read_view();
        let mut results = call_backend(
            &self.fo,
            self.deadline,
            self.backend
                .query_batch(&self.tenant, std::slice::from_ref(&self.query)),
        )
        .await?;
        if results.len() != 1 {
            error!(tenant = %self.tenant, got = results.len(), "adapter returned the wrong number of results");
            return Err(BackendError::Rejected(format!(
                "adapter returned {} results for 1 query",
                results.len()
            )));
        }
        let items = results.pop().map(|r| r.items).unwrap_or_default();
        if let Some(v) = &view {
            if !TenantEpochs::is_bypass(self.epoch) {
                self.store(&items, v.cache_seq()).await;
            }
        }
        Ok(Arc::new(Loaded { items, view }))
    }

    /// A reservation takes its number and registers under this same lock (ADR-017).
    /// If either lookup fails, answer without caching or advancing the ledger.
    fn read_view(&self) -> Option<ReadView> {
        let _held = self
            .ledger_lock
            .as_ref()
            .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner));
        let at = self
            .fo
            .run(Component::Cache, || self.cache.write_seq(&self.tenant))?;
        if self.ledger_lock.is_none() {
            return Some(ReadView::at(at));
        }
        self.fo.run(Component::Sessions, || {
            self.sessions.read_view(&self.tenant, at, clock_now())
        })
    }

    /// Caches the result. Best effort: any failure here costs a future miss, never this
    /// answer.
    async fn store(&self, items: &[MemoryItem], loaded_at: WriteSeq) {
        let Some(entry) = self.fo.run(Component::Cache, || {
            CacheEntry::new(
                items.to_vec(),
                LoadInfo {
                    query_entities: self.query.entities(),
                    loaded_at,
                    source: self.backend.id(),
                    ttl: self.ttl,
                    speculative: false,
                },
                self.now,
            )
        }) else {
            return;
        };
        let deps = entry.entities.to_vec();
        let epochs = self.fo.epochs();
        if epochs.get(&self.tenant) != self.epoch {
            // The tenant entered (or left) cache bypass during the call. Only saves a
            // pointless insert: the check after the put is the guard.
            return;
        }
        let outcome = self
            .fo
            .run_async(Component::Cache, self.cache.put(self.key.clone(), entry))
            .await;
        if epochs.get(&self.tenant) != self.epoch {
            // G24: a write record failed while we were storing, so this result may predate
            // that write and nothing in the write log would refuse it. Take it back out.
            // If even that fails, (re-)enter bypass: its flush removes it.
            if self
                .fo
                .always(Component::Cache, || self.cache.remove(&self.key))
                .is_none()
            {
                self.fo.enter_bypass(&self.tenant);
            }
            return;
        }
        match outcome {
            // Indexed after the put: an entry the put refused needs no eviction, and a write
            // that lands in between is caught by the cache's own check on read.
            Some(PutOutcome::Stored) => {
                self.fo
                    .run(Component::Index, || self.index.register(&self.key, &deps));
            }
            other => debug!(tenant = %self.tenant, outcome = ?other, "result not cached"),
        }
    }
}

/// The engine. Cheap to share behind an `Arc`.
pub struct Engine {
    cache: Arc<dyn CacheStore>,
    backends: Registry,
    packer: Arc<dyn Packer>,
    sessions: Arc<Sessions>,
    idempotency: Idempotency,
    flights: SingleFlight<LoadResult>,
    index: Arc<EntityIndex>,
    fo: Arc<FailOpen>,
    /// One per tenant, around a reserving check and around a read report (ADR-017).
    ledger_locks: DashMap<TenantId, Arc<Mutex<()>>>,
    audit: AuditLog,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("backends", &self.backends)
            .field("sessions", &self.sessions.len())
            .finish_non_exhaustive()
    }
}

impl Engine {
    /// Builds the engine from its parts.
    pub fn new(
        cache: Arc<dyn CacheStore>,
        backends: Registry,
        packer: Arc<dyn Packer>,
        sessions: Arc<Sessions>,
    ) -> Self {
        let index = Arc::new(EntityIndex::new(Arc::clone(&cache)));
        Engine {
            cache,
            backends,
            packer,
            sessions,
            idempotency: Idempotency::default(),
            flights: SingleFlight::new(),
            index,
            fo: Arc::new(FailOpen::default()),
            ledger_locks: DashMap::new(),
            audit: AuditLog::default(),
        }
    }

    /// Sends events to this audit log (ADR-016). Without it, nothing is logged.
    #[must_use]
    pub fn with_audit(mut self, audit: AuditLog) -> Self {
        self.audit = audit;
        self
    }

    /// The audit log.
    pub fn audit(&self) -> &AuditLog {
        &self.audit
    }

    /// Replaces the component breaker policy (see [`crate::failopen`]). For tests and tuning.
    #[must_use]
    pub fn with_component_policy(mut self, policy: ComponentPolicy) -> Self {
        self.fo = Arc::new(FailOpen::new(policy));
        self
    }

    /// The fail-open guard: counters, component breakers, tenant bypass state.
    pub fn fail_open(&self) -> &FailOpen {
        &self.fo
    }

    /// The session tracker.
    pub fn sessions(&self) -> &Sessions {
        &self.sessions
    }

    /// The tenant's ledger lock (ADR-017). Held only around synchronous ledger and cache
    /// calls, never across an await.
    fn ledger_lock(&self, tenant: &TenantId) -> Arc<Mutex<()>> {
        Arc::clone(self.ledger_locks.entry(tenant.clone()).or_default().value())
    }

    /// The tenant's ledger lock if its guard is on: only then can it have reservations.
    fn guarded_lock(&self, t: &Tenant) -> Option<Arc<Mutex<()>>> {
        (t.config.guard != GuardMode::Off).then(|| self.ledger_lock(&t.id))
    }

    fn backend(&self, t: &Tenant) -> Result<Arc<dyn Backend>, ApiError> {
        self.backends.get(&t.id).ok_or_else(|| {
            error!(tenant = %t.id, "no backend configured for an authenticated tenant");
            ApiError::Internal
        })
    }

    /// Answers a recall from the cache if it can, otherwise from the backend (and caches
    /// the result). Concurrent misses on one key share a single backend call. If the
    /// backend fails, a recently expired entry may answer instead (stale-if-error, G23).
    pub async fn recall(&self, t: &Tenant, req: RecallRequest) -> Result<Recall, ApiError> {
        req.validate()?;
        let now = clock_now();
        let backend = self.backend(t)?;
        let query = req.backend_query();
        let key = Key::derive(&t.id, &backend.id(), &query);
        let epoch = self.fo.epochs().get(&t.id);
        // The session's read-your-writes floor. If the tracker fails we do not know it, so
        // this request reads nothing from the cache.
        let floor = self.fo.run(Component::Sessions, || {
            self.sessions.touch(&t.id, &req.session, now);
            self.sessions.last_write(&t.id, &req.session)
        });
        let reads = match floor {
            Some(floor) if !req.bypasses_cache() && !TenantEpochs::is_bypass(epoch) => Some(floor),
            _ => None,
        };
        if let Some(floor) = reads {
            if let Some(e) = self.servable(&key, now, &req, floor).await {
                let age = now.saturating_duration_since(e.created_at);
                return Ok(self.packed(
                    t,
                    &e.items,
                    &req,
                    CacheOutcome::Hit,
                    Some(age),
                    Some(&ReadView::at(e.loaded_at)),
                ));
            }
        }

        if TenantEpochs::is_bypass(epoch) {
            // Cache bypass (G24): no sharing either, since followers would have to re-read
            // through the cache. Straight to the backend.
            let result = self.load(t, &backend, &key, &query, now, epoch).run().await;
            return self.answer(t, &key, &req, reads, result).await;
        }

        let load = self.load(t, &backend, &key, &query, now, epoch);
        let (result, role) = self.flights.run(&key, move || load.run()).await;
        let result = match (result, role) {
            (Ok(_), Role::Follower) => {
                // We joined a load that may have started before something this request must
                // see: this session's own last write, or another session's acknowledged
                // write. Re-read through the cache, which applies every staleness check, and
                // load directly if it refuses.
                if let Some(floor) = reads {
                    if let Some(e) = self.servable(&key, now, &req, floor).await {
                        return Ok(self.packed(
                            t,
                            &e.items,
                            &req,
                            CacheOutcome::Miss,
                            None,
                            Some(&ReadView::at(e.loaded_at)),
                        ));
                    }
                }
                self.load(t, &backend, &key, &query, now, epoch).run().await
            }
            (r, _) => r,
        };
        self.answer(t, &key, &req, reads, result).await
    }

    /// Packs a loaded result, or answers a backend failure from a stale entry if allowed.
    async fn answer(
        &self,
        t: &Tenant,
        key: &Key,
        req: &RecallRequest,
        reads: Option<WriteSeq>,
        result: LoadResult,
    ) -> Result<Recall, ApiError> {
        match result {
            Ok(load) => Ok(self.packed(
                t,
                &load.items,
                req,
                CacheOutcome::Miss,
                None,
                load.view.as_ref(),
            )),
            Err(err) => match self.stale(t, key, req, reads, &err).await {
                Some(recall) => Ok(recall),
                None => Err(err.into()),
            },
        }
    }

    /// Stale-if-error (G23): an entry that expired less than `stale_if_error` ago, if the
    /// failure qualifies and every other check passes. `reads` is the session floor, or
    /// `None` when this request may not read the cache at all.
    async fn stale(
        &self,
        t: &Tenant,
        key: &Key,
        req: &RecallRequest,
        reads: Option<WriteSeq>,
        err: &BackendError,
    ) -> Option<Recall> {
        let floor = reads?;
        let grace = t.config.stale_if_error.get();
        if !stale_eligible(err) || grace.is_zero() {
            return None;
        }
        // Re-read: a write record may have failed while the load ran. In bypass the write
        // log is missing stamps, so its check cannot be trusted (G24).
        if TenantEpochs::is_bypass(self.fo.epochs().get(&t.id)) {
            return None;
        }
        let e = self
            .fo
            .run_async(Component::Cache, self.cache.get_stale(key, grace))
            .await
            .flatten()?;
        let now = clock_now();
        let age = now.saturating_duration_since(e.created_at);
        let within_max = req.max_staleness.is_none_or(|max| age <= max);
        if e.loaded_at < floor || !within_max {
            return None;
        }
        self.fo.counters().count_stale_served();
        warn!(tenant = %t.id, error = %err, age_ms = age.as_millis(), "backend failing; served a stale entry");
        Some(self.packed(
            t,
            &e.items,
            req,
            CacheOutcome::Stale,
            Some(age),
            Some(&ReadView::at(e.loaded_at)),
        ))
    }

    /// The cached entry for `key`, if this request may be served from it: present, valid
    /// under the write log (checked by the store), within `max_staleness`, and loaded after
    /// this session's own last write. Promotes a speculative entry on use.
    async fn servable(
        &self,
        key: &Key,
        now: Instant,
        req: &RecallRequest,
        own_last_write: WriteSeq,
    ) -> Option<Arc<CacheEntry>> {
        let e = self
            .fo
            .run_async(Component::Cache, self.cache.get(key))
            .await
            .flatten()?;
        if !(e.is_fresh(now, req.max_staleness) && e.loaded_at >= own_last_write) {
            return None;
        }
        if e.speculative {
            self.fo.run(Component::Cache, || self.cache.promote(key));
        }
        Some(e)
    }

    /// Record asked and shown entities against the view of the result we actually serve.
    fn packed(
        &self,
        t: &Tenant,
        items: &[MemoryItem],
        req: &RecallRequest,
        outcome: CacheOutcome,
        age: Option<Duration>,
        view: Option<&ReadView>,
    ) -> Recall {
        let packed = self
            .fo
            .run(Component::Packer, || self.packer.pack(items, req.budget))
            .unwrap_or_else(|| fallback_pack(items, req.budget));
        if let Some(view) = view {
            let shown = packed.items.iter().flat_map(|i| i.entities.iter());
            let asked = req.filters.entity_ids.iter();
            let lock = self.guarded_lock(t);
            let _held = lock
                .as_ref()
                .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner));
            let now = clock_now();
            self.fo.run(Component::Sessions, || {
                self.sessions
                    .note_read_view(&t.id, &req.session, asked.chain(shown), view, now);
            });
        }
        Recall {
            packed,
            outcome,
            age,
        }
    }

    fn load(
        &self,
        t: &Tenant,
        backend: &Arc<dyn Backend>,
        key: &Key,
        query: &BackendQuery,
        now: Instant,
        epoch: u64,
    ) -> Load {
        Load {
            cache: Arc::clone(&self.cache),
            index: Arc::clone(&self.index),
            fo: Arc::clone(&self.fo),
            sessions: Arc::clone(&self.sessions),
            ledger_lock: self.guarded_lock(t),
            epoch,
            backend: Arc::clone(backend),
            tenant: t.id.clone(),
            key: key.clone(),
            query: query.clone(),
            ttl: t.config.ttl.get(),
            deadline: backstop(t),
            now,
        }
    }

    /// Loads currently in flight (shared by concurrent misses).
    pub fn loads_in_flight(&self) -> usize {
        self.flights.in_flight()
    }

    /// Forwards a fact to the backend, then marks every entity it touched as written.
    pub async fn remember(
        &self,
        t: &Tenant,
        session: &SessionId,
        fact: Fact,
    ) -> Result<Remembered, ApiError> {
        self.remember_based_on(t, session, fact, &[]).await
    }

    /// [`Engine::remember`], also checking `based_on`: entities the fact relied on without
    /// being about them (TG4). BAiD reports, or in protect mode refuses, a write when one of
    /// them changed after this session last read it.
    ///
    /// Unless the guard is off, a write the check lets through is reserved for the backend
    /// call (C8), like a store wrapper's: another session's check meanwhile finds it
    /// `pending`. The reservation ends confirmed when the write is recorded, and released
    /// when the backend rejects it; if this call is dropped mid-write it expires into an
    /// assumed write.
    pub async fn remember_based_on(
        &self,
        t: &Tenant,
        session: &SessionId,
        fact: Fact,
        based_on: &[EntityId],
    ) -> Result<Remembered, ApiError> {
        fact.validate()?;
        if based_on.len() > Fact::MAX_ENTITIES {
            return Err(ApiError::InvalidArgument(format!(
                "based_on names at most {} entities",
                Fact::MAX_ENTITIES
            )));
        }
        let now = clock_now();
        if let Some(k) = &fact.idempotency_key {
            if k.is_empty() || k.len() > MAX_IDEMPOTENCY_KEY {
                return Err(ApiError::InvalidArgument(format!(
                    "idempotency_key must be 1 to {MAX_IDEMPOTENCY_KEY} bytes"
                )));
            }
            if let Some(mut prev) = self.idempotency.get(&t.id, k, now) {
                prev.replayed = true;
                return Ok(prev);
            }
        }
        let backend = self.backend(t)?;
        // Refused before the backend sees it: nothing to record or invalidate. Otherwise
        // the write is reserved for the length of the backend call (C8), so a teammate's
        // check in the meantime finds it, and the reservation ends when it is recorded.
        let reserve = (t.config.guard != GuardMode::Off && !fact.entities.is_empty())
            .then_some(Source::Proxy);
        let ttl = t.config.reservation_ttl.get().max(backstop(t));
        let checked = self
            .check_and_reserve(t, session, &fact.entities, based_on, reserve, ttl, now)
            .inspect_err(|e| self.audit_refused(t, session, WritePath::Remember, e))?;
        let reservation = checked.reservation.map(|r| r.id);
        // Counted only once the backend acknowledges the write.
        let unchecked = match t.config.guard {
            GuardMode::Off => None,
            GuardMode::Shadow | GuardMode::Protect => Some(Unchecked {
                entities: checked.unchecked,
                named_none: fact.entities.is_empty() && based_on.is_empty(),
            }),
        };
        let audit_written = |unchecked: &[EntityId], named_none: bool| {
            self.audit_event(
                t,
                Event::new(
                    WritePath::Remember,
                    session,
                    t.config.guard,
                    Outcome::Written,
                    &checked.stale_writes,
                    &checked.stale_reads,
                    unchecked,
                    named_none,
                ),
            );
        };
        let result = call_backend(&self.fo, backstop(t), backend.write(&t.id, &fact)).await;

        let ack = match result {
            Ok(ack) => ack,
            Err(e) => {
                // A timeout, dropped connection or adapter panic may still have applied the
                // write, so treat its entities as written: that costs misses, never a wrong
                // answer. A rejection was definitely not applied; its reservation is
                // released, which leaves an assumed write (ADR-017): teammates who read
                // before it re-read once.
                if matches!(e, BackendError::Rejected(_)) {
                    self.fo.counters().count_remember_rejected();
                    if let Some(id) = &reservation {
                        self.release_reservation(t, session, id, Source::Proxy);
                    }
                } else {
                    self.record_write(t, session, &fact.entities, now).await;
                    if let Some(id) = &reservation {
                        self.confirm_reservation(t, session, id, Source::Proxy);
                    }
                    // Treated as written, so logged as written; unchecked entities are
                    // counted only for acknowledged writes, and so left out here.
                    audit_written(&[], false);
                    warn!(tenant = %t.id, error = %e, "write failed; its entities are treated as written");
                }
                return Err(e.into());
            }
        };

        let mut entities = fact.entities.clone();
        entities.extend(ack.entities.iter().cloned());
        entities.sort_unstable();
        entities.dedup();
        self.record_write(t, session, &entities, now).await;
        if let Some(id) = &reservation {
            // After the write is recorded, so its entities never look unwritten in between.
            self.confirm_reservation(t, session, id, Source::Proxy);
        }

        let named_none = unchecked.as_ref().is_some_and(|u| u.named_none);
        let unchecked = unchecked
            .map(|u| self.count_unchecked(t, u))
            .unwrap_or_default();
        audit_written(&unchecked, named_none);
        let r = Remembered {
            node: ack.node,
            entities,
            version: ack.version,
            replayed: false,
            stale_writes: checked.stale_writes,
            stale_reads: checked.stale_reads,
            unchecked,
        };
        if let Some(k) = fact.idempotency_key {
            self.idempotency.insert(t.id.clone(), k, r.clone(), now);
        }
        Ok(r)
    }

    /// The stale check before a write (ADR-012), shared by `remember` and the ledger check:
    /// the stale writes and stale reads found (shadow), or the refusal (protect). `basis` is
    /// `based_on` without the written entities ([`basis`]).
    fn check_write(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        basis: &[EntityId],
        now: Instant,
    ) -> Result<(Vec<StaleWrite>, Vec<StaleWrite>), ApiError> {
        let (stale_writes, stale_reads) = match t.config.guard {
            GuardMode::Off => return Ok((Vec::new(), Vec::new())),
            GuardMode::Shadow | GuardMode::Protect => (
                self.stale_writes(t, session, entities, now),
                self.stale_reads(t, session, basis, now),
            ),
        };
        if t.config.guard == GuardMode::Protect
            && !(stale_writes.is_empty() && stale_reads.is_empty())
        {
            self.fo.counters().count_stale_refused();
            return Err(ApiError::StaleWrite {
                writes: stale_writes,
                reads: stale_reads,
            });
        }
        Ok((stale_writes, stale_reads))
    }

    /// Ledger API (ADR-014): records that a store wrapper's `session` read `entities` from
    /// the team's store, as of BAiD's current write number. Report a read *before* reading
    /// the store when its entities are known (a key lookup): a write another session
    /// reports between the store read and this report would otherwise count as seen.
    /// Another session's pending reservation holds the read below its number (ADR-017).
    /// Best effort: a tracker failure records nothing.
    pub fn ledger_read(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
    ) -> Result<(), ApiError> {
        if entities.is_empty() || entities.len() > MAX_LEDGER_READ_ENTITIES {
            return Err(ApiError::InvalidArgument(format!(
                "entities must name 1 to {MAX_LEDGER_READ_ENTITIES} entities"
            )));
        }
        let now = clock_now();
        // Under the lock: a reservation takes its number and records itself in one step,
        // so this read either sees the reservation or gets a number below it.
        let lock = self.ledger_lock(&t.id);
        let _held = lock.lock().unwrap_or_else(PoisonError::into_inner);
        let at = self
            .fo
            .run(Component::Cache, || self.cache.write_seq(&t.id));
        self.fo.run(Component::Sessions, || {
            self.sessions.touch(&t.id, session, now);
            if let Some(at) = at {
                self.sessions.note_read(&t.id, session, entities, at, now);
            }
        });
        Ok(())
    }

    /// Ledger API (ADR-014): the stale check for a write a store wrapper is about to make,
    /// by the same rules as [`Engine::remember_based_on`]. Shadow: the findings, logged and
    /// counted. Protect: [`ApiError::StaleWrite`] if any entity changed, and the wrapper
    /// must not write. Report the write with [`Engine::ledger_written`] once applied.
    ///
    /// Without `reserve`, nothing is recorded. With it (ADR-017), a check that lets the
    /// write through also reserves it ([`Checked::reservation`]), unless the guard is off,
    /// the tenant's pending limit is reached or the ledger fails: then the write is reported
    /// plainly, as without `reserve`.
    pub fn ledger_check(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        based_on: &[EntityId],
        reserve: bool,
    ) -> Result<Checked, ApiError> {
        validate_ledger_write(entities, based_on)?;
        let now = clock_now();
        self.fo.run(Component::Sessions, || {
            self.sessions.touch(&t.id, session, now);
        });
        let reserve = (reserve && t.config.guard != GuardMode::Off).then_some(Source::Wrapper);
        let ttl = t.config.reservation_ttl.get();
        let checked = self
            .check_and_reserve(t, session, entities, based_on, reserve, ttl, now)
            .inspect_err(|e| self.audit_refused(t, session, WritePath::Check, e))?;
        // Unchecked entities alone are logged when the write is reported (counted there).
        if !(checked.stale_writes.is_empty() && checked.stale_reads.is_empty()) {
            self.audit_event(
                t,
                Event::new(
                    WritePath::Check,
                    session,
                    t.config.guard,
                    Outcome::Reported,
                    &checked.stale_writes,
                    &checked.stale_reads,
                    &checked.unchecked,
                    false,
                ),
            );
        }
        if checked.reservation.is_some() {
            // After the lock: eviction only frees memory and counts the reloads; the write
            // number already keeps every dependent entry from being served.
            self.evict_reserved(t, entities);
        }
        Ok(checked)
    }

    /// The check and reservation of [`Engine::ledger_check`] and [`Engine::remember`],
    /// reserving for `reserve` if given. A reserving check holds the tenant's lock from the
    /// check to the reservation, so of two reserving checks on one entity only the first
    /// passes.
    #[allow(clippy::too_many_arguments)]
    fn check_and_reserve(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        based_on: &[EntityId],
        reserve: Option<Source>,
        ttl: Duration,
        now: Instant,
    ) -> Result<Checked, ApiError> {
        let basis = basis(entities, based_on);
        let lock = reserve.map(|_| self.ledger_lock(&t.id));
        let _held = lock
            .as_ref()
            .map(|l| l.lock().unwrap_or_else(PoisonError::into_inner));
        let (stale_writes, stale_reads) = self.check_write(t, session, entities, &basis, now)?;
        let unchecked = match t.config.guard {
            GuardMode::Off => Vec::new(),
            // Before reserving: after it, this session is the entities' newest writer.
            GuardMode::Shadow | GuardMode::Protect => {
                self.unchecked(t, session, entities, &basis).entities
            }
        };
        let reservation =
            reserve.and_then(|source| self.reserve(t, session, entities, ttl, source, now));
        Ok(Checked {
            stale_writes,
            stale_reads,
            unchecked,
            reservation,
        })
    }

    /// Reserves a write the check let through, for `ttl`, made by `source`: takes a write
    /// number for its
    /// entities (which stamps them in the cache: only extra misses, see
    /// [`Engine::evict_reserved`]) and records the reservation. `None` if either fails or
    /// the tenant's pending limit is reached; never a reason for bypass.
    fn reserve(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        ttl: Duration,
        source: Source,
        now: Instant,
    ) -> Option<Reservation> {
        let made = self
            .fo
            .run(Component::Sessions, || {
                self.sessions
                    .reserve(&t.id, session, entities, now, ttl, source, || {
                        self.fo.run(Component::Cache, || {
                            self.cache.mark_written(&t.id, entities)
                        })
                    })
            })
            .flatten();
        self.fo.counters().count_reservation(source, made.is_some());
        match made {
            Some(r) => {
                debug!(tenant = %t.id, reservation = %r.id, seq = r.seq, "write reserved");
                Some(Reservation {
                    id: r.id,
                    expires_in: r.expires.saturating_duration_since(now),
                })
            }
            None => {
                warn!(tenant = %t.id, "check could not reserve the write; it goes ahead unreserved");
                None
            }
        }
    }

    /// Evicts the cached recall results that depend on a reservation's entities, as a
    /// reported write does, and counts them: each is reloaded from the backend on its next
    /// recall (`baid_reservation_evictions_total`). Results loaded while the reservation is
    /// pending are evicted again by the report. Best effort.
    fn evict_reserved(&self, t: &Tenant, entities: &[EntityId]) {
        if let Some(r) = self
            .fo
            .run(Component::Index, || self.index.evict(&t.id, entities))
        {
            self.fo
                .counters()
                .count_reservation_evictions(r.keys_evicted);
            debug!(tenant = %t.id, entities = r.entities, keys_evicted = r.keys_evicted, "reservation invalidated");
        }
    }

    /// Ledger API (ADR-014): records a write a store wrapper applied to the team's store,
    /// exactly as an acknowledged `remember` is recorded: the entities get a write number
    /// with `session` as their newest writer, BAiD's cached results that depend on them are
    /// invalidated, and the session's read-your-writes floor rises. Entities the stale check
    /// could not cover are counted here, once the write is known to be applied (C2).
    /// Reporting the same write twice without a reservation only gives it a newer write
    /// number.
    ///
    /// With `reservation` (ADR-017), the report also ends that reservation, as confirmed;
    /// reserved entities the report leaves out become assumed writes. A reservation the
    /// session no longer holds changes nothing about the write; it is counted as a late
    /// report. A reservation this session already reported (a retry after a lost answer,
    /// within twice the tenant's `reservation_ttl`) is a duplicate: counted, and nothing is
    /// recorded again.
    pub async fn ledger_written(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        based_on: &[EntityId],
        reservation: Option<&ReservationId>,
    ) -> Result<(), ApiError> {
        validate_ledger_write(entities, based_on)?;
        let now = clock_now();
        if let Some(id) = reservation {
            let retried = self
                .fo
                .run(Component::Sessions, || {
                    self.sessions.already_reported(&t.id, session, id, now)
                })
                .unwrap_or(false);
            if retried {
                self.duplicate_report(t, id);
                return Ok(());
            }
        }
        let basis = basis(entities, based_on);
        // Before the write is recorded: after it, this session is the newest writer.
        let unchecked = match t.config.guard {
            GuardMode::Off => None,
            GuardMode::Shadow | GuardMode::Protect => {
                Some(self.unchecked(t, session, entities, &basis))
            }
        };
        let mut written = entities.to_vec();
        written.sort_unstable();
        written.dedup();
        self.record_write(t, session, &written, now).await;
        if let Some(u) = unchecked {
            let named_none = u.named_none;
            let entities = self.count_unchecked(t, u);
            self.audit_event(
                t,
                Event::new(
                    WritePath::Report,
                    session,
                    t.config.guard,
                    Outcome::Written,
                    &[],
                    &[],
                    &entities,
                    named_none,
                ),
            );
        }
        if let Some(id) = reservation {
            // After the write is recorded, so its entities never look unwritten in between.
            self.confirm_reservation(t, session, id, Source::Wrapper);
        }
        Ok(())
    }

    /// Ends `session`'s reservation `id` because its write was recorded, and counts how,
    /// under `source`. A `remember`'s reservation id never leaves the engine, so the caller
    /// knows who made it: `remember` confirms its own, the ledger API a wrapper's.
    fn confirm_reservation(
        &self,
        t: &Tenant,
        session: &SessionId,
        id: &ReservationId,
        source: Source,
    ) {
        let report = self.fo.run(Component::Sessions, || {
            self.sessions
                .confirm_reservation(&t.id, session, id, clock_now())
        });
        match report {
            Some(Report::Confirmed) => {
                self.fo
                    .counters()
                    .count_reservations_ended(source, Ending::Confirmed, 1);
            }
            Some(Report::Late { ended }) => {
                if let Some(how) = ended {
                    self.fo.counters().count_reservations_ended(source, how, 1);
                }
                self.late_report(t, id);
            }
            // A report raced its own retry past `ledger_written`'s check: both recorded.
            Some(Report::Duplicate) => self.duplicate_report(t, id),
            None => self.late_report(t, id),
        }
    }

    fn late_report(&self, t: &Tenant, id: &ReservationId) {
        self.fo.counters().count_late_report();
        debug!(tenant = %t.id, reservation = %id, "write reported after its reservation ended");
    }

    fn duplicate_report(&self, t: &Tenant, id: &ReservationId) {
        self.fo.counters().count_duplicate_report();
        debug!(tenant = %t.id, reservation = %id, "write report repeated; already recorded");
    }

    /// Ledger API (ADR-017): ends `session`'s reservation because the wrapper's store call
    /// failed. Its entities keep the reserved number as an assumed write, and other
    /// sessions' reads of them are no longer held back. A reservation the session does not
    /// hold (ended, never known) is ignored, so a release can be retried.
    pub fn ledger_release(&self, t: &Tenant, session: &SessionId, id: &ReservationId) {
        self.release_reservation(t, session, id, Source::Wrapper);
    }

    /// Ends `session`'s reservation `id` without a write, and counts how, under `source`
    /// (see [`Engine::confirm_reservation`] for why the caller knows it).
    fn release_reservation(
        &self,
        t: &Tenant,
        session: &SessionId,
        id: &ReservationId,
        source: Source,
    ) {
        let now = clock_now();
        let ended = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.touch(&t.id, session, now);
                self.sessions.release_reservation(&t.id, session, id, now)
            })
            .flatten();
        if let Some(how) = ended {
            self.fo.counters().count_reservations_ended(source, how, 1);
            debug!(tenant = %t.id, reservation = %id, ending = crate::failopen::ending_label(how), "reservation released");
        }
    }

    /// Shadow mode (ADR-012): the entities this write is stale for. Logged and counted;
    /// never refuses the write. A tracker failure means "none found".
    fn stale_writes(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        now: Instant,
    ) -> Vec<StaleWrite> {
        let stale = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.stale_writes(&t.id, session, entities, now)
            })
            .unwrap_or_default();
        if !stale.is_empty() {
            self.fo.counters().count_stale_writes(stale.len());
            warn!(tenant = %t.id, entities = stale.len(), "stale write: another session changed these entities after this session last saw them");
            debug!(tenant = %t.id, stale = ?stale, "stale write details");
        }
        stale
    }

    /// The entities of this write the stale check cannot cover (C2), and whether it named
    /// none at all. A tracker failure means "none found".
    fn unchecked(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        basis: &[EntityId],
    ) -> Unchecked {
        let all: Vec<EntityId> = entities.iter().chain(basis).cloned().collect();
        let entities = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.unchecked(&t.id, session, &all)
            })
            .unwrap_or_default();
        Unchecked {
            entities,
            named_none: all.is_empty(),
        }
    }

    /// Queues `event`, if any, for the tenant's audit log (ADR-016). Never waits or fails.
    fn audit_event(&self, t: &Tenant, event: Option<Event>) {
        if let Some(e) = event {
            self.audit.record(&t.id, e, self.fo.counters());
        }
    }

    /// Logs a write protect mode refused; any other error is not an audit event.
    fn audit_refused(&self, t: &Tenant, session: &SessionId, path: WritePath, e: &ApiError) {
        if let ApiError::StaleWrite { writes, reads } = e {
            self.audit_event(
                t,
                Event::new(
                    path,
                    session,
                    t.config.guard,
                    Outcome::Refused,
                    writes,
                    reads,
                    &[],
                    false,
                ),
            );
        }
    }

    /// Counts an applied write the stale check could not fully cover; returns its entities.
    fn count_unchecked(&self, t: &Tenant, u: Unchecked) -> Vec<EntityId> {
        if u.named_none || !u.entities.is_empty() {
            self.fo.counters().count_unchecked(u.entities.len());
            debug!(tenant = %t.id, unchecked = ?u.entities, named_none = u.named_none, "write not fully covered by the stale check");
        }
        u.entities
    }

    /// TG4: the `based_on` entities another session wrote after this session last saw
    /// them. Logged and counted like stale writes; a tracker failure means "none found".
    fn stale_reads(
        &self,
        t: &Tenant,
        session: &SessionId,
        basis: &[EntityId],
        now: Instant,
    ) -> Vec<StaleWrite> {
        if basis.is_empty() {
            return Vec::new();
        }
        let stale = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.stale_writes(&t.id, session, basis, now)
            })
            .unwrap_or_default();
        if !stale.is_empty() {
            self.fo.counters().count_stale_reads(stale.len());
            warn!(tenant = %t.id, entities = stale.len(), "stale read: a write relied on entities another session changed after this session last saw them");
            debug!(tenant = %t.id, stale = ?stale, "stale read details");
        }
        stale
    }

    /// Records a write that was acknowledged (or may have been applied): stamps its
    /// entities in the write log, raises the session's read-your-writes floor, and evicts
    /// dependent entries.
    ///
    /// The stamp and the floor are what keep the cache correct, so they run even while
    /// their component is bypassed. If either fails, the cache can no longer tell which
    /// entries this write made stale: the tenant goes into cache bypass, and leaves it only
    /// after a successful flush (G24). Eviction is only a memory optimisation.
    async fn record_write(
        &self,
        t: &Tenant,
        session: &SessionId,
        entities: &[EntityId],
        now: Instant,
    ) {
        let seq = self.fo.always(Component::Cache, || {
            self.cache.mark_written(&t.id, entities)
        });
        let recorded = seq.and_then(|seq| {
            self.fo.always(Component::Sessions, || {
                self.sessions.note_write(&t.id, session, seq, now);
            })
        });
        if let Some(seq) = seq {
            // Stale-write detection only: best effort, never a reason for cache bypass.
            self.fo.run(Component::Sessions, || {
                self.sessions
                    .note_entities_written(&t.id, session, entities, seq, now);
            });
        }
        if recorded.is_none() {
            self.fo.enter_bypass(&t.id);
            // Try to recover at once; housekeeping retries if the flush fails.
            self.leave_bypass(&t.id).await;
        }
        if let Some(r) = self
            .fo
            .run_async(Component::Index, self.index.on_write(&t.id, entities))
            .await
        {
            debug!(tenant = %t.id, entities = r.entities, keys_evicted = r.keys_evicted, "write invalidated");
        }
    }

    /// Flushes a bypassed tenant's cache and, if that succeeds, ends the bypass (G24).
    /// Returns true if the tenant is out of bypass afterwards.
    async fn leave_bypass(&self, tenant: &TenantId) -> bool {
        let from = self.fo.epochs().get(tenant);
        if !TenantEpochs::is_bypass(from) {
            return true;
        }
        let flushed = self
            .fo
            .always_async(
                Component::Cache,
                self.cache.flush(FlushScope::Tenant(tenant.clone())),
            )
            .await;
        if flushed.is_none() {
            self.fo.counters().count_bypass_flush_failure();
            warn!(tenant = %tenant, "flush failed; tenant stays in cache bypass");
            return false;
        }
        self.fo.leave_bypass(tenant, from)
    }

    /// Retries the flush for every tenant in cache bypass. Returns how many are still in
    /// bypass. Run periodically (housekeeping).
    pub async fn recover(&self) -> usize {
        let mut still = 0;
        for tenant in self.fo.epochs().bypassed() {
            if !self.leave_bypass(&tenant).await {
                still += 1;
            }
        }
        still
    }

    /// What is degraded right now: backends with an open or half-open breaker, tenants in
    /// cache bypass, bypassed internal components (G25).
    pub fn degraded(&self) -> Degraded {
        let bypassed = self.fo.epochs().bypassed();
        let mut tenants: Vec<(TenantId, Vec<DegradedReason>)> = self
            .backends
            .tenants()
            .filter_map(|tenant| {
                let mut why = Vec::new();
                match self.backends.breaker(tenant) {
                    Some(BreakerState::Open) => why.push(DegradedReason::CircuitOpen),
                    Some(BreakerState::HalfOpen) => why.push(DegradedReason::CircuitHalfOpen),
                    Some(BreakerState::Closed) | None => {}
                }
                if bypassed.contains(tenant) {
                    why.push(DegradedReason::CacheBypass);
                }
                (!why.is_empty()).then(|| (tenant.clone(), why))
            })
            .collect();
        tenants.sort_by(|a, b| a.0.cmp(&b.0));
        Degraded {
            tenants,
            components: self.fo.bypassed_components(),
        }
    }

    /// Forgets a session. Returns true if it existed. Its reservations are not ended: each
    /// runs to its expiry, since the write it covers may still land (ADR-017).
    pub fn end_session(&self, t: &Tenant, session: &SessionId) -> bool {
        self.fo
            .run(Component::Sessions, || self.sessions.end(&t.id, session))
            .unwrap_or(false)
    }

    /// Periodic cleanup: idle sessions, old idempotency keys, expired reservations.
    pub fn housekeeping(&self, now: Instant, session_idle: Duration) -> Housekeeping {
        let expired = self
            .fo
            .run(Component::Sessions, || {
                self.sessions.expire_reservations(now)
            })
            .unwrap_or_default();
        let counters = self.fo.counters();
        counters.count_reservations_ended(Source::Wrapper, Ending::Expired, expired.wrapper);
        counters.count_reservations_ended(Source::Proxy, Ending::Expired, expired.proxy);
        Housekeeping {
            reservations_expired: expired.total(),
            sessions_expired: self
                .fo
                .run(Component::Sessions, || {
                    self.sessions.expire_idle(now, session_idle)
                })
                .unwrap_or(0),
            idempotency_keys_expired: self.idempotency.prune(now),
            index_refs_pruned: self
                .fo
                .run(Component::Index, || self.index.prune())
                .unwrap_or(0),
        }
    }

    /// The entity → key index (for inspection and tests).
    pub fn index(&self) -> &EntityIndex {
        &self.index
    }
}
