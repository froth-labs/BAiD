//! Neo4j (or any Bolt server) as a memory backend.
//!
//! # Graph model
//!
//! BAiD keeps its memory in its own namespaced labels, so it can share a database with
//! other data:
//!
//! ```text
//! (:BaidMemory {id, tenant, text, labels, as_of, created_at, version, idempotency_key})
//!     -[:MENTIONS]->
//! (:BaidEntity {tenant, id})
//! ```
//!
//! Every query filters on `tenant`; entity nodes are keyed by `(tenant, id)`, so a
//! `MENTIONS` path never crosses tenants.
//!
//! # Queries
//!
//! - **Search**: the `baid_memory_text` full-text index, with the user's words escaped
//!   (each becomes a quoted term), then tenant, label, entity and `since` filters.
//! - **Neighbourhood**: memories mentioning the entity (hop 1, score 1.0), plus at `hops >= 2`
//!   memories mentioning an entity co-mentioned with it (score 0.5).
//! - **Entity**: the most recent memory mentioning the entity.
//! - **Write**: `CREATE` (or `MERGE` on `(tenant, idempotency_key)` when a key is given, so a
//!   retried write is applied once), then `MERGE` the entities and `MENTIONS` edges.
//!
//! The schema (constraints and indexes) is created on first use with `IF NOT EXISTS`.
//!
//! # Transient errors
//!
//! Concurrent schema creation on a fresh database, and concurrent `MERGE`s of the same
//! entities, can deadlock inside Neo4j. Neo4j aborts one transaction with
//! `Neo.TransientError.Transaction.DeadlockDetected`, rolled back and safe to retry. The
//! adapter retries such transactions itself (a few times, jittered), as Neo4j's official
//! drivers do. neo4rs 0.8 reports an error that arrives while rows are streamed (`PULL`) as
//! an `UnexpectedMessage` holding the server's `FAILURE`; the adapter reads the Neo4j code
//! out of it, so a deadlock there is retried like any other (G29).
//!
//! # Never abandon a Bolt exchange (G29)
//!
//! neo4rs 0.8 returns a connection to its pool however the call that held it ended. A call
//! dropped while waiting for a reply leaves that reply unread, and the pool's recycle
//! (`RESET`, then exactly one reply read) consumes it in place of its own: from then on
//! every reply on that connection answers the previous request. So:
//!
//! - Each call runs its transaction, with the transient retries above, to completion on
//!   its own task. The caller's timeout only stops the caller waiting. The task is then
//!   *detached*: it finishes the exchange in progress and starts no new attempt.
//! - Detached calls are capped per tenant ([`BoltConfig::max_detached_per_tenant`]) and in
//!   total ([`BoltConfig::max_detached`]). At a cap, new calls fail at once with
//!   `Unavailable`, which the breaker counts, instead of queueing behind the leftovers.
//! - A call takes one of `max_connections` slots before its task starts and holds it until
//!   the task ends, so the only wait for a connection is for a slot, which is cancel-safe.
//! - Upper bound. neo4rs 0.8 cannot set a per-transaction timeout: its `BEGIN` carries only
//!   the database name. Neo4j's `db.transaction.timeout` must therefore be set (its default
//!   `0s` means unlimited; `deploy/docker-compose.yml` sets 30 s). The adapter reads it on
//!   first use and warns when it is unlimited, unreadable or above
//!   [`BoltConfig::detached_limit`]. On the client, a task still running at
//!   `detached_limit` is abandoned: the pool is reset first, so the connection it holds is
//!   never handed out again, then the task is dropped.
//! - An error that may leave a connection out of step also resets the pool: anything but a
//!   `FAILURE` or `IGNORED` reply (final replies, so the connection is in step) or an error
//!   raised before anything was sent. A reset swaps in a fresh pool; the old one closes its
//!   connections when its last call ends, and an attempt that got a connection from the old
//!   pool after the reset discards it and starts again.
//!
//! # Tenant guard (G29)
//!
//! Every query also returns each memory's `tenant`. Rows of another tenant are refused: the
//! call fails with `Unavailable` (so nothing is cached), the rows are counted in
//! [`BoltStats::foreign_rows`] and logged without their content, and the pool is reset.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use baid_core::{
    AdapterId, Backend, BackendError, BackendQuery, BackendResult, Capabilities, EntityId, Fact,
    Health, MemoryItem, NodeId, TenantId, WriteAck,
};
use futures::FutureExt;
use neo4rs::{query, ConfigBuilder, Graph, Neo4jClientErrorKind, Neo4jErrorKind, Query};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tracing::{debug, warn};

/// Attempts per call for errors Neo4j marks transient (see `run_to_completion`).
const TRANSIENT_ATTEMPTS: u32 = 5;

/// Times an attempt starts again after getting a connection from a pool that was reset.
const STALE_POOL_ATTEMPTS: u32 = 4;

/// Statements that create the schema. Idempotent.
const SCHEMA: &[&str] = &[
    "CREATE CONSTRAINT baid_memory_id IF NOT EXISTS FOR (m:BaidMemory) REQUIRE m.id IS UNIQUE",
    "CREATE CONSTRAINT baid_memory_idempotency IF NOT EXISTS FOR (m:BaidMemory) REQUIRE (m.tenant, m.idempotency_key) IS UNIQUE",
    "CREATE CONSTRAINT baid_entity_key IF NOT EXISTS FOR (e:BaidEntity) REQUIRE (e.tenant, e.id) IS UNIQUE",
    "CREATE INDEX baid_memory_tenant IF NOT EXISTS FOR (m:BaidMemory) ON (m.tenant)",
    "CREATE FULLTEXT INDEX baid_memory_text IF NOT EXISTS FOR (m:BaidMemory) ON EACH [m.text]",
];

/// Reads the server's transaction timeout (see the module docs).
const TX_TIMEOUT_SETTING: &str =
    "SHOW SETTINGS YIELD name, value WHERE name = 'db.transaction.timeout' RETURN value";

/// Columns every read query returns, after `m` (a memory) and `score` are bound.
const RETURN_ITEM: &str = "
    OPTIONAL MATCH (m)-[:MENTIONS]->(x:BaidEntity)
    WITH m, score, collect(x.id) AS entities
    RETURN m.id AS id, m.tenant AS tenant, m.text AS text, score, entities,
           CASE WHEN m.as_of IS NULL THEN null ELSE m.as_of.epochMillis END AS as_of_ms
    ORDER BY score DESC, m.created_at DESC, id";

const SEARCH: &str = "
    CALL db.index.fulltext.queryNodes('baid_memory_text', $q) YIELD node AS m, score
    WHERE m.tenant = $tenant
      AND ($since IS NULL OR (m.as_of IS NOT NULL AND m.as_of >= datetime($since)))
      AND (size($labels) = 0 OR any(l IN coalesce(m.labels, []) WHERE l IN $labels))
      AND (size($entities) = 0 OR EXISTS {
            MATCH (m)-[:MENTIONS]->(f:BaidEntity)
            WHERE f.tenant = $tenant AND f.id IN $entities })
    WITH m, score ORDER BY score DESC, m.created_at DESC LIMIT $limit";

const NEIGHBOURS_1: &str = "
    MATCH (:BaidEntity {tenant: $tenant, id: $entity})<-[:MENTIONS]-(m:BaidMemory)
    WHERE m.tenant = $tenant
    WITH DISTINCT m, 1.0 AS score ORDER BY m.created_at DESC LIMIT $limit";

const NEIGHBOURS_2: &str = "
    MATCH (e:BaidEntity {tenant: $tenant, id: $entity})
    CALL (e) {
        MATCH (e)<-[:MENTIONS]-(m:BaidMemory)
        RETURN m, 1.0 AS score
      UNION
        MATCH (e)<-[:MENTIONS]-(:BaidMemory)-[:MENTIONS]->(n:BaidEntity)<-[:MENTIONS]-(m:BaidMemory)
        WHERE n.tenant = $tenant AND n <> e
        RETURN m, 0.5 AS score
    }
    WITH m, max(score) AS score WHERE m.tenant = $tenant
    WITH m, score ORDER BY score DESC, m.created_at DESC LIMIT $limit";

const WRITE_TAIL: &str = "
    FOREACH (eid IN $entities |
        MERGE (e:BaidEntity {tenant: $tenant, id: eid})
        MERGE (m)-[:MENTIONS]->(e))
    RETURN m.id AS id, m.tenant AS tenant, m.version AS version";

const WRITE_NEW: &str = "
    CREATE (m:BaidMemory {
        id: randomUUID(), tenant: $tenant, text: $text, labels: $labels,
        as_of: CASE WHEN $as_of IS NULL THEN null ELSE datetime($as_of) END,
        created_at: datetime(), version: 1 })";

const WRITE_IDEMPOTENT: &str = "
    MERGE (m:BaidMemory {tenant: $tenant, idempotency_key: $idempotency_key})
    ON CREATE SET m.id = randomUUID(), m.text = $text, m.labels = $labels,
        m.as_of = CASE WHEN $as_of IS NULL THEN null ELSE datetime($as_of) END,
        m.created_at = datetime(), m.version = 1";

/// Connection settings for [`BoltBackend`]. [`BoltConfig::new`] gives the defaults.
#[derive(Clone, Debug)]
pub struct BoltConfig {
    /// `bolt://host:7687` or `neo4j://host:7687`.
    pub url: String,
    /// User name; `neo4j` when not given.
    pub user: Option<String>,
    /// Password; empty when the server has auth disabled.
    pub password: Option<String>,
    /// Pool size, and the number of calls in flight at once (detached ones included).
    pub max_connections: usize,
    /// How long a caller waits for one call, including the transient retries. neo4rs 0.8
    /// retries some errors internally for up to 60 s and cannot be configured, so without
    /// this a dead server would hold every caller for a minute. A call still running when
    /// it expires is detached, not cancelled (see the module docs).
    pub call_timeout: Duration,
    /// Detached calls one tenant may have before its new calls fail fast.
    pub max_detached_per_tenant: usize,
    /// Detached calls in total before every new call fails fast. At most `max_connections`.
    pub max_detached: usize,
    /// A detached call still running after this long is abandoned and the pool is reset.
    /// Set Neo4j's `db.transaction.timeout` below it, so the server ends such transactions.
    pub detached_limit: Duration,
}

impl BoltConfig {
    /// The defaults: 16 connections, 5 s per call, 4 detached calls per tenant and 8 in
    /// total, abandoned after 60 s.
    pub fn new(url: impl Into<String>) -> Self {
        BoltConfig {
            url: url.into(),
            user: None,
            password: None,
            max_connections: 16,
            call_timeout: Duration::from_secs(5),
            max_detached_per_tenant: 4,
            max_detached: 8,
            detached_limit: Duration::from_secs(60),
        }
    }
}

/// Counters, for tests and metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BoltStats {
    /// Calls whose caller stopped waiting and whose transaction is still running.
    pub detached: u64,
    /// Calls refused at once because a detached-call cap was reached.
    pub failed_fast: u64,
    /// Detached calls abandoned at `detached_limit`.
    pub abandoned: u64,
    /// Times the connection pool was replaced (see the module docs).
    pub pool_resets: u64,
    /// Replies that did not belong to the request they answered.
    pub desyncs: u64,
    /// Rows refused because they belong to another tenant.
    pub foreign_rows: u64,
    /// Transactions retried after a transient Neo4j error.
    pub transient_retries: u64,
}

#[derive(Default)]
struct Counters {
    failed_fast: AtomicU64,
    abandoned: AtomicU64,
    pool_resets: AtomicU64,
    desyncs: AtomicU64,
    foreign_rows: AtomicU64,
    transient_retries: AtomicU64,
}

/// The pool calls currently use, and which reset it belongs to.
struct Pool {
    generation: u64,
    graph: Arc<Graph>,
}

/// Detached calls, in total and per tenant (`None`: calls made for no tenant, e.g. health).
#[derive(Default)]
struct Detached {
    total: usize,
    per_tenant: HashMap<Option<TenantId>, usize>,
}

/// Where one call is: the caller still waits, or it gave up, or the task ended.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Waiting,
    Detached,
    Done,
}

/// State shared by the backend and the tasks running its calls.
struct Shared {
    config: neo4rs::Config,
    pool: Mutex<Pool>,
    /// The generation calls must use; bumped by a reset, before the new pool exists.
    generation: AtomicU64,
    slots: Arc<Semaphore>,
    detached: Mutex<Detached>,
    max_detached: usize,
    max_detached_per_tenant: usize,
    detached_limit: Duration,
    jitter: AtomicU64,
    counters: Counters,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One call's [`Phase`], shared by the caller and the task.
type CallPhase = Arc<Mutex<Phase>>;

/// Held by the caller while it waits: if it is dropped first (timeout, or the caller's own
/// future dropped), the call becomes detached.
struct Waiter<'a> {
    shared: &'a Shared,
    phase: CallPhase,
    tenant: Option<TenantId>,
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let mut phase = lock(&self.phase);
        if *phase == Phase::Waiting {
            *phase = Phase::Detached;
            let mut d = lock(&self.shared.detached);
            d.total += 1;
            *d.per_tenant.entry(self.tenant.clone()).or_default() += 1;
        }
    }
}

/// Held by the task: when it ends, however it ends, the call is done.
struct Finisher {
    shared: Arc<Shared>,
    phase: CallPhase,
    tenant: Option<TenantId>,
}

impl Drop for Finisher {
    fn drop(&mut self) {
        let mut phase = lock(&self.phase);
        if *phase == Phase::Detached {
            let mut d = lock(&self.shared.detached);
            d.total = d.total.saturating_sub(1);
            if let Some(n) = d.per_tenant.get_mut(&self.tenant) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    d.per_tenant.remove(&self.tenant);
                }
            }
        }
        *phase = Phase::Done;
    }
}

impl Shared {
    /// May a new call start? Fails fast at a detached-call cap.
    fn admit(&self, tenant: &Option<TenantId>) -> Result<(), BackendError> {
        let d = lock(&self.detached);
        let mine = d.per_tenant.get(tenant).copied().unwrap_or(0);
        let why = if d.total >= self.max_detached {
            format!("{} detached Bolt calls in flight", d.total)
        } else if mine >= self.max_detached_per_tenant {
            format!("{mine} detached Bolt calls in flight for this tenant")
        } else {
            return Ok(());
        };
        drop(d);
        self.counters.failed_fast.fetch_add(1, Ordering::Relaxed);
        Err(BackendError::Unavailable(format!("{why}; failing fast")))
    }

    /// The pool to use now, built if a reset replaced the last one.
    async fn graph(&self) -> Result<(u64, Arc<Graph>), neo4rs::Error> {
        let want = self.generation.load(Ordering::Acquire);
        {
            let p = lock(&self.pool);
            if p.generation >= want {
                return Ok((p.generation, p.graph.clone()));
            }
        }
        // Lazy: building a pool contacts nothing.
        let fresh = Arc::new(Graph::connect(self.config.clone()).await?);
        let mut p = lock(&self.pool);
        let old = if p.generation < want {
            p.generation = want;
            Some(std::mem::replace(&mut p.graph, fresh))
        } else {
            None
        };
        let current = (p.generation, p.graph.clone());
        drop(p);
        drop(old); // closes its idle connections once its last call ends
        Ok(current)
    }

    /// Stops handing out connections from the current pool. Synchronous, so it can run
    /// before the connection in question is released.
    fn reset_pool(&self, why: &'static str) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.counters.pool_resets.fetch_add(1, Ordering::Relaxed);
        warn!(reason = why, "resetting the Bolt connection pool");
    }

    /// Resets the pool if `e` may have left the connection out of step.
    fn after_error(&self, e: &neo4rs::Error) {
        match connection_state(e) {
            ConnState::InStep => {}
            ConnState::Desynced => {
                self.counters.desyncs.fetch_add(1, Ordering::Relaxed);
                self.reset_pool("a reply did not match its request");
            }
            ConnState::Unknown => {
                self.reset_pool("a Bolt error may have left a connection out of step")
            }
        }
    }

    /// One attempt: `q` in an explicit transaction, every row returned. Explicit
    /// transactions are not retried by the driver (unlike `Graph::execute`, which retries
    /// even authentication failures for up to 60 s).
    async fn attempt(&self, q: &Query) -> Result<Vec<neo4rs::Row>, neo4rs::Error> {
        for _ in 0..STALE_POOL_ATTEMPTS {
            let (generation, graph) = self.graph().await?;
            let mut txn = match graph.start_txn().await {
                Ok(t) => t,
                Err(e) => {
                    self.after_error(&e);
                    return Err(e);
                }
            };
            if self.generation.load(Ordering::Acquire) != generation {
                // The pool was reset while we waited: this may be the connection that
                // caused it. Never use it; the old pool is closed once it is idle.
                continue;
            }
            // Errors below are classified while `txn` still holds the connection, so a
            // reset happens before the connection goes back to the pool.
            let mut stream = match txn.execute(q.clone()).await {
                Ok(s) => s,
                Err(e) => {
                    self.after_error(&e);
                    return Err(e);
                }
            };
            let mut rows = Vec::new();
            loop {
                match stream.next(txn.handle()).await {
                    Ok(Some(row)) => rows.push(row),
                    Ok(None) => break,
                    Err(e) => {
                        self.after_error(&e);
                        return Err(e);
                    }
                }
            }
            return match txn.commit().await {
                Ok(()) => Ok(rows),
                Err(e) => {
                    self.after_error(&e);
                    Err(e)
                }
            };
        }
        Err(neo4rs::Error::ConnectionError)
    }

    /// Runs `q`, retrying the whole transaction when Neo4j reports a *transient* error
    /// (`Neo.TransientError.*`: deadlock, leader switch, lock timeout). For those Neo4j has
    /// rolled the transaction back and declares it safe to retry, so this is safe even for
    /// writes without an idempotency key, which [`crate::Resilient`] cannot know.
    /// Connection and authentication failures are not retried here; they stay with
    /// `Resilient`. Once the caller has stopped waiting no new attempt starts.
    async fn run_to_completion(
        &self,
        q: &Query,
        phase: &CallPhase,
    ) -> Result<Vec<neo4rs::Row>, BackendError> {
        self.retry_transient(phase, || self.attempt(q)).await
    }

    /// The retry loop of [`Self::run_to_completion`], over any attempt.
    async fn retry_transient<T, F, Fut>(
        &self,
        phase: &CallPhase,
        mut attempt: F,
    ) -> Result<T, BackendError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, neo4rs::Error>>,
    {
        let mut n = 0u32;
        loop {
            match attempt().await {
                Err(e)
                    if is_transient(&e)
                        && n + 1 < TRANSIENT_ATTEMPTS
                        && *lock(phase) == Phase::Waiting =>
                {
                    n += 1;
                    self.counters
                        .transient_retries
                        .fetch_add(1, Ordering::Relaxed);
                    debug!(attempt = n, error = %e, "transient Neo4j error; retrying the transaction");
                    tokio::time::sleep(self.transient_backoff(n)).await;
                }
                r => return r.map_err(map_err),
            }
        }
    }

    /// The task behind one call. It ends on its own; only `detached_limit` cuts it short,
    /// and then the pool is reset before anything is dropped.
    async fn task(
        self: Arc<Self>,
        q: Query,
        finisher: Finisher,
        _slot: OwnedSemaphorePermit,
    ) -> Result<Vec<neo4rs::Row>, BackendError> {
        let phase = finisher.phase.clone();
        let mut work =
            Box::pin(AssertUnwindSafe(self.run_to_completion(&q, &phase)).catch_unwind());
        let r = match tokio::time::timeout(self.detached_limit, &mut work).await {
            Ok(Ok(r)) => r,
            Ok(Err(_panic)) => {
                // The payload is not logged: it may contain request data. The connection
                // went back to the pool while unwinding, so reset it now.
                self.reset_pool("a Bolt call panicked");
                Err(BackendError::Unavailable("bolt call panicked".into()))
            }
            Err(_) => {
                self.counters.abandoned.fetch_add(1, Ordering::Relaxed);
                self.reset_pool("a Bolt call outlived detached_limit");
                drop(work);
                Err(BackendError::Timeout(self.detached_limit))
            }
        };
        drop(finisher);
        r
    }

    /// 10 ms doubling per attempt (at most 160 ms), times a jitter factor in [0.5, 1.5), so
    /// transactions that deadlocked together do not retry in lockstep.
    fn transient_backoff(&self, attempt: u32) -> Duration {
        let base = Duration::from_millis(10 << attempt.min(4));
        let mut x = self
            .jitter
            .fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed)
            | 1;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        base.mul_f64(0.5 + (x % 1_000) as f64 / 1_000.0)
    }

    /// Fails if any row belongs to another tenant (or names none): see the module docs.
    fn guard_tenant(&self, tenant: &TenantId, rows: &[neo4rs::Row]) -> Result<(), BackendError> {
        let foreign = rows
            .iter()
            .filter(|r| r.get::<String>("tenant").ok().as_deref() != Some(tenant.as_str()))
            .count();
        if foreign == 0 {
            return Ok(());
        }
        self.counters
            .foreign_rows
            .fetch_add(foreign as u64, Ordering::Relaxed);
        // Row content, including the tenant it names, is not logged.
        warn!(
            rows = foreign,
            of = rows.len(),
            "refused Bolt rows that belong to another tenant"
        );
        self.reset_pool("rows of another tenant");
        Err(BackendError::Unavailable(format!(
            "bolt: refused {foreign} rows of another tenant"
        )))
    }
}

/// A Bolt-connected memory backend.
pub struct BoltBackend {
    shared: Arc<Shared>,
    schema: OnceCell<()>,
    server_tx_timeout: OnceLock<Option<Duration>>,
    call_timeout: Duration,
}

impl BoltBackend {
    /// Creates the backend. The connection pool is lazy: nothing is contacted until the
    /// first call, so BAiD can start while Neo4j is down.
    pub async fn connect(cfg: BoltConfig) -> Result<Self, BackendError> {
        if !(cfg.url.starts_with("bolt://") || cfg.url.starts_with("neo4j://")) {
            return Err(BackendError::Rejected(format!(
                "adapter_url must start with bolt:// or neo4j://, got {}",
                cfg.url
            )));
        }
        let max_connections = cfg.max_connections.max(1);
        let config = ConfigBuilder::default()
            .uri(cfg.url.as_str())
            .user(cfg.user.as_deref().unwrap_or("neo4j"))
            .password(cfg.password.as_deref().unwrap_or(""))
            .max_connections(max_connections)
            .fetch_size(500)
            .build()
            .map_err(map_err)?;
        let graph = Graph::connect(config.clone()).await.map_err(map_err)?;
        Ok(BoltBackend {
            shared: Arc::new(Shared {
                config,
                pool: Mutex::new(Pool {
                    generation: 0,
                    graph: Arc::new(graph),
                }),
                generation: AtomicU64::new(0),
                slots: Arc::new(Semaphore::new(max_connections)),
                detached: Mutex::new(Detached::default()),
                max_detached: cfg.max_detached.clamp(1, max_connections),
                max_detached_per_tenant: cfg.max_detached_per_tenant.max(1),
                detached_limit: cfg.detached_limit,
                jitter: AtomicU64::new(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_or(1, |d| d.as_nanos() as u64),
                ),
                counters: Counters::default(),
            }),
            schema: OnceCell::new(),
            server_tx_timeout: OnceLock::new(),
            call_timeout: cfg.call_timeout,
        })
    }

    /// The counters.
    pub fn stats(&self) -> BoltStats {
        let c = &self.shared.counters;
        BoltStats {
            detached: lock(&self.shared.detached).total as u64,
            failed_fast: c.failed_fast.load(Ordering::Relaxed),
            abandoned: c.abandoned.load(Ordering::Relaxed),
            pool_resets: c.pool_resets.load(Ordering::Relaxed),
            desyncs: c.desyncs.load(Ordering::Relaxed),
            foreign_rows: c.foreign_rows.load(Ordering::Relaxed),
            transient_retries: c.transient_retries.load(Ordering::Relaxed),
        }
    }

    /// Neo4j's `db.transaction.timeout`, read on first use: `None` until then, `Some(None)`
    /// if it is unlimited or could not be read.
    pub fn server_tx_timeout(&self) -> Option<Option<Duration>> {
        self.server_tx_timeout.get().copied()
    }

    /// One call: `q` run to completion on its own task (see the module docs), for `tenant`.
    async fn tx_rows(
        &self,
        tenant: Option<&TenantId>,
        q: Query,
    ) -> Result<Vec<neo4rs::Row>, BackendError> {
        let tenant = tenant.cloned();
        self.shared.admit(&tenant)?;
        let deadline = Instant::now() + self.call_timeout;
        let timed_out = || BackendError::Timeout(self.call_timeout);
        // Cancel-safe: nothing has been sent yet.
        let slot = tokio::time::timeout_at(deadline, self.shared.slots.clone().acquire_owned())
            .await
            .map_err(|_| timed_out())?
            .map_err(|_| BackendError::Unavailable("bolt connection slots closed".into()))?;
        let phase: CallPhase = Arc::new(Mutex::new(Phase::Waiting));
        let finisher = Finisher {
            shared: self.shared.clone(),
            phase: phase.clone(),
            tenant: tenant.clone(),
        };
        // Never cancelled mid-exchange (G29): it ends by itself, bounded by `detached_limit`.
        // spawn-ok: must run to completion (G29)
        let task = tokio::spawn(self.shared.clone().task(q, finisher, slot));
        let _waiter = Waiter {
            shared: &self.shared,
            phase,
            tenant,
        };
        match tokio::time::timeout_at(deadline, task).await {
            Ok(Ok(r)) => r,
            // The runtime is shutting down; the task never panics (it catches panics).
            Ok(Err(_)) => Err(BackendError::Unavailable("bolt call cancelled".into())),
            Err(_) => Err(timed_out()),
        }
    }

    async fn ensure_schema(&self, tenant: &TenantId) -> Result<(), BackendError> {
        self.schema
            .get_or_try_init(|| async {
                for stmt in SCHEMA {
                    match self.tx_rows(Some(tenant), query(stmt)).await {
                        Ok(_) => {}
                        // Another process created it between our IF NOT EXISTS check and
                        // the create: the schema is in place, which is all we need.
                        Err(BackendError::Rejected(m)) if m.contains("AlreadyExists") => {}
                        Err(e) => return Err(e),
                    }
                }
                self.check_server_tx_timeout(tenant).await;
                debug!("bolt schema ready");
                Ok::<(), BackendError>(())
            })
            .await
            .map(|_| ())
    }

    /// Reads `db.transaction.timeout` and warns if it does not bound leftover
    /// transactions (see the module docs). Never fails the call.
    async fn check_server_tx_timeout(&self, tenant: &TenantId) {
        let limit = self.shared.detached_limit;
        let read = self.tx_rows(Some(tenant), query(TX_TIMEOUT_SETTING)).await;
        let value = match &read {
            Ok(rows) => rows.first().and_then(|r| r.get::<String>("value").ok()),
            Err(_) => None,
        };
        let parsed = value.as_deref().and_then(parse_neo4j_duration);
        let timeout = parsed.filter(|d| !d.is_zero());
        let _ = self.server_tx_timeout.set(timeout);
        match (timeout, &read) {
            (Some(t), _) if t <= limit => {
                debug!(server_tx_timeout = ?t, "Neo4j bounds transactions");
            }
            (Some(t), _) => warn!(
                server_tx_timeout = ?t, detached_limit = ?limit,
                "Neo4j db.transaction.timeout is above the adapter's detached_limit; set it lower (G29)"
            ),
            (None, Ok(_)) => warn!(
                value = value.as_deref().unwrap_or("?"),
                "Neo4j db.transaction.timeout is unlimited; set it (e.g. 30s) so leftover transactions end on the server (G29)"
            ),
            (None, Err(e)) => warn!(
                error = %e,
                "could not read Neo4j db.transaction.timeout; make sure it is set (G29)"
            ),
        }
    }

    /// `q`'s rows as memory items, refusing rows of another tenant.
    async fn rows(&self, tenant: &TenantId, q: Query) -> Result<Vec<MemoryItem>, BackendError> {
        let rows = self.tx_rows(Some(tenant), q).await?;
        self.items(tenant, &rows)
    }

    /// Rows as memory items. The tenant guard runs first, on every row.
    fn items(
        &self,
        tenant: &TenantId,
        rows: &[neo4rs::Row],
    ) -> Result<Vec<MemoryItem>, BackendError> {
        self.shared.guard_tenant(tenant, rows)?;
        let source = self.id();
        rows.iter().map(|row| item_from_row(row, &source)).collect()
    }

    /// A write's acknowledgement. The tenant guard runs first.
    fn ack(
        &self,
        tenant: &TenantId,
        rows: &[neo4rs::Row],
        fact: &Fact,
    ) -> Result<WriteAck, BackendError> {
        self.shared.guard_tenant(tenant, rows)?;
        let row = rows
            .first()
            .ok_or_else(|| BackendError::Unavailable("write returned no row".into()))?;
        let id: String = row.get("id").map_err(de_err)?;
        let version: Option<i64> = row.get("version").map_err(de_err)?;
        Ok(WriteAck {
            node: NodeId::new(&id).map_err(|e| BackendError::Rejected(e.to_string()))?,
            entities: fact.entities.clone(),
            version: version.and_then(|v| u64::try_from(v).ok()),
        })
    }

    async fn run_one(
        &self,
        tenant: &TenantId,
        q: &BackendQuery,
    ) -> Result<BackendResult, BackendError> {
        let items = match q {
            BackendQuery::Search {
                text,
                filters,
                limit,
            } => {
                let Some(lucene) = lucene_query(text) else {
                    return Ok(BackendResult::default());
                };
                let since = filters.since.map(rfc3339).transpose()?;
                let entities: Vec<String> =
                    filters.entity_ids.iter().map(|e| e.to_string()).collect();
                self.rows(
                    tenant,
                    query(&format!("{SEARCH}{RETURN_ITEM}"))
                        .param("q", lucene)
                        .param("tenant", tenant.as_str())
                        .param("since", since)
                        .param("labels", filters.labels.clone())
                        .param("entities", entities)
                        .param("limit", i64::from(*limit)),
                )
                .await?
            }
            BackendQuery::Neighbourhood {
                entity,
                hops,
                limit,
            } => {
                let cypher = if *hops >= 2 {
                    NEIGHBOURS_2
                } else {
                    NEIGHBOURS_1
                };
                self.rows(
                    tenant,
                    query(&format!("{cypher}{RETURN_ITEM}"))
                        .param("tenant", tenant.as_str())
                        .param("entity", entity.as_str())
                        .param("limit", i64::from(*limit)),
                )
                .await?
            }
            BackendQuery::Entity { id } => {
                self.rows(
                    tenant,
                    query(&format!("{NEIGHBOURS_1}{RETURN_ITEM}"))
                        .param("tenant", tenant.as_str())
                        .param("entity", id.as_str())
                        .param("limit", 1_i64),
                )
                .await?
            }
        };
        Ok(BackendResult { items })
    }
}

/// Trace writes deleted per transaction by [`BoltBackend::purge`].
#[cfg(feature = "harness")]
const PURGE_BATCH: i64 = 1_000;

#[cfg(feature = "harness")]
const PURGE: &str = "
    MATCH (m:BaidMemory {tenant: $tenant})
    WHERE m.idempotency_key STARTS WITH $prefix
    WITH m LIMIT $batch
    DETACH DELETE m
    RETURN count(*) AS deleted";

#[cfg(feature = "harness")]
const COUNT_MEMORIES: &str = "MATCH (m:BaidMemory {tenant: $tenant}) RETURN count(m) AS n";

#[cfg(feature = "harness")]
const COUNT_ENTITIES: &str = "MATCH (e:BaidEntity {tenant: $tenant}) RETURN count(e) AS n";

#[cfg(feature = "harness")]
const SERVER_COMPONENTS: &str =
    "CALL dbms.components() YIELD name, versions, edition RETURN name, versions, edition";

#[cfg(feature = "harness")]
const SERVER_SETTINGS: &str = "SHOW SETTINGS YIELD name, value
    WHERE name IN ['server.memory.pagecache.size', 'server.memory.heap.max_size',
                   'server.memory.heap.initial_size', 'db.transaction.timeout']
    RETURN name, value ORDER BY name";

/// Benchmark-only operations (G32); see `purge.rs`.
#[cfg(feature = "harness")]
impl BoltBackend {
    /// Deletes the memories of `tenant` whose idempotency key starts with the guard's
    /// prefix, with their `MENTIONS` edges. Entity nodes stay: trace writes mention only
    /// entities the dataset already has. A Bolt write is one transaction, so there are no
    /// half-written memories to find. Refused before anything is sent unless the guard
    /// admits `tenant`.
    pub async fn purge(
        &self,
        guard: &crate::PurgeGuard,
        tenant: &TenantId,
    ) -> Result<crate::PurgeReport, crate::PurgeError> {
        guard.admit(tenant)?;
        self.ensure_schema(tenant).await?;
        let mut report = crate::PurgeReport::default();
        loop {
            let rows = self
                .tx_rows(
                    Some(tenant),
                    query(PURGE)
                        .param("tenant", tenant.as_str())
                        .param("prefix", guard.prefix())
                        .param("batch", PURGE_BATCH),
                )
                .await?;
            let n = one_count(&rows, "deleted")?;
            report.deleted += n;
            report.scanned += n;
            if n < PURGE_BATCH as u64 {
                return Ok(report);
            }
        }
    }

    /// The server's version and the settings a benchmark report records (G31): page cache,
    /// heap and `db.transaction.timeout`. Read-only.
    pub async fn server_info(&self) -> Result<Vec<(String, String)>, BackendError> {
        let mut out = Vec::new();
        for row in self.tx_rows(None, query(SERVER_COMPONENTS)).await? {
            let name: String = row.get("name").map_err(de_err)?;
            let versions: Vec<String> = row.get("versions").map_err(de_err)?;
            let edition: String = row.get("edition").map_err(de_err)?;
            out.push((name, format!("{} {edition}", versions.join(", "))));
        }
        for row in self.tx_rows(None, query(SERVER_SETTINGS)).await? {
            out.push((
                row.get("name").map_err(de_err)?,
                row.get("value").map_err(de_err)?,
            ));
        }
        Ok(out)
    }

    /// The memories and entity nodes `tenant` holds.
    pub async fn counts(&self, tenant: &TenantId) -> Result<crate::StoredCounts, BackendError> {
        self.ensure_schema(tenant).await?;
        let count = |cypher: &'static str| async move {
            let rows = self
                .tx_rows(Some(tenant), query(cypher).param("tenant", tenant.as_str()))
                .await?;
            one_count(&rows, "n")
        };
        Ok(crate::StoredCounts {
            memories: count(COUNT_MEMORIES).await?,
            entities: count(COUNT_ENTITIES).await?,
        })
    }
}

/// The single non-negative count `column` of a one-row result.
#[cfg(feature = "harness")]
fn one_count(rows: &[neo4rs::Row], column: &str) -> Result<u64, BackendError> {
    let row = rows
        .first()
        .ok_or_else(|| BackendError::Unavailable("count returned no row".into()))?;
    let n: i64 = row.get(column).map_err(de_err)?;
    u64::try_from(n).map_err(|_| BackendError::Rejected(format!("negative count {n}")))
}

#[async_trait]
impl Backend for BoltBackend {
    fn id(&self) -> AdapterId {
        AdapterId::new("bolt").unwrap_or_else(|_| unreachable!("valid id"))
    }

    fn capabilities(&self) -> Capabilities {
        // One query per round trip for now; UNWIND batching comes with plan T27.
        Capabilities {
            native_batch: false,
            max_batch: 16,
            neighbourhood: true,
            change_feed: false,
            versions: true,
        }
    }

    async fn query_batch(
        &self,
        tenant: &TenantId,
        queries: &[BackendQuery],
    ) -> Result<Vec<BackendResult>, BackendError> {
        self.ensure_schema(tenant).await?;
        let mut out = Vec::with_capacity(queries.len());
        for q in queries {
            out.push(self.run_one(tenant, q).await?);
        }
        Ok(out)
    }

    async fn write(&self, tenant: &TenantId, fact: &Fact) -> Result<WriteAck, BackendError> {
        self.ensure_schema(tenant).await?;
        let head = if fact.idempotency_key.is_some() {
            WRITE_IDEMPOTENT
        } else {
            WRITE_NEW
        };
        let entities: Vec<String> = fact.entities.iter().map(|e| e.to_string()).collect();
        let q = query(&format!("{head}{WRITE_TAIL}"))
            .param("tenant", tenant.as_str())
            .param("text", fact.text.as_str())
            .param("labels", fact.labels.clone())
            .param("as_of", fact.as_of.map(rfc3339).transpose()?)
            .param("idempotency_key", fact.idempotency_key.clone())
            .param("entities", entities);
        let rows = self.tx_rows(Some(tenant), q).await?;
        self.ack(tenant, &rows, fact)
    }

    async fn health(&self) -> Health {
        match self.tx_rows(None, query("RETURN 1")).await {
            Ok(_) => Health::Up,
            Err(e) => Health::Down {
                reason: e.to_string(),
            },
        }
    }
}

fn rfc3339(t: OffsetDateTime) -> Result<String, BackendError> {
    t.format(&Rfc3339)
        .map_err(|e| BackendError::Rejected(format!("bad timestamp: {e}")))
}

fn de_err(e: neo4rs::DeError) -> BackendError {
    BackendError::Rejected(format!("unexpected row shape: {e}"))
}

fn item_from_row(row: &neo4rs::Row, source: &AdapterId) -> Result<MemoryItem, BackendError> {
    let id: String = row.get("id").map_err(de_err)?;
    let text: String = row.get("text").map_err(de_err)?;
    let score: f64 = row.get("score").map_err(de_err)?;
    let entities: Vec<String> = row.get("entities").map_err(de_err)?;
    let as_of_ms: Option<i64> = row.get("as_of_ms").map_err(de_err)?;
    Ok(MemoryItem {
        id: NodeId::new(&id).map_err(|e| BackendError::Rejected(e.to_string()))?,
        text: Arc::from(text),
        score: score as f32,
        tokens: 0,
        entities: entities
            .iter()
            .filter_map(|e| EntityId::new(e).ok())
            .collect(),
        as_of: as_of_ms.and_then(|ms| {
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).ok()
        }),
        source: source.clone(),
    })
}

/// Turns free text into a safe Lucene query: each normalised word becomes a quoted term
/// (with `\` and `"` escaped), joined by OR. Returns `None` if no words remain.
///
/// Quoting every term means no user input is ever parsed as Lucene syntax (`AND`, `*`, `~`,
/// `field:`), so a question cannot break the query or widen it.
pub fn lucene_query(text: &str) -> Option<String> {
    let norm = baid_core::normalise(text);
    let terms: Vec<String> = norm
        .split(' ')
        .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric()))
        .filter(|w| !w.is_empty())
        .map(|w| format!("\"{}\"", w.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    (!terms.is_empty()).then(|| terms.join(" OR "))
}

/// What an error says about the connection that produced it.
#[derive(Debug, PartialEq, Eq)]
enum ConnState {
    /// The server's final reply to the request was read, or nothing was sent.
    InStep,
    /// A reply answered a different request.
    Desynced,
    /// The connection may be broken or out of step.
    Unknown,
}

fn connection_state(e: &neo4rs::Error) -> ConnState {
    use neo4rs::Error as E;
    match e {
        // A FAILURE reply, read in full.
        E::Neo4j(_) => ConnState::InStep,
        E::UnexpectedMessage(m) => match unexpected_reply(m) {
            Some(Reply::Failure | Reply::Ignored) => ConnState::InStep,
            Some(Reply::Other) => ConnState::Desynced,
            None => ConnState::Unknown,
        },
        // Raised while encoding a request, before anything is written.
        E::StringTooLong | E::MapTooBig | E::BytesTooBig | E::ListTooLong => ConnState::InStep,
        // Raised while connecting or configuring, with no pooled connection involved.
        E::UrlParseError(_)
        | E::UnsupportedScheme(_)
        | E::InvalidDnsName(_)
        | E::InvalidConfig
        | E::AuthenticationError(_)
        | E::UnsupportedVersion(_) => ConnState::InStep,
        _ => ConnState::Unknown,
    }
}

/// The reply inside an `UnexpectedMessage`, which neo4rs formats as
/// `unexpected response for <REQUEST>: <reply>`, the reply being the `Debug` of a
/// `BoltResponse` (`BEGIN`, `COMMIT`, `ROLLBACK`, `RESET`: `Failure(..)`) or of a
/// `Result<BoltResponse>` (`RUN`, `PULL`, `DISCARD`: `Ok(Failure(..))`, `Err(..)`).
#[derive(Debug, PartialEq, Eq)]
enum Reply {
    Failure,
    Ignored,
    /// `SUCCESS` or `RECORD`, where neither belongs.
    Other,
}

fn unexpected_reply(m: &str) -> Option<Reply> {
    let (_, reply) = m.split_once(": ")?;
    // `Err(..)` (an IO or parse error while reading the reply) has no reply to classify.
    let reply = reply.strip_prefix("Ok(").unwrap_or(reply);
    if reply.starts_with("Failure(") {
        Some(Reply::Failure)
    } else if reply.starts_with("Ignored") {
        Some(Reply::Ignored)
    } else if reply.starts_with("Success(") || reply.starts_with("Record(") {
        Some(Reply::Other)
    } else {
        None
    }
}

/// The Neo4j status code (`Neo.<Class>.<Category>.<Title>`) of an error, including one
/// that neo4rs 0.8 wraps in `UnexpectedMessage` because it arrived while rows were
/// streamed. neo4rs 0.9 reports those as proper errors; this goes with the switch (G18).
fn neo4j_code(e: &neo4rs::Error) -> Option<&str> {
    match e {
        neo4rs::Error::Neo4j(n) => Some(n.code()),
        neo4rs::Error::UnexpectedMessage(m) if unexpected_reply(m) == Some(Reply::Failure) => {
            // Debug of a BoltString: `BoltString { value: "Neo.TransientError..." }`.
            m.match_indices("value: \"Neo.").find_map(|(i, pat)| {
                let start = i + pat.len() - "Neo.".len();
                let rest = &m[start..];
                let end = rest.find('"')?;
                let code = &rest[..end];
                (code.split('.').count() == 4
                    && code.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.'))
                .then_some(code)
            })
        }
        _ => None,
    }
}

/// `Neo.TransientError.*`, which Neo4j rolls back and declares safe to retry. As in neo4rs,
/// two codes of that class are client errors in fact.
fn is_transient_code(code: &str) -> bool {
    code.starts_with("Neo.TransientError.")
        && !matches!(
            code,
            "Neo.TransientError.Transaction.LockClientStopped"
                | "Neo.TransientError.Transaction.Terminated"
        )
}

fn is_transient(e: &neo4rs::Error) -> bool {
    match e {
        neo4rs::Error::Neo4j(n) => n.kind() == Neo4jErrorKind::Transient,
        _ => neo4j_code(e).is_some_and(is_transient_code),
    }
}

/// Maps driver errors onto the core error kinds. Connection trouble and transient server
/// errors are retryable; client errors (bad query, auth) are not.
pub fn map_err(e: neo4rs::Error) -> BackendError {
    use neo4rs::Error as E;
    match e {
        E::IOError { .. } | E::ConnectionError => BackendError::Unavailable(e.to_string()),
        E::AuthenticationError(m) => BackendError::Rejected(format!("authentication failed: {m}")),
        // The server ran out of time for it: load, not a bad request.
        ref n
            if neo4j_code(n).is_some_and(|c| {
                c.starts_with("Neo.ClientError.Transaction.TransactionTimedOut")
            }) =>
        {
            BackendError::Unavailable(e.to_string())
        }
        E::Neo4j(ref n) => match n.kind() {
            Neo4jErrorKind::Transient | Neo4jErrorKind::Database => {
                BackendError::Unavailable(e.to_string())
            }
            Neo4jErrorKind::Client(
                Neo4jClientErrorKind::SessionExpired | Neo4jClientErrorKind::TransactionTerminated,
            ) => BackendError::Unavailable(e.to_string()),
            _ => BackendError::Rejected(e.to_string()),
        },
        // A FAILURE that arrived while rows were streamed: classify it by its code.
        E::UnexpectedMessage(ref m) if unexpected_reply(m) == Some(Reply::Failure) => {
            match neo4j_code(&e) {
                Some(c) if is_transient_code(c) => BackendError::Unavailable(e.to_string()),
                Some(c) if c.starts_with("Neo.DatabaseError.") => {
                    BackendError::Unavailable(e.to_string())
                }
                Some(
                    "Neo.ClientError.Transaction.Terminated"
                    | "Neo.ClientError.Transaction.LockClientStopped"
                    | "Neo.TransientError.Transaction.Terminated"
                    | "Neo.TransientError.Transaction.LockClientStopped",
                ) => BackendError::Unavailable(e.to_string()),
                Some(_) => BackendError::Rejected(e.to_string()),
                None => BackendError::Unavailable(e.to_string()),
            }
        }
        E::UrlParseError(_) | E::UnsupportedScheme(_) | E::InvalidDnsName(_) | E::InvalidConfig => {
            BackendError::Rejected(e.to_string())
        }
        other => BackendError::Unavailable(other.to_string()),
    }
}

/// Parses a duration as Neo4j shows settings: `0s`, `30s`, `500ms`, `1m30s`, `2h`, `1d`.
fn parse_neo4j_duration(s: &str) -> Option<Duration> {
    let mut total = Duration::ZERO;
    let mut rest = s.trim();
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let n: u64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        let ms = match &rest[..unit] {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return None,
        };
        rest = &rest[unit..];
        total = total.checked_add(Duration::from_millis(n.checked_mul(ms)?))?;
    }
    Some(total)
}

#[cfg(test)]
mod tests {
    use super::*;
    use neo4rs::{BoltList, BoltString, BoltType};

    #[test]
    fn lucene_terms_are_quoted_and_escaped() {
        assert_eq!(
            lucene_query("When does Acme renew?").as_deref(),
            Some("\"when\" OR \"does\" OR \"acme\" OR \"renew\"")
        );
        // Operators and syntax are just words now.
        assert_eq!(
            lucene_query("a AND b* name:x \"quoted\" (x)~2").as_deref(),
            Some("\"a\" OR \"and\" OR \"b\" OR \"name:x\" OR \"quoted\" OR \"x)~2\"")
        );
        assert_eq!(lucene_query("  ?! * "), None);
        assert_eq!(
            lucene_query(r#"back\slash"#).as_deref(),
            Some(r#""back\\slash""#)
        );
    }

    #[test]
    fn rejects_non_bolt_urls() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let r = rt.block_on(BoltBackend::connect(BoltConfig::new("http://x:7474")));
        assert!(matches!(r, Err(BackendError::Rejected(_))));
    }

    /// The text neo4rs 0.8 produces for a deadlock reported during `PULL` (captured from
    /// Neo4j 5.26 by `midstream_deadlocks_are_retried_and_leave_connections_clean` in
    /// `bolt_live.rs`; the map's key order varies).
    const MIDSTREAM_DEADLOCK: &str = r#"unexpected response for PULL: Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "code" }: String(BoltString { value: "Neo.TransientError.Transaction.DeadlockDetected" }), BoltString { value: "message" }: String(BoltString { value: "ForsetiClient[transactionId=32279, clientId=300] can't acquire ExclusiveLock{owner=ForsetiClient[transactionId=32278, clientId=331]} on NODE_RELATIONSHIP_GROUP_DELETE(14191) because holders of that lock are waiting for ForsetiClient[transactionId=32279, clientId=300].\n Wait list:ExclusiveLock[\nClient[32278] waits for [ForsetiClient[transactionId=32279, clientId=300]]]" })} } }))"#;

    const COMMIT_TIMED_OUT: &str = r#"unexpected response for COMMIT: Failure(Failure { metadata: BoltMap { value: {BoltString { value: "message" }: String(BoltString { value: "The transaction has been terminated. Retry your operation in a new transaction, and you should see a successful result. The transaction has not completed within the timeout specified at its start by the client. You may want to retry with a longer timeout. " }), BoltString { value: "code" }: String(BoltString { value: "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration" })} } })"#;

    fn unexpected(reply: &str) -> neo4rs::Error {
        neo4rs::Error::UnexpectedMessage(format!("unexpected response for PULL: {reply}"))
    }

    #[test]
    fn a_midstream_deadlock_is_transient_and_retryable() {
        let e = neo4rs::Error::UnexpectedMessage(MIDSTREAM_DEADLOCK.into());
        assert_eq!(
            neo4j_code(&e),
            Some("Neo.TransientError.Transaction.DeadlockDetected")
        );
        assert!(is_transient(&e));
        assert!(map_err(e).is_retryable());
        // Same reply, keys in the other order.
        let swapped = r#"unexpected response for PULL: Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "message" }: String(BoltString { value: "x" }), BoltString { value: "code" }: String(BoltString { value: "Neo.TransientError.Transaction.DeadlockDetected" })} } }))"#;
        assert!(is_transient(&neo4rs::Error::UnexpectedMessage(
            swapped.into()
        )));
    }

    #[test]
    fn midstream_client_errors_are_rejected_not_retried() {
        let e = unexpected(
            r#"Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "code" }: String(BoltString { value: "Neo.ClientError.Statement.ArithmeticError" }), BoltString { value: "message" }: String(BoltString { value: "/ by zero" })} } }))"#,
        );
        assert!(!is_transient(&e));
        assert!(matches!(map_err(e), BackendError::Rejected(_)));
        // Terminated looks transient by class but is not retried, as in neo4rs.
        let e = unexpected(
            r#"Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "code" }: String(BoltString { value: "Neo.TransientError.Transaction.Terminated" })} } }))"#,
        );
        assert!(!is_transient(&e));
        // A server-side transaction timeout is load, not a bad request.
        let e = unexpected(
            r#"Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "code" }: String(BoltString { value: "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration" })} } }))"#,
        );
        assert!(matches!(map_err(e), BackendError::Unavailable(_)));
        // A message that merely mentions a code is not a code.
        let e = unexpected(
            r#"Ok(Failure(Failure { metadata: BoltMap { value: {BoltString { value: "message" }: String(BoltString { value: "Neo.TransientError is not this" })} } }))"#,
        );
        assert_eq!(neo4j_code(&e), None);
    }

    #[test]
    fn errors_say_whether_the_connection_is_in_step() {
        let midstream = neo4rs::Error::UnexpectedMessage(MIDSTREAM_DEADLOCK.into());
        assert_eq!(connection_state(&midstream), ConnState::InStep);
        assert_eq!(
            connection_state(&unexpected("Ok(Ignored)")),
            ConnState::InStep
        );
        // A FAILURE to COMMIT, as neo4rs formats it (no `Ok(`): in step, and its code
        // classifies it (captured from Neo4j 5.26 when db.transaction.timeout fired).
        let timed_out = neo4rs::Error::UnexpectedMessage(COMMIT_TIMED_OUT.into());
        assert_eq!(connection_state(&timed_out), ConnState::InStep);
        assert_eq!(
            neo4j_code(&timed_out),
            Some("Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration")
        );
        assert!(matches!(map_err(timed_out), BackendError::Unavailable(_)));
        // The G29 signatures: a COMMIT answered by a record, a PULL by a stale SUCCESS.
        let commit = neo4rs::Error::UnexpectedMessage(
            "unexpected response for COMMIT: Record(Record { data: BoltList { value: [String(BoltString { value: \"5f0c\" }), Integer(BoltInteger { value: 1 })] } })"
                .into(),
        );
        assert_eq!(connection_state(&commit), ConnState::Desynced);
        assert_eq!(
            connection_state(&unexpected(
                "Ok(Success(Success { metadata: BoltMap { value: {} } }))"
            )),
            ConnState::Desynced
        );
        assert_eq!(
            connection_state(&unexpected("Err(IOError { detail: Kind(UnexpectedEof) })")),
            ConnState::Unknown
        );
        assert_eq!(
            connection_state(&neo4rs::Error::ConnectionError),
            ConnState::Unknown
        );
        assert_eq!(
            connection_state(&neo4rs::Error::AuthenticationError("x".into())),
            ConnState::InStep
        );
    }

    #[test]
    fn neo4j_durations_parse() {
        assert_eq!(parse_neo4j_duration("0s"), Some(Duration::ZERO));
        assert_eq!(parse_neo4j_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(
            parse_neo4j_duration("500ms"),
            Some(Duration::from_millis(500))
        );
        assert_eq!(parse_neo4j_duration("1m30s"), Some(Duration::from_secs(90)));
        assert_eq!(parse_neo4j_duration("2h"), Some(Duration::from_secs(7_200)));
        assert_eq!(parse_neo4j_duration(""), None);
        assert_eq!(parse_neo4j_duration("30"), None);
        assert_eq!(parse_neo4j_duration("30x"), None);
    }

    fn row(fields: &[&str], values: Vec<BoltType>) -> neo4rs::Row {
        let fields = BoltList::from(
            fields
                .iter()
                .map(|f| BoltType::String(BoltString::from(*f)))
                .collect::<Vec<_>>(),
        );
        neo4rs::Row::new(fields, BoltList::from(values))
    }

    fn item_row(id: &str, tenant: Option<&str>) -> neo4rs::Row {
        let mut fields = vec!["id", "text", "score", "entities", "as_of_ms"];
        let mut values: Vec<BoltType> = vec![
            id.into(),
            "a memory".into(),
            BoltType::Float(neo4rs::BoltFloat::new(1.0)),
            BoltType::List(BoltList::from(vec![BoltType::from("acme")])),
            BoltType::Null(neo4rs::BoltNull),
        ];
        if let Some(t) = tenant {
            fields.push("tenant");
            values.push(t.into());
        }
        row(&fields, values)
    }

    async fn offline() -> BoltBackend {
        // The pool is lazy: nothing is contacted.
        BoltBackend::connect(BoltConfig::new("bolt://127.0.0.1:1"))
            .await
            .unwrap()
    }

    /// D: a row of another tenant (or one naming none) fails the whole call, is counted,
    /// and resets the pool.
    #[tokio::test]
    async fn rows_of_another_tenant_are_refused() {
        let b = offline().await;
        let acme = TenantId::new("acme").unwrap();
        let ours = [item_row("m1", Some("acme")), item_row("m2", Some("acme"))];
        assert_eq!(b.items(&acme, &ours).unwrap().len(), 2);
        assert_eq!(b.stats(), BoltStats::default());

        let mixed = [item_row("m1", Some("acme")), item_row("m2", Some("globex"))];
        let e = b.items(&acme, &mixed).unwrap_err();
        assert_eq!(
            e,
            BackendError::Unavailable("bolt: refused 1 rows of another tenant".into())
        );
        assert!(e.is_retryable(), "the breaker must see it");
        let unnamed = [item_row("m1", None)];
        assert!(b.items(&acme, &unnamed).is_err());
        let s = b.stats();
        assert_eq!((s.foreign_rows, s.pool_resets), (2, 2), "{s:?}");

        // Write acknowledgements too.
        let fact = Fact {
            text: "x".into(),
            entities: vec![],
            labels: vec![],
            as_of: None,
            idempotency_key: None,
        };
        let ack = |t: &str| {
            row(
                &["id", "tenant", "version"],
                vec!["m9".into(), t.into(), BoltType::from(1_i64)],
            )
        };
        assert!(b.ack(&acme, &[ack("acme")], &fact).is_ok());
        assert!(matches!(
            b.ack(&acme, &[ack("globex")], &fact),
            Err(BackendError::Unavailable(_))
        ));
        assert_eq!(b.stats().foreign_rows, 3);
    }

    /// Transient errors are retried while the caller waits, and no new attempt starts once
    /// it has stopped waiting: a detached call only finishes the exchange in progress.
    #[tokio::test(start_paused = true)]
    async fn detached_calls_start_no_new_attempt() {
        let b = offline().await;
        let deadlock = || neo4rs::Error::UnexpectedMessage(MIDSTREAM_DEADLOCK.into());
        for (detach_after, expected) in [(None, TRANSIENT_ATTEMPTS), (Some(2), 2)] {
            let phase: CallPhase = Arc::new(Mutex::new(Phase::Waiting));
            let attempts = std::sync::atomic::AtomicU32::new(0);
            let r: Result<(), _> = b
                .shared
                .retry_transient(&phase, || {
                    let n = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if Some(n) == detach_after {
                        *lock(&phase) = Phase::Detached;
                    }
                    std::future::ready(Err(deadlock()))
                })
                .await;
            assert!(matches!(r, Err(BackendError::Unavailable(_))), "{r:?}");
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                expected,
                "{detach_after:?}"
            );
        }
    }

    /// A Bolt server that accepts connections and never answers, so every call hangs
    /// in the middle of an exchange.
    async fn silent_server() -> (String, tokio::task::JoinHandle<()>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("bolt://{}", l.local_addr().unwrap());
        // spawn-ok: test server, aborted at the end of the test
        let h = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        (url, h)
    }

    fn search() -> Vec<BackendQuery> {
        vec![BackendQuery::Search {
            text: "x".into(),
            filters: baid_core::Filters::default(),
            limit: 5,
        }]
    }

    /// A: calls that time out keep running detached; at the caps new calls fail fast
    /// instead of queueing; at `detached_limit` they are abandoned and the pool is reset.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn detached_calls_are_capped_and_bounded() {
        let (url, server) = silent_server().await;
        let b = BoltBackend::connect(BoltConfig {
            max_connections: 8,
            call_timeout: Duration::from_millis(100),
            max_detached_per_tenant: 2,
            max_detached: 5,
            detached_limit: Duration::from_millis(1_500),
            ..BoltConfig::new(url)
        })
        .await
        .unwrap();
        let t = |s: &str| TenantId::new(s).unwrap();
        let (a, c, d) = (t("a"), t("c"), t("d"));

        for _ in 0..2 {
            let e = b.query_batch(&a, &search()).await.unwrap_err();
            assert!(matches!(e, BackendError::Timeout(_)), "{e:?}");
        }
        assert_eq!(b.stats().detached, 2);
        // Tenant `a` is at its cap: refused at once, as Unavailable.
        let started = std::time::Instant::now();
        let e = b.query_batch(&a, &search()).await.unwrap_err();
        assert!(
            matches!(e, BackendError::Unavailable(ref m) if m.contains("failing fast")),
            "{e:?}"
        );
        assert!(
            started.elapsed() < Duration::from_millis(50),
            "{:?}",
            started.elapsed()
        );
        // Other tenants still get through, up to the total cap of 5.
        for tenant in [&c, &c, &d] {
            let e = b.query_batch(tenant, &search()).await.unwrap_err();
            assert!(matches!(e, BackendError::Timeout(_)), "{e:?}");
        }
        assert_eq!(b.stats().detached, 5);
        let e = b.query_batch(&t("e"), &search()).await.unwrap_err();
        assert!(
            matches!(e, BackendError::Unavailable(ref m) if m.contains("failing fast")),
            "{e:?}"
        );
        assert!(matches!(b.health().await, Health::Down { .. }));
        assert_eq!(b.stats().failed_fast, 3);

        // The detached calls are abandoned at the limit, and the pool reset first.
        tokio::time::sleep(Duration::from_millis(1_800)).await;
        let s = b.stats();
        assert_eq!((s.detached, s.abandoned), (0, 5), "{s:?}");
        assert!(s.pool_resets >= 1, "{s:?}");
        let e = b.query_batch(&a, &search()).await.unwrap_err();
        assert!(
            matches!(e, BackendError::Timeout(_)),
            "accepted again: {e:?}"
        );
        server.abort();
    }

    /// A caller whose own future is dropped (an outer timeout, as in `Resilient`) detaches
    /// its call just the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_caller_detaches_its_call() {
        let (url, server) = silent_server().await;
        let b = BoltBackend::connect(BoltConfig {
            call_timeout: Duration::from_secs(30),
            detached_limit: Duration::from_millis(800),
            ..BoltConfig::new(url)
        })
        .await
        .unwrap();
        let a = TenantId::new("a").unwrap();
        let r =
            tokio::time::timeout(Duration::from_millis(100), b.query_batch(&a, &search())).await;
        assert!(r.is_err());
        assert_eq!(b.stats().detached, 1);
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        let s = b.stats();
        assert_eq!((s.detached, s.abandoned), (0, 1), "{s:?}");
        server.abort();
    }
}
