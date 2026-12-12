//! Proxy readers in a tenant that store wrappers also write with reservations (ADR-017
//! "Proxy mode", plan C8). A proxy session reads through `/v1/recall`, from BAiD's cache or
//! the backend, and BAiD records what it saw. Before C8 each test here lost an update: the
//! recall recorded its read outside the tenant's ledger lock (case 1), and a result loaded
//! while a reservation was pending outlived the reservation (case 2).

#![allow(clippy::unwrap_used)] // test file

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use adapters::Registry;
use async_trait::async_trait;
use baid_core::mock::MockBackend;
use baid_core::{
    Backend, CacheEntry, CacheStore, Config, EntityId, Fact, Filters, FlushScope, Key, PutOutcome,
    RecallRequest, SessionId, TenantId, TokenBudget, WriteSeq,
};
use cache::{RamStore, SystemClock, TierConfig};
use pack::TruncatingPacker;
use server::auth::Tenant;
use server::engine::Engine;
use server::http::error::ApiError;
use session::Sessions;

const TTL: Duration = Duration::from_secs(30);

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn tenant() -> Tenant {
    let config: Config = toml::from_str(
        "[[tenants]]\nid = \"acme\"\napi_key_env = \"K\"\nadapter = \"memory\"\nadapter_url = \"memory://\"\nguard = \"protect\"\n",
    )
    .unwrap();
    Tenant {
        id: config.tenants[0].id.clone(),
        config: Arc::new(config.tenants[0].clone()),
    }
}

fn engine(cache: Arc<dyn CacheStore>, mock: &Arc<MockBackend>) -> Engine {
    let mut reg = Registry::new();
    let backend: Arc<dyn Backend> = Arc::clone(mock) as Arc<dyn Backend>;
    reg.insert(acme(), backend);
    Engine::new(
        cache,
        reg,
        Arc::new(TruncatingPacker),
        Arc::new(Sessions::new()),
    )
}

fn ram() -> RamStore {
    let store = RamStore::new(Arc::new(SystemClock));
    store.add_tenant(acme(), TierConfig::with_capacity(16 << 20));
    store
}

fn sid(s: &str) -> SessionId {
    SessionId::new(s).unwrap()
}

fn ticket() -> Vec<EntityId> {
    vec![EntityId::new("ticket").unwrap()]
}

fn recall_ticket(session: &str) -> RecallRequest {
    RecallRequest {
        session: sid(session),
        query: "ticket".into(),
        budget: TokenBudget::default(),
        filters: Filters {
            entity_ids: ticket(),
            ..Filters::default()
        },
        max_staleness: None,
    }
}

fn fact(text: &str) -> Fact {
    Fact {
        text: text.into(),
        entities: ticket(),
        labels: vec![],
        as_of: None,
        idempotency_key: None,
    }
}

/// The texts a recall returned.
async fn recalled(e: &Engine, t: &Tenant, session: &str) -> Vec<String> {
    let r = e.recall(t, recall_ticket(session)).await.unwrap();
    r.packed.items.iter().map(|i| i.text.to_string()).collect()
}

/// Case 1: the recall's read lands inside a reservation.
///
/// A reserving check takes the entity's write number (stamping it in the cache) and then
/// records the reservation, under the tenant's ledger lock. A read report takes its number
/// under the same lock, so it sees the reservation or gets a number below it. Before C8 a
/// recall did not take the lock: if it read the new number and recorded its read between
/// those two steps, the proxy session was recorded as having seen a write that is not in the store yet,
/// and its next `remember` passes the check. The wrapper's write and the proxy's are then
/// both made on the version they read: whichever lands second overwrites the other.
///
/// The window is the time between the two steps (sub-microsecond, longer if the thread is
/// preempted), so this test opens it with a cache whose `mark_written` pauses. Since C8 the
/// recall takes the lock to number its load and to record its read, so it waits for the
/// reservation to be recorded: its read is held below it, and the result it loaded is not
/// served once the reservation ends.
#[test]
fn a_recall_inside_a_reservation_does_not_count_as_seeing_it() {
    recall_inside_a_reservation(false);
}

/// Case 1 in cache bypass (G24). The backend load still captures a ledger view.
#[test]
fn a_recall_inside_a_reservation_in_cache_bypass_does_not_count_as_seeing_it() {
    recall_inside_a_reservation(true);
}

fn recall_inside_a_reservation(bypass: bool) {
    let mock = MockBackend::new().shared();
    mock.seed(&acme(), "ticket: open", &["ticket"]);
    let cache = Arc::new(Pausing::new(ram()));
    let e = Arc::new(engine(Arc::clone(&cache) as Arc<dyn CacheStore>, &mock));
    let t = Arc::new(tenant());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Both have seen the ticket: the proxy through a recall, the wrapper through its store.
    rt.block_on(recalled(&e, &t, "proxy"));
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();
    if bypass {
        assert!(e.fail_open().enter_bypass(&acme()));
    }

    // The wrapper's reserving check pauses between taking the number and recording the
    // reservation; the proxy recalls in that gap. Its result reaches the cache only after
    // the check is done, as a backend read usually would.
    let put = (!bypass).then(|| cache.pause_next_put());
    let paused = cache.pause_next_mark();
    let check = {
        let (e, t) = (Arc::clone(&e), Arc::clone(&t));
        std::thread::spawn(move || e.ledger_check(&t, &sid("wrapper"), &ticket(), &[], true))
    };
    paused.wait();
    let recall = {
        let (e, t) = (Arc::clone(&e), Arc::clone(&t));
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(recalled(&e, &t, "proxy"))
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !recall.is_finished(),
        "the recall waits for the reservation to be recorded"
    );
    paused.resume();
    let reservation = check.join().unwrap().unwrap().reservation.unwrap();
    if let Some(put) = put {
        put.wait();
        put.resume();
    }
    let seen = recall.join().unwrap();
    assert_eq!(seen, ["ticket: open"], "the wrapper has not written yet");

    // The proxy writes on what it read, while the wrapper's write is still on its way.
    let proxy = rt.block_on(e.remember(&t, &sid("proxy"), fact("ticket: closed by proxy")));
    assert!(
        matches!(proxy, Err(ApiError::StaleWrite { .. })),
        "the proxy read before the wrapper's reserved write and must be refused, got {proxy:?}"
    );

    // The wrapper's store call fails after writing: it releases. The proxy is then shown
    // the write, not the result it loaded in the gap.
    mock.seed(&acme(), "ticket: assigned by wrapper", &["ticket"]);
    e.ledger_release(&t, &sid("wrapper"), &reservation.id);
    let seen = rt.block_on(recalled(&e, &t, "proxy"));
    assert!(
        seen.iter().any(|s| s.contains("wrapper")),
        "served {seen:?}, loaded before the wrapper's write"
    );
}

/// Case 2: a cached result loaded while a reservation was pending outlives it.
///
/// A load that starts after a reservation is stamped with a write number at or above the
/// reservation's, so the cache treats its result as reflecting the reserved write, though it
/// was read before that write reached the store. While the reservation is pending the read is
/// held below it. If the reservation then ends without a report (released, or expired after
/// the write landed and its report was lost) it becomes an assumed write with no new number:
/// the cached result stays valid, a proxy session is served the pre-write version as a hit,
/// is recorded as having seen the assumed write, and its `remember` overwrites the wrapper's
/// write. Readers through a store wrapper read the store itself and do see that write. Since
/// C8 a result loaded while a reservation is pending is numbered just below it, so it is
/// never served after the reservation, however it ends.
#[tokio::test(start_paused = true)]
async fn a_result_cached_during_a_reservation_is_not_served_after_it_is_assumed() {
    let mock = MockBackend::new().shared();
    mock.seed(&acme(), "ticket: open", &["ticket"]);
    let e = engine(Arc::new(ram()), &mock);
    let t = tenant();
    recalled(&e, &t, "proxy").await;
    e.ledger_read(&t, &sid("wrapper"), &ticket()).unwrap();

    // The wrapper reserves; the proxy recalls before the wrapper's store write lands, which
    // caches the old version under a number at or above the reservation's.
    let checked = e
        .ledger_check(&t, &sid("wrapper"), &ticket(), &[], true)
        .unwrap();
    assert!(checked.reservation.is_some());
    recalled(&e, &t, "proxy").await;

    // The wrapper's write lands in the store; its report is lost, and the reservation
    // expires into an assumed write.
    mock.seed(&acme(), "ticket: assigned by wrapper", &["ticket"]);
    tokio::time::advance(TTL).await;
    e.housekeeping(server::engine::clock_now(), Duration::from_secs(3600));

    let seen = recalled(&e, &t, "proxy").await;
    let proxy = e
        .remember(&t, &sid("proxy"), fact("ticket: closed by proxy"))
        .await;
    let saw_the_write = seen.iter().any(|s| s.contains("wrapper"));
    assert!(
        saw_the_write || matches!(proxy, Err(ApiError::StaleWrite { .. })),
        "the proxy was served {seen:?}, from before the wrapper's assumed write, and its \
         write was let through: {proxy:?}"
    );
}

// ---------------------------------------------------------------------------------------
// A cache that can pause inside `mark_written`
// ---------------------------------------------------------------------------------------

/// A `RamStore` whose next `mark_written` (after taking its number) or next `put` (before
/// storing), once armed, waits for the test: at most 2 s, so a fix that blocks the other
/// side cannot hang the test.
struct Pausing {
    inner: RamStore,
    mark: Mutex<Option<Hook>>,
    put: Mutex<Option<Hook>>,
}

type Hook = (mpsc::Sender<()>, mpsc::Receiver<()>);

/// The test's side of a pause.
struct Paused {
    reached: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
}

impl Paused {
    fn wait(&self) {
        self.reached
            .recv_timeout(Duration::from_secs(5))
            .expect("the paused call was not reached");
    }

    fn resume(&self) {
        let _ = self.resume.send(());
    }
}

impl Pausing {
    fn new(inner: RamStore) -> Self {
        Pausing {
            inner,
            mark: Mutex::new(None),
            put: Mutex::new(None),
        }
    }

    fn arm(slot: &Mutex<Option<Hook>>) -> Paused {
        let (reached_tx, reached) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        *slot.lock().unwrap() = Some((reached_tx, resume_rx));
        Paused { reached, resume }
    }

    fn pause_next_mark(&self) -> Paused {
        Self::arm(&self.mark)
    }

    fn pause_next_put(&self) -> Paused {
        Self::arm(&self.put)
    }

    fn hold(slot: &Mutex<Option<Hook>>) {
        let hook = slot.lock().unwrap().take();
        if let Some((reached, resume)) = hook {
            let _ = reached.send(());
            let _ = resume.recv_timeout(Duration::from_secs(2));
        }
    }
}

#[async_trait]
impl CacheStore for Pausing {
    async fn get(&self, key: &Key) -> Option<Arc<CacheEntry>> {
        self.inner.get(key).await
    }
    async fn get_stale(&self, key: &Key, grace: Duration) -> Option<Arc<CacheEntry>> {
        self.inner.get_stale(key, grace).await
    }
    fn contains(&self, key: &Key) -> bool {
        self.inner.contains(key)
    }
    async fn put(&self, key: Key, entry: CacheEntry) -> PutOutcome {
        Self::hold(&self.put);
        self.inner.put(key, entry).await
    }
    fn promote(&self, key: &Key) -> bool {
        self.inner.promote(key)
    }
    fn remove(&self, key: &Key) -> bool {
        self.inner.remove(key)
    }
    async fn flush(&self, scope: FlushScope) -> usize {
        self.inner.flush(scope).await
    }
    fn write_seq(&self, tenant: &TenantId) -> WriteSeq {
        self.inner.write_seq(tenant)
    }
    fn mark_written(&self, tenant: &TenantId, entities: &[EntityId]) -> WriteSeq {
        let seq = self.inner.mark_written(tenant, entities);
        Self::hold(&self.mark);
        seq
    }
}
