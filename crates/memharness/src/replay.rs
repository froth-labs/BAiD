//! Replaying a trace against a backend (G31, G32).
//!
//! # Mode `off`
//!
//! The agent talks to the backend itself, through the adapters and `Resilient` with BAiD's
//! defaults: a recall is exactly the query BAiD would send on a miss
//! (`RecallRequest::backend_query`), a remember is `Backend::write`. Sessions run as their
//! own tasks, at most `max_concurrent` at once (a session past the cap waits), each sleeping
//! its think times and awaiting every call, as an agent would. Latency is from issue to
//! answer. Later modes (`cache-only`, T20; `prefetch`, T28) reuse the same passes and
//! reports, talking to BAiD instead.
//!
//! # Sequence
//!
//! purge -> warm-up pass (discarded) -> for each measured run: purge, pass -> purge. Each
//! purge waits for the backend to go quiet, deletes exactly the trace's own writes (through
//! a [`PurgeGuard`]) and then checks every tenant's counts against the dataset: any
//! difference fails the replay with both numbers.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use adapters::{BoltBackend, PurgeError, PurgeGuard, PurgeReport, S3Backend, StoredCounts};
use baid_core::{
    estimate_tokens, Backend, BackendError, BackendResult, EntityId, SessionId, TenantId,
};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::dataset::{Dataset, DatasetError};
use crate::report::{PurgeRecord, StepKind, StepOut};
use crate::trace::{purge_prefix, session_id, Action, Session};

/// A backend replay can reset between runs.
pub trait Target: Backend + 'static {
    /// Deletes the trace's writes from `tenant` (see `adapters::PurgeGuard`).
    fn purge(
        &self,
        guard: &PurgeGuard,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<PurgeReport, PurgeError>> + Send;

    /// What `tenant` holds.
    fn counts(
        &self,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<StoredCounts, BackendError>> + Send;

    /// Waits until no call this backend started is still running, so a late write cannot
    /// land after the purge.
    fn quiesce(&self) -> impl Future<Output = Result<(), String>> + Send;
}

/// Longest wait for detached Bolt calls to end (they are abandoned at 60 s, G29).
const QUIESCE_LIMIT: Duration = Duration::from_secs(90);

impl Target for BoltBackend {
    fn purge(
        &self,
        guard: &PurgeGuard,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<PurgeReport, PurgeError>> + Send {
        BoltBackend::purge(self, guard, tenant)
    }

    fn counts(
        &self,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<StoredCounts, BackendError>> + Send {
        BoltBackend::counts(self, tenant)
    }

    /// A Bolt call whose caller gave up keeps running to completion (G29): wait for those.
    async fn quiesce(&self) -> Result<(), String> {
        let start = Instant::now();
        while self.stats().detached > 0 {
            if start.elapsed() > QUIESCE_LIMIT {
                return Err(format!(
                    "{} detached Bolt calls still running after {QUIESCE_LIMIT:?}",
                    self.stats().detached
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }
}

/// Grace for S3 requests a timed-out caller dropped: the store may still apply a PUT it had
/// fully received. Best effort; the count check after the purge catches any that land.
const S3_GRACE: Duration = Duration::from_secs(2);

impl Target for S3Backend {
    fn purge(
        &self,
        guard: &PurgeGuard,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<PurgeReport, PurgeError>> + Send {
        S3Backend::purge(self, guard, tenant)
    }

    fn counts(
        &self,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<StoredCounts, BackendError>> + Send {
        S3Backend::counts(self, tenant)
    }

    async fn quiesce(&self) -> Result<(), String> {
        tokio::time::sleep(S3_GRACE).await;
        Ok(())
    }
}

impl<T: Target> Target for adapters::Resilient<T> {
    fn purge(
        &self,
        guard: &PurgeGuard,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<PurgeReport, PurgeError>> + Send {
        self.inner().purge(guard, tenant)
    }

    fn counts(
        &self,
        tenant: &TenantId,
    ) -> impl Future<Output = Result<StoredCounts, BackendError>> + Send {
        self.inner().counts(tenant)
    }

    fn quiesce(&self) -> impl Future<Output = Result<(), String>> + Send {
        self.inner().quiesce()
    }
}

/// Think time scale, in thousandths: 1000 is real time (the only publishable setting).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeScale(pub u64);

impl TimeScale {
    /// Real time.
    pub const REAL: TimeScale = TimeScale(1_000);

    /// Parses a decimal such as `1`, `0.05` or `0.001` (at most three decimals).
    pub fn parse(s: &str) -> Result<TimeScale, String> {
        let bad = || format!("time scale {s:?}: give a decimal with at most 3 places, e.g. 0.05");
        let (int, frac) = s.split_once('.').unwrap_or((s, ""));
        if int.is_empty() && frac.is_empty() || frac.len() > 3 {
            return Err(bad());
        }
        let digits = |x: &str| x.bytes().all(|b| b.is_ascii_digit());
        if !digits(int) || !digits(frac) {
            return Err(bad());
        }
        let int: u64 = if int.is_empty() {
            0
        } else {
            int.parse().map_err(|_| bad())?
        };
        let frac: u64 = format!("{frac:0<3}").parse().map_err(|_| bad())?;
        let p = int.checked_mul(1_000).and_then(|x| x.checked_add(frac));
        match p {
            Some(p) if p > 0 && p <= 10_000 => Ok(TimeScale(p)),
            _ => Err(format!("time scale {s:?} must be above 0 and at most 10")),
        }
    }

    /// `ms` of trace time as wall time.
    pub fn of(self, ms: u64) -> Duration {
        Duration::from_micros(ms.saturating_mul(self.0))
    }
}

/// How one pass runs.
#[derive(Clone, Debug)]
pub struct PassOptions {
    /// Run number written into every step (0: warm-up).
    pub run: u32,
    /// Think time scale.
    pub time_scale: TimeScale,
    /// Most sessions at once.
    pub max_concurrent: usize,
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

/// The digest of a recall's answer: blake3 of its item ids in order, 32 hex digits.
pub fn result_digest(r: &BackendResult) -> String {
    let mut h = blake3::Hasher::new();
    for item in &r.items {
        h.update(item.id.as_bytes());
        h.update(b"\n");
    }
    h.finalize().to_hex()[..32].to_owned()
}

/// Errors in the raw output: kind and message, cut to a bounded length.
fn describe(e: &BackendError) -> String {
    let s = e.to_string();
    match s.char_indices().nth(200) {
        Some((i, _)) => format!("{}...", &s[..i]),
        None => s,
    }
}

/// One session, as an agent runs it.
async fn session<B: Backend + 'static>(
    backend: Arc<B>,
    slots: Arc<Semaphore>,
    s: Session,
    trace: Arc<str>,
    t0: Instant,
    o: PassOptions,
) -> Vec<StepOut> {
    let due = t0 + o.time_scale.of(s.start_ms);
    tokio::time::sleep_until(due).await;
    let Ok(_slot) = slots.acquire_owned().await else {
        return Vec::new();
    };
    let start_delay = micros(Instant::now().saturating_duration_since(due));
    let sid = session_id(&trace, s.n);
    let mut out = Vec::with_capacity(s.steps.len());
    for st in s.steps {
        tokio::time::sleep(o.time_scale.of(st.think_ms)).await;
        let issued = Instant::now();
        let (kind, result) = match &st.action {
            Action::Recall(r) => {
                let result = match r.request(sid.clone()) {
                    Ok(req) => backend
                        .query_batch(&s.tenant, &[req.backend_query()])
                        .await
                        .map(|mut v| v.pop().unwrap_or_default()),
                    Err(e) => Err(BackendError::Rejected(e.to_string())),
                };
                (StepKind::Recall, result.map(Some))
            }
            Action::Remember(m) => (
                StepKind::Remember,
                backend.write(&s.tenant, &m.fact).await.map(|_| None),
            ),
        };
        let latency_us = micros(issued.elapsed());
        let (items, tokens, digest, error) = match result {
            Ok(Some(r)) => (
                r.items.len() as u64,
                r.items
                    .iter()
                    .map(|i| u64::from(estimate_tokens(&i.text)))
                    .sum(),
                Some(result_digest(&r)),
                None,
            ),
            Ok(None) => (0, 0, None, None),
            Err(e) => (0, 0, None, Some(describe(&e))),
        };
        out.push(StepOut {
            run: o.run,
            session: s.n,
            step: st.step,
            kind,
            offset_us: micros(issued.saturating_duration_since(t0)),
            latency_us,
            start_delay_us: if st.step == 0 { start_delay } else { 0 },
            items,
            tokens,
            calls: 1,
            error,
            digest,
        });
    }
    out
}

/// Replays every session once. Returns the steps in (session, step) order.
pub async fn pass<B: Backend + 'static>(
    backend: Arc<B>,
    trace: &str,
    sessions: &[Session],
    o: &PassOptions,
) -> Vec<StepOut> {
    let slots = Arc::new(Semaphore::new(o.max_concurrent.max(1)));
    let trace: Arc<str> = Arc::from(trace);
    let t0 = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for s in sessions {
        let fut = session(
            backend.clone(),
            slots.clone(),
            s.clone(),
            trace.clone(),
            t0,
            o.clone(),
        );
        // Every session is joined below before the pass returns; dropping the pass (the
        // JoinSet) aborts them.
        // spawn-ok: joined below; dropping the JoinSet aborts the session.
        set.spawn(fut);
    }
    let mut out = Vec::new();
    while let Some(done) = set.join_next().await {
        match done {
            Ok(steps) => out.extend(steps),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => {}
        }
    }
    out.sort_by_key(|s| (s.session, s.step));
    out
}

/// Every tenant's counts as the loaded dataset has them: its memories, and its distinct
/// entities.
pub fn expected_counts(
    ds: &Dataset,
    sessions: &[Session],
) -> Result<BTreeMap<TenantId, StoredCounts>, ReplayError> {
    let m = ds.manifest();
    let mut entities: BTreeMap<TenantId, BTreeSet<EntityId>> = m
        .tenants
        .iter()
        .map(|t| (t.clone(), BTreeSet::new()))
        .collect();
    for row in ds.rows()? {
        let row = row?;
        let found = entities.get_mut(&row.tenant).ok_or_else(|| {
            ReplayError::InvalidTrace(format!(
                "dataset row belongs to undeclared tenant {}",
                row.tenant
            ))
        })?;
        found.extend(row.entities);
    }
    // The trace may add memories, but must leave existing entity counts unchanged.
    for session in sessions {
        let known = entities.get(&session.tenant).ok_or_else(|| {
            ReplayError::InvalidTrace(format!(
                "session {} belongs to undeclared tenant {}",
                session.n, session.tenant
            ))
        })?;
        for step in &session.steps {
            if let Action::Remember(m) = &step.action {
                if let Some(entity) = m.fact.entities.iter().find(|e| !known.contains(*e)) {
                    return Err(ReplayError::InvalidTrace(format!(
                        "session {} step {} writes entity {entity} outside the dataset",
                        session.n, step.step
                    )));
                }
            }
        }
    }
    Ok(entities
        .into_iter()
        .map(|(t, e)| {
            (
                t,
                StoredCounts {
                    memories: m.memories_per_tenant,
                    entities: e.len() as u64,
                },
            )
        })
        .collect())
}

/// Why a replay stopped.
#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    /// The dataset could not be read.
    #[error(transparent)]
    Dataset(#[from] DatasetError),
    /// A trace would write outside the replay's dataset or cleanup scope.
    #[error("invalid replay: {0}")]
    InvalidTrace(String),
    /// A purge failed or was refused.
    #[error("purging before {stage}: {source}")]
    Purge {
        /// Which purge.
        stage: String,
        /// Why.
        source: PurgeError,
    },
    /// After a purge a tenant does not hold what the dataset does.
    #[error(
        "after purging before {stage}, tenant {tenant} holds {got_memories} memories and \
         {got_entities} entities; the dataset has {want_memories} and {want_entities}"
    )]
    Counts {
        /// Which purge.
        stage: String,
        /// The tenant.
        tenant: TenantId,
        /// Memories found.
        got_memories: u64,
        /// Entities found.
        got_entities: u64,
        /// Memories expected.
        want_memories: u64,
        /// Entities expected.
        want_entities: u64,
    },
    /// The backend did not answer the count, or never went quiet.
    #[error("before {stage}: {reason}")]
    Backend {
        /// Which purge.
        stage: String,
        /// Why.
        reason: String,
    },
}

/// How a replay runs.
#[derive(Clone, Debug)]
pub struct ReplayOptions {
    /// Measured runs.
    pub runs: u32,
    /// Whether to run the discarded warm-up pass first.
    pub warmup: bool,
    /// Think time scale.
    pub time_scale: TimeScale,
    /// Most sessions at once.
    pub max_concurrent: usize,
    /// Print progress to stderr.
    pub progress: bool,
}

/// What a replay produced.
#[derive(Clone, Debug, Default)]
pub struct ReplayOutcome {
    /// The warm-up pass's steps (run 0), if it ran.
    pub warmup: Option<Vec<StepOut>>,
    /// Each measured run's steps.
    pub runs: Vec<Vec<StepOut>>,
    /// Every purge.
    pub purges: Vec<PurgeRecord>,
}

/// Purge attempts per tenant: a purge is idempotent, so a failed one is simply repeated.
const PURGE_ATTEMPTS: u32 = 3;

/// Waits for quiet, purges the trace's writes from every tenant and checks the counts.
pub async fn purge_and_check<T: Target>(
    target: &T,
    guard: &PurgeGuard,
    expected: &BTreeMap<TenantId, StoredCounts>,
    before_run: Option<u32>,
) -> Result<PurgeRecord, ReplayError> {
    let stage = match before_run {
        Some(0) => "the warm-up".to_owned(),
        Some(n) => format!("run {n}"),
        None => "the end".to_owned(),
    };
    let started = Instant::now();
    target
        .quiesce()
        .await
        .map_err(|reason| ReplayError::Backend {
            stage: stage.clone(),
            reason,
        })?;
    let mut rec = PurgeRecord {
        before_run,
        scanned: 0,
        deleted: 0,
        ms: 0,
    };
    for (tenant, want) in expected {
        let mut attempt = 0;
        let report = loop {
            attempt += 1;
            match target.purge(guard, tenant).await {
                Ok(r) => break r,
                Err(PurgeError::Backend(_)) if attempt < PURGE_ATTEMPTS => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(source) => {
                    return Err(ReplayError::Purge {
                        stage: stage.clone(),
                        source,
                    })
                }
            }
        };
        rec.scanned += report.scanned;
        rec.deleted += report.deleted;
        let got = target
            .counts(tenant)
            .await
            .map_err(|e| ReplayError::Backend {
                stage: stage.clone(),
                reason: format!("counting {tenant}: {e}"),
            })?;
        if &got != want {
            return Err(ReplayError::Counts {
                stage: stage.clone(),
                tenant: tenant.clone(),
                got_memories: got.memories,
                got_entities: got.entities,
                want_memories: want.memories,
                want_entities: want.entities,
            });
        }
    }
    rec.ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    Ok(rec)
}

/// The whole sequence (see the module docs). `dataset_tenants` and `expected` come from
/// the dataset the trace was made for.
pub async fn replay<T: Target>(
    target: Arc<T>,
    trace: &str,
    sessions: &[Session],
    dataset_tenants: &[TenantId],
    expected: &BTreeMap<TenantId, StoredCounts>,
    o: &ReplayOptions,
) -> Result<ReplayOutcome, ReplayError> {
    let guard = PurgeGuard::new(&purge_prefix(trace), dataset_tenants).map_err(|source| {
        ReplayError::Purge {
            stage: "the warm-up".into(),
            source,
        }
    })?;
    validate_scope(trace, sessions, &guard)?;
    let say = |msg: String| {
        if o.progress {
            eprintln!("{msg}");
        }
    };
    let pass_opts = |run| PassOptions {
        run,
        time_scale: o.time_scale,
        max_concurrent: o.max_concurrent,
    };
    let mut out = ReplayOutcome::default();
    let first = if o.warmup { 0 } else { 1 };
    for run in first..=o.runs {
        let p = purge_and_check(target.as_ref(), &guard, expected, Some(run)).await?;
        say(format!(
            "purged {} trace memories ({} scanned) in {} ms; counts match the dataset",
            p.deleted, p.scanned, p.ms
        ));
        out.purges.push(p);
        say(format!(
            "{} {}: {} sessions",
            if run == 0 { "warm-up" } else { "run" },
            if run == 0 {
                String::new()
            } else {
                run.to_string()
            },
            sessions.len()
        ));
        let started = Instant::now();
        let steps = pass(target.clone(), trace, sessions, &pass_opts(run)).await;
        let errors = steps.iter().filter(|s| s.error.is_some()).count();
        say(format!(
            "  {} steps in {:.0} s, {errors} errors",
            steps.len(),
            started.elapsed().as_secs_f64()
        ));
        if run == 0 {
            out.warmup = Some(steps);
        } else {
            out.runs.push(steps);
        }
    }
    let p = purge_and_check(target.as_ref(), &guard, expected, None).await?;
    out.purges.push(p);
    Ok(out)
}

fn validate_scope(
    trace: &str,
    sessions: &[Session],
    guard: &PurgeGuard,
) -> Result<(), ReplayError> {
    if sessions.is_empty() {
        return Err(ReplayError::InvalidTrace("trace has no sessions".into()));
    }
    let mut keys = BTreeSet::new();
    for session in sessions {
        guard
            .admit(&session.tenant)
            .map_err(|e| ReplayError::InvalidTrace(e.to_string()))?;
        SessionId::new(format!("{trace}:{}", session.n))
            .map_err(|e| ReplayError::InvalidTrace(e.to_string()))?;
        for step in &session.steps {
            if let Action::Remember(m) = &step.action {
                let key = m.fact.idempotency_key.as_deref().unwrap_or_default();
                if key.len() <= guard.prefix().len()
                    || !guard.owns(Some(key))
                    || !keys.insert((&session.tenant, key))
                {
                    return Err(ReplayError::InvalidTrace(format!(
                        "session {} step {} must have a unique write key under {}",
                        session.n,
                        step.step,
                        guard.prefix()
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_remembers_that_the_reset_could_not_remove() {
        use crate::trace::{Remember, Step};
        use baid_core::Fact;

        let tenant = TenantId::new("tiny-s42-v1-0").unwrap();
        let guard = PurgeGuard::new("trace:demo:", std::slice::from_ref(&tenant)).unwrap();
        let mut session = Session {
            n: 0,
            tenant: tenant.clone(),
            start_ms: 0,
            steps: vec![Step {
                session: 0,
                tenant,
                start_ms: 0,
                step: 0,
                think_ms: 0,
                at_ms: 0,
                action: Action::Remember(Remember {
                    fact: Fact {
                        text: "sample fact".into(),
                        entities: Vec::new(),
                        labels: Vec::new(),
                        as_of: None,
                        idempotency_key: Some("trace:demo:one".into()),
                    },
                }),
            }],
        };
        assert!(validate_scope("demo", std::slice::from_ref(&session), &guard).is_ok());
        let Action::Remember(write) = &mut session.steps[0].action else {
            unreachable!()
        };
        write.fact.idempotency_key = Some("load:tiny-s42-v1:0".into());
        assert!(validate_scope("demo", &[session], &guard).is_err());
    }

    #[test]
    fn time_scales_parse_exactly() {
        assert_eq!(TimeScale::parse("1"), Ok(TimeScale::REAL));
        assert_eq!(TimeScale::parse("0.05"), Ok(TimeScale(50)));
        assert_eq!(TimeScale::parse(".5"), Ok(TimeScale(500)));
        assert_eq!(TimeScale::parse("0.001"), Ok(TimeScale(1)));
        assert_eq!(TimeScale::parse("2.5"), Ok(TimeScale(2_500)));
        for bad in ["", ".", "0", "0.0001", "-1", "1e-3", "abc", "11", "0.0"] {
            assert!(TimeScale::parse(bad).is_err(), "{bad:?}");
        }
        assert_eq!(TimeScale(50).of(2_000), Duration::from_millis(100));
        assert_eq!(TimeScale::REAL.of(2_000), Duration::from_secs(2));
    }
}
