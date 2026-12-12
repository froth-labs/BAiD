//! Session tracking.
//!
//! So far: the last write each session made (for read-your-writes), when it was last seen
//! (for idle expiry), what it has seen of each entity (for stale-write detection,
//! [`guard`]), and reservations made by store wrappers and by `remember` (ADR-017). The recall window and think-time estimate come with plan T22.

use std::time::{Duration, Instant};

use baid_core::{EntityId, SessionId, TenantId, WriteSeq};
use dashmap::DashMap;

pub mod guard;

pub use guard::{
    Ending, Expired, Ledger, ReadView, Report, ReservationId, Reserved, Source, StaleWrite,
    WriteState, ENDED_KEPT_FOR_TTLS, MAX_ENDED_PER_TENANT, MAX_PENDING_PER_TENANT,
    MAX_RESERVATION_ID, MAX_SEEN_PER_SESSION,
};

#[derive(Clone, Copy, Debug)]
struct State {
    last_write: WriteSeq,
    last_seen: Instant,
}

/// All live sessions, keyed by tenant and session id.
#[derive(Debug, Default)]
pub struct Sessions {
    map: DashMap<(TenantId, SessionId), State>,
    guard: Ledger,
}

impl Sessions {
    /// No sessions.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records activity; creates the session if new.
    pub fn touch(&self, tenant: &TenantId, session: &SessionId, now: Instant) {
        self.map
            .entry((tenant.clone(), session.clone()))
            .and_modify(|s| s.last_seen = now)
            .or_insert(State {
                last_write: 0,
                last_seen: now,
            });
    }

    /// Write sequence number of the session's most recent write (0 if none). A cached
    /// entry loaded before this must not be served to this session.
    pub fn last_write(&self, tenant: &TenantId, session: &SessionId) -> WriteSeq {
        self.map
            .get(&(tenant.clone(), session.clone()))
            .map_or(0, |s| s.last_write)
    }

    /// Records that the session made a write that took sequence number `seq`.
    pub fn note_write(&self, tenant: &TenantId, session: &SessionId, seq: WriteSeq, now: Instant) {
        self.map
            .entry((tenant.clone(), session.clone()))
            .and_modify(|s| {
                s.last_write = s.last_write.max(seq);
                s.last_seen = now;
            })
            .or_insert(State {
                last_write: seq,
                last_seen: now,
            });
    }

    /// Records that the session saw `entities` as of write number `at` (see
    /// [`Ledger::note_read`]).
    pub fn note_read<'a>(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: impl IntoIterator<Item = &'a EntityId>,
        at: WriteSeq,
        now: Instant,
    ) {
        self.guard.note_read(tenant, session, entities, at, now);
    }

    /// Snapshot the active reservations before a backend load (see [`Ledger::read_view`]).
    pub fn read_view(&self, tenant: &TenantId, at: WriteSeq, now: Instant) -> ReadView {
        self.guard.read_view(tenant, at, now)
    }

    /// Record the entities shown by a recall (see [`Ledger::note_read_view`]).
    pub fn note_read_view<'a>(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: impl IntoIterator<Item = &'a EntityId>,
        view: &ReadView,
        now: Instant,
    ) {
        self.guard
            .note_read_view(tenant, session, entities, view, now);
    }

    /// Records which entities a write by the session touched (see [`Ledger::note_write`]).
    pub fn note_entities_written(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        seq: WriteSeq,
        now: Instant,
    ) {
        self.guard.note_write(tenant, session, entities, seq, now);
    }

    /// The entities a write by the session about `entities` would be stale for (see
    /// [`Ledger::stale_writes`]). Call before the write is recorded.
    pub fn stale_writes(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        now: Instant,
    ) -> Vec<StaleWrite> {
        self.guard.stale_writes(tenant, session, entities, now)
    }

    /// The entities of a write by `session` that the stale check cannot cover: written by
    /// another session through BAiD, never seen by this one. See [`guard::Ledger::unchecked`].
    pub fn unchecked(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
    ) -> Vec<EntityId> {
        self.guard.unchecked(tenant, session, entities)
    }

    /// Reserves a write by the session (see [`Ledger::reserve`]).
    #[allow(clippy::too_many_arguments)]
    pub fn reserve(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        now: Instant,
        ttl: Duration,
        source: Source,
        alloc: impl FnOnce() -> Option<WriteSeq>,
    ) -> Option<Reserved> {
        self.guard
            .reserve(tenant, session, entities, now, ttl, source, alloc)
    }

    /// Ends the session's reservation because its write was reported (see
    /// [`Ledger::confirm`]).
    pub fn confirm_reservation(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> Report {
        self.guard.confirm(tenant, session, id, now)
    }

    /// True if the session already reported its reservation `id` (see
    /// [`Ledger::already_reported`]).
    pub fn already_reported(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> bool {
        self.guard.already_reported(tenant, session, id, now)
    }

    /// Ends the session's reservation because its store write failed (see
    /// [`Ledger::release`]).
    pub fn release_reservation(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> Option<Ending> {
        self.guard.release(tenant, session, id, now)
    }

    /// The lowest write number of a reservation pending in the tenant (see
    /// [`Ledger::pending_floor`]).
    pub fn pending_floor(&self, tenant: &TenantId, now: Instant) -> Option<WriteSeq> {
        self.guard.pending_floor(tenant, now)
    }

    /// Removes reservations that expired by `now`, and forgets ended ones past their time
    /// (see [`Ledger::expire`]).
    pub fn expire_reservations(&self, now: Instant) -> Expired {
        self.guard.expire(now)
    }

    /// Ends a session. Returns true if it existed. Its reservations run to their expiry.
    pub fn end(&self, tenant: &TenantId, session: &SessionId) -> bool {
        self.guard.forget(tenant, session);
        self.map
            .remove(&(tenant.clone(), session.clone()))
            .is_some()
    }

    /// Drops sessions idle for longer than `idle`, and what they had seen. Returns how
    /// many went.
    pub fn expire_idle(&self, now: Instant, idle: Duration) -> usize {
        let idle_too_long = |s: &State| now.saturating_duration_since(s.last_seen) > idle;
        let candidates: Vec<(TenantId, SessionId)> = self
            .map
            .iter()
            .filter(|r| idle_too_long(r.value()))
            .map(|r| r.key().clone())
            .collect();
        let mut gone = 0;
        for key in candidates {
            if self.map.remove_if(&key, |_, s| idle_too_long(s)).is_some() {
                self.guard.forget(&key.0, &key.1);
                gone += 1;
            }
        }
        gone
    }

    /// Number of live sessions.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// True if there are no sessions.
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> TenantId {
        TenantId::new(s).unwrap()
    }
    fn s(x: &str) -> SessionId {
        SessionId::new(x).unwrap()
    }

    #[test]
    fn last_write_only_moves_forward() {
        let ss = Sessions::new();
        let now = Instant::now();
        assert_eq!(ss.last_write(&t("a"), &s("1")), 0);
        ss.note_write(&t("a"), &s("1"), 7, now);
        ss.note_write(&t("a"), &s("1"), 5, now);
        assert_eq!(ss.last_write(&t("a"), &s("1")), 7);
    }

    #[test]
    fn sessions_are_per_tenant() {
        let ss = Sessions::new();
        ss.note_write(&t("a"), &s("1"), 3, Instant::now());
        assert_eq!(ss.last_write(&t("b"), &s("1")), 0);
    }

    #[test]
    fn end_and_expire() {
        let ss = Sessions::new();
        let t0 = Instant::now();
        ss.touch(&t("a"), &s("old"), t0);
        ss.touch(&t("a"), &s("new"), t0 + Duration::from_secs(50));
        let gone = ss.expire_idle(t0 + Duration::from_secs(70), Duration::from_secs(60));
        assert_eq!(gone, 1);
        assert_eq!(ss.len(), 1);
        assert!(ss.end(&t("a"), &s("new")));
        assert!(!ss.end(&t("a"), &s("new")));
    }

    #[test]
    fn ending_or_expiring_a_session_forgets_what_it_saw() {
        let ss = Sessions::new();
        let t0 = Instant::now();
        let x = EntityId::new("x").unwrap();
        for who in ["ended", "idle"] {
            ss.touch(&t("a"), &s(who), t0);
            ss.note_read(&t("a"), &s(who), [&x], 0, t0);
        }
        ss.note_entities_written(&t("a"), &s("other"), std::slice::from_ref(&x), 1, t0);
        assert_eq!(
            ss.stale_writes(&t("a"), &s("ended"), std::slice::from_ref(&x), t0)
                .len(),
            1
        );
        ss.end(&t("a"), &s("ended"));
        assert!(ss
            .stale_writes(&t("a"), &s("ended"), std::slice::from_ref(&x), t0)
            .is_empty());
        ss.expire_idle(t0 + Duration::from_secs(70), Duration::from_secs(60));
        assert!(ss
            .stale_writes(&t("a"), &s("idle"), std::slice::from_ref(&x), t0)
            .is_empty());
    }
}
