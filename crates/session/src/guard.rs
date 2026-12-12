//! Stale-write detection (ADR-012), and reservations for store wrappers (ADR-017).
//!
//! A *stale write* is a `remember` about an entity that another session wrote after this
//! session last saw it. In a team of agents that share memory, that is how one agent
//! silently builds on, or overwrites, a teammate's change it never read.
//!
//! The ledger keeps, per tenant:
//! - for each session, the write number of the newest version of each entity it has seen
//!   (through a recall, or its own write);
//! - for each entity, the write number of its newest write through BAiD, which session
//!   made it, and whether that write is confirmed, reserved or assumed (below).
//!
//! A write is stale for an entity when the entity's newest write is newer than what the
//! writing session had seen, and was made by another session.
//!
//! # Reservations (ADR-017)
//!
//! A store wrapper's check can reserve the write it lets through ([`Ledger::reserve`]), and a
//! `remember` reserves its own for the length of its backend call: the
//! entities get a write number at once, with the reserving session as their newest writer,
//! so the next session's check finds the write before it reaches the store. While a
//! reservation is pending, other sessions' reads of its entities are recorded as seen only
//! up to just below its number ([`Ledger::note_read`]): the write may not be in the store
//! yet. A reservation ends when the write is reported ([`Ledger::confirm`]), released
//! ([`Ledger::release`]) or when it expires. A released or expired reservation keeps its
//! number as an *assumed* write: the write may have landed. Expiry is judged against the
//! caller's `now` on every lookup; [`Ledger::expire`] only removes the records and counts
//! them. While a reservation is pending, BAiD's cache records a result loaded then as read
//! just below the lowest pending number ([`Ledger::pending_floor`]).
//!
//! Ended reservations are remembered for a while ([`ENDED_KEPT_FOR_TTLS`] times their ttl,
//! at most [`MAX_ENDED_PER_TENANT`] per tenant), so a report retried after its answer was
//! lost is recognised as a duplicate ([`Report::Duplicate`]) instead of a late report.
//!
//! The ledger does not make a check and a reservation atomic by itself: the caller holds
//! one lock per tenant around the check and [`Ledger::reserve`], around [`Ledger::note_read`]
//! (and taking a read report's write number), and around taking a load's write number with
//! [`Ledger::read_view`].
//!
//! # What it does not see
//!
//! - Entities the session never read: a write about something it never looked at is not
//!   stale by this definition.
//! - Writes that bypass BAiD (straight to the backend).
//! - Two writes about the same entity whose checks both run before either is recorded,
//!   unless the first check reserved its write: neither is reported. A `remember` reserves
//!   (C8), so in proxy mode this needs the guard off or the tenant's pending limit reached.
//! - Entities beyond [`MAX_SEEN_PER_SESSION`] for one session: the session stops recording
//!   new ones, so later writes about them are not checked.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use baid_core::{EntityId, IdError, SessionId, TenantId, WriteSeq};
use dashmap::DashMap;

/// Most entities one session's ledger records. Past this, new entities are not recorded
/// (and so not checked); entities already recorded keep updating.
pub const MAX_SEEN_PER_SESSION: usize = 4096;

/// Most entities under pending reservations in one tenant. Past this, a check answers
/// without reserving.
pub const MAX_PENDING_PER_TENANT: usize = 4096;

/// Longest reservation id accepted from a client.
pub const MAX_RESERVATION_ID: usize = 64;

/// Ended reservations are remembered for this many times their ttl after they end, so a
/// retried report is recognised as a duplicate.
pub const ENDED_KEPT_FOR_TTLS: u32 = 2;

/// Most ended reservations remembered per tenant. Past this the oldest is forgotten early,
/// and a retried report for it counts as late, as for an unknown reservation.
pub const MAX_ENDED_PER_TENANT: usize = 16_384;

/// A reservation's id: chosen by BAiD, opaque to clients.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReservationId(String);

impl ReservationId {
    /// An id sent by a client: 1 to [`MAX_RESERVATION_ID`] bytes, no control characters.
    pub fn new(s: impl Into<String>) -> Result<Self, IdError> {
        let s = s.into();
        let reason = if s.is_empty() {
            Some("must not be empty")
        } else if s.len() > MAX_RESERVATION_ID {
            Some("too long")
        } else if s.chars().any(char::is_control) {
            Some("control characters are not allowed")
        } else {
            None
        };
        match reason {
            Some(reason) => Err(IdError {
                kind: "ReservationId",
                reason,
            }),
            None => Ok(ReservationId(s)),
        }
    }

    /// The id as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ReservationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// How an entity's newest write stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteState {
    /// Reported applied (or made through `remember`).
    Confirmed,
    /// Reserved by a check and not reported yet: the write may not be in the store.
    Pending {
        /// Time left before the reservation expires.
        expires_in: Duration,
    },
    /// A reservation that ended without a report (released or expired): assumed written.
    Assumed,
}

/// One entity a write was stale for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StaleWrite {
    /// The entity.
    pub entity: EntityId,
    /// Write number of the newest version the writing session had seen.
    pub seen: WriteSeq,
    /// Write number of the entity's newest write.
    pub latest: WriteSeq,
    /// The session that made that newest write.
    pub by: SessionId,
    /// Whether that newest write is confirmed, pending or assumed.
    pub state: WriteState,
}

/// A reservation just made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reserved {
    /// Its id, for the report or the release.
    pub id: ReservationId,
    /// The write number its entities got.
    pub seq: WriteSeq,
    /// When it expires if not reported or released.
    pub expires: Instant,
}

/// What a write report naming a reservation found ([`Ledger::confirm`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Report {
    /// The reservation was pending: the report confirmed and ended it.
    Confirmed,
    /// A late report: the reservation had ended without a report (released or expired), or
    /// is not known to this session (never made, made by another session, forgotten, or
    /// lost in a restart). `ended` is `Some(Ending::Expired)` when the reservation had
    /// expired but was still recorded, so this report is what ended it.
    Late {
        /// How this report ended the reservation, if it did.
        ended: Option<Ending>,
    },
    /// This session already reported this reservation: a retried report.
    Duplicate,
}

/// Who made a reservation. Kept with it so the ways reservations end can be counted apart
/// ([`Ledger::expire`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// A store wrapper's reserving check (ADR-017).
    Wrapper,
    /// A `remember`, for the length of its backend call (proxy mode, C8).
    Proxy,
}

/// Reservations [`Ledger::expire`] removed, by who made them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Expired {
    /// Made by store wrappers' checks.
    pub wrapper: usize,
    /// Made by `remember` calls.
    pub proxy: usize,
}

impl Expired {
    /// All of them.
    pub fn total(&self) -> usize {
        self.wrapper + self.proxy
    }
}

/// How a reservation ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// Its write was reported.
    Confirmed,
    /// The wrapper's store call failed.
    Released,
    /// Neither happened before it expired.
    Expired,
}

#[derive(Clone, Debug)]
enum Kind {
    Confirmed,
    Reserved { id: ReservationId, expires: Instant },
    Assumed,
}

/// An entity's newest write.
#[derive(Clone, Debug)]
struct Newest {
    seq: WriteSeq,
    by: SessionId,
    kind: Kind,
}

impl Newest {
    fn state(&self, now: Instant) -> WriteState {
        match &self.kind {
            Kind::Confirmed => WriteState::Confirmed,
            Kind::Assumed => WriteState::Assumed,
            Kind::Reserved { expires, .. } if now < *expires => WriteState::Pending {
                expires_in: expires.saturating_duration_since(now),
            },
            Kind::Reserved { .. } => WriteState::Assumed,
        }
    }
}

#[derive(Debug)]
struct Reservation {
    session: SessionId,
    /// Distinct, sorted.
    entities: Vec<EntityId>,
    seq: WriteSeq,
    expires: Instant,
    ttl: Duration,
    source: Source,
}

/// One tenant's pending reservations, in brief.
#[derive(Debug, Default)]
struct TenantPending {
    /// Entities under them (expired ones count until removed).
    entities: usize,
    /// Their write numbers, each with its expiry. Numbers are unique per tenant.
    seqs: BTreeMap<WriteSeq, Instant>,
}

/// A backend read's write number and the reservations still in progress when it began.
/// The numbers are sorted, so even entities discovered only in the reply can be checked.
#[derive(Debug)]
pub struct ReadView {
    at: WriteSeq,
    pending: Vec<WriteSeq>,
}

impl ReadView {
    /// A read with no outstanding reservations, or a cache entry already capped at load.
    pub fn at(at: WriteSeq) -> Self {
        Self {
            at,
            pending: Vec::new(),
        }
    }

    /// A cache entry has only one number. Keep it below every pending write (ADR-017).
    pub fn cache_seq(&self) -> WriteSeq {
        self.pending
            .first()
            .map_or(self.at, |n| self.at.min(n.saturating_sub(1)))
    }
}

/// A reservation that ended, remembered until `until`.
#[derive(Debug)]
struct Ended {
    session: SessionId,
    /// A report for it was recorded, on time or late.
    reported: bool,
    until: Instant,
}

/// One tenant's recently ended reservations.
#[derive(Debug, Default)]
struct EndedLog {
    by_id: HashMap<ReservationId, Ended>,
    /// Ids in the order they ended: the oldest go first, by time or by the size cap.
    order: VecDeque<ReservationId>,
}

impl EndedLog {
    fn insert(&mut self, id: ReservationId, ended: Ended, now: Instant) {
        self.prune(now);
        while self.order.len() >= MAX_ENDED_PER_TENANT {
            if let Some(old) = self.order.pop_front() {
                self.by_id.remove(&old);
            }
        }
        if self.by_id.insert(id.clone(), ended).is_none() {
            self.order.push_back(id);
        }
    }

    /// Drops the oldest records while they are past their time. A record behind one still
    /// kept may outlive its time a little; lookups check it.
    fn prune(&mut self, now: Instant) {
        while let Some(id) = self.order.front() {
            if self.by_id.get(id).is_some_and(|e| e.until > now) {
                break;
            }
            if let Some(id) = self.order.pop_front() {
                self.by_id.remove(&id);
            }
        }
    }
}

/// What each session has seen, who wrote each entity last, and the pending reservations.
#[derive(Debug, Default)]
pub struct Ledger {
    seen: DashMap<(TenantId, SessionId), HashMap<EntityId, WriteSeq>>,
    last: DashMap<(TenantId, EntityId), Newest>,
    reservations: DashMap<(TenantId, ReservationId), Reservation>,
    /// Pending reservations, per tenant.
    pending: DashMap<TenantId, TenantPending>,
    /// Recently ended reservations, per tenant.
    ended: DashMap<TenantId, EndedLog>,
    ids: AtomicU64,
    seed: RandomState,
}

impl Ledger {
    /// An empty ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records that `session` saw `entities` as of write number `at`: every write to them
    /// numbered `at` or lower is reflected in what it read. An entity with another
    /// session's pending reservation is recorded only up to just below the reservation's
    /// number, since the reserved write may not be in the store yet.
    pub fn note_read<'a>(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: impl IntoIterator<Item = &'a EntityId>,
        at: WriteSeq,
        now: Instant,
    ) {
        self.note_read_view(tenant, session, entities, &ReadView::at(at), now);
    }

    /// Capture under the tenant's lock together with `at`, before calling the backend.
    /// Copy only live write numbers, never entity names or reservation records.
    pub fn read_view(&self, tenant: &TenantId, at: WriteSeq, now: Instant) -> ReadView {
        let mut view = ReadView::at(at);
        if let Some(p) = self.pending.get(tenant) {
            view.pending.extend(
                p.seqs
                    .iter()
                    .filter_map(|(&n, &until)| (now < until).then_some(n)),
            );
        }
        view
    }

    /// Record what a recall saw. Release or expiry during the load keeps the same
    /// number, so checking only which writes are pending now would miss it.
    pub fn note_read_view<'a>(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: impl IntoIterator<Item = &'a EntityId>,
        view: &ReadView,
        now: Instant,
    ) {
        // Caps first, so no two maps are locked at once.
        let capped: Vec<(&EntityId, WriteSeq)> = entities
            .into_iter()
            .map(|e| {
                let held = self.held_below(tenant, session, e, view, now);
                (
                    e,
                    held.map_or(view.at, |seq| view.at.min(seq.saturating_sub(1))),
                )
            })
            .collect();
        let mut seen = self
            .seen
            .entry((tenant.clone(), session.clone()))
            .or_default();
        for (e, at) in capped {
            raise(&mut seen, e, at);
        }
    }

    /// Another session's reservation on `entity` pending at the read or still pending now.
    fn held_below(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entity: &EntityId,
        view: &ReadView,
        now: Instant,
    ) -> Option<WriteSeq> {
        let n = self.last.get(&(tenant.clone(), entity.clone()))?;
        let pending = matches!(n.state(now), WriteState::Pending { .. })
            || view.pending.binary_search(&n.seq).is_ok();
        (&n.by != session && pending).then_some(n.seq)
    }

    /// Records a write by `session` that took write number `seq`. The session has seen its
    /// own write, and becomes the entity's newest writer unless a newer write is recorded.
    pub fn note_write(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        seq: WriteSeq,
        now: Instant,
    ) {
        self.set_newest(tenant, session, entities, seq, &Kind::Confirmed);
        self.note_read(tenant, session, entities, seq, now);
    }

    fn set_newest(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        seq: WriteSeq,
        kind: &Kind,
    ) {
        let newest = || Newest {
            seq,
            by: session.clone(),
            kind: kind.clone(),
        };
        for e in entities {
            self.last
                .entry((tenant.clone(), e.clone()))
                .and_modify(|n| {
                    if seq > n.seq {
                        *n = newest();
                    }
                })
                .or_insert_with(newest);
        }
    }

    /// The entities a write by `session` about `entities` would be stale for, sorted by
    /// entity. Call before the write is recorded.
    pub fn stale_writes(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
        now: Instant,
    ) -> Vec<StaleWrite> {
        let Some(seen) = self.seen.get(&(tenant.clone(), session.clone())) else {
            return Vec::new();
        };
        let mut distinct: Vec<&EntityId> = entities.iter().collect();
        distinct.sort_unstable();
        distinct.dedup();
        distinct
            .into_iter()
            .filter_map(|e| {
                let seen_at = *seen.get(e)?;
                let last = self.last.get(&(tenant.clone(), e.clone()))?;
                (last.seq > seen_at && &last.by != session).then(|| StaleWrite {
                    entity: e.clone(),
                    seen: seen_at,
                    latest: last.seq,
                    by: last.by.clone(),
                    state: last.state(now),
                })
            })
            .collect()
    }

    /// The entities of a write by `session` that the stale check cannot cover, sorted by
    /// entity: another session has written each one through BAiD, but `session` never saw
    /// it (it never read it, or its view is past [`MAX_SEEN_PER_SESSION`]). Such a write may
    /// overwrite a teammate's change without being reported as stale. An entity nobody else
    /// has written is not listed: there is no teammate's change to lose.
    pub fn unchecked(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        entities: &[EntityId],
    ) -> Vec<EntityId> {
        let seen = self.seen.get(&(tenant.clone(), session.clone()));
        let mut distinct: Vec<&EntityId> = entities.iter().collect();
        distinct.sort_unstable();
        distinct.dedup();
        distinct
            .into_iter()
            .filter(|e| seen.as_ref().is_none_or(|s| !s.contains_key(*e)))
            .filter(|e| {
                self.last
                    .get(&(tenant.clone(), (*e).clone()))
                    .is_some_and(|last| &last.by != session)
            })
            .cloned()
            .collect()
    }

    /// Reserves a write by `session` about `entities`, for `ttl` from `now`, made by
    /// `source`. `alloc` takes the write number (from the tenant's sequence). Returns
    /// `None`, reserving nothing, if the tenant already has [`MAX_PENDING_PER_TENANT`]
    /// entities pending or `alloc` fails.
    ///
    /// Not atomic with the check that precedes it: see the module docs.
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
        let mut distinct = entities.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        {
            let mut p = self.pending.entry(tenant.clone()).or_default();
            if p.entities + distinct.len() > MAX_PENDING_PER_TENANT {
                return None;
            }
            p.entities += distinct.len();
        }
        let Some(seq) = alloc() else {
            self.unpend(tenant, distinct.len(), None);
            return None;
        };
        let expires = now + ttl;
        if let Some(mut p) = self.pending.get_mut(tenant) {
            p.seqs.insert(seq, expires);
        }
        let id = loop {
            let id = self.next_id();
            match self.reservations.entry((tenant.clone(), id.clone())) {
                dashmap::Entry::Occupied(_) => continue,
                dashmap::Entry::Vacant(v) => {
                    v.insert(Reservation {
                        session: session.clone(),
                        entities: distinct.clone(),
                        seq,
                        expires,
                        ttl,
                        source,
                    });
                    break id;
                }
            }
        };
        let kind = Kind::Reserved {
            id: id.clone(),
            expires,
        };
        self.set_newest(tenant, session, &distinct, seq, &kind);
        self.note_read(tenant, session, &distinct, seq, now);
        Some(Reserved { id, seq, expires })
    }

    /// Ends `session`'s reservation `id` because its write was reported. Call after the
    /// report's write is recorded with [`Ledger::note_write`], unless
    /// [`Ledger::already_reported`] says it is a retry. Reserved entities the report left
    /// out become assumed writes. See [`Report`] for what the report can find.
    pub fn confirm(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> Report {
        if let Some(r) = self.take(tenant, session, id) {
            self.log_ended(tenant, id, &r, true, now);
            return if now < r.expires {
                Report::Confirmed
            } else {
                Report::Late {
                    ended: Some(Ending::Expired),
                }
            };
        }
        let Some(mut log) = self.ended.get_mut(tenant) else {
            return Report::Late { ended: None };
        };
        match log.by_id.get_mut(id) {
            Some(e) if &e.session == session && e.until > now => {
                if std::mem::replace(&mut e.reported, true) {
                    Report::Duplicate
                } else {
                    Report::Late { ended: None }
                }
            }
            _ => Report::Late { ended: None },
        }
    }

    /// True if `session` already reported its reservation `id`, recently enough to be
    /// remembered: a report naming it again is a retry and records nothing new.
    pub fn already_reported(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> bool {
        self.ended.get(tenant).is_some_and(|log| {
            log.by_id
                .get(id)
                .is_some_and(|e| &e.session == session && e.reported && e.until > now)
        })
    }

    /// Ends `session`'s reservation `id` because its store write failed: its entities
    /// become assumed writes. `None` if `session` holds no such reservation;
    /// `Some(Ending::Expired)` if it had expired but was not yet removed.
    pub fn release(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
        now: Instant,
    ) -> Option<Ending> {
        let r = self.take(tenant, session, id)?;
        self.log_ended(tenant, id, &r, false, now);
        Some(if now < r.expires {
            Ending::Released
        } else {
            Ending::Expired
        })
    }

    /// Removes reservations that expired by `now`; their entities stay assumed writes.
    /// Returns how many went, by who made them. Lookups already treat them as expired; this
    /// frees the memory and the tenant's pending allowance. Also forgets ended reservations
    /// past their time.
    pub fn expire(&self, now: Instant) -> Expired {
        let due: Vec<(TenantId, ReservationId)> = self
            .reservations
            .iter()
            .filter(|r| r.value().expires <= now)
            .map(|r| r.key().clone())
            .collect();
        let mut gone = Expired::default();
        for key in due {
            if let Some((_, r)) = self.reservations.remove_if(&key, |_, r| r.expires <= now) {
                self.settle(&key.0, &key.1, &r);
                self.log_ended(&key.0, &key.1, &r, false, now);
                match r.source {
                    Source::Wrapper => gone.wrapper += 1,
                    Source::Proxy => gone.proxy += 1,
                }
            }
        }
        self.ended.retain(|_, log| {
            log.prune(now);
            !log.order.is_empty()
        });
        gone
    }

    /// Removes `session`'s reservation `id` and turns entities still showing it into
    /// assumed writes.
    fn take(
        &self,
        tenant: &TenantId,
        session: &SessionId,
        id: &ReservationId,
    ) -> Option<Reservation> {
        let (_, r) = self
            .reservations
            .remove_if(&(tenant.clone(), id.clone()), |_, r| &r.session == session)?;
        self.settle(tenant, id, &r);
        Some(r)
    }

    /// Remembers an ended reservation for [`ENDED_KEPT_FOR_TTLS`] times its ttl after it
    /// ended (at `now`, or at its expiry if that came first).
    fn log_ended(
        &self,
        tenant: &TenantId,
        id: &ReservationId,
        r: &Reservation,
        reported: bool,
        now: Instant,
    ) {
        let ended_at = now.min(r.expires);
        let ended = Ended {
            session: r.session.clone(),
            reported,
            until: ended_at + r.ttl * ENDED_KEPT_FOR_TTLS,
        };
        self.ended
            .entry(tenant.clone())
            .or_default()
            .insert(id.clone(), ended, now);
    }

    fn settle(&self, tenant: &TenantId, id: &ReservationId, r: &Reservation) {
        for e in &r.entities {
            if let Some(mut n) = self.last.get_mut(&(tenant.clone(), e.clone())) {
                if matches!(&n.kind, Kind::Reserved { id: held, .. } if held == id) {
                    n.kind = Kind::Assumed;
                }
            }
        }
        self.unpend(tenant, r.entities.len(), Some(r.seq));
    }

    fn unpend(&self, tenant: &TenantId, entities: usize, seq: Option<WriteSeq>) {
        if let Some(mut p) = self.pending.get_mut(tenant) {
            p.entities = p.entities.saturating_sub(entities);
            if let Some(seq) = seq {
                p.seqs.remove(&seq);
            }
        }
    }

    fn next_id(&self) -> ReservationId {
        let n = self.ids.fetch_add(1, Ordering::Relaxed);
        let mut h = self.seed.build_hasher();
        h.write_u64(n);
        ReservationId(format!("r-{:016x}", h.finish()))
    }

    /// Entities under pending reservations in `tenant` (expired ones count until
    /// [`Ledger::expire`] removes them).
    pub fn pending_entities(&self, tenant: &TenantId) -> usize {
        self.pending.get(tenant).map_or(0, |p| p.entities)
    }

    /// The lowest write number of a reservation pending in `tenant` at `now`, if any. A
    /// backend read made while it is pending may predate its write, so a result loaded then
    /// must not count as reflecting that number: BAiD's cache records such a result as
    /// loaded just below it (ADR-017, C8), which makes it invalid for every entity the
    /// reservation stamped.
    ///
    /// Same atomicity as [`Ledger::note_read`]: call under the tenant's lock, together with
    /// reading the write number it caps.
    pub fn pending_floor(&self, tenant: &TenantId, now: Instant) -> Option<WriteSeq> {
        let p = self.pending.get(tenant)?;
        p.seqs
            .iter()
            .find(|(_, expires)| now < **expires)
            .map(|(seq, _)| *seq)
    }

    /// Forgets what `session` has seen. Its writes stay recorded as entities' newest, and
    /// its reservations run to their expiry.
    pub fn forget(&self, tenant: &TenantId, session: &SessionId) {
        self.seen.remove(&(tenant.clone(), session.clone()));
    }

    /// Number of sessions with a recorded view.
    pub fn sessions(&self) -> usize {
        self.seen.len()
    }
}

fn raise(seen: &mut HashMap<EntityId, WriteSeq>, e: &EntityId, at: WriteSeq) {
    if let Some(v) = seen.get_mut(e) {
        *v = (*v).max(at);
    } else if seen.len() < MAX_SEEN_PER_SESSION {
        seen.insert(e.clone(), at);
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
    fn e(x: &str) -> EntityId {
        EntityId::new(x).unwrap()
    }
    fn t0() -> Instant {
        Instant::now()
    }

    #[test]
    fn a_teammates_newer_write_makes_mine_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("planner"), [&e("ticket")], 0, t0());
        l.note_read(&t("a"), &s("coder"), [&e("ticket")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1, t0());
        assert_eq!(
            l.stale_writes(&t("a"), &s("coder"), &[e("ticket")], t0()),
            vec![StaleWrite {
                entity: e("ticket"),
                seen: 0,
                latest: 1,
                by: s("planner"),
                state: WriteState::Confirmed,
            }]
        );
        assert!(l
            .stale_writes(&t("a"), &s("planner"), &[e("ticket")], t0())
            .is_empty());
    }

    #[test]
    fn reading_again_clears_it() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1, t0());
        l.note_read(&t("a"), &s("coder"), [&e("x")], 1, t0());
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
    }

    #[test]
    fn my_own_writes_are_never_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("a"), &s("coder"), &[e("x")], 1, t0());
        l.note_write(&t("a"), &s("coder"), &[e("x")], 2, t0());
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
    }

    #[test]
    fn my_write_after_reading_theirs_is_not_stale() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1, t0());
        l.note_write(&t("a"), &s("coder"), &[e("x")], 2, t0());
        // The coder's write is now the newest, and it has seen its own write.
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
    }

    #[test]
    fn unread_entities_and_unknown_sessions_are_not_checked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1, t0());
        assert!(l
            .stale_writes(&t("a"), &s("never-read"), &[e("x")], t0())
            .is_empty());
        l.note_read(&t("a"), &s("coder"), [&e("y")], 0, t0());
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
    }

    #[test]
    fn tenants_are_independent() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("b"), &s("planner"), &[e("x")], 1, t0());
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
    }

    #[test]
    fn an_older_write_recorded_late_does_not_replace_the_newest() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("x")], 2, t0());
        l.note_write(&t("a"), &s("reviewer"), &[e("x")], 1, t0());
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("x")], t0());
        assert_eq!(stale.len(), 1);
        assert_eq!(stale[0].latest, 2);
        assert_eq!(stale[0].by, s("planner"));
    }

    #[test]
    fn duplicates_are_reported_once_and_sorted() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("b"), &e("a")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("a"), e("b")], 1, t0());
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("b"), e("a"), e("b")], t0());
        let names: Vec<_> = stale.iter().map(|w| w.entity.clone()).collect();
        assert_eq!(names, vec![e("a"), e("b")]);
    }

    #[test]
    fn forget_drops_the_view_but_keeps_the_writer() {
        let l = Ledger::new();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("x")], 1, t0());
        l.forget(&t("a"), &s("coder"));
        assert_eq!(l.sessions(), 1, "only the planner's view remains");
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], t0())
            .is_empty());
        l.note_read(&t("a"), &s("reviewer"), [&e("x")], 0, t0());
        assert_eq!(
            l.stale_writes(&t("a"), &s("reviewer"), &[e("x")], t0())
                .len(),
            1
        );
    }

    #[test]
    fn the_view_is_bounded() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..=MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("e{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0, t0());
        let last = many.last().unwrap();
        l.note_write(&t("a"), &s("planner"), std::slice::from_ref(last), 1, t0());
        assert!(
            l.stale_writes(&t("a"), &s("coder"), std::slice::from_ref(last), t0())
                .is_empty(),
            "the entity past the cap was not recorded, so it is not checked"
        );
        l.note_write(&t("a"), &s("planner"), &[many[0].clone()], 2, t0());
        assert_eq!(
            l.stale_writes(&t("a"), &s("coder"), &[many[0].clone()], t0())
                .len(),
            1
        );
    }

    #[test]
    fn a_teammates_entity_this_session_never_read_is_unchecked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1, t0());
        l.note_read(&t("a"), &s("coder"), [&e("policy")], 1, t0());
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("ticket")]),
            vec![e("ticket")]
        );
        // A session that never recalled anything has no view at all.
        assert_eq!(
            l.unchecked(&t("a"), &s("new"), &[e("ticket")]),
            vec![e("ticket")]
        );
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("ticket")], t0())
            .is_empty());
    }

    #[test]
    fn read_own_and_new_entities_are_checked() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("ticket")], 1, t0());
        l.note_read(&t("a"), &s("coder"), [&e("ticket")], 0, t0());
        // Read (even an old version): the stale check covers it.
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("ticket")]).is_empty());
        // Its own write: seen.
        assert!(l
            .unchecked(&t("a"), &s("planner"), &[e("ticket")])
            .is_empty());
        // Nobody wrote it: nothing to lose.
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("fresh")]).is_empty());
        // Another tenant's write never counts.
        assert!(l.unchecked(&t("b"), &s("coder"), &[e("ticket")]).is_empty());
    }

    #[test]
    fn unchecked_entities_are_listed_once_and_sorted() {
        let l = Ledger::new();
        l.note_write(&t("a"), &s("planner"), &[e("b"), e("a")], 1, t0());
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("b"), e("a"), e("b")]),
            vec![e("a"), e("b")]
        );
    }

    #[test]
    fn past_the_view_bound_entities_are_unchecked() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("x{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0, t0());
        l.note_write(&t("a"), &s("planner"), &[e("late")], 1, t0());
        l.note_read(&t("a"), &s("coder"), [&e("late")], 1, t0());
        assert_eq!(
            l.unchecked(&t("a"), &s("coder"), &[e("late")]),
            vec![e("late")]
        );
    }

    #[test]
    fn past_the_view_bound_own_writes_are_still_not_unchecked() {
        let l = Ledger::new();
        let many: Vec<EntityId> = (0..MAX_SEEN_PER_SESSION)
            .map(|i| e(&format!("x{i}")))
            .collect();
        l.note_read(&t("a"), &s("coder"), many.iter(), 0, t0());
        // The view is full, so this write is not recorded as seen; the coder is still its
        // newest writer, so there is no teammate's change to lose.
        l.note_write(&t("a"), &s("coder"), &[e("mine")], 1, t0());
        assert!(l.unchecked(&t("a"), &s("coder"), &[e("mine")]).is_empty());
    }

    const TTL: Duration = Duration::from_secs(30);

    fn reserve(
        l: &Ledger,
        who: &str,
        entities: &[EntityId],
        seq: WriteSeq,
        now: Instant,
    ) -> Reserved {
        l.reserve(
            &t("a"),
            &s(who),
            entities,
            now,
            TTL,
            Source::Wrapper,
            || Some(seq),
        )
        .unwrap()
    }

    fn state_for(l: &Ledger, reader: &str, entity: &str, now: Instant) -> Option<WriteState> {
        l.stale_writes(&t("a"), &s(reader), &[e(entity)], now)
            .first()
            .map(|w| w.state)
    }

    #[test]
    fn a_reserved_write_is_found_pending_by_another_sessions_check() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        l.note_read(&t("a"), &s("planner"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        assert_eq!(r.seq, 1);
        assert_eq!(r.expires, now + TTL);
        let later = now + Duration::from_secs(10);
        assert_eq!(
            l.stale_writes(&t("a"), &s("coder"), &[e("x")], later),
            vec![StaleWrite {
                entity: e("x"),
                seen: 0,
                latest: 1,
                by: s("planner"),
                state: WriteState::Pending {
                    expires_in: Duration::from_secs(20)
                },
            }]
        );
        assert!(
            l.stale_writes(&t("a"), &s("planner"), &[e("x")], later)
                .is_empty(),
            "never stale against its own reservation"
        );
        assert_eq!(l.pending_entities(&t("a")), 1);
    }

    #[test]
    fn reads_of_a_pending_entity_are_held_below_the_reservation() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 5, now);
        // The coder reads the store again before the write lands, at a later number.
        l.note_read(&t("a"), &s("coder"), [&e("x")], 7, now);
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("x")], now);
        assert_eq!(
            stale.len(),
            1,
            "still stale: the read may predate the write"
        );
        assert_eq!(stale[0].seen, 4);
        // The reserving session's own reads are not held back.
        l.note_read(&t("a"), &s("planner"), [&e("y")], 7, now);
        l.note_read(&t("a"), &s("planner"), [&e("x")], 7, now);
        // Once reported, a new read clears it.
        l.note_write(&t("a"), &s("planner"), &[e("x")], 8, now);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Confirmed
        );
        l.note_read(&t("a"), &s("coder"), [&e("x")], 8, now);
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], now)
            .is_empty());
        assert_eq!(l.pending_entities(&t("a")), 0);
    }

    #[test]
    fn a_released_reservation_is_an_assumed_write_and_reads_are_no_longer_held() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        assert_eq!(
            l.release(&t("a"), &s("planner"), &r.id, now),
            Some(Ending::Released)
        );
        assert_eq!(state_for(&l, "coder", "x", now), Some(WriteState::Assumed));
        assert_eq!(l.pending_entities(&t("a")), 0);
        l.note_read(&t("a"), &s("coder"), [&e("x")], 1, now);
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], now)
            .is_empty());
        // Releasing again, or a report naming it, finds nothing.
        assert_eq!(l.release(&t("a"), &s("planner"), &r.id, now), None);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Late { ended: None }
        );
    }

    #[test]
    fn expiry_is_judged_on_lookup_and_expire_only_removes_the_records() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        let just_before = now + TTL - Duration::from_millis(1);
        assert!(matches!(
            state_for(&l, "coder", "x", just_before),
            Some(WriteState::Pending { .. })
        ));
        let at = now + TTL;
        assert_eq!(state_for(&l, "coder", "x", at), Some(WriteState::Assumed));
        // Past expiry, reads are not held back any more.
        l.note_read(&t("a"), &s("coder"), [&e("x")], 1, at);
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], at)
            .is_empty());
        assert_eq!(l.expire(just_before).total(), 0);
        assert_eq!(
            l.expire(at),
            Expired {
                wrapper: 1,
                proxy: 0
            }
        );
        assert_eq!(l.pending_entities(&t("a")), 0);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, at),
            Report::Late { ended: None }
        );
    }

    #[test]
    fn expiry_counts_reservations_by_who_made_them() {
        let l = Ledger::new();
        let now = Instant::now();
        reserve(&l, "planner", &[e("x")], 1, now);
        for (seq, who) in [(2, "coder"), (3, "tester")] {
            l.reserve(&t("a"), &s(who), &[e(who)], now, TTL, Source::Proxy, || {
                Some(seq)
            })
            .unwrap();
        }
        assert_eq!(
            l.expire(now + TTL),
            Expired {
                wrapper: 1,
                proxy: 2
            }
        );
        assert_eq!(l.expire(now + TTL).total(), 0, "each counted once");
    }

    #[test]
    fn a_report_after_expiry_but_before_removal_ends_it_as_expired() {
        let l = Ledger::new();
        let now = Instant::now();
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        let late = now + TTL;
        l.note_write(&t("a"), &s("planner"), &[e("x")], 2, late);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, late),
            Report::Late {
                ended: Some(Ending::Expired)
            }
        );
        let r = reserve(&l, "planner", &[e("y")], 3, now);
        assert_eq!(
            l.release(&t("a"), &s("planner"), &r.id, late),
            Some(Ending::Expired)
        );
    }

    #[test]
    fn a_late_report_turns_an_assumed_write_into_a_confirmed_one() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        l.expire(now + TTL);
        l.note_write(&t("a"), &s("planner"), &[e("x")], 2, now + TTL);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now + TTL),
            Report::Late { ended: None }
        );
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("x")], now + TTL);
        assert_eq!(stale[0].latest, 2);
        assert_eq!(stale[0].state, WriteState::Confirmed);
    }

    #[test]
    fn reserved_entities_the_report_leaves_out_become_assumed() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x"), &e("y")], 0, now);
        let r = reserve(&l, "planner", &[e("y"), e("x"), e("y")], 1, now);
        assert_eq!(l.pending_entities(&t("a")), 2, "distinct entities");
        l.note_write(&t("a"), &s("planner"), &[e("x")], 2, now);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Confirmed
        );
        assert_eq!(
            state_for(&l, "coder", "x", now),
            Some(WriteState::Confirmed)
        );
        assert_eq!(state_for(&l, "coder", "y", now), Some(WriteState::Assumed));
        assert_eq!(l.pending_entities(&t("a")), 0);
    }

    #[test]
    fn only_the_reserving_session_can_end_a_reservation() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        assert_eq!(l.release(&t("a"), &s("coder"), &r.id, now), None);
        assert_eq!(
            l.confirm(&t("a"), &s("coder"), &r.id, now),
            Report::Late { ended: None }
        );
        assert_eq!(
            l.release(&t("b"), &s("planner"), &r.id, now),
            None,
            "other tenant"
        );
        assert!(matches!(
            state_for(&l, "coder", "x", now),
            Some(WriteState::Pending { .. })
        ));
    }

    #[test]
    fn forgetting_the_session_leaves_its_reservation_to_expire() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        l.forget(&t("a"), &s("planner"));
        assert!(matches!(
            state_for(&l, "coder", "x", now),
            Some(WriteState::Pending { .. })
        ));
        assert_eq!(
            l.release(&t("a"), &s("planner"), &r.id, now),
            Some(Ending::Released)
        );
    }

    #[test]
    fn an_older_reservation_does_not_replace_a_newer_write() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        l.note_write(&t("a"), &s("reviewer"), &[e("x")], 5, now);
        let r = reserve(&l, "planner", &[e("x")], 3, now);
        assert_eq!(
            state_for(&l, "coder", "x", now),
            Some(WriteState::Confirmed)
        );
        l.release(&t("a"), &s("planner"), &r.id, now);
        let stale = l.stale_writes(&t("a"), &s("coder"), &[e("x")], now);
        assert_eq!(
            (stale[0].latest, stale[0].state),
            (5, WriteState::Confirmed)
        );
        assert_eq!(stale[0].by, s("reviewer"));
    }

    #[test]
    fn a_newer_reservation_of_the_same_entity_is_not_ended_by_the_older_one() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        let first = reserve(&l, "planner", &[e("x")], 1, now);
        let _second = reserve(&l, "planner", &[e("x")], 2, now);
        l.release(&t("a"), &s("planner"), &first.id, now);
        assert!(matches!(
            state_for(&l, "coder", "x", now),
            Some(WriteState::Pending { .. })
        ));
    }

    #[test]
    fn the_pending_floor_is_the_lowest_unexpired_reservation() {
        let l = Ledger::new();
        let now = Instant::now();
        assert_eq!(l.pending_floor(&t("a"), now), None);
        let first = reserve(&l, "planner", &[e("x")], 4, now);
        let later = now + Duration::from_secs(10);
        let second = l
            .reserve(
                &t("a"),
                &s("coder"),
                &[e("y")],
                later,
                TTL,
                Source::Wrapper,
                || Some(7),
            )
            .unwrap();
        assert_eq!(l.pending_floor(&t("a"), later), Some(4));
        assert_eq!(l.pending_floor(&t("b"), later), None, "per tenant");
        // Expired but not yet removed: no longer pending.
        assert_eq!(l.pending_floor(&t("a"), now + TTL), Some(7));
        l.release(&t("a"), &s("planner"), &first.id, later);
        assert_eq!(l.pending_floor(&t("a"), later), Some(7));
        assert_eq!(
            l.confirm(&t("a"), &s("coder"), &second.id, later),
            Report::Confirmed
        );
        assert_eq!(l.pending_floor(&t("a"), later), None);
        reserve(&l, "planner", &[e("x")], 9, later);
        assert_eq!(l.expire(later + TTL).total(), 1);
        assert_eq!(l.pending_floor(&t("a"), later), None, "removed by expiry");
    }

    #[test]
    fn the_pending_allowance_is_bounded_per_tenant() {
        let l = Ledger::new();
        let now = Instant::now();
        let many: Vec<EntityId> = (0..MAX_PENDING_PER_TENANT)
            .map(|i| e(&format!("e{i}")))
            .collect();
        let r = reserve(&l, "planner", &many, 1, now);
        let mut called = false;
        let over = l.reserve(
            &t("a"),
            &s("coder"),
            &[e("one-more")],
            now,
            TTL,
            Source::Wrapper,
            || {
                called = true;
                Some(2)
            },
        );
        assert!(over.is_none());
        assert!(!called, "no write number taken when refused");
        assert!(
            l.reserve(
                &t("b"),
                &s("coder"),
                &[e("one-more")],
                now,
                TTL,
                Source::Wrapper,
                || Some(1)
            )
            .is_some(),
            "per tenant"
        );
        l.release(&t("a"), &s("planner"), &r.id, now);
        assert!(l
            .reserve(
                &t("a"),
                &s("coder"),
                &[e("one-more")],
                now,
                TTL,
                Source::Wrapper,
                || Some(3)
            )
            .is_some());
    }

    #[test]
    fn a_failed_alloc_reserves_nothing() {
        let l = Ledger::new();
        let now = Instant::now();
        l.note_read(&t("a"), &s("coder"), [&e("x")], 0, now);
        assert!(l
            .reserve(
                &t("a"),
                &s("planner"),
                &[e("x")],
                now,
                TTL,
                Source::Wrapper,
                || None
            )
            .is_none());
        assert_eq!(l.pending_entities(&t("a")), 0);
        assert!(l
            .stale_writes(&t("a"), &s("coder"), &[e("x")], now)
            .is_empty());
    }

    #[test]
    fn reservation_ids_are_distinct_and_valid() {
        let l = Ledger::new();
        let now = Instant::now();
        let ids: std::collections::HashSet<ReservationId> = (0..1000)
            .map(|i| reserve(&l, "planner", &[e(&format!("x{i}"))], i + 1, now).id)
            .collect();
        assert_eq!(ids.len(), 1000);
        for id in &ids {
            assert_eq!(ReservationId::new(id.as_str()).as_ref(), Ok(id));
        }
        assert!(ReservationId::new("").is_err());
        assert!(ReservationId::new("r".repeat(MAX_RESERVATION_ID)).is_ok());
        assert!(ReservationId::new("r".repeat(MAX_RESERVATION_ID + 1)).is_err());
        assert!(ReservationId::new("r-\n").is_err());
    }

    #[test]
    fn a_retried_report_is_a_duplicate_while_the_reservation_is_remembered() {
        let l = Ledger::new();
        let now = Instant::now();
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        assert!(!l.already_reported(&t("a"), &s("planner"), &r.id, now));
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Confirmed
        );
        let kept = now + TTL * ENDED_KEPT_FOR_TTLS;
        let just_before = kept - Duration::from_millis(1);
        assert!(l.already_reported(&t("a"), &s("planner"), &r.id, just_before));
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, just_before),
            Report::Duplicate
        );
        // Not for another session or tenant.
        assert!(!l.already_reported(&t("a"), &s("coder"), &r.id, now));
        assert_eq!(
            l.confirm(&t("a"), &s("coder"), &r.id, now),
            Report::Late { ended: None }
        );
        assert!(!l.already_reported(&t("b"), &s("planner"), &r.id, now));
        // Forgotten after its time: a report then is late, as for an unknown reservation.
        assert!(!l.already_reported(&t("a"), &s("planner"), &r.id, kept));
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, kept),
            Report::Late { ended: None }
        );
        l.expire(kept);
        assert!(l.ended.is_empty(), "pruned");
    }

    #[test]
    fn a_report_after_expiry_is_late_once_and_then_a_duplicate() {
        let l = Ledger::new();
        let now = Instant::now();
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        assert_eq!(l.expire(now + TTL).total(), 1);
        assert!(!l.already_reported(&t("a"), &s("planner"), &r.id, now + TTL));
        let later = now + TTL + Duration::from_secs(5);
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, later),
            Report::Late { ended: None },
            "the reservation was assumed: the first report is late"
        );
        assert!(l.already_reported(&t("a"), &s("planner"), &r.id, later));
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, later),
            Report::Duplicate
        );
        // Kept from the expiry, not from the housekeeping that removed it.
        let r = reserve(&l, "planner", &[e("y")], 2, now);
        l.expire(now + TTL * 2);
        let kept = now + TTL + TTL * ENDED_KEPT_FOR_TTLS;
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, kept),
            Report::Late { ended: None }
        );
        assert!(!l.already_reported(&t("a"), &s("planner"), &r.id, kept));
    }

    #[test]
    fn a_released_reservation_reported_after_all_is_late_then_a_duplicate() {
        let l = Ledger::new();
        let now = Instant::now();
        let r = reserve(&l, "planner", &[e("x")], 1, now);
        l.release(&t("a"), &s("planner"), &r.id, now);
        assert!(!l.already_reported(&t("a"), &s("planner"), &r.id, now));
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Late { ended: None }
        );
        assert_eq!(
            l.confirm(&t("a"), &s("planner"), &r.id, now),
            Report::Duplicate
        );
    }

    #[test]
    fn the_ended_record_is_bounded_per_tenant() {
        let l = Ledger::new();
        let now = Instant::now();
        let mut ids = Vec::new();
        for i in 0..=MAX_ENDED_PER_TENANT {
            let r = reserve(&l, "planner", &[e("x")], i as WriteSeq + 1, now);
            l.confirm(&t("a"), &s("planner"), &r.id, now);
            ids.push(r.id);
        }
        let log = l.ended.get(&t("a")).unwrap();
        assert_eq!(log.order.len(), MAX_ENDED_PER_TENANT);
        assert_eq!(log.by_id.len(), MAX_ENDED_PER_TENANT);
        drop(log);
        assert!(
            !l.already_reported(&t("a"), &s("planner"), &ids[0], now),
            "the oldest went first"
        );
        assert!(l.already_reported(&t("a"), &s("planner"), &ids[1], now));
        assert!(l.already_reported(&t("a"), &s("planner"), ids.last().unwrap(), now));
    }
}
