//! Agent traces with think time and four locality profiles (G30).
//!
//! # Model
//!
//! A session is one agent task on one tenant, focused on one account. It has 6-15 steps;
//! each is a think time, then a recall (80%) or a remember (20%); the first is always a
//! recall. Think times come from a fixed table (0.5-10 s, median 2 s). A recall asks a
//! templated question about a *target* entity and a topic, with an entity filter on the
//! target half the time and a budget of 1,024 (80%) or 4,096 tokens. A remember writes a
//! datagen-style fact about the focus account that mentions only entities already in the
//! dataset, so purging the trace's writes restores the dataset's entity counts (G32).
//!
//! What differs between profiles is only *locality*: how the focus account is chosen
//! (uniformly or by datagen's activity power law) and how each recall picks its target
//! relative to the previous one ([`Move`]). The [`PROFILES`] are fixed before any result
//! exists and never change: a different one gets a new name.
//!
//! Each session draws from three independent streams: the *skeleton* (step count, think
//! times, recall or remember, budget, filter, template, topic), *locality* (focus account,
//! moves, targets) and the wording of remembers. So for one seed every profile has the same
//! skeleton, and comparing profiles compares locality alone.
//!
//! Questions use the words the dataset's texts use for the target (see [`display`]), so
//! full-text search finds the memories about it.
//!
//! # Determinism (G27)
//!
//! As datagen: SplitMix64, integer-only sampling, ordered collections only, `\n` endings;
//! a test pins the hash of each profile's `tiny` trace. [`TRACEGEN_VERSION`] goes up
//! whenever the output changes on purpose, which renames every trace.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use baid_core::{EntityId, Fact, Filters, TenantId};
use time::OffsetDateTime;

use crate::datagen::{
    account_name, capitalised, HashingWriter, Scale, ACCOUNT_FLOOR_PER_MILLE, EPOCH_START, KINDS,
    MONTHS, PREFS, SPAN_SECS, STATES, TOPICS, TOPIC_FLOOR_PER_MILLE, VERBS,
};
use crate::dataset::{Dataset, Manifest, Row};
use crate::rng::{zipf_weights, SplitMix64, Weighted};
use crate::stats::{basis_points, hundredths, percentile};
use crate::trace::{
    purge_prefix, AccountChoice, Action, Counts, DatasetRef, Model, Move, Profile, Realised,
    Recall, Remember, Step, TraceError, TraceManifest, TRACE_FORMAT, TRACE_MANIFEST, TRACE_ROWS,
};

/// Version of the trace generator's output; bump when the bytes change on purpose.
pub const TRACEGEN_VERSION: u32 = 1;

/// No locality: focus accounts and targets uniform. Caching should barely help.
pub const UNIFORM: Profile = Profile {
    name: Cow::Borrowed("uniform"),
    version: 1,
    accounts: AccountChoice::Uniform,
    repeat: 0,
    neighbour: 0,
    account: 0,
    anywhere: 100,
};

/// Some locality.
pub const LOW: Profile = Profile {
    name: Cow::Borrowed("low"),
    version: 1,
    accounts: AccountChoice::Popularity,
    repeat: 10,
    neighbour: 20,
    account: 40,
    anywhere: 30,
};

/// The original proposal: repeat 25%, neighbour 50%, same account 25%.
pub const MEDIUM: Profile = Profile {
    name: Cow::Borrowed("medium"),
    version: 1,
    accounts: AccountChoice::Popularity,
    repeat: 25,
    neighbour: 50,
    account: 25,
    anywhere: 0,
};

/// Strong locality.
pub const HIGH: Profile = Profile {
    name: Cow::Borrowed("high"),
    version: 1,
    accounts: AccountChoice::Popularity,
    repeat: 40,
    neighbour: 50,
    account: 10,
    anywhere: 0,
};

/// Every profile, from least to most locality. Every benchmark runs all of them.
pub const PROFILES: [Profile; 4] = [UNIFORM, LOW, MEDIUM, HIGH];

/// The profile called `name`.
pub fn profile(name: &str) -> Option<&'static Profile> {
    PROFILES.iter().find(|p| p.name == name)
}

/// The shared parameters (G30) for a dataset of `scale`. Session counts are decided for
/// `tiny` (tests) and `small` (the baseline) only.
pub fn model(scale: Scale) -> Result<Model, TraceError> {
    let sessions = match scale {
        Scale::Tiny => 12,
        Scale::Small => 300,
        Scale::Medium | Scale::Large => {
            return Err(TraceError::Invalid(format!(
                "no trace size is decided for {} datasets yet (plan T38)",
                scale.as_str()
            )))
        }
    };
    Ok(Model {
        sessions,
        steps_min: 6,
        steps_max: 15,
        recall_percent: 80,
        filter_percent: 50,
        budgets: vec![(1_024, 80), (4_096, 20)],
        think_ms: vec![
            (500, 999, 15),
            (1_000, 1_999, 35),
            (2_000, 2_999, 20),
            (3_000, 4_999, 15),
            (5_000, 7_999, 10),
            (8_000, 10_000, 5),
        ],
        ramp_ms: 60_000,
        max_concurrent: 32,
    })
}

/// The trace's name: `<dataset>.<profile>-s<seed>-v<tracegen>`, e.g.
/// `small-s42-v1.medium-s1-v1`. Letters, digits, `.` and `-` only, so it is safe inside
/// idempotency keys, session ids and file names.
pub fn trace_name(dataset: &str, profile: &Profile, seed: u64) -> String {
    format!("{dataset}.{}-s{seed}-v{TRACEGEN_VERSION}", profile.name)
}

/// How texts refer to an entity: the inverse of datagen's naming, so a question about an
/// entity contains the words the dataset's memories about it contain.
pub fn display(e: &EntityId) -> String {
    let s = e.as_str();
    if let Some(n) = s.strip_prefix("account:") {
        capitalised(n)
    } else if let Some((first, acct)) = s.strip_prefix("person:").and_then(|r| r.split_once('@')) {
        format!("{} at {}", capitalised(first), capitalised(acct))
    } else if let Some((acct, proj)) = s.strip_prefix("project:").and_then(|r| r.split_once('-')) {
        format!("{} {}", capitalised(acct), capitalised(proj))
    } else if let Some(t) = s.strip_prefix("ticket:") {
        t.to_owned()
    } else if let Some(n) = s.strip_prefix("product:") {
        capitalised(n)
    } else if let Some(t) = s.strip_prefix("team:") {
        format!("the {t} team")
    } else {
        s.to_owned()
    }
}

/// Number of question templates.
const TEMPLATES: u64 = 8;

/// Question `t` about `d` (a [`display`] name) and `topic`.
fn question(t: u64, topic: &str, d: &str) -> String {
    match t {
        0 => format!("What is the latest on {topic} for {d}?"),
        1 => format!("What is the status of the {topic} work for {d}?"),
        2 => format!("Who is the {topic} contact for {d}?"),
        3 => format!("What was decided about {topic} for {d}?"),
        4 => format!("Are there open {topic} issues for {d}?"),
        5 => format!("What does {d} prefer about {topic}?"),
        6 => format!("When is the {topic} milestone for {d}?"),
        _ => format!("Summarise {topic} for {d}."),
    }
}

/// The unique word of a trace's `n`-th remember: `qy` and six letters, so it never collides
/// with a dataset's `qz` words.
pub fn trace_unique_word(n: u64) -> String {
    assert!(n < 26u64.pow(6), "too many remembers");
    let mut letters = [b'a'; 6];
    let mut x = n;
    for slot in letters.iter_mut().rev() {
        *slot = b'a' + (x % 26) as u8;
        x /= 26;
    }
    let mut s = String::from("qy");
    s.extend(letters.iter().map(|&b| char::from(b)));
    s
}

/// An account's own entities, each list sorted.
#[derive(Clone, Debug, Default)]
pub struct Owned {
    /// People.
    pub people: Vec<EntityId>,
    /// Projects.
    pub projects: Vec<EntityId>,
    /// Tickets.
    pub tickets: Vec<EntityId>,
}

/// What tracegen needs to know about one tenant's rows.
#[derive(Clone, Debug, Default)]
pub struct TenantIndex {
    /// Every entity mentioned, sorted.
    pub entities: Vec<EntityId>,
    /// For each entity, the others mentioned in a row with it, sorted.
    pub neighbours: BTreeMap<EntityId, Vec<EntityId>>,
    /// Accounts with at least one row, in datagen's activity rank order.
    pub accounts: Vec<EntityId>,
    /// Their activity weights (datagen's power law), aligned with `accounts`.
    pub account_weights: Vec<u64>,
    /// Each account's people, projects and tickets.
    pub owned: BTreeMap<EntityId, Owned>,
}

impl TenantIndex {
    /// The entities an [`Move::Account`] move may target: the account, then its own.
    fn account_entities(&self, account: &EntityId) -> Vec<EntityId> {
        let mut v = vec![account.clone()];
        if let Some(o) = self.owned.get(account) {
            v.extend(
                o.people
                    .iter()
                    .chain(&o.projects)
                    .chain(&o.tickets)
                    .cloned(),
            );
        }
        v
    }

    /// Whether `a` and `b` are mentioned together in some row.
    pub fn co_mentioned(&self, a: &EntityId, b: &EntityId) -> bool {
        self.neighbours
            .get(a)
            .is_some_and(|n| n.binary_search(b).is_ok())
    }
}

/// [`TenantIndex`] for every tenant of a dataset, in the manifest's order.
#[derive(Clone, Debug)]
pub struct DatasetIndex {
    /// The tenants.
    pub tenants: Vec<(TenantId, TenantIndex)>,
}

impl DatasetIndex {
    /// Indexes `rows` of the dataset `m` describes.
    pub fn build(m: &Manifest, rows: impl IntoIterator<Item = Row>) -> Result<Self, TraceError> {
        let shape = m.scale.shape();
        let rank: BTreeMap<String, usize> = (0..u64::from(shape.accounts))
            .map(|i| (format!("account:{}", account_name(i)), i as usize))
            .collect();
        let weights = zipf_weights(shape.accounts as usize, ACCOUNT_FLOOR_PER_MILLE);

        let mut neighbours: BTreeMap<TenantId, BTreeMap<EntityId, BTreeSet<EntityId>>> =
            BTreeMap::new();
        let mut owned: BTreeMap<TenantId, BTreeMap<EntityId, [BTreeSet<EntityId>; 3]>> =
            BTreeMap::new();
        for row in rows {
            let Some(account) = row.entities.first() else {
                return Err(TraceError::Invalid(format!(
                    "row {} has no entities",
                    row.n
                )));
            };
            let nb = neighbours.entry(row.tenant.clone()).or_default();
            for e in &row.entities {
                let set = nb.entry(e.clone()).or_default();
                set.extend(row.entities.iter().filter(|x| *x != e).cloned());
            }
            let own = owned
                .entry(row.tenant.clone())
                .or_default()
                .entry(account.clone())
                .or_default();
            for e in &row.entities[1..] {
                let s = e.as_str();
                let slot = if s.starts_with("person:") {
                    0
                } else if s.starts_with("project:") {
                    1
                } else if s.starts_with("ticket:") {
                    2
                } else {
                    continue;
                };
                own[slot].insert(e.clone());
            }
        }

        let mut tenants = Vec::new();
        for t in &m.tenants {
            let nb = neighbours.remove(t).unwrap_or_default();
            let own = owned.remove(t).unwrap_or_default();
            let mut accounts: Vec<(usize, EntityId)> = Vec::new();
            for a in own.keys() {
                let Some(&r) = rank.get(a.as_str()) else {
                    return Err(TraceError::Invalid(format!(
                        "{a} is not one of datagen's accounts for {}",
                        m.name
                    )));
                };
                accounts.push((r, a.clone()));
            }
            accounts.sort();
            if accounts.is_empty() {
                return Err(TraceError::Invalid(format!("tenant {t} has no rows")));
            }
            tenants.push((
                t.clone(),
                TenantIndex {
                    entities: nb.keys().cloned().collect(),
                    account_weights: accounts.iter().map(|(r, _)| weights[*r]).collect(),
                    accounts: accounts.into_iter().map(|(_, a)| a).collect(),
                    neighbours: nb
                        .into_iter()
                        .map(|(e, s)| (e, s.into_iter().collect()))
                        .collect(),
                    owned: own
                        .into_iter()
                        .map(|(a, [p, j, k])| {
                            (
                                a,
                                Owned {
                                    people: p.into_iter().collect(),
                                    projects: j.into_iter().collect(),
                                    tickets: k.into_iter().collect(),
                                },
                            )
                        })
                        .collect(),
                },
            ));
        }
        Ok(DatasetIndex { tenants })
    }
}

/// The samplers a trace needs, built once.
struct Tables {
    think: Weighted,
    budgets: Weighted,
    topics: Weighted,
    kinds: Weighted,
    moves: Weighted,
}

impl Tables {
    fn new(model: &Model, profile: &Profile) -> Self {
        Tables {
            think: Weighted::new(model.think_ms.iter().map(|t| t.2)),
            budgets: Weighted::new(model.budgets.iter().map(|b| b.1)),
            topics: Weighted::zipf(TOPICS.len(), TOPIC_FLOOR_PER_MILLE),
            kinds: Weighted::new(KINDS.iter().map(|k| k.1)),
            moves: Weighted::new([
                profile.repeat,
                profile.neighbour,
                profile.account,
                profile.anywhere,
            ]),
        }
    }
}

/// The skeleton of one step: drawn for every step whatever it turns out to be, so the
/// skeleton stream is the same in every profile.
struct Skeleton {
    think_ms: u64,
    recall: bool,
    budget: u32,
    filtered: bool,
    template: u64,
    topic: &'static str,
}

fn skeleton(rng: &mut SplitMix64, model: &Model, t: &Tables, first: bool) -> Skeleton {
    let (lo, hi, _) = model.think_ms[t.think.sample(rng)];
    let think_ms = rng.range(lo, hi);
    let recall_draw = rng.chance(model.recall_percent, 100);
    Skeleton {
        think_ms,
        recall: first || recall_draw,
        budget: model.budgets[t.budgets.sample(rng)].0,
        filtered: rng.chance(model.filter_percent, 100),
        template: rng.below(TEMPLATES),
        topic: TOPICS[t.topics.sample(rng)],
    }
}

/// A remember about `account`, naming only its existing entities.
fn remember_fact(
    rng: &mut SplitMix64,
    t: &Tables,
    ti: &TenantIndex,
    account: &EntityId,
    unique: &str,
    key: String,
    as_of: OffsetDateTime,
) -> Fact {
    let a = display(account);
    let kind = KINDS[t.kinds.sample(rng)].0;
    let topic = TOPICS[t.topics.sample(rng)];
    let empty = Owned::default();
    let own = ti.owned.get(account).unwrap_or(&empty);
    let pick =
        |rng: &mut SplitMix64, xs: &[EntityId]| (!xs.is_empty()).then(|| rng.pick(xs).clone());
    let first_name = |p: &EntityId| {
        let s = p.as_str().trim_start_matches("person:");
        capitalised(s.split('@').next().unwrap_or(s))
    };
    let (text, other, label) = match kind {
        "status" | "plan" => match pick(rng, &own.projects) {
            Some(p) if kind == "status" => (
                format!(
                    "Status for {a}: the {} {topic} work is {}.",
                    display(&p),
                    rng.pick(&STATES)
                ),
                Some(p),
                kind,
            ),
            Some(p) => (
                format!(
                    "Plan for {a}: the {} {topic} milestone moves to {}.",
                    display(&p),
                    rng.pick(&MONTHS)
                ),
                Some(p),
                kind,
            ),
            None => (format!("Note for {a}: new {topic} update."), None, "status"),
        },
        "issue" => match pick(rng, &own.tickets) {
            Some(k) => (
                format!(
                    "{} updated for {a}: {topic} problem.",
                    k.as_str().trim_start_matches("ticket:")
                ),
                Some(k),
                kind,
            ),
            None => (format!("Note for {a}: new {topic} problem."), None, "issue"),
        },
        _ => match pick(rng, &own.people) {
            Some(p) => {
                let f = first_name(&p);
                let text = match kind {
                    "decision" => format!(
                        "{f} at {a} decided to {} the {topic} plan.",
                        rng.pick(&VERBS)
                    ),
                    "preference" => {
                        format!("{f} at {a} prefers {} about {topic}.", rng.pick(&PREFS))
                    }
                    _ => format!("{f} is the {topic} contact at {a}."),
                };
                (text, Some(p), kind)
            }
            None => (format!("Note for {a}: new {topic} contact."), None, kind),
        },
    };
    let mut entities = vec![account.clone()];
    entities.extend(other);
    Fact {
        text: format!("{text} Ref {unique}."),
        entities,
        labels: vec![label.to_owned()],
        as_of: Some(as_of),
        idempotency_key: Some(key),
    }
}

/// Generates a trace's steps, sessions in start order.
pub fn generate(
    index: &DatasetIndex,
    profile: &Profile,
    model: &Model,
    seed: u64,
    name: &str,
) -> Vec<Step> {
    let t = Tables::new(model, profile);
    let mut root = SplitMix64::new(seed);
    let mut starts: Vec<u64> = (0..model.sessions)
        .map(|_| root.below(model.ramp_ms))
        .collect();
    starts.sort_unstable();
    let prefix = purge_prefix(name);
    // Remembered facts are dated after the dataset's last `as_of`.
    let after_dataset = EPOCH_START + SPAN_SECS + 86_400;
    let mut remembers = 0u64;
    let mut out = Vec::new();

    for (n, &start_ms) in starts.iter().enumerate() {
        let n = n as u32;
        let mut srng = root.fork();
        let mut skel = srng.fork();
        let mut loc = srng.fork();
        let mut words = srng.fork();
        let (tenant, ti) = &index.tenants[n as usize % index.tenants.len()];

        let focus = match profile.accounts {
            AccountChoice::Uniform => loc.pick(&ti.accounts).clone(),
            AccountChoice::Popularity => {
                let w = Weighted::new(ti.account_weights.iter().copied());
                ti.accounts[w.sample(&mut loc)].clone()
            }
        };
        let focus_entities = ti.account_entities(&focus);

        let steps = skel.range(model.steps_min, model.steps_max);
        let mut history: Vec<Recall> = Vec::new();
        let mut at_ms = 0u64;
        for k in 0..steps {
            let s = skeleton(&mut skel, model, &t, k == 0);
            at_ms += s.think_ms;
            let action = if s.recall {
                let wanted = match history.last() {
                    None => Move::Account,
                    Some(_) => [Move::Repeat, Move::Neighbour, Move::Account, Move::Anywhere]
                        [t.moves.sample(&mut loc)],
                };
                let prev = history.last().map(|r| r.target.clone());
                let recall = match (wanted, prev) {
                    (Move::Repeat, _) => {
                        let mut r = loc.pick(&history).clone();
                        r.how = Move::Repeat;
                        r
                    }
                    (how, prev) => {
                        let nbrs = prev
                            .as_ref()
                            .and_then(|p| ti.neighbours.get(p))
                            .filter(|v| !v.is_empty());
                        let (how, target) = match (how, nbrs) {
                            (Move::Neighbour, Some(v)) => (Move::Neighbour, loc.pick(v).clone()),
                            (Move::Anywhere, _) => (Move::Anywhere, loc.pick(&ti.entities).clone()),
                            // Account, or a neighbour move with no neighbour to go to.
                            _ => (Move::Account, loc.pick(&focus_entities).clone()),
                        };
                        Recall {
                            query: question(s.template, s.topic, &display(&target)),
                            budget: s.budget,
                            filters: Filters {
                                entity_ids: if s.filtered {
                                    vec![target.clone()]
                                } else {
                                    Vec::new()
                                },
                                ..Filters::default()
                            },
                            target,
                            how,
                        }
                    }
                };
                history.push(recall.clone());
                Action::Recall(recall)
            } else {
                let secs = after_dataset + ((start_ms + at_ms) / 1_000) as i64;
                let fact = remember_fact(
                    &mut words,
                    &t,
                    ti,
                    &focus,
                    &trace_unique_word(remembers),
                    format!("{prefix}{n}:{k}"),
                    OffsetDateTime::from_unix_timestamp(secs).expect("in range"),
                );
                remembers += 1;
                Action::Remember(Remember { fact })
            };
            out.push(Step {
                session: n,
                tenant: tenant.clone(),
                start_ms,
                step: k as u32,
                think_ms: s.think_ms,
                at_ms,
                action,
            });
        }
    }
    out
}

/// A key equal for two recalls exactly when they ask the same question.
fn question_key(r: &Recall) -> String {
    let filters = serde_json::to_string(&r.filters).unwrap_or_default();
    format!("{}\u{1f}{filters}\u{1f}{}", r.query, r.budget)
}

/// Counts steps by kind.
pub fn counts(steps: &[Step]) -> Counts {
    let mut c = Counts {
        steps: steps.len() as u64,
        ..Counts::default()
    };
    let mut sessions = BTreeSet::new();
    for s in steps {
        sessions.insert(s.session);
        match s.action {
            Action::Recall(_) => c.recalls += 1,
            Action::Remember(_) => c.remembers += 1,
        }
    }
    c.sessions = sessions.len() as u64;
    c
}

/// Measures the locality the trace actually has (see [`Realised`]).
pub fn realised(steps: &[Step], index: &DatasetIndex) -> Realised {
    let tenants: BTreeMap<&TenantId, &TenantIndex> =
        index.tenants.iter().map(|(t, i)| (t, i)).collect();
    let mut asked_before: BTreeMap<&TenantId, BTreeSet<String>> = BTreeMap::new();
    let (mut recalls, mut within, mut across, mut after_first, mut neighbour) = (0, 0, 0, 0, 0);
    let mut distinct = Vec::new();
    let mut recalls_per = Vec::new();
    let mut remembers_per = Vec::new();
    let mut think: Vec<u64> = steps.iter().map(|s| s.think_ms).collect();
    think.sort_unstable();

    let mut i = 0;
    while i < steps.len() {
        let session = steps[i].session;
        let tenant = &steps[i].tenant;
        let ti = tenants.get(tenant).copied();
        let mut asked: Vec<&Recall> = Vec::new();
        let mut keys = BTreeSet::new();
        let mut touched = BTreeSet::new();
        let (mut nr, mut nm) = (0u64, 0u64);
        while i < steps.len() && steps[i].session == session {
            match &steps[i].action {
                Action::Recall(r) => {
                    recalls += 1;
                    nr += 1;
                    if asked.iter().any(|a| a.same_question(r)) {
                        within += 1;
                    }
                    let key = question_key(r);
                    if asked_before
                        .get(tenant)
                        .is_some_and(|seen| seen.contains(&key))
                    {
                        across += 1;
                    }
                    keys.insert(key);
                    if let Some(prev) = asked.last() {
                        after_first += 1;
                        if ti.is_some_and(|ti| ti.co_mentioned(&prev.target, &r.target)) {
                            neighbour += 1;
                        }
                    }
                    touched.insert(r.target.clone());
                    asked.push(r);
                }
                Action::Remember(m) => {
                    nm += 1;
                    touched.extend(m.fact.entities.iter().cloned());
                }
            }
            i += 1;
        }
        asked_before.entry(tenant).or_default().extend(keys);
        distinct.push(touched.len() as u64);
        recalls_per.push(nr);
        remembers_per.push(nm);
    }
    let sessions = distinct.len() as u64;
    let total = |v: &[u64]| v.iter().sum::<u64>();
    let mut sorted_distinct = distinct.clone();
    sorted_distinct.sort_unstable();
    Realised {
        repeat_within_session_bp: basis_points(within, recalls),
        repeat_across_sessions_bp: basis_points(across, recalls),
        neighbour_moves_bp: basis_points(neighbour, after_first),
        distinct_entities_mean_x100: hundredths(total(&distinct), sessions),
        distinct_entities_p95: percentile(&sorted_distinct, 95).unwrap_or(0),
        recalls_per_session_x100: hundredths(total(&recalls_per), sessions),
        remembers_per_session_x100: hundredths(total(&remembers_per), sessions),
        think_ms_p50: percentile(&think, 50).unwrap_or(0),
        think_ms_p95: percentile(&think, 95).unwrap_or(0),
    }
}

/// Writes steps as JSONL into `out`, returning their blake3 (hex) and size.
pub fn write_steps(steps: &[Step], out: impl Write) -> io::Result<(String, u64)> {
    let mut w = HashingWriter::new(out);
    for s in steps {
        w.line(s)?;
    }
    w.inner.flush()?;
    Ok((w.hasher.finalize().to_hex().to_string(), w.bytes))
}

/// Generates the trace of `profile` and `seed` for the dataset `m` with `rows`, returning
/// its steps and manifest.
pub fn build(
    m: &Manifest,
    rows: impl IntoIterator<Item = Row>,
    profile: &Profile,
    seed: u64,
) -> Result<(Vec<Step>, TraceManifest), TraceError> {
    let model = model(m.scale)?;
    let index = DatasetIndex::build(m, rows)?;
    let name = trace_name(&m.name, profile, seed);
    let steps = generate(&index, profile, &model, seed, &name);
    let (blake3, bytes) = write_steps(&steps, io::sink()).map_err(|source| TraceError::Io {
        path: PathBuf::from("<memory>"),
        source,
    })?;
    let manifest = TraceManifest {
        format: TRACE_FORMAT,
        tracegen: TRACEGEN_VERSION,
        name,
        seed,
        dataset: DatasetRef {
            name: m.name.clone(),
            blake3: m.blake3.clone(),
        },
        profile: profile.clone(),
        model,
        counts: counts(&steps),
        realised: realised(&steps, &index),
        bytes,
        blake3,
    };
    Ok((steps, manifest))
}

/// Generates the trace into `root/<name>/` (steps through a temporary file, then the
/// manifest) and returns the directory and manifest. As with datasets, an existing manifest
/// that records different output is never overwritten.
pub fn write_trace(
    root: &Path,
    ds: &Dataset,
    profile: &Profile,
    seed: u64,
) -> Result<(PathBuf, TraceManifest), TraceError> {
    let rows = ds.rows()?.collect::<Result<Vec<_>, _>>()?;
    let (steps, manifest) = build(ds.manifest(), rows, profile, seed)?;
    let dir = root.join(&manifest.name);
    let io_err = |path: &Path| {
        let path = path.to_path_buf();
        move |source| TraceError::Io { path, source }
    };
    std::fs::create_dir_all(&dir).map_err(io_err(&dir))?;
    let mpath = dir.join(TRACE_MANIFEST);
    if mpath.exists() {
        let existing = crate::trace::read_manifest(&mpath)?;
        if existing != manifest {
            return Err(TraceError::WouldOverwrite {
                name: manifest.name,
                path: mpath,
                old: existing.blake3,
                old_bytes: existing.bytes,
                new: manifest.blake3,
                new_bytes: manifest.bytes,
            });
        }
    }
    let tmp = dir.join(format!("{TRACE_ROWS}.tmp"));
    let file = std::fs::File::create(&tmp).map_err(io_err(&tmp))?;
    let (hash, _) = write_steps(&steps, BufWriter::new(file)).map_err(io_err(&tmp))?;
    if hash != manifest.blake3 {
        let _ = std::fs::remove_file(&tmp);
        return Err(TraceError::Invalid(
            "the trace hashed differently on disk than in memory".into(),
        ));
    }
    let rpath = dir.join(TRACE_ROWS);
    std::fs::rename(&tmp, &rpath).map_err(io_err(&rpath))?;
    let mut json =
        serde_json::to_string_pretty(&manifest).map_err(|e| TraceError::Invalid(e.to_string()))?;
    json.push('\n');
    std::fs::write(&mpath, json).map_err(io_err(&mpath))?;
    Ok((dir, manifest))
}
