//! Trace files: `bench/traces/<name>/manifest.json` and `trace.jsonl` (G33).
//!
//! A trace is the agent side of a benchmark: sessions of think times, recalls and remembers
//! against one dataset (see [`crate::tracegen`] for how they are generated). The JSONL holds
//! one [`Step`] per line, sessions in start order and each session's steps in order. As with
//! datasets (G28) only the manifest is committed; [`Trace::open`] refuses a JSONL whose hash
//! does not match it, and [`Trace::check_dataset`] refuses to replay a trace against any
//! dataset but the one it was made for.

use std::borrow::Cow;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

use baid_core::{
    EntityId, Fact, Filters, RecallRequest, SessionId, TenantId, TokenBudget, TokenBudgetError,
};
use serde::{Deserialize, Serialize};

use crate::dataset::{hash_reader, Dataset};

/// File name of the manifest inside a trace directory.
pub const TRACE_MANIFEST: &str = "manifest.json";
/// File name of the steps inside a trace directory.
pub const TRACE_ROWS: &str = "trace.jsonl";
/// Version of the step layout.
pub const TRACE_FORMAT: u32 = 1;

/// One step of one session: a think time, then an action.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Step {
    /// Session number; sessions are numbered in start order.
    pub session: u32,
    /// The tenant the session works on.
    pub tenant: TenantId,
    /// When the session is due to start, in ms after the trace starts. Replay may start it
    /// later, when the concurrency cap is reached.
    pub start_ms: u64,
    /// Step number inside the session, from 0.
    pub step: u32,
    /// Think time before the action, in ms. Replay sleeps this after the previous action's
    /// answer, as an agent would.
    pub think_ms: u64,
    /// The action's offset from the session start if every call answered instantly: the sum
    /// of the think times so far.
    pub at_ms: u64,
    /// What the agent does.
    #[serde(flatten)]
    pub action: Action,
}

/// What a step does.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Action {
    /// A `recall`.
    Recall(Recall),
    /// A `remember`.
    Remember(Remember),
}

/// How a recall chose its target, relative to the session's previous recall (G30).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Move {
    /// Asked an earlier recall of this session again, exactly.
    Repeat,
    /// An entity co-mentioned with the previous target.
    Neighbour,
    /// An entity of the session's focus account (also every session's first recall).
    Account,
    /// Any entity of the tenant.
    Anywhere,
}

/// A recall step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Recall {
    /// The question.
    pub query: String,
    /// Token budget.
    pub budget: u32,
    /// Filters (an entity filter on the target, or none).
    pub filters: Filters,
    /// The entity the question is about.
    pub target: EntityId,
    /// How the target was chosen.
    #[serde(rename = "move")]
    pub how: Move,
}

impl Recall {
    /// The request an agent would send, for `session`.
    pub fn request(&self, session: SessionId) -> Result<RecallRequest, TokenBudgetError> {
        Ok(RecallRequest {
            session,
            query: self.query.clone(),
            budget: TokenBudget::new(self.budget)?,
            filters: self.filters.clone(),
            max_staleness: None,
        })
    }

    /// What makes two recalls the same question: text, filters and budget.
    pub fn same_question(&self, other: &Recall) -> bool {
        self.query == other.query && self.filters == other.filters && self.budget == other.budget
    }
}

/// A remember step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Remember {
    /// The fact written. Its idempotency key starts with the trace's [`purge_prefix`].
    pub fact: Fact,
}

/// The idempotency key prefix of every write a trace makes: `trace:<name>:`. Purging
/// deletes exactly the items whose key starts with it (G32).
pub fn purge_prefix(trace: &str) -> String {
    format!("trace:{trace}:")
}

/// The session id a replay uses for session `n` of `trace`.
pub fn session_id(trace: &str, n: u32) -> SessionId {
    SessionId::new(format!("{trace}:{n}")).expect("trace names make valid session ids")
}

/// The dataset a trace was generated from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetRef {
    /// Its name.
    pub name: String,
    /// blake3 of its JSONL.
    pub blake3: String,
}

/// How a session picks its focus account.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AccountChoice {
    /// Every account of the tenant equally likely.
    Uniform,
    /// By datagen's account activity weights (a power law), so hot accounts recur.
    Popularity,
}

/// A locality profile (G30): how sessions pick what to ask about. Profiles are fixed before
/// any result exists and never change; a different one gets a new name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    /// Name, e.g. `medium`.
    pub name: Cow<'static, str>,
    /// Version; a changed profile is a new name, so this stays 1.
    pub version: u32,
    /// How the focus account is chosen.
    pub accounts: AccountChoice,
    /// Weight of [`Move::Repeat`] (the four weights sum to 100).
    pub repeat: u64,
    /// Weight of [`Move::Neighbour`].
    pub neighbour: u64,
    /// Weight of [`Move::Account`].
    pub account: u64,
    /// Weight of [`Move::Anywhere`].
    pub anywhere: u64,
}

/// The parameters every profile shares (G30), recorded in each manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Model {
    /// Sessions in the trace.
    pub sessions: u32,
    /// Fewest steps per session.
    pub steps_min: u64,
    /// Most steps per session.
    pub steps_max: u64,
    /// Percent of steps after the first that are recalls (the first always is).
    pub recall_percent: u64,
    /// Percent of recalls with an entity filter on their target.
    pub filter_percent: u64,
    /// Token budgets and their weights (percent).
    pub budgets: Vec<(u32, u64)>,
    /// Think times: inclusive ms ranges, uniform inside a range, and their weights (percent).
    pub think_ms: Vec<(u64, u64, u64)>,
    /// Session starts are uniform over this many ms.
    pub ramp_ms: u64,
    /// Most sessions in flight at once; replay holds back the rest.
    pub max_concurrent: u32,
}

/// Steps by kind.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Counts {
    /// Sessions.
    pub sessions: u64,
    /// Steps (rows).
    pub steps: u64,
    /// Recall steps.
    pub recalls: u64,
    /// Remember steps.
    pub remembers: u64,
}

/// What the generated trace actually contains, measured on it rather than taken from the
/// profile's weights (G30). Rates are in basis points (1/100 of a percent) and means in
/// hundredths, so they are integers and exactly reproducible.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Realised {
    /// Recalls that ask exactly (text, filters, budget) an earlier recall of the same
    /// session asked.
    pub repeat_within_session_bp: u64,
    /// Recalls that ask exactly what a recall of an earlier-starting session of the same
    /// tenant asked.
    pub repeat_across_sessions_bp: u64,
    /// Of recalls after a session's first, those whose target is co-mentioned (in some
    /// dataset row of the tenant) with the previous recall's target.
    pub neighbour_moves_bp: u64,
    /// Distinct entities a session touches (recall targets and entities of its remembers):
    /// mean, in hundredths.
    pub distinct_entities_mean_x100: u64,
    /// The same, 95th percentile.
    pub distinct_entities_p95: u64,
    /// Recalls per session, mean in hundredths.
    pub recalls_per_session_x100: u64,
    /// Remembers per session, mean in hundredths.
    pub remembers_per_session_x100: u64,
    /// Think time, median ms.
    pub think_ms_p50: u64,
    /// Think time, 95th percentile ms.
    pub think_ms_p95: u64,
}

/// What a trace is and how to rebuild it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceManifest {
    /// Layout of the JSONL steps.
    pub format: u32,
    /// Version of the trace generator; bumped whenever its output changes.
    pub tracegen: u32,
    /// Trace name: `<dataset>.<profile>-s<seed>-v<tracegen>`.
    pub name: String,
    /// Seed.
    pub seed: u64,
    /// The dataset it was made for.
    pub dataset: DatasetRef,
    /// The locality profile.
    pub profile: Profile,
    /// The parameters shared by every profile.
    pub model: Model,
    /// Steps by kind.
    pub counts: Counts,
    /// Measured on the trace.
    pub realised: Realised,
    /// Size of the JSONL in bytes.
    pub bytes: u64,
    /// blake3 of the JSONL, hex.
    pub blake3: String,
}

impl TraceManifest {
    /// The command that regenerates this trace into `root`.
    pub fn regenerate_command(&self, root: &Path) -> String {
        format!(
            "memharness tracegen --dataset bench/datasets/{} --profile {} --seed {} --out {}",
            self.dataset.name,
            self.profile.name,
            self.seed,
            root.display()
        )
    }
}

/// Why a trace cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum TraceError {
    /// Reading or writing a file failed.
    #[error("{path}: {source}")]
    Io {
        /// The file.
        path: PathBuf,
        /// The error.
        source: io::Error,
    },
    /// The manifest is not valid JSON of the expected shape.
    #[error("{path}: not a trace manifest: {reason}")]
    BadManifest {
        /// The file.
        path: PathBuf,
        /// What was wrong.
        reason: String,
    },
    /// The JSONL is missing; it is not committed and must be generated.
    #[error("{path} is missing; generate it with `{regenerate}`")]
    Missing {
        /// The JSONL path.
        path: PathBuf,
        /// The command that regenerates it.
        regenerate: String,
    },
    /// The JSONL does not match the manifest.
    #[error(
        "{path} does not match its manifest (blake3 {actual}, {actual_bytes} bytes; manifest \
         says {expected}, {expected_bytes} bytes); refusing to use it. Regenerate it with \
         `{regenerate}`"
    )]
    Mismatch {
        /// The JSONL path.
        path: PathBuf,
        /// Hash the manifest records.
        expected: String,
        /// Hash of the file.
        actual: String,
        /// Size the manifest records.
        expected_bytes: u64,
        /// Size of the file.
        actual_bytes: u64,
        /// The command that regenerates it.
        regenerate: String,
    },
    /// The trace was made for another dataset (or another version of it).
    #[error(
        "trace {trace} was made for dataset {want} (blake3 {want_hash}), not {got} (blake3 \
         {got_hash}); refusing to replay it"
    )]
    WrongDataset {
        /// The trace.
        trace: String,
        /// The dataset it was made for.
        want: String,
        /// Its hash.
        want_hash: String,
        /// The dataset given.
        got: String,
        /// Its hash.
        got_hash: String,
    },
    /// Generation would overwrite a committed manifest with different output.
    #[error(
        "generated {name} with blake3 {new} ({new_bytes} bytes), but {path} records blake3 \
         {old} ({old_bytes} bytes): this build generates a different trace. If the generator \
         changed on purpose, bump TRACEGEN_VERSION (which gives the trace a new name); \
         otherwise this is a platform or determinism bug"
    )]
    WouldOverwrite {
        /// The trace.
        name: String,
        /// The existing manifest.
        path: PathBuf,
        /// Its hash.
        old: String,
        /// Its size.
        old_bytes: u64,
        /// The new hash.
        new: String,
        /// The new size.
        new_bytes: u64,
    },
    /// A line of the JSONL is not a valid step.
    #[error("{path}:{line}: bad step: {reason}")]
    BadStep {
        /// The JSONL path.
        path: PathBuf,
        /// 1-based line number.
        line: u64,
        /// What was wrong.
        reason: String,
    },
    /// The dataset could not be read.
    #[error(transparent)]
    Dataset(#[from] crate::dataset::DatasetError),
    /// The trace cannot be generated as asked.
    #[error("{0}")]
    Invalid(String),
}

/// One session of a trace: its steps, in order.
#[derive(Clone, Debug, PartialEq)]
pub struct Session {
    /// Session number.
    pub n: u32,
    /// Its tenant.
    pub tenant: TenantId,
    /// When it is due to start, ms after the trace starts.
    pub start_ms: u64,
    /// Its steps.
    pub steps: Vec<Step>,
}

/// A trace whose JSONL matched its manifest when opened.
#[derive(Clone, Debug)]
pub struct Trace {
    dir: PathBuf,
    manifest: TraceManifest,
}

impl Trace {
    /// Reads the manifest and checks the JSONL's size and blake3 hash against it.
    pub fn open(dir: impl AsRef<Path>) -> Result<Trace, TraceError> {
        let dir = dir.as_ref().to_path_buf();
        let mpath = dir.join(TRACE_MANIFEST);
        let manifest = read_manifest(&mpath)?;
        let root = dir.parent().unwrap_or(Path::new("."));
        let regenerate = manifest.regenerate_command(root);
        let rpath = dir.join(TRACE_ROWS);
        let file = match File::open(&rpath) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(TraceError::Missing {
                    path: rpath,
                    regenerate,
                })
            }
            Err(source) => {
                return Err(TraceError::Io {
                    path: rpath,
                    source,
                })
            }
        };
        let (actual, actual_bytes) = hash_reader(file).map_err(|source| TraceError::Io {
            path: rpath.clone(),
            source,
        })?;
        if actual != manifest.blake3 || actual_bytes != manifest.bytes {
            return Err(TraceError::Mismatch {
                path: rpath,
                expected: manifest.blake3.clone(),
                actual,
                expected_bytes: manifest.bytes,
                actual_bytes,
                regenerate,
            });
        }
        Ok(Trace { dir, manifest })
    }

    /// The manifest.
    pub fn manifest(&self) -> &TraceManifest {
        &self.manifest
    }

    /// The trace's name.
    pub fn name(&self) -> &str {
        &self.manifest.name
    }

    /// Refuses unless `ds` is the dataset (name and hash) this trace was made for.
    pub fn check_dataset(&self, ds: &Dataset) -> Result<(), TraceError> {
        let m = ds.manifest();
        let want = &self.manifest.dataset;
        if want.name != m.name || want.blake3 != m.blake3 {
            return Err(TraceError::WrongDataset {
                trace: self.manifest.name.clone(),
                want: want.name.clone(),
                want_hash: want.blake3.clone(),
                got: m.name.clone(),
                got_hash: m.blake3.clone(),
            });
        }
        Ok(())
    }

    /// Every step, in file order.
    pub fn steps(&self) -> Result<Vec<Step>, TraceError> {
        let path = self.dir.join(TRACE_ROWS);
        let file = File::open(&path).map_err(|source| TraceError::Io {
            path: path.clone(),
            source,
        })?;
        let mut out = Vec::new();
        for (i, line) in BufReader::new(file).lines().enumerate() {
            let line = line.map_err(|source| TraceError::Io {
                path: path.clone(),
                source,
            })?;
            out.push(
                serde_json::from_str(&line).map_err(|e| TraceError::BadStep {
                    path: path.clone(),
                    line: i as u64 + 1,
                    reason: e.to_string(),
                })?,
            );
        }
        Ok(out)
    }

    /// The steps grouped by session, in session order.
    pub fn sessions(&self) -> Result<Vec<Session>, TraceError> {
        group_sessions(self.steps()?).map_err(TraceError::Invalid)
    }
}

/// Groups steps (sessions contiguous, in order; steps numbered from 0) into sessions.
pub fn group_sessions(steps: Vec<Step>) -> Result<Vec<Session>, String> {
    let mut out: Vec<Session> = Vec::new();
    for s in steps {
        match out.last_mut() {
            Some(cur) if cur.n == s.session => {
                if s.step as usize != cur.steps.len()
                    || s.tenant != cur.tenant
                    || s.start_ms != cur.start_ms
                {
                    return Err(format!(
                        "session {} step {} out of order",
                        s.session, s.step
                    ));
                }
                cur.steps.push(s);
            }
            prev => {
                if prev.is_some_and(|p| p.n >= s.session) || s.step != 0 {
                    return Err(format!("session {} out of order", s.session));
                }
                out.push(Session {
                    n: s.session,
                    tenant: s.tenant.clone(),
                    start_ms: s.start_ms,
                    steps: vec![s],
                });
            }
        }
    }
    Ok(out)
}

/// Reads a trace manifest.
pub fn read_manifest(path: &Path) -> Result<TraceManifest, TraceError> {
    let text = std::fs::read_to_string(path).map_err(|source| TraceError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    serde_json::from_str(&text).map_err(|e| TraceError::BadManifest {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })
}
