//! Replay results: per-step raw output, per-run summaries, the spread over runs, and the
//! published report (G31, G33).
//!
//! Everything here is integers (microseconds, tokens, counts) and nearest-rank percentiles
//! ([`crate::stats`]), so a report is exactly reproducible from its raw files:
//! `memharness report --check <report.json>` recomputes it and fails on any difference.
//!
//! - **Memory wait per task** (the headline): time a session spent blocked on its recalls
//!   and remembers, summed. Also recall wait alone.
//! - **Tokens per task**: [`baid_core::estimate_tokens`] of every item returned to the
//!   session's recalls, summed (mode `off` packs nothing).
//! - Per-call latency of recalls and of remembers.

use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Component, Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::stats::{fmt_bp, fmt_us, fmt_x100, mean, median, percentile};
use crate::trace::{DatasetRef, Profile, Realised};

/// Version of the report and raw layouts.
pub const REPORT_FORMAT: u32 = 1;

/// Kind of step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StepKind {
    /// A recall.
    Recall,
    /// A remember.
    Remember,
}

/// What one step of one run did: a line of `bench/raw/*.jsonl`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepOut {
    /// Run number; 0 is the discarded warm-up pass.
    pub run: u32,
    /// Session.
    pub session: u32,
    /// Step within the session.
    pub step: u32,
    /// Recall or remember.
    pub kind: StepKind,
    /// When the call was issued, in µs after the pass started.
    pub offset_us: u64,
    /// From issue to answer, in µs.
    pub latency_us: u64,
    /// Step 0 only: how long the concurrency cap held the session back after it was due.
    pub start_delay_us: u64,
    /// Items returned (recalls).
    pub items: u64,
    /// Estimated tokens of the items returned (recalls).
    pub tokens: u64,
    /// Backend calls the step made (as the agent sees them; `Resilient`'s retries are
    /// inside one call).
    pub calls: u64,
    /// The error, if the call failed.
    pub error: Option<String>,
    /// blake3 of the returned item ids in order (recalls), so later modes can be checked
    /// against `off` for accuracy.
    pub digest: Option<String>,
}

/// Per-task distribution: median, 95th percentile and mean.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Dist {
    /// Median.
    pub p50: u64,
    /// 95th percentile.
    pub p95: u64,
    /// Mean, rounded down.
    pub mean: u64,
}

/// Per-call latency, µs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Latency {
    /// Median.
    pub p50: u64,
    /// 95th percentile.
    pub p95: u64,
    /// 99th percentile.
    pub p99: u64,
}

/// One run, summarised.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunSummary {
    /// Run number (0: warm-up).
    pub run: u32,
    /// Tasks (sessions).
    pub tasks: u64,
    /// Recalls issued.
    pub recalls: u64,
    /// Remembers issued.
    pub remembers: u64,
    /// Failed calls.
    pub errors: u64,
    /// Memory wait per task (recalls and remembers), µs.
    pub memory_wait_us: Dist,
    /// Recall wait per task, µs.
    pub recall_wait_us: Dist,
    /// Tokens returned per task.
    pub tokens: Dist,
    /// Backend calls per task.
    pub backend_calls: Dist,
    /// Errors per task.
    pub errors_per_task: Dist,
    /// Recall latency, µs.
    pub recall_latency_us: Latency,
    /// Remember latency, µs.
    pub remember_latency_us: Latency,
    /// Longest time the concurrency cap held a session back, µs.
    pub max_start_delay_us: u64,
    /// From the pass start to the last answer, ms.
    pub wall_ms: u64,
}

fn dist(mut v: Vec<u64>) -> Dist {
    v.sort_unstable();
    Dist {
        p50: median(&v).unwrap_or(0),
        p95: percentile(&v, 95).unwrap_or(0),
        mean: mean(&v).unwrap_or(0),
    }
}

fn latency(mut v: Vec<u64>) -> Latency {
    v.sort_unstable();
    Latency {
        p50: median(&v).unwrap_or(0),
        p95: percentile(&v, 95).unwrap_or(0),
        p99: percentile(&v, 99).unwrap_or(0),
    }
}

/// Summarises one run's steps (in any order).
pub fn summarise(run: u32, steps: &[StepOut]) -> RunSummary {
    use std::collections::BTreeMap;
    #[derive(Default)]
    struct Task {
        wait: u64,
        recall_wait: u64,
        tokens: u64,
        calls: u64,
        errors: u64,
    }
    let mut tasks: BTreeMap<u32, Task> = BTreeMap::new();
    let (mut recall_lat, mut remember_lat) = (Vec::new(), Vec::new());
    let mut s = RunSummary {
        run,
        ..RunSummary::default()
    };
    for st in steps.iter().filter(|st| st.run == run) {
        let t = tasks.entry(st.session).or_default();
        t.wait += st.latency_us;
        t.calls += st.calls;
        t.tokens += st.tokens;
        if st.error.is_some() {
            t.errors += 1;
            s.errors += 1;
        }
        match st.kind {
            StepKind::Recall => {
                s.recalls += 1;
                t.recall_wait += st.latency_us;
                recall_lat.push(st.latency_us);
            }
            StepKind::Remember => {
                s.remembers += 1;
                remember_lat.push(st.latency_us);
            }
        }
        s.max_start_delay_us = s.max_start_delay_us.max(st.start_delay_us);
        s.wall_ms = s.wall_ms.max((st.offset_us + st.latency_us) / 1_000);
    }
    s.tasks = tasks.len() as u64;
    let col = |f: fn(&Task) -> u64| tasks.values().map(f).collect::<Vec<_>>();
    s.memory_wait_us = dist(col(|t| t.wait));
    s.recall_wait_us = dist(col(|t| t.recall_wait));
    s.tokens = dist(col(|t| t.tokens));
    s.backend_calls = dist(col(|t| t.calls));
    s.errors_per_task = dist(col(|t| t.errors));
    s.recall_latency_us = latency(recall_lat);
    s.remember_latency_us = latency(remember_lat);
    s
}

/// One metric over the measured runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpreadRow {
    /// What is measured.
    pub metric: String,
    /// Unit: `us`, `tokens`, `calls` or `count`.
    pub unit: String,
    /// Median over runs (nearest rank).
    pub median: u64,
    /// Smallest run.
    pub min: u64,
    /// Largest run.
    pub max: u64,
    /// Every run, in run order.
    pub runs: Vec<u64>,
}

/// The headline metrics over the measured runs (G31: median, min, max and every run).
pub fn spread(runs: &[RunSummary]) -> Vec<SpreadRow> {
    type Get = fn(&RunSummary) -> u64;
    let metrics: [(&str, &str, Get); 17] = [
        ("memory wait per task, p50", "us", |r| r.memory_wait_us.p50),
        ("memory wait per task, p95", "us", |r| r.memory_wait_us.p95),
        ("memory wait per task, mean", "us", |r| {
            r.memory_wait_us.mean
        }),
        ("recall wait per task, p50", "us", |r| r.recall_wait_us.p50),
        ("recall wait per task, p95", "us", |r| r.recall_wait_us.p95),
        ("recall wait per task, mean", "us", |r| {
            r.recall_wait_us.mean
        }),
        ("tokens per task, p50", "tokens", |r| r.tokens.p50),
        ("tokens per task, p95", "tokens", |r| r.tokens.p95),
        ("tokens per task, mean", "tokens", |r| r.tokens.mean),
        ("recall latency, p50", "us", |r| r.recall_latency_us.p50),
        ("recall latency, p95", "us", |r| r.recall_latency_us.p95),
        ("recall latency, p99", "us", |r| r.recall_latency_us.p99),
        ("remember latency, p50", "us", |r| r.remember_latency_us.p50),
        ("remember latency, p95", "us", |r| r.remember_latency_us.p95),
        ("remember latency, p99", "us", |r| r.remember_latency_us.p99),
        ("backend calls per task, mean", "calls", |r| {
            r.backend_calls.mean
        }),
        ("errors (all tasks)", "count", |r| r.errors),
    ];
    metrics
        .iter()
        .map(|(metric, unit, get)| {
            let per: Vec<u64> = runs.iter().map(get).collect();
            let mut sorted = per.clone();
            sorted.sort_unstable();
            SpreadRow {
                metric: (*metric).to_owned(),
                unit: (*unit).to_owned(),
                median: median(&sorted).unwrap_or(0),
                min: sorted.first().copied().unwrap_or(0),
                max: sorted.last().copied().unwrap_or(0),
                runs: per,
            }
        })
        .collect()
}

/// A purge before (or after) a run, and its cost (G32).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeRecord {
    /// Purged before this run (0: before the warm-up); `None`: after the last run.
    pub before_run: Option<u32>,
    /// Memories examined.
    pub scanned: u64,
    /// Memories deleted.
    pub deleted: u64,
    /// Time taken, including the count check, ms.
    pub ms: u64,
}

/// The trace a report replayed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceRef {
    /// Its name.
    pub name: String,
    /// blake3 of its JSONL.
    pub blake3: String,
}

/// Everything a reader needs to judge and reproduce a report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    /// Layout version.
    pub format: u32,
    /// Replay mode (`off`, later `cache-only`, `prefetch`).
    pub mode: String,
    /// Backend target (`bolt`, `s3`).
    pub target: String,
    /// `git rev-parse HEAD`.
    pub git_rev: String,
    /// Whether the working tree had uncommitted changes.
    pub git_dirty: bool,
    /// Operating system and architecture.
    pub os: String,
    /// When the replay started (RFC 3339, UTC).
    pub started_at: String,
    /// Backend version and settings, as `(name, value)`.
    pub backend: Vec<(String, String)>,
    /// How the harness reached the backend, as `(name, value)`.
    pub client: Vec<(String, String)>,
    /// The dataset.
    pub dataset: DatasetRef,
    /// The trace.
    pub trace: TraceRef,
    /// Its locality profile.
    pub profile: Profile,
    /// Its realised locality, as tracegen measured it.
    pub realised: Realised,
    /// Measured runs.
    pub runs: u32,
    /// Whether a discarded warm-up pass ran first.
    pub warmup: bool,
    /// Think time scale in thousandths (1000: real time).
    pub time_scale_permille: u64,
    /// Most sessions at once.
    pub max_concurrent: u32,
    /// The assumptions, including the warm/cold statement.
    pub assumptions: Vec<String>,
    /// Why this report must not be published; empty if it may be.
    pub not_for_publication: Vec<String>,
    /// The raw files, relative to the repository root.
    pub raw: Vec<String>,
}

/// A replay report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    /// The header.
    pub header: Header,
    /// The discarded warm-up pass (not in the spread).
    pub warmup: Option<RunSummary>,
    /// Each measured run.
    pub runs: Vec<RunSummary>,
    /// The headline metrics over the measured runs.
    pub spread: Vec<SpreadRow>,
    /// Every purge and its cost.
    pub purges: Vec<PurgeRecord>,
}

/// Reasons a replay may not be published (G31): fewer than 3 runs, no warm-up, or scaled
/// think time.
pub fn publication_problems(runs: u32, warmup: bool, time_scale_permille: u64) -> Vec<String> {
    let mut v = Vec::new();
    if runs < 3 {
        v.push(format!(
            "{runs} measured run(s); publication needs at least 3"
        ));
    }
    if !warmup {
        v.push("no warm-up pass".into());
    }
    if time_scale_permille != 1_000 {
        v.push(format!(
            "think time scaled to {} (smoke run)",
            fmt_permille(time_scale_permille)
        ));
    }
    v
}

fn fmt_permille(p: u64) -> String {
    format!("{}.{:03}x", p / 1_000, p % 1_000)
}

/// The assumptions every report of `mode` states (G31).
pub fn assumptions(
    mode: &str,
    warmup: bool,
    time_scale_permille: u64,
    max_concurrent: u32,
) -> Vec<String> {
    let mut v = vec![
        format!(
            "Mode `{mode}`: the agent calls the backend itself, through the adapters and \
             `Resilient` with BAiD's defaults, sending exactly the query BAiD sends on a miss \
             (`RecallRequest::backend_query`). BAiD is not involved."
        ),
        if warmup {
            "Backend caches are warm: one full pass of the trace ran first and was discarded."
                .into()
        } else {
            "The replay skipped the warm-up pass.".into()
        },
        "BAiD's cache is not involved in mode `off`; in later modes it is cold at the start \
         of every run."
            .into(),
        "Before every run the trace's own writes were purged and each tenant's memory and \
         entity counts were checked against the dataset (G32)."
            .into(),
        format!(
            "Sessions start uniformly over the trace's ramp, at most {max_concurrent} at once; \
             a session past the cap waits. Each awaits every call, as an agent would."
        ),
        if time_scale_permille == 1_000 {
            "Think time is slept in real time.".into()
        } else {
            format!(
                "Think time is scaled to {}: a smoke run, not for publication.",
                fmt_permille(time_scale_permille)
            )
        },
        "Tokens are `baid_core::estimate_tokens` (UTF-8 bytes / 4, rounded up) of every item \
         returned, with no packing (G33). T29 moves to exact tiktoken counts."
            .into(),
        "Percentiles are nearest-rank over integer microseconds; `memharness report --check` \
         recomputes this report from the raw files."
            .into(),
    ];
    if mode != "off" {
        v[0] = format!("Mode `{mode}`.");
    }
    v
}

/// Writes steps as JSONL.
pub fn write_raw(path: &Path, steps: &[StepOut]) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut w = BufWriter::new(File::create(path)?);
    for s in steps {
        serde_json::to_writer(&mut w, s).map_err(io::Error::other)?;
        w.write_all(b"\n")?;
    }
    w.flush()
}

/// Reads steps written by [`write_raw`].
pub fn read_raw(path: &Path) -> io::Result<Vec<StepOut>> {
    BufReader::new(File::open(path)?)
        .lines()
        .map(|l| serde_json::from_str(&l?).map_err(io::Error::other))
        .collect()
}

/// The file stem of a report: `<trace>-<mode>-<target>`.
pub fn report_stem(trace: &str, mode: &str, target: &str) -> String {
    format!("{trace}-{mode}-{target}")
}

/// Writes `<dir>/<stem>.json` and `.md`; returns both paths.
pub fn write_report(dir: &Path, stem: &str, r: &Report) -> io::Result<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(dir)?;
    let json = dir.join(format!("{stem}.json"));
    let md = dir.join(format!("{stem}.md"));
    let mut text = serde_json::to_string_pretty(r).map_err(io::Error::other)?;
    text.push('\n');
    std::fs::write(&json, text)?;
    std::fs::write(&md, markdown(r))?;
    Ok((json, md))
}

/// Recomputes the run summaries and the spread of `r` from its raw files (paths relative
/// to `root`). `Err` names the first difference.
pub fn check_against_raw(r: &Report, root: &Path) -> Result<(), String> {
    if r.header.format != REPORT_FORMAT
        || r.header.runs == 0
        || r.header.warmup != r.warmup.is_some()
    {
        return Err("unsupported report format or inconsistent run count or warm-up".into());
    }
    let mut steps = Vec::new();
    for p in &r.header.raw {
        let path = Path::new(p);
        if !path.components().all(|c| matches!(c, Component::Normal(_))) {
            return Err(format!("raw path must stay under the report root: {p}"));
        }
        steps.extend(read_raw(&root.join(path)).map_err(|e| format!("{p}: {e}"))?);
    }
    let first = u32::from(!r.header.warmup);
    let seen: std::collections::BTreeSet<_> = steps.iter().map(|step| step.run).collect();
    if !seen.iter().copied().eq(first..=r.header.runs) {
        return Err("raw output is missing a run or includes an unexpected run".into());
    }
    if let Some(w) = &r.warmup {
        let again = summarise(0, &steps);
        if &again != w {
            return Err(format!("warm-up differs: report {w:?}, raw {again:?}"));
        }
    }
    let runs: Vec<RunSummary> = (1..=r.header.runs).map(|n| summarise(n, &steps)).collect();
    if runs != r.runs {
        return Err("run summaries differ from the raw output".into());
    }
    if spread(&runs) != r.spread {
        return Err("the spread differs from the raw output".into());
    }
    Ok(())
}

fn fmt_unit(v: u64, unit: &str) -> String {
    match unit {
        "us" => fmt_us(v),
        _ => v.to_string(),
    }
}

/// The report as Markdown.
pub fn markdown(r: &Report) -> String {
    let h = &r.header;
    let mut s = String::new();
    let mut line = |t: String| {
        s.push_str(&t);
        s.push('\n');
    };
    line(format!(
        "# {} — mode `{}` on `{}`\n",
        h.trace.name, h.mode, h.target
    ));
    if !h.not_for_publication.is_empty() {
        line(format!(
            "> **Not for publication:** {}.\n",
            h.not_for_publication.join("; ")
        ));
    }
    line("## Setup\n".into());
    line("| | |\n|---|---|".into());
    let rows: Vec<(String, String)> = vec![
        (
            "git".into(),
            format!(
                "`{}`{}",
                h.git_rev,
                if h.git_dirty {
                    " (uncommitted changes)"
                } else {
                    ""
                }
            ),
        ),
        ("os".into(), h.os.clone()),
        ("started".into(), h.started_at.clone()),
        (
            "dataset".into(),
            format!(
                "`{}` (blake3 `{}`)",
                h.dataset.name,
                h.dataset.blake3.chars().take(16).collect::<String>()
            ),
        ),
        (
            "trace".into(),
            format!(
                "`{}` (blake3 `{}`)",
                h.trace.name,
                h.trace.blake3.chars().take(16).collect::<String>()
            ),
        ),
        (
            "profile".into(),
            format!(
                "`{}` v{}: accounts {:?}, repeat {}, neighbour {}, account {}, anywhere {}",
                h.profile.name,
                h.profile.version,
                h.profile.accounts,
                h.profile.repeat,
                h.profile.neighbour,
                h.profile.account,
                h.profile.anywhere
            ),
        ),
        (
            "runs".into(),
            format!(
                "{} measured{}",
                h.runs,
                if h.warmup {
                    ", after one discarded warm-up pass"
                } else {
                    ", no warm-up"
                }
            ),
        ),
        ("time scale".into(), fmt_permille(h.time_scale_permille)),
        ("sessions at once".into(), h.max_concurrent.to_string()),
    ];
    for (k, v) in rows
        .into_iter()
        .chain(
            h.backend
                .iter()
                .map(|(k, v)| (format!("backend: {k}"), v.clone())),
        )
        .chain(
            h.client
                .iter()
                .map(|(k, v)| (format!("client: {k}"), v.clone())),
        )
    {
        line(format!("| {k} | {v} |"));
    }
    let q = &h.realised;
    line("\n## Realised locality (measured on the trace)\n".into());
    line(format!(
        "Exact repeats within a session {}, across sessions {}; neighbour moves {}; distinct \
         entities per session {} (p95 {}); {} recalls and {} remembers per session; think time \
         p50 {} ms, p95 {} ms.",
        fmt_bp(q.repeat_within_session_bp),
        fmt_bp(q.repeat_across_sessions_bp),
        fmt_bp(q.neighbour_moves_bp),
        fmt_x100(q.distinct_entities_mean_x100),
        q.distinct_entities_p95,
        fmt_x100(q.recalls_per_session_x100),
        fmt_x100(q.remembers_per_session_x100),
        q.think_ms_p50,
        q.think_ms_p95
    ));
    line("\n## Results (median over runs, [min – max])\n".into());
    line("| metric | median | min – max | runs |\n|---|---|---|---|".into());
    for row in &r.spread {
        let runs: Vec<String> = row.runs.iter().map(|v| fmt_unit(*v, &row.unit)).collect();
        line(format!(
            "| {} | {} | {} – {} | {} |",
            row.metric,
            fmt_unit(row.median, &row.unit),
            fmt_unit(row.min, &row.unit),
            fmt_unit(row.max, &row.unit),
            runs.join(", ")
        ));
    }
    line("\n## Runs\n".into());
    line(
        "| run | tasks | recalls | remembers | errors | memory wait p50 / p95 | recall p50 / p95 / p99 | tokens p50 | longest start delay | wall |\n|---|---|---|---|---|---|---|---|---|---|"
            .into(),
    );
    for run in r.warmup.iter().chain(&r.runs) {
        line(format!(
            "| {} | {} | {} | {} | {} | {} / {} | {} / {} / {} | {} | {} | {} s |",
            if run.run == 0 {
                "warm-up (discarded)".to_owned()
            } else {
                run.run.to_string()
            },
            run.tasks,
            run.recalls,
            run.remembers,
            run.errors,
            fmt_us(run.memory_wait_us.p50),
            fmt_us(run.memory_wait_us.p95),
            fmt_us(run.recall_latency_us.p50),
            fmt_us(run.recall_latency_us.p95),
            fmt_us(run.recall_latency_us.p99),
            run.tokens.p50,
            fmt_us(run.max_start_delay_us),
            run.wall_ms / 1_000
        ));
    }
    line("\n## Purges (G32)\n".into());
    line("| before | scanned | deleted | ms |\n|---|---|---|---|".into());
    for p in &r.purges {
        line(format!(
            "| {} | {} | {} | {} |",
            p.before_run.map_or("end".to_owned(), |n| if n == 0 {
                "warm-up".to_owned()
            } else {
                format!("run {n}")
            }),
            p.scanned,
            p.deleted,
            p.ms
        ));
    }
    line("\n## Assumptions\n".into());
    for a in &h.assumptions {
        line(format!("- {a}"));
    }
    s
}

/// `git rev-parse HEAD` and whether the tree is dirty; "unknown" outside a git checkout.
pub fn git_revision(root: &Path) -> (String, bool) {
    let run = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
    };
    let rev = run(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = run(&["status", "--porcelain"]).is_some_and(|s| !s.is_empty());
    (rev, dirty)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(run: u32, session: u32, step: u32, kind: StepKind, latency_us: u64) -> StepOut {
        StepOut {
            run,
            session,
            step,
            kind,
            offset_us: u64::from(step) * 1_000_000,
            latency_us,
            start_delay_us: 0,
            items: 2,
            tokens: 10,
            calls: 1,
            error: None,
            digest: None,
        }
    }

    #[test]
    fn summaries_add_up_per_task() {
        let r = StepKind::Recall;
        let steps = vec![
            step(1, 0, 0, r, 100),
            step(1, 0, 1, StepKind::Remember, 300),
            step(1, 1, 0, r, 50),
            step(1, 1, 1, r, 70),
            step(2, 0, 0, r, 9_999),
        ];
        let s = summarise(1, &steps);
        assert_eq!((s.tasks, s.recalls, s.remembers, s.errors), (2, 3, 1, 0));
        // Task 0 waited 400 us (recall 100); task 1 waited 120 us.
        assert_eq!(
            s.memory_wait_us,
            Dist {
                p50: 120,
                p95: 400,
                mean: 260
            }
        );
        assert_eq!(s.recall_wait_us.p95, 120);
        assert_eq!(s.recall_wait_us.p50, 100);
        assert_eq!(s.tokens.mean, 20);
        assert_eq!(
            s.recall_latency_us,
            Latency {
                p50: 70,
                p95: 100,
                p99: 100
            }
        );
        assert_eq!(s.wall_ms, 1_000);
    }

    #[test]
    fn spread_gives_median_min_max_and_every_run() {
        let runs: Vec<RunSummary> = [300, 100, 200]
            .iter()
            .enumerate()
            .map(|(i, &w)| RunSummary {
                run: i as u32 + 1,
                memory_wait_us: Dist {
                    p50: w,
                    ..Dist::default()
                },
                ..RunSummary::default()
            })
            .collect();
        let row = &spread(&runs)[0];
        assert_eq!(row.metric, "memory wait per task, p50");
        assert_eq!((row.median, row.min, row.max), (200, 100, 300));
        assert_eq!(row.runs, [300, 100, 200]);
    }

    #[test]
    fn publication_needs_three_runs_a_warmup_and_real_time() {
        assert!(publication_problems(3, true, 1_000).is_empty());
        assert_eq!(publication_problems(2, true, 1_000).len(), 1);
        assert_eq!(publication_problems(3, false, 1_000).len(), 1);
        assert_eq!(
            publication_problems(3, true, 10),
            ["think time scaled to 0.010x (smoke run)"]
        );
    }
}
