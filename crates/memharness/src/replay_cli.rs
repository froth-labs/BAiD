use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use memharness::dataset::Dataset;
use memharness::replay::{self, ReplayOptions, ReplayOutcome, TimeScale};
use memharness::report::{self, Header, Report, TraceRef, REPORT_FORMAT};
use memharness::trace::Trace;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use crate::{Conn, DatasetSel, Target, CALL_DEADLINE, DRIVER_TIMEOUT};

#[derive(clap::Args)]
pub(crate) struct ReplayArgs {
    #[command(flatten)]
    sel: DatasetSel,
    /// Directory containing the trace manifest and trace.jsonl.
    #[arg(long)]
    trace: PathBuf,
    /// Backend holding the loaded synthetic dataset.
    #[arg(long, value_enum)]
    target: Target,
    /// Directory for raw output and reports.
    #[arg(long, default_value = "bench")]
    out: PathBuf,
    /// Measured passes, after one discarded warm-up pass.
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    runs: u32,
    /// Skip the discarded pass for a smoke run.
    #[arg(long)]
    no_warmup: bool,
    /// Multiply each think time and start offset. Use 1 for comparable baselines.
    #[arg(long, default_value = "1", value_parser = TimeScale::parse)]
    time_scale: TimeScale,
    /// Concurrent sessions. Defaults to the trace manifest's limit.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    max_concurrent: Option<u32>,
    /// Server version to record in the report.
    #[arg(long)]
    backend_version: Option<String>,
    /// Backend setting to record as NAME=VALUE (repeatable).
    #[arg(long = "backend-setting", value_parser = setting)]
    backend_settings: Vec<(String, String)>,
    #[command(flatten)]
    conn: Conn,
}

fn setting(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .filter(|(name, value)| !name.is_empty() && !value.is_empty())
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .ok_or_else(|| "use NAME=VALUE".to_owned())
}

pub(crate) async fn replay_cmd(a: ReplayArgs) -> Result<bool> {
    if let Some(addr) = a.conn.listening().await? {
        bail!("something is listening on {addr} (a BAiD port). Stop BAiD before replaying against its backend");
    }
    let dataset = Dataset::open(a.sel.dir()?)?;
    let trace = Trace::open(&a.trace)?;
    trace.check_dataset(&dataset)?;
    let sessions = trace.sessions()?;
    let expected = replay::expected_counts(&dataset, &sessions)?;
    let manifest = trace.manifest();
    let scope = &dataset.manifest().tenants;
    let max_concurrent = a.max_concurrent.unwrap_or(manifest.model.max_concurrent);
    ensure!(
        (1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&(max_concurrent as usize)),
        "invalid concurrent session count {max_concurrent}"
    );
    let opts = ReplayOptions {
        runs: a.runs,
        warmup: !a.no_warmup,
        time_scale: a.time_scale,
        max_concurrent: max_concurrent as usize,
        progress: true,
    };
    let started = OffsetDateTime::now_utc();
    let target = match a.target {
        Target::Bolt => "bolt",
        Target::S3 => "s3",
    };
    let outcome = match a.target {
        Target::Bolt => {
            let backend = a.conn.bolt(opts.max_concurrent + 4).await?;
            replay::replay(
                Arc::new(backend),
                trace.name(),
                &sessions,
                scope,
                &expected,
                &opts,
            )
            .await?
        }
        Target::S3 => {
            let backend = a.conn.s3()?;
            replay::replay(
                Arc::new(backend),
                trace.name(),
                &sessions,
                scope,
                &expected,
                &opts,
            )
            .await?
        }
    };

    let stem = report::report_stem(trace.name(), "off", target);
    let mut notes = report::publication_problems(opts.runs, opts.warmup, opts.time_scale.0);
    let (git_rev, git_dirty) = git_info();
    let mut backend = a.backend_settings;
    let version = a.backend_version.unwrap_or_else(|| "unrecorded".to_owned());
    backend.insert(0, ("version".into(), version));
    let client = vec![
        ("deadline".into(), format!("{} s", CALL_DEADLINE.as_secs())),
        (
            "driver timeout".into(),
            format!("{} s", DRIVER_TIMEOUT.as_secs()),
        ),
    ];
    let raw_dir = PathBuf::from("raw")
        .join(&stem)
        .join(started.unix_timestamp_nanos().to_string());
    let (warmup, runs, raw) = save_steps(&a.out, &raw_dir, &outcome)?;
    let failed: u64 = warmup.iter().chain(&runs).map(|r| r.errors).sum();
    if failed > 0 {
        notes.push(format!("{failed} failed calls"));
    }
    let built = Report {
        header: Header {
            format: REPORT_FORMAT,
            mode: "off".into(),
            target: target.into(),
            git_rev,
            git_dirty,
            os: format!("{} {}", std::env::consts::OS, std::env::consts::ARCH),
            started_at: started.format(&Rfc3339)?,
            backend,
            client,
            dataset: manifest.dataset.clone(),
            trace: TraceRef {
                name: manifest.name.clone(),
                blake3: manifest.blake3.clone(),
            },
            profile: manifest.profile.clone(),
            realised: manifest.realised.clone(),
            runs: opts.runs,
            warmup: opts.warmup,
            time_scale_permille: opts.time_scale.0,
            max_concurrent,
            assumptions: report::assumptions("off", opts.warmup, opts.time_scale.0, max_concurrent),
            not_for_publication: notes,
            raw,
        },
        warmup,
        spread: report::spread(&runs),
        runs,
        purges: outcome.purges,
    };
    report::check_against_raw(&built, &a.out).map_err(anyhow::Error::msg)?;
    let (json, markdown) = report::write_report(&a.out.join("reports"), &stem, &built)?;
    println!("{}\n{}", json.display(), markdown.display());
    Ok(failed == 0)
}

fn save_steps(
    root: &Path,
    dir: &Path,
    outcome: &ReplayOutcome,
) -> Result<(
    Option<report::RunSummary>,
    Vec<report::RunSummary>,
    Vec<String>,
)> {
    let mut raw = Vec::new();
    let mut save = |run, steps: &[report::StepOut]| {
        let path = dir.join(format!("run-{run}.jsonl"));
        report::write_raw(&root.join(&path), steps)?;
        raw.push(path.to_string_lossy().replace('\\', "/"));
        Ok::<_, std::io::Error>(report::summarise(run, steps))
    };
    let warmup = outcome
        .warmup
        .as_ref()
        .map(|steps| save(0, steps))
        .transpose()?;
    let runs = outcome
        .runs
        .iter()
        .zip(1..)
        .map(|(steps, run)| save(run, steps))
        .collect::<std::io::Result<_>>()?;
    Ok((warmup, runs, raw))
}

fn git_info() -> (String, bool) {
    let git = |args: &[&str]| {
        let out = Command::new("git").args(args).output().ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };
    let rev = git(&["rev-parse", "HEAD"]).unwrap_or_else(|| "unknown".into());
    let dirty = git(&["status", "--porcelain"]).is_none_or(|status| !status.is_empty());
    (rev, dirty)
}

pub(crate) fn report_cmd(path: &Path, root: &Path) -> Result<bool> {
    let file = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let report: Report = serde_json::from_reader(std::io::BufReader::new(file))?;
    report::check_against_raw(&report, root).map_err(anyhow::Error::msg)?;
    print!("{}", report::markdown(&report));
    Ok(true)
}
