//! `memharness`: benchmark harness. See the library docs; `just load` runs datagen and load.

mod replay_cli;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use adapters::{BoltBackend, BoltConfig, Resilient, S3Backend, S3Config};
use anyhow::{bail, Context};
use baid_core::Backend;
use clap::{Parser, Subcommand, ValueEnum};
use memharness::datagen::{self, Scale};
use memharness::dataset::Dataset;
use memharness::load::{load, LoadOptions};
use memharness::probe::{first_listening, DEFAULT_BAID_ADDRS};
use memharness::stats::{fmt_bp, fmt_x100};
use memharness::trace::Profile;
use memharness::tracegen;
use memharness::verify::{verify, VerifyOptions};
use replay_cli::{replay_cmd, report_cmd, ReplayArgs};

/// Deadline of one backend call, including `Resilient`'s retries.
const CALL_DEADLINE: Duration = Duration::from_secs(30);
/// Bound on one driver call inside that.
const DRIVER_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser)]
#[command(name = "memharness", about = "BAiD benchmark harness")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate a synthetic dataset into <out>/<scale>-s<seed>-v<generator>/.
    Datagen {
        /// Size preset.
        #[arg(long, value_enum, default_value = "small")]
        scale: Scale,
        /// Seed; the same scale and seed always give the same bytes.
        #[arg(long, default_value_t = 42)]
        seed: u64,
        /// Directory that holds the dataset directories.
        #[arg(long, default_value = "bench/datasets")]
        out: PathBuf,
    },
    /// Load a dataset into backends, straight through the adapters (BAiD must be stopped).
    Load(Box<LoadArgs>),
    /// Replay a trace against a backend: warm-up, then measured runs, purging between runs.
    Replay(Box<ReplayArgs>),
    /// Check a replay report against its raw output and re-render its Markdown.
    Report {
        /// The report's JSON file.
        #[arg(long)]
        check: PathBuf,
        /// Directory the report's raw paths are relative to.
        #[arg(long, default_value = "bench")]
        root: PathBuf,
    },
    /// Generate agent traces for a dataset into <out>/<dataset>.<profile>-s<seed>-v<tracegen>/.
    Tracegen {
        #[command(flatten)]
        sel: DatasetSel,
        #[command(flatten)]
        args: TracegenArgs,
    },
}

/// Which dataset: a directory, or a scale and seed under a root.
#[derive(clap::Args, Clone)]
struct DatasetSel {
    /// The dataset directory (holding manifest.json and memories.jsonl).
    #[arg(long, required_unless_present = "scale", conflicts_with = "scale")]
    dataset: Option<PathBuf>,
    /// Or: the dataset's scale, to find it under --datasets by scale and seed.
    #[arg(long, value_enum)]
    scale: Option<Scale>,
    /// The dataset's seed (with --scale).
    #[arg(long, default_value_t = 42)]
    dataset_seed: u64,
    /// Directory that holds the dataset directories (with --scale).
    #[arg(long, default_value = "bench/datasets")]
    datasets: PathBuf,
}

impl DatasetSel {
    fn dir(&self) -> anyhow::Result<PathBuf> {
        match (&self.dataset, self.scale) {
            (Some(d), _) => Ok(d.clone()),
            (None, Some(scale)) => Ok(self
                .datasets
                .join(datagen::dataset_name(scale, self.dataset_seed))),
            (None, None) => bail!("give --dataset or --scale"),
        }
    }
}

#[derive(clap::Args)]
struct TracegenArgs {
    /// Locality profiles to generate (repeatable); all four when not given.
    #[arg(long = "profile")]
    profiles: Vec<String>,
    /// The trace seed; the same dataset, profile and seed always give the same bytes.
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Directory that holds the trace directories.
    #[arg(long, default_value = "bench/traces")]
    out: PathBuf,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Target {
    /// Neo4j (or any Bolt server).
    Bolt,
    /// S3 or an S3-compatible store.
    S3,
}

#[derive(clap::Args)]
struct LoadArgs {
    /// The dataset directory (holding manifest.json and memories.jsonl).
    #[arg(long, required_unless_present = "scale", conflicts_with = "scale")]
    dataset: Option<PathBuf>,
    /// Or: the dataset's scale, to find it under --root by scale and seed.
    #[arg(long, value_enum)]
    scale: Option<Scale>,
    /// The dataset's seed (with --scale).
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Directory that holds the dataset directories (with --scale).
    #[arg(long, default_value = "bench/datasets")]
    root: PathBuf,
    /// Backends to load (repeatable).
    #[arg(long = "target", value_enum, required = true)]
    targets: Vec<Target>,
    /// After loading, check what each backend returns against the dataset.
    #[arg(long)]
    verify: bool,
    /// Only verify; load nothing.
    #[arg(long, conflicts_with = "verify")]
    verify_only: bool,
    /// Rows sampled per tenant by the verification.
    #[arg(long, default_value_t = 50)]
    samples: usize,
    /// Writes in flight per backend.
    #[arg(long, default_value_t = 16)]
    concurrency: usize,
    /// Load even though a BAiD server answers locally. Only after its caches are flushed for
    /// the dataset's tenants: the load bypasses BAiD's write log.
    #[arg(long)]
    allow_running_baid: bool,
    #[command(flatten)]
    conn: Conn,
}

/// How to reach BAiD's ports and the backends (env `BAID_LOAD_*`; `just` sets local ones).
#[derive(clap::Args, Clone)]
struct Conn {
    /// Where BAiD would listen (repeatable); defaults to 127.0.0.1:7070 and :7071.
    #[arg(long = "baid-addr")]
    baid_addrs: Vec<SocketAddr>,
    /// Bolt URL.
    #[arg(long, env = "BAID_LOAD_NEO4J_URL")]
    neo4j_url: Option<String>,
    /// Bolt user.
    #[arg(long, env = "BAID_LOAD_NEO4J_USER", default_value = "neo4j")]
    neo4j_user: String,
    /// Bolt password.
    #[arg(long, env = "BAID_LOAD_NEO4J_PASSWORD", hide_env_values = true)]
    neo4j_password: Option<String>,
    /// S3 URL: s3://bucket/prefix?endpoint=http://host:port
    #[arg(long, env = "BAID_LOAD_S3_URL")]
    s3_url: Option<String>,
    /// S3 access key id.
    #[arg(long, env = "BAID_LOAD_S3_KEY", hide_env_values = true)]
    s3_key: Option<String>,
    /// S3 secret key.
    #[arg(long, env = "BAID_LOAD_S3_SECRET", hide_env_values = true)]
    s3_secret: Option<String>,
}

impl Conn {
    async fn listening(&self) -> anyhow::Result<Option<SocketAddr>> {
        let defaults;
        let addrs = if self.baid_addrs.is_empty() {
            defaults = DEFAULT_BAID_ADDRS
                .iter()
                .map(|addr| addr.parse())
                .collect::<Result<Vec<_>, _>>()?;
            &defaults
        } else {
            &self.baid_addrs
        };
        Ok(first_listening(addrs).await)
    }

    async fn bolt(&self, max_connections: usize) -> anyhow::Result<Resilient<BoltBackend>> {
        let url = self
            .neo4j_url
            .clone()
            .context("--target bolt needs --neo4j-url (or BAID_LOAD_NEO4J_URL)")?;
        let inner = BoltBackend::connect(BoltConfig {
            user: Some(self.neo4j_user.clone()),
            password: self.neo4j_password.clone(),
            max_connections,
            call_timeout: DRIVER_TIMEOUT,
            ..BoltConfig::new(url)
        })
        .await
        .context("connecting to Neo4j")?;
        Ok(Resilient::with_defaults(inner, CALL_DEADLINE))
    }

    fn s3(&self) -> anyhow::Result<Resilient<S3Backend>> {
        let url = self
            .s3_url
            .clone()
            .context("--target s3 needs --s3-url (or BAID_LOAD_S3_URL)")?;
        let inner = S3Backend::connect(S3Config {
            url,
            access_key: self.s3_key.clone(),
            secret_key: self.s3_secret.clone(),
            call_timeout: DRIVER_TIMEOUT,
            scan_limit: 1_000,
        })
        .context("configuring S3")?;
        Ok(Resilient::with_defaults(inner, CALL_DEADLINE))
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<bool> {
    match cli.cmd {
        Cmd::Datagen { scale, seed, out } => {
            let started = std::time::Instant::now();
            let (dir, m) = datagen::write_dataset(&out, scale, seed)
                .with_context(|| format!("writing the dataset under {}", out.display()))?;
            println!(
                "{}: {} tenants, {} memories, {} entities, {} bytes, blake3 {} ({:.1} s)",
                dir.display(),
                m.tenants.len(),
                m.memories,
                m.entities,
                m.bytes,
                m.blake3,
                started.elapsed().as_secs_f64()
            );
            Ok(true)
        }
        Cmd::Load(args) => load_cmd(*args).await,
        Cmd::Replay(args) => replay_cmd(*args).await,
        Cmd::Report { check, root } => report_cmd(&check, &root),
        Cmd::Tracegen { sel, args } => tracegen_cmd(&sel, &args),
    }
}

fn tracegen_cmd(sel: &DatasetSel, a: &TracegenArgs) -> anyhow::Result<bool> {
    let ds = Dataset::open(sel.dir()?)?;
    let profiles: Vec<&Profile> = if a.profiles.is_empty() {
        tracegen::PROFILES.iter().collect()
    } else {
        a.profiles
            .iter()
            .map(|n| {
                tracegen::profile(n).with_context(|| {
                    let names: Vec<&str> =
                        tracegen::PROFILES.iter().map(|p| p.name.as_ref()).collect();
                    format!("unknown profile {n:?}; profiles are {}", names.join(", "))
                })
            })
            .collect::<anyhow::Result<_>>()?
    };
    for p in profiles {
        let (dir, m) = tracegen::write_trace(&a.out, &ds, p, a.seed)?;
        let r = &m.realised;
        println!(
            "{}: {} sessions, {} recalls, {} remembers, {} bytes, blake3 {}\n  realised: \
             repeats within a session {}, across sessions {}, neighbour moves {}, distinct \
             entities per session {} (p95 {}), recalls per session {}, remembers {}, think \
             p50 {} ms p95 {} ms",
            dir.display(),
            m.counts.sessions,
            m.counts.recalls,
            m.counts.remembers,
            m.bytes,
            m.blake3,
            fmt_bp(r.repeat_within_session_bp),
            fmt_bp(r.repeat_across_sessions_bp),
            fmt_bp(r.neighbour_moves_bp),
            fmt_x100(r.distinct_entities_mean_x100),
            r.distinct_entities_p95,
            fmt_x100(r.recalls_per_session_x100),
            fmt_x100(r.remembers_per_session_x100),
            r.think_ms_p50,
            r.think_ms_p95,
        );
    }
    Ok(true)
}

async fn load_cmd(a: LoadArgs) -> anyhow::Result<bool> {
    let dir = match (&a.dataset, a.scale) {
        (Some(d), _) => d.clone(),
        (None, Some(scale)) => a.root.join(datagen::dataset_name(scale, a.seed)),
        (None, None) => bail!("give --dataset or --scale"),
    };
    let ds = Dataset::open(&dir)?;
    let m = ds.manifest();
    println!(
        "dataset {}: {} tenants, {} memories (hash ok)",
        m.name,
        m.tenants.len(),
        m.memories
    );

    if !a.verify_only {
        if let Some(addr) = a.conn.listening().await? {
            if !a.allow_running_baid {
                bail!(
                    "something is listening on {addr} (a BAiD port). Loading writes straight \
                     to the backends and bypasses BAiD's write log, so a running BAiD could \
                     keep serving results cached before the load. Stop BAiD and re-run, or \
                     flush its caches for the dataset's tenants and pass --allow-running-baid"
                );
            }
            eprintln!(
                "warning: {addr} is listening; loading anyway (--allow-running-baid). Flush \
                 BAiD's caches for the dataset's tenants."
            );
        }
    }

    let mut all_ok = true;
    for target in &a.targets {
        let ok = match target {
            Target::Bolt => {
                let backend = a.conn.bolt(a.concurrency + 4).await?;
                one_target(&backend, "bolt", &ds, &a, true).await?
            }
            Target::S3 => {
                let backend = a.conn.s3()?;
                // S3 has no text index: unfiltered search only scans the newest memories.
                one_target(&backend, "s3", &ds, &a, false).await?
            }
        };
        all_ok &= ok;
    }
    Ok(all_ok)
}

async fn one_target<B: Backend>(
    backend: &B,
    label: &str,
    ds: &Dataset,
    a: &LoadArgs,
    full_text: bool,
) -> anyhow::Result<bool> {
    if !a.verify_only {
        let opts = LoadOptions {
            concurrency: a.concurrency,
            ..LoadOptions::default()
        };
        let r = load(backend, ds, &opts, label).await?;
        println!(
            "{label}: loaded {} rows in {:.1} s ({:.0} rows/s, {} in flight)",
            r.written,
            r.elapsed.as_secs_f64(),
            r.rate(),
            a.concurrency
        );
    }
    if !(a.verify || a.verify_only) {
        return Ok(true);
    }
    let opts = VerifyOptions {
        samples_per_tenant: a.samples,
        full_text,
        ..VerifyOptions::default()
    };
    let r = verify(backend, ds, &opts).await?;
    println!(
        "{label}: verify {}\n{r}",
        if r.ok() { "ok" } else { "FAILED" }
    );
    Ok(r.ok())
}
