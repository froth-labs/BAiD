//! The trace generator (G30) and trace files (G33): pinned, deterministic, integer-only,
//! shaped as decided, and refused when they do not match their manifest or dataset.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use adapters::MemoryBackend;
use baid_core::{Backend, EntityId};
use memharness::datagen::{generate as datagen, write_dataset, Scale, EPOCH_START, SPAN_SECS};
use memharness::dataset::{Dataset, Manifest, Row};
use memharness::trace::{
    purge_prefix, session_id, Action, Move, Step, Trace, TraceError, TraceManifest, TRACE_ROWS,
};
use memharness::tracegen::{
    build, display, model, profile, trace_name, write_trace, DatasetIndex, PROFILES,
    TRACEGEN_VERSION,
};

/// blake3 of each profile's trace of `tiny-s1-v1` with seed 1. Runs locally on Windows and
/// in Linux CI, so a platform difference in generation fails at once. If the generator
/// changes on purpose, bump `TRACEGEN_VERSION` (which renames every trace) and update these.
const TINY_PINS: [(&str, &str); 4] = [
    (
        "uniform",
        "8397ddcbf4c9e9bacb8ff2680c5dacf52454ad3228169108a08641052b5ddea3",
    ),
    (
        "low",
        "e273ad332d9f212e299582a8c8309aa13430ed2a7ced9b6f0f031ef572fb161e",
    ),
    (
        "medium",
        "c3bd8b49a0e8f213aeeab9037392acd7f4f295fd90d2e142d09dd5bf8e5066ce",
    ),
    (
        "high",
        "1cc7bfc8dcf0b5b5ab541c9657cfc15ad0d573c152d8ed1ace6f3d1c0e3f4af4",
    ),
];

fn rows(scale: Scale, seed: u64) -> (Manifest, Vec<Row>) {
    let mut v = Vec::new();
    let m = memharness::datagen::write_rows(scale, seed, std::io::sink()).expect("manifest");
    datagen(scale, seed, |r| {
        v.push(r);
        Ok(())
    })
    .expect("generate");
    (m, v)
}

fn trace(scale: Scale, name: &str, seed: u64) -> (Vec<Step>, TraceManifest) {
    let (m, r) = rows(scale, 1);
    let (m, r) = if scale == Scale::Small {
        rows(scale, 42)
    } else {
        (m, r)
    };
    build(&m, r, profile(name).expect("profile"), seed).expect("build")
}

fn bytes(steps: &[Step]) -> Vec<u8> {
    let mut out = Vec::new();
    memharness::tracegen::write_steps(steps, &mut out).expect("write");
    out
}

fn recalls(steps: &[Step]) -> impl Iterator<Item = (&Step, &memharness::trace::Recall)> {
    steps.iter().filter_map(|s| match &s.action {
        Action::Recall(r) => Some((s, r)),
        Action::Remember(_) => None,
    })
}

#[test]
fn the_tiny_traces_are_pinned() {
    assert_eq!(TRACEGEN_VERSION, 1);
    let mut got = Vec::new();
    for (name, _) in TINY_PINS {
        let (steps, m) = trace(Scale::Tiny, name, 1);
        let out = bytes(&steps);
        assert_eq!(blake3::hash(&out).to_hex().as_str(), m.blake3);
        assert_eq!(out.len() as u64, m.bytes);
        assert!(!out.contains(&b'\r'), "steps must end in \\n only");
        got.push((name, m.blake3));
    }
    let want: Vec<(&str, String)> = TINY_PINS.iter().map(|(n, h)| (*n, h.to_string())).collect();
    assert_eq!(
        got, want,
        "a tiny trace changed: if on purpose, bump TRACEGEN_VERSION and the pins"
    );
}

#[test]
fn same_seed_same_bytes_other_seed_other_questions() {
    for p in &PROFILES {
        let (a, _) = trace(Scale::Tiny, &p.name, 1);
        let (b, _) = trace(Scale::Tiny, &p.name, 1);
        assert_eq!(bytes(&a), bytes(&b), "{}", p.name);
    }
    // The seed must drive the content, not only the trace name (which embeds it).
    let questions = |seed| -> Vec<String> {
        let (s, _) = trace(Scale::Small, "medium", seed);
        recalls(&s).map(|(_, r)| r.query.clone()).collect()
    };
    let (a, b) = (questions(1), questions(2));
    let same = a.iter().zip(&b).filter(|(x, y)| x == y).count();
    assert!(
        same < a.len() / 10,
        "{same} of {} questions identical across seeds",
        a.len()
    );
}

/// G27: no floating point anywhere in trace generation or in the statistics.
#[test]
fn tracegen_uses_integer_maths_only() {
    for (file, src) in [
        ("tracegen.rs", include_str!("../src/tracegen.rs")),
        ("trace.rs", include_str!("../src/trace.rs")),
        ("stats.rs", include_str!("../src/stats.rs")),
    ] {
        for (i, line) in src.lines().enumerate() {
            let code = line.split("//").next().unwrap_or("");
            for banned in [
                "f32", "f64", "powf", "powi", ".ln(", ".exp(", "sqrt", "_f64()", "HashMap",
                "HashSet",
            ] {
                assert!(
                    !code.contains(banned),
                    "{file}:{}: `{banned}` in generation code: {line}",
                    i + 1
                );
            }
        }
    }
}

/// Only locality differs between profiles: for one seed, every profile has the same
/// sessions, tenants, start times, think times and step kinds.
#[test]
fn profiles_share_the_skeleton() {
    let skeleton = |name: &str| -> Vec<(u32, String, u64, u32, u64, u64, bool)> {
        let (s, _) = trace(Scale::Small, name, 1);
        s.iter()
            .map(|s| {
                (
                    s.session,
                    s.tenant.to_string(),
                    s.start_ms,
                    s.step,
                    s.think_ms,
                    s.at_ms,
                    matches!(s.action, Action::Recall(_)),
                )
            })
            .collect()
    };
    let base = skeleton("uniform");
    for p in &PROFILES[1..] {
        assert!(skeleton(&p.name) == base, "{} has another skeleton", p.name);
    }
}

#[test]
fn sessions_have_the_decided_shape() {
    let (m, r) = rows(Scale::Small, 42);
    let (steps, tm) = build(&m, r, profile("medium").unwrap(), 1).expect("build");
    let model = model(Scale::Small).unwrap();
    assert_eq!(tm.model, model);
    assert_eq!(tm.counts.sessions, 300);
    assert_eq!(tm.counts.steps, steps.len() as u64);
    assert_eq!(tm.counts.recalls + tm.counts.remembers, tm.counts.steps);
    // About 3,000 recalls on `small` (G30): 1 + 0.8 * 9.5 = 8.6 per session expected.
    assert!(
        (2_300..=2_900).contains(&tm.counts.recalls),
        "{:?}",
        tm.counts
    );

    let sessions = memharness::trace::group_sessions(steps.clone()).expect("ordered");
    assert_eq!(sessions.len(), 300);
    let mut last_start = 0;
    let mut budgets = BTreeMap::new();
    let (mut filtered, mut total) = (0u64, 0u64);
    for (i, s) in sessions.iter().enumerate() {
        assert_eq!(s.n as usize, i);
        assert_eq!(s.tenant, m.tenants[i % m.tenants.len()], "round robin");
        assert!(
            s.start_ms >= last_start && s.start_ms < 60_000,
            "start order"
        );
        last_start = s.start_ms;
        assert!((6..=15).contains(&s.steps.len()), "{} steps", s.steps.len());
        assert!(
            matches!(s.steps[0].action, Action::Recall(_)),
            "first is a recall"
        );
        let mut at = 0;
        for st in &s.steps {
            assert!((500..=10_000).contains(&st.think_ms), "{}", st.think_ms);
            at += st.think_ms;
            assert_eq!(st.at_ms, at, "at_ms is the sum of think times");
        }
        let mut seen_targets = 0;
        for st in &s.steps {
            if let Action::Recall(r) = &st.action {
                total += 1;
                *budgets.entry(r.budget).or_insert(0u64) += 1;
                if !r.filters.entity_ids.is_empty() {
                    filtered += 1;
                    assert_eq!(r.filters.entity_ids, vec![r.target.clone()]);
                }
                if seen_targets == 0 {
                    assert_eq!(r.how, Move::Account, "a session's first recall");
                }
                seen_targets += 1;
                assert!(r.query.contains(&display(&r.target)), "{}", r.query);
                r.request(session_id(&tm.name, s.n))
                    .expect("valid request")
                    .validate()
                    .expect("valid");
            }
        }
    }
    assert_eq!(budgets.keys().copied().collect::<Vec<_>>(), [1_024, 4_096]);
    let share = |n: u64| n * 100 / total;
    assert!((75..=85).contains(&share(budgets[&1_024])), "{budgets:?}");
    assert!(
        (45..=55).contains(&share(filtered)),
        "{filtered} of {total}"
    );
    // Median 2 s, 0.5-10 s (G30).
    assert!(
        (1_900..=2_200).contains(&tm.realised.think_ms_p50),
        "{:?}",
        tm.realised
    );
}

/// What tracegen reports must be what the trace contains, recomputed here independently.
#[test]
fn realised_rates_are_measured_on_the_trace() {
    let (m, r) = rows(Scale::Small, 42);
    let index = DatasetIndex::build(&m, r.clone()).expect("index");
    let (steps, tm) = build(&m, r, profile("medium").unwrap(), 1).expect("build");
    let sessions = memharness::trace::group_sessions(steps).unwrap();
    let (mut within, mut n) = (0u64, 0u64);
    let (mut nb, mut after_first) = (0u64, 0u64);
    for s in &sessions {
        let ti = &index
            .tenants
            .iter()
            .find(|(t, _)| *t == s.tenant)
            .unwrap()
            .1;
        let rs: Vec<_> = s
            .steps
            .iter()
            .filter_map(|st| match &st.action {
                Action::Recall(r) => Some(r),
                _ => None,
            })
            .collect();
        for (i, r) in rs.iter().enumerate() {
            n += 1;
            if rs[..i].iter().any(|e| e.same_question(r)) {
                within += 1;
            }
            if i > 0 {
                after_first += 1;
                if ti.co_mentioned(&rs[i - 1].target, &r.target) {
                    nb += 1;
                }
            }
        }
    }
    let bp = |a: u64, b: u64| (a * 10_000 + b / 2) / b;
    assert_eq!(tm.realised.repeat_within_session_bp, bp(within, n));
    assert_eq!(tm.realised.neighbour_moves_bp, bp(nb, after_first));
    assert_eq!(n, tm.counts.recalls);
}

/// A sanity check of the generator, not a tuning target (G30: profiles are never tuned):
/// more locality gives more exact repeats and more neighbour moves.
#[test]
fn locality_rises_from_uniform_to_high() {
    let rates: Vec<(String, u64, u64)> = PROFILES
        .iter()
        .map(|p| {
            let (_, m) = trace(Scale::Small, &p.name, 1);
            (
                p.name.to_string(),
                m.realised.repeat_within_session_bp,
                m.realised.neighbour_moves_bp,
            )
        })
        .collect();
    for w in rates.windows(2) {
        assert!(w[0].1 < w[1].1, "repeats: {rates:?}");
        assert!(w[0].2 < w[1].2, "neighbour moves: {rates:?}");
    }
    // Uniform has no locality to speak of: caching should barely help there.
    assert!(rates[0].1 < 100 && rates[0].2 < 300, "{rates:?}");
}

#[test]
fn remembers_mention_only_dataset_entities_and_carry_the_trace_prefix() {
    let (m, r) = rows(Scale::Small, 42);
    let mut known: BTreeSet<(String, EntityId)> = BTreeSet::new();
    let mut dataset_words = BTreeSet::new();
    for row in &r {
        for e in &row.entities {
            known.insert((row.tenant.to_string(), e.clone()));
        }
        for w in row.text.split(|c: char| !c.is_ascii_alphanumeric()) {
            dataset_words.insert(w.to_ascii_lowercase());
        }
    }
    let last_as_of = r.iter().map(|row| row.as_of).max().unwrap();
    assert!(last_as_of.unix_timestamp() < EPOCH_START + SPAN_SECS + 86_400);
    for p in &PROFILES {
        let (steps, tm) = build(&m, r.clone(), p, 1).expect("build");
        let prefix = purge_prefix(&tm.name);
        let mut uniques = BTreeSet::new();
        let mut keys = BTreeSet::new();
        for s in &steps {
            let Action::Remember(rem) = &s.action else {
                continue;
            };
            let f = &rem.fact;
            for e in &f.entities {
                assert!(
                    known.contains(&(s.tenant.to_string(), e.clone())),
                    "{}: {e} is not in {}",
                    p.name,
                    s.tenant
                );
            }
            assert!(f.entities[0].as_str().starts_with("account:"));
            let key = f.idempotency_key.clone().expect("key");
            assert_eq!(key, format!("{prefix}{}:{}", s.session, s.step));
            assert!(keys.insert(key));
            assert!(f.as_of.expect("as_of") > last_as_of);
            assert_eq!(f.labels.len(), 1);
            f.validate().expect("valid fact");
            let unique = f.text.rsplit("Ref ").next().unwrap().trim_end_matches('.');
            assert!(unique.starts_with("qy") && unique.len() == 8, "{unique}");
            assert!(
                !dataset_words.contains(unique),
                "{unique} occurs in the dataset"
            );
            assert!(uniques.insert(unique.to_owned()), "{unique} twice");
        }
        assert_eq!(keys.len() as u64, tm.counts.remembers);
    }
}

/// Questions are built from the words the dataset uses for their target, so text search
/// finds the target's memories. The joining words of a display name ("at", "the") need
/// only occur somewhere in the dataset: a person mentioned only as a reporter ("reported by
/// Ada") has no "at" in their memories.
#[test]
fn every_display_name_is_made_of_words_its_memories_use() {
    let (_, r) = rows(Scale::Small, 42);
    let mut words: BTreeMap<(String, EntityId), BTreeSet<String>> = BTreeMap::new();
    for row in &r {
        let ws: Vec<String> = row
            .text
            .split(|c: char| c.is_whitespace() || c == ',' || c == ':' || c == '.')
            .filter(|w| !w.is_empty())
            .map(str::to_ascii_lowercase)
            .collect();
        for e in &row.entities {
            words
                .entry((row.tenant.to_string(), e.clone()))
                .or_default()
                .extend(ws.iter().cloned());
        }
    }
    assert!(words.len() > 1_000);
    let everywhere: BTreeSet<&String> = words.values().flatten().collect();
    for joining in ["at", "the"] {
        assert!(everywhere.contains(&joining.to_owned()));
    }
    for ((t, e), ws) in &words {
        for w in display(e).split(' ').filter(|w| !["at", "the"].contains(w)) {
            assert!(
                ws.contains(&w.to_ascii_lowercase()),
                "{t} {e}: {w:?} of {:?} is in none of its memories",
                display(e)
            );
        }
    }
}

/// Every question of the `tiny` traces finds something on the memory backend loaded with
/// the dataset, and a filtered question finds memories about its target.
#[tokio::test]
async fn every_question_finds_memories_about_its_target() {
    let (m, r) = rows(Scale::Tiny, 1);
    let b = MemoryBackend::new();
    for row in &r {
        b.write(&row.tenant, &row.fact(&m.name))
            .await
            .expect("write");
    }
    for p in &PROFILES {
        let (steps, tm) = build(&m, r.clone(), p, 1).expect("build");
        for (s, rc) in recalls(&steps) {
            let q = rc.request(session_id(&tm.name, s.session)).unwrap();
            let res = b
                .query_batch(&s.tenant, &[q.backend_query()])
                .await
                .expect("query");
            let items = &res[0].items;
            assert!(!items.is_empty(), "{}: nothing for {:?}", p.name, rc.query);
            if !rc.filters.entity_ids.is_empty() {
                assert!(
                    items.iter().all(|i| i.entities.contains(&rc.target)),
                    "{}: {:?}",
                    p.name,
                    rc.query
                );
            }
        }
    }
}

#[test]
fn names_are_safe_in_keys_and_ids() {
    for p in &PROFILES {
        let n = trace_name("small-s42-v1", p, 1);
        assert_eq!(n, format!("small-s42-v1.{}-s1-v1", p.name));
        assert!(
            n.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-'),
            "{n}"
        );
        assert_eq!(purge_prefix(&n), format!("trace:{n}:"));
        let _ = session_id(&n, 299);
    }
    assert!(profile("nope").is_none());
    assert!(
        model(Scale::Medium).is_err(),
        "no medium trace size is decided yet"
    );
}

#[test]
fn steps_round_trip_through_json() {
    let (steps, _) = trace(Scale::Tiny, "high", 1);
    for s in &steps {
        let json = serde_json::to_string(s).unwrap();
        let back: Step = serde_json::from_str(&json).unwrap();
        assert_eq!(&back, s, "{json}");
    }
    let first = serde_json::to_value(&steps[0]).unwrap();
    assert_eq!(first["kind"], "recall");
    assert_eq!(first["move"], "account");
}

/// A temporary directory, removed on drop.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    static N: AtomicU32 = AtomicU32::new(0);
    let root = std::env::temp_dir().join(format!(
        "memharness-trace-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&root);
    Scratch(root)
}

#[test]
fn trace_files_open_only_when_they_match() {
    let tmp = scratch();
    let (ddir, _) = write_dataset(&tmp.0.join("datasets"), Scale::Tiny, 1).expect("datagen");
    let ds = Dataset::open(&ddir).unwrap();
    let troot = tmp.0.join("traces");
    let (dir, m) = write_trace(&troot, &ds, profile("medium").unwrap(), 1).expect("tracegen");
    assert_eq!(dir, troot.join("tiny-s1-v1.medium-s1-v1"));

    let t = Trace::open(&dir).expect("open");
    assert_eq!(t.manifest(), &m);
    t.check_dataset(&ds).expect("made for this dataset");
    let (steps, _) = trace(Scale::Tiny, "medium", 1);
    assert_eq!(t.steps().unwrap(), steps);
    assert_eq!(t.sessions().unwrap().len(), 12);

    // Generating again is a no-op.
    write_trace(&troot, &ds, profile("medium").unwrap(), 1).expect("same output");

    // Another dataset: refused.
    let (other, _) = write_dataset(&tmp.0.join("datasets"), Scale::Tiny, 2).expect("datagen");
    let err = t
        .check_dataset(&Dataset::open(&other).unwrap())
        .unwrap_err();
    assert!(matches!(err, TraceError::WrongDataset { .. }), "{err}");

    // The same dataset name with another hash (e.g. a regenerated, changed dataset): refused.
    let mpath = dir.join("manifest.json");
    let mut other_hash = m.clone();
    other_hash.dataset.blake3 = "f".repeat(64);
    std::fs::write(&mpath, serde_json::to_string_pretty(&other_hash).unwrap()).unwrap();
    let err = Trace::open(&dir)
        .expect("the steps still match")
        .check_dataset(&ds)
        .unwrap_err();
    assert!(matches!(err, TraceError::WrongDataset { .. }), "{err}");
    std::fs::write(&mpath, serde_json::to_string_pretty(&m).unwrap()).unwrap();

    // A tampered JSONL: refused.
    let rows = dir.join(TRACE_ROWS);
    let good = std::fs::read(&rows).unwrap();
    let mut bad = good.clone();
    let i = bad.iter().position(|&b| b == b'?').expect("a question");
    bad[i] = b'!';
    std::fs::write(&rows, &bad).unwrap();
    let err = Trace::open(&dir).unwrap_err();
    assert!(matches!(err, TraceError::Mismatch { .. }), "{err}");
    std::fs::remove_file(&rows).unwrap();
    let err = Trace::open(&dir).unwrap_err();
    assert!(matches!(err, TraceError::Missing { .. }), "{err}");
    assert!(err.to_string().contains("memharness tracegen"), "{err}");

    // A committed manifest that records other output is never overwritten.
    let mpath = dir.join("manifest.json");
    let mut changed = m.clone();
    changed.blake3 = "0".repeat(64);
    std::fs::write(&mpath, serde_json::to_string_pretty(&changed).unwrap()).unwrap();
    let err = write_trace(&troot, &ds, profile("medium").unwrap(), 1).unwrap_err();
    assert!(matches!(err, TraceError::WouldOverwrite { .. }), "{err}");
    assert!(!rows.exists(), "nothing written after the refusal");
    let kept: TraceManifest =
        serde_json::from_str(&std::fs::read_to_string(&mpath).unwrap()).unwrap();
    assert_eq!(kept, changed);
}
