//! G32: the purge guard, and purging a trace's writes from S3 over an in-memory store. The
//! same purge runs against Neo4j and SeaweedFS in `tests/live.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use adapters::{PurgeError, PurgeGuard, S3Backend, StoredCounts};
use baid_core::{Backend, Fact, TenantId};
use futures::TryStreamExt;
use memharness::datagen::{generate, write_rows, Scale};
use memharness::dataset::Row;
use memharness::trace::{purge_prefix, Action};
use memharness::tracegen::{build, profile};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

fn tenant(s: &str) -> TenantId {
    TenantId::new(s).expect("valid tenant")
}

fn dataset_tenants() -> Vec<TenantId> {
    vec![tenant("small-s42-v1-0"), tenant("small-s42-v1-1")]
}

const PREFIX: &str = "trace:small-s42-v1.medium-s1-v1:";

#[test]
fn the_guard_accepts_a_trace_prefix_and_the_dataset_tenants() {
    let g = PurgeGuard::new(PREFIX, &dataset_tenants()).expect("valid");
    assert_eq!(g.prefix(), PREFIX);
    for t in dataset_tenants() {
        g.admit(&t).expect("a dataset tenant");
    }
    assert!(g.owns(Some("trace:small-s42-v1.medium-s1-v1:12:3")));
    assert!(!g.owns(Some("trace:small-s42-v1.medium-s1-v10:12:3")));
    assert!(!g.owns(Some("load:small-s42-v1:7")));
    assert!(!g.owns(None));
    PurgeGuard::new("trace:a:", &[tenant("tiny-s1-v1-0")]).expect("shortest valid");
}

#[test]
fn the_guard_refuses_anything_but_a_trace_prefix() {
    for bad in [
        "",
        "trace:",
        "trace::",
        "trace:abc",
        "trace:abc:x",
        "trace:a:b:",
        "trace:ABC:",
        "trace:a b:",
        "trace:a/b:",
        "load:small-s42-v1:",
        "load:",
        "xtrace:a:",
        " trace:a:",
        "Trace:a:",
    ] {
        let r = PurgeGuard::new(bad, &dataset_tenants());
        assert!(matches!(r, Err(PurgeError::Refused(_))), "{bad:?} accepted");
    }
}

#[test]
fn the_guard_refuses_tenants_outside_the_dataset_pattern() {
    for bad in [
        "acme",
        "small-s42-v1",
        "small-s42-v1-",
        "small-s42-v1-0-1",
        "huge-s42-v1-0",
        "small-sx-v1-0",
        "small-s-v1-0",
        "small-s42-v-0",
        "small-s42-1-0",
        "small_s42_v1_0",
        "SMALL-s42-v1-0",
        "small-s42-v1-a",
    ] {
        let mut ts = dataset_tenants();
        ts.push(tenant(bad));
        let r = PurgeGuard::new(PREFIX, &ts);
        assert!(matches!(r, Err(PurgeError::Refused(_))), "{bad:?} accepted");
    }
    assert!(matches!(
        PurgeGuard::new(PREFIX, &[]),
        Err(PurgeError::Refused(_))
    ));
}

#[test]
fn the_guard_admits_only_the_manifest_tenants() {
    let g = PurgeGuard::new(PREFIX, &dataset_tenants()).unwrap();
    // Dataset-shaped, but not this dataset's.
    for other in [
        "small-s42-v1-2",
        "small-s43-v1-0",
        "small-s42-v2-0",
        "tiny-s42-v1-0",
    ] {
        assert!(
            matches!(g.admit(&tenant(other)), Err(PurgeError::Refused(_))),
            "{other} admitted"
        );
    }
    assert!(matches!(
        g.admit(&tenant("acme")),
        Err(PurgeError::Refused(_))
    ));
}

fn s3(store: Arc<object_store::memory::InMemory>) -> S3Backend {
    S3Backend::with_store(store, "bench", Duration::from_secs(5), 1_000)
}

/// Distinct entities per tenant in the dataset rows.
fn entities_per_tenant(rows: &[Row]) -> BTreeMap<TenantId, u64> {
    let mut m: BTreeMap<TenantId, BTreeSet<String>> = BTreeMap::new();
    for r in rows {
        m.entry(r.tenant.clone())
            .or_default()
            .extend(r.entities.iter().map(|e| e.to_string()));
    }
    m.into_iter().map(|(t, s)| (t, s.len() as u64)).collect()
}

/// Loads `tiny-s1-v1` and the remembers of its `medium` trace into S3, plus an orphan: a
/// second item for one trace key, left behind as a failed write and its retry would leave
/// it (the first item's idempotency marker is gone, so the retry stored again).
#[tokio::test]
async fn s3_purge_deletes_exactly_the_trace_writes_including_orphans() {
    let manifest = write_rows(Scale::Tiny, 1, std::io::sink()).unwrap();
    let mut rows = Vec::new();
    generate(Scale::Tiny, 1, |r| {
        rows.push(r);
        Ok(())
    })
    .unwrap();
    let store = Arc::new(object_store::memory::InMemory::new());
    let b = s3(store.clone());
    for r in &rows {
        b.write(&r.tenant, &r.fact(&manifest.name)).await.unwrap();
    }
    let want: BTreeMap<TenantId, StoredCounts> = entities_per_tenant(&rows)
        .into_iter()
        .map(|(t, entities)| {
            (
                t,
                StoredCounts {
                    memories: manifest.memories_per_tenant,
                    entities,
                },
            )
        })
        .collect();
    for (t, c) in &want {
        assert_eq!(&b.counts(t).await.unwrap(), c, "{t} after the load");
    }

    let (steps, tm) = build(&manifest, rows.clone(), profile("medium").unwrap(), 1).unwrap();
    let facts: Vec<(TenantId, Fact)> = steps
        .iter()
        .filter_map(|s| match &s.action {
            Action::Remember(r) => Some((s.tenant.clone(), r.fact.clone())),
            Action::Recall(_) => None,
        })
        .collect();
    assert!(facts.len() >= 5, "{} remembers", facts.len());
    let mut acks = Vec::new();
    for (t, f) in &facts {
        acks.push(b.write(t, f).await.unwrap());
    }
    // The orphan: drop the first trace write's idempotency marker, then retry it.
    let (ot, of) = &facts[0];
    let idem = Path::from(format!("bench/{ot}/idem/"));
    let markers: Vec<_> = store.list(Some(&idem)).try_collect().await.unwrap();
    let mut dropped = 0;
    for m in markers {
        let body = store.get(&m.location).await.unwrap().bytes().await.unwrap();
        if body.as_ref() == acks[0].node.as_bytes() {
            store.delete(&m.location).await.unwrap();
            dropped += 1;
        }
    }
    assert_eq!(dropped, 1);
    let retry = b.write(ot, of).await.unwrap();
    assert_ne!(retry.node, acks[0].node, "the retry stored a second item");

    // A refused purge deletes nothing: a dataset-shaped tenant outside the manifest.
    let outside = tenant("tiny-s1-v1-9");
    b.write(&outside, of).await.unwrap();
    let g = PurgeGuard::new(&purge_prefix(&tm.name), &manifest.tenants).unwrap();
    let before = b.counts(&outside).await.unwrap();
    assert!(matches!(
        b.purge(&g, &outside).await,
        Err(PurgeError::Refused(_))
    ));
    assert_eq!(b.counts(&outside).await.unwrap(), before);

    // Another trace's guard finds nothing of this trace's.
    let other = PurgeGuard::new("trace:tiny-s1-v1.high-s1-v1:", &manifest.tenants).unwrap();
    for t in &manifest.tenants {
        assert_eq!(b.purge(&other, t).await.unwrap().deleted, 0);
    }

    let mut deleted = 0;
    for t in &manifest.tenants {
        let r = b.purge(&g, t).await.unwrap();
        assert!(r.scanned >= manifest.memories_per_tenant);
        deleted += r.deleted;
    }
    assert_eq!(
        deleted,
        facts.len() as u64 + 1,
        "every trace item and the orphan"
    );
    for (t, c) in &want {
        assert_eq!(&b.counts(t).await.unwrap(), c, "{t} after the purge");
    }
    // Nothing of the trace is left in the dataset's tenants: no items, no markers pointing at
    // deleted items. (The refused tenant above keeps its write.)
    let mut all = Vec::new();
    for t in &manifest.tenants {
        let p = Path::from(format!("bench/{t}/"));
        all.extend(store.list(Some(&p)).try_collect::<Vec<_>>().await.unwrap());
    }
    assert!(all.len() as u64 > 2 * manifest.memories_per_tenant);
    for m in &all {
        let loc = m.location.to_string();
        if loc.contains("/items/") {
            let body = store.get(&m.location).await.unwrap().bytes().await.unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(!text.contains("trace:"), "{loc} survived: {text}");
        }
    }
    let item_ids: BTreeSet<String> = all
        .iter()
        .filter_map(|m| {
            let l = m.location.to_string();
            l.contains("/items/").then(|| {
                m.location
                    .filename()
                    .unwrap()
                    .trim_end_matches(".json")
                    .to_owned()
            })
        })
        .collect();
    for m in &all {
        let l = m.location.to_string();
        if l.contains("/entities/") {
            assert!(
                item_ids.contains(m.location.filename().unwrap()),
                "marker {l} points at a deleted item"
            );
        }
    }
    // The dataset's idempotency still works: re-loading stores nothing new.
    for r in rows.iter().take(20) {
        b.write(&r.tenant, &r.fact(&manifest.name)).await.unwrap();
    }
    for (t, c) in &want {
        assert_eq!(&b.counts(t).await.unwrap(), c, "{t} after a re-load");
    }
    // Purging again is a no-op.
    for t in &manifest.tenants {
        assert_eq!(b.purge(&g, t).await.unwrap().deleted, 0);
    }
    // The next run's writes are stored again: no idempotency marker of the purged run is
    // left to answer them with a deleted item (the next measured run would write nothing).
    let mut per_tenant: BTreeMap<TenantId, u64> = BTreeMap::new();
    for (t, f) in &facts {
        let ack = b.write(t, f).await.unwrap();
        assert!(
            !acks.contains(&ack),
            "a rewrite was answered by a purged item"
        );
        *per_tenant.entry(t.clone()).or_default() += 1;
    }
    for (t, c) in &want {
        let n = per_tenant.get(t).copied().unwrap_or(0);
        assert_eq!(b.counts(t).await.unwrap().memories, c.memories + n, "{t}");
    }
    let mut deleted = 0;
    for t in &manifest.tenants {
        deleted += b.purge(&g, t).await.unwrap().deleted;
    }
    assert_eq!(deleted, facts.len() as u64);
    for (t, c) in &want {
        assert_eq!(&b.counts(t).await.unwrap(), c, "{t} after the second purge");
    }
}
