//! Temporary: what the parts of the slower tests take. Runs in the version before too.

use fjall::{Database, KeyspaceCreateOptions, PersistMode};
use std::time::{Duration, Instant};

fn report(what: &str, mut samples: Vec<Duration>) {
    let sum = samples.iter().sum::<Duration>();
    samples.sort_unstable();
    eprintln!(
        "PART {what}: mean {:.2?}, median {:.2?}, 90% {:.2?}, longest {:.2?}, sum {sum:.2?} of {}",
        sum / samples.len() as u32,
        samples[samples.len() / 2],
        samples[samples.len() * 9 / 10],
        samples[samples.len() - 1],
        samples.len(),
    );
}

#[test]
#[ignore = "temporary"]
fn parts() {
    for (what, memtable) in [
        ("insert, no flushes", 64_000_000),
        ("insert, flushes", 128_000),
    ] {
        let folder = tempfile::tempdir().expect("folder");
        let db = Database::builder(&folder).open().expect("open");
        let keyspace = db
            .keyspace("default", || {
                KeyspaceCreateOptions::default().max_memtable_size(memtable)
            })
            .expect("keyspace");
        let begun = Instant::now();
        for x in 0..100_000_u64 {
            keyspace
                .insert(x.to_be_bytes(), x.to_be_bytes())
                .expect("insert");
        }
        eprintln!("PART {what}: {:.2?} each", begun.elapsed() / 100_000);
    }

    let folder = tempfile::tempdir().expect("folder");
    let db = Database::builder(&folder).open().expect("open");
    let keep = db
        .keyspace("keep", KeyspaceCreateOptions::default)
        .expect("keyspace");
    let [mut creations, mut deletions, mut drops, mut syncs] = [vec![], vec![], vec![], vec![]];
    for _ in 0..300 {
        let begun = Instant::now();
        let keyspace = db
            .keyspace("churn", KeyspaceCreateOptions::default)
            .expect("keyspace");
        creations.push(begun.elapsed());
        keyspace.insert("a", "a").expect("insert");

        let begun = Instant::now();
        db.delete_keyspace(keyspace.clone()).expect("delete");
        deletions.push(begun.elapsed());

        let begun = Instant::now();
        drop(keyspace);
        drops.push(begun.elapsed());

        // What a deletion syncs now: a journal with one small batch that is not synced
        keep.insert("a", "a").expect("insert");
        let begun = Instant::now();
        db.persist(PersistMode::SyncAll).expect("sync");
        syncs.push(begun.elapsed());
    }
    report("creation", creations);
    report("deletion", deletions);
    report("drop", drops);
    report("sync of the journal", syncs);
}
