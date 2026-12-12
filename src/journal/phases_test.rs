//! Temporary: where the creation and the deletion of a keyspace spend their time.
//!
//! Beside a thread that syncs the same database, another one, or only a file. With the last two,
//! nothing is shared but the disk, so a wait for a lock would make the first one slower than them.

use crate::{step, Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Write,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

const ROUNDS: usize = 6;
const DELETIONS: usize = 8;

#[derive(Default)]
struct Times(BTreeMap<String, Vec<Duration>>);

impl Times {
    fn add(&mut self, what: impl Into<String>, time: Duration) {
        self.0.entry(what.into()).or_default().push(time);
    }

    fn print(&mut self, place: &str, beside: &str) {
        for (what, times) in &mut self.0 {
            times.sort_unstable();
            eprintln!(
                "PHASE {place} | {beside} | {what} | median {:?} | 90% {:?} | longest {:?} | n {}",
                times[times.len() / 2],
                times[times.len() * 9 / 10],
                times[times.len() - 1],
                times.len(),
            );
        }
    }
}

/// Adds how long everything took since `start`, with the marks in between.
fn add_marks(times: &mut Times, what: &str, start: Instant) {
    let end = Instant::now();
    let mut last = start;
    for (phase, at) in step::MARKS.take() {
        times.add(format!("{what}: {phase}"), at - last);
        last = at;
    }
    times.add(format!("{what}: rest"), end - last);
    times.add(format!("{what}: ALL"), end - start);
}

fn create_and_delete(
    db: &Database,
    probe: &mut File,
    times: &mut Times,
    i: usize,
) -> crate::Result<()> {
    step::MARKS.take();
    let start = Instant::now();
    let keyspace = db.keyspace(&format!("deleted-{i}"), KeyspaceCreateOptions::default)?;
    add_marks(times, "create", start);

    let start = Instant::now();
    db.delete_keyspace(keyspace)?;
    add_marks(times, "delete", start);

    for _ in 0..3 {
        probe.write_all(&[1; 200])?;
        let start = Instant::now();
        probe.sync_all()?;
        times.add("one sync of another file", start.elapsed());
    }
    Ok(())
}

fn sync_database(stop: &AtomicBool, db: &Database, keyspace: &Keyspace, times: &mut Times) {
    while !stop.load(Ordering::Acquire) {
        keyspace.insert("key", "value").expect("should write");
        let start = Instant::now();
        db.persist(PersistMode::SyncAll).expect("should sync");
        times.add("a sync of the loop", start.elapsed());
    }
}

fn sync_file(stop: &AtomicBool, file: &mut File, times: &mut Times) {
    while !stop.load(Ordering::Acquire) {
        file.write_all(&[1; 200]).expect("should write");
        let start = Instant::now();
        file.sync_all().expect("should sync");
        times.add("a sync of the loop", start.elapsed());
    }
}

fn measure(place: &str, folder: &Path) -> crate::Result<()> {
    const BESIDE: [&str; 4] = ["nothing", "the same database", "another database", "a file"];

    let db = Database::builder(folder.join("db")).open()?;
    let busy = db.keyspace("busy", KeyspaceCreateOptions::default)?;
    let other_db = Database::builder(folder.join("other")).open()?;
    let other = other_db.keyspace("busy", KeyspaceCreateOptions::default)?;
    let mut probe = File::create(folder.join("probe"))?;
    let mut file = File::create(folder.join("file"))?;

    let mut all: [Times; 4] = Default::default();
    for round in 0..ROUNDS {
        for at in 0..4 {
            let at = (at + round) % 4;
            let times = &mut all[at];
            let stop = AtomicBool::new(false);

            std::thread::scope(|scope| -> crate::Result<()> {
                let of_loop = scope.spawn(|| {
                    let mut times = Times::default();
                    match at {
                        0 => {}
                        1 => sync_database(&stop, &db, &busy, &mut times),
                        2 => sync_database(&stop, &other_db, &other, &mut times),
                        _ => sync_file(&stop, &mut file, &mut times),
                    }
                    times
                });
                std::thread::sleep(Duration::from_millis(20));
                let result =
                    (0..DELETIONS).try_for_each(|i| create_and_delete(&db, &mut probe, times, i));
                stop.store(true, Ordering::Release);
                for (what, more) in of_loop.join().expect("should not panic").0 {
                    times.0.entry(what).or_default().extend(more);
                }
                result
            })?;
        }
    }
    for (beside, times) in BESIDE.into_iter().zip(&mut all) {
        times.print(place, beside);
    }
    Ok(())
}

#[test]
#[ignore = "only measures"]
fn phases() -> crate::Result<()> {
    let temp = tempfile::tempdir()?;
    eprintln!("temp is {}", temp.path().display());
    measure("temp", temp.path())?;

    let here = tempfile::tempdir_in("target")?;
    eprintln!(
        "target is {}",
        std::fs::canonicalize(here.path())?.display()
    );
    measure("target", here.path())
}
