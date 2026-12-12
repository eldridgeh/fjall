//! Journals are compatible with releases that do not write batch guards, in both directions.
//!
//! This is tested with 3.1.13. 3.0.0 and 3.0.1 do not know the marker that a clear writes, and cut
//! off a journal there, no matter which release wrote it.

use fjall::{Database, Error, KeyspaceCreateOptions, PersistMode};
use std::path::Path;
use test_log::test;

const LARGE: usize = 20_000;

/// Copies a journal without most of the 64 MiB that it is preallocated with, which no test needs.
fn copy_journal(from: &Path, to: &Path) -> std::io::Result<()> {
    const ZEROS: [u8; 4_096] = [0; 4_096];

    let mut journal = std::fs::read(from)?;
    let used = journal
        .chunks(ZEROS.len())
        .rposition(|page| page != &ZEROS[..page.len()])
        .map_or(0, |page| page + 1);
    journal.truncate((used + 2) * ZEROS.len());
    std::fs::write(to, journal)
}

fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for dirent in std::fs::read_dir(from)? {
        let dirent = dirent?;
        let target = to.join(dirent.file_name());
        if dirent.file_type()?.is_dir() {
            copy(&dirent.path(), &target)?;
        } else if dirent.file_name() == "lock" {
            // Cannot be read while it is locked on Windows
            std::fs::File::create(target)?;
        } else if target.extension().is_some_and(|ext| ext == "jnl") {
            copy_journal(&dirent.path(), &target)?;
        } else {
            std::fs::copy(dirent.path(), target)?;
        }
    }
    Ok(())
}

/// The same steps for both versions, which have different types.
macro_rules! steps {
    ($module:ident, $fjall:ident) => {
        mod $module {
            use super::LARGE;
            use $fjall::{Database, KeyspaceCreateOptions, PersistMode};

            pub fn write(db: &Database, round: u8) -> $fjall::Result<()> {
                let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
                let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
                let cleared = db.keyspace("cleared", KeyspaceCreateOptions::default)?;

                for i in 0..10u8 {
                    let mut batch = db.batch();
                    batch.insert(&a, [round, i], [round, i]);
                    batch.insert(&b, [round, i], vec![i; LARGE]);
                    batch.remove(&a, [round, i.wrapping_sub(1)]);
                    batch.insert(&a, "last", [round, i]);
                    batch.commit()?;
                }

                cleared.insert([round], "gone")?;
                cleared.clear()?;
                cleared.insert("kept", [round])?;

                b.insert("removed", "gone")?;
                b.remove("removed")?;

                db.persist(PersistMode::SyncAll)?;

                // Not synced
                a.insert([round, u8::MAX], "unsynced")
            }

            pub fn check(db: &Database, rounds: u8) -> $fjall::Result<()> {
                assert_eq!(3, db.keyspace_count());
                let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
                let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
                let cleared = db.keyspace("cleared", KeyspaceCreateOptions::default)?;

                for round in 0..rounds {
                    for i in 0..10u8 {
                        let value = a.get([round, i])?;
                        if i == 9 {
                            assert_eq!(Some(&[round, i][..]), value.as_deref());
                        } else {
                            assert!(value.is_none());
                        }
                        assert_eq!(Some(&vec![i; LARGE][..]), b.get([round, i])?.as_deref());
                    }
                    assert_eq!(Some(&b"unsynced"[..]), a.get([round, u8::MAX])?.as_deref());
                }

                let round = rounds - 1;
                assert_eq!(Some(&[round, 9][..]), a.get("last")?.as_deref());
                assert_eq!(usize::from(rounds) * 2 + 1, a.len()?);
                assert_eq!(usize::from(rounds) * 10, b.len()?);
                assert_eq!(1, cleared.len()?);
                assert_eq!(Some(&[round][..]), cleared.get("kept")?.as_deref());
                Ok(())
            }
        }
    };
}

steps!(current, fjall);
steps!(released, fjall_3_1_13);

/// Both versions take turns on one database. Each opens it as the other one left it, once
/// closed and once as it was on disk while it was open.
fn take_turns(current_first: bool) {
    let folder = tempfile::tempdir().expect("should create folder");
    let mut path = folder.path().join("0");

    for round in 0..6u8 {
        let next = folder.path().join(format!("{}", round + 1));

        if (round % 2 == 0) == current_first {
            let db = Database::builder(&path).open().expect("should open");
            if round > 0 {
                current::check(&db, round).expect("should read");
            }
            current::write(&db, round).expect("should write");
            current::check(&db, round + 1).expect("should read");
            if round % 4 < 2 {
                copy(&path, &next).expect("should copy");
                path = next;
            }
        } else {
            let db = fjall_3_1_13::Database::builder(&path)
                .open()
                .expect("should open");
            if round > 0 {
                released::check(&db, round).expect("should read");
            }
            released::write(&db, round).expect("should write");
            released::check(&db, round + 1).expect("should read");
            if round % 4 < 2 {
                copy(&path, &next).expect("should copy");
                path = next;
            }
        }
    }

    let db = Database::builder(&path).open().expect("should open");
    current::check(&db, 6).expect("should read");
    drop(db);

    let db = fjall_3_1_13::Database::builder(&path)
        .open()
        .expect("should open");
    released::check(&db, 6).expect("should read");
}

#[test]
fn journal_released_then_current() {
    take_turns(false);
}

#[test]
fn journal_current_then_released() {
    take_turns(true);
}

/// Bytes that do not compress, so that a journal fills up.
fn noise(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;

    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    })
    .take(len.div_ceil(8))
    .flatten()
    .collect()
}

/// Fills more than one journal. The keyspace "small" is not flushed, so no journal is evicted.
macro_rules! fill_journals {
    ($fjall:ident, $path:expr) => {{
        let db = $fjall::Database::builder($path)
            .open()
            .expect("should open");
        let small = db
            .keyspace("small", $fjall::KeyspaceCreateOptions::default)
            .expect("should open keyspace");
        let large = db
            .keyspace("large", || {
                $fjall::KeyspaceCreateOptions::default().max_memtable_size(8_000_000)
            })
            .expect("should open keyspace");

        let value = noise(4_000_000);
        for i in 0..20u8 {
            let mut batch = db.batch();
            batch.insert(&small, [i], [i]);
            batch.insert(&large, [i], value.clone());
            batch.commit().expect("should commit");
        }
        db.persist($fjall::PersistMode::SyncAll)
            .expect("should sync");
        large.rotate_memtable_and_wait().expect("should flush");

        // The last flush seals the journal, because there is more than 64 MB in it. In 3.1.13 it
        // may not have done so yet: if another flush took its memtable along, nothing waits for it.
        let start = std::time::Instant::now();
        while db.journal_count() == 1 {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(10),
                "should have a sealed journal",
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }};
}

macro_rules! check_journals {
    ($fjall:ident, $path:expr) => {{
        let db = $fjall::Database::builder($path)
            .open()
            .expect("should open");
        let small = db
            .keyspace("small", $fjall::KeyspaceCreateOptions::default)
            .expect("should open keyspace");
        let large = db
            .keyspace("large", $fjall::KeyspaceCreateOptions::default)
            .expect("should open keyspace");

        for i in 0..20u8 {
            assert_eq!(
                Some(&[i][..]),
                small.get([i]).expect("should read").as_deref()
            );
            assert_eq!(Some(4_000_000), large.size_of([i]).expect("should read"),);
        }
    }};
}

#[test]
fn sealed_journals_released_then_current() {
    let folder = tempfile::tempdir().expect("should create folder");
    fill_journals!(fjall_3_1_13, folder.path());
    check_journals!(fjall, folder.path());
}

#[test]
fn sealed_journals_current_then_released() {
    let folder = tempfile::tempdir().expect("should create folder");
    fill_journals!(fjall, folder.path());
    check_journals!(fjall_3_1_13, folder.path());
}

/// Bytes that recovery discards are kept in a folder next to the journals. The released version
/// ignores it, and leaves it alone.
#[test]
fn released_ignores_discarded_journal_tails() -> fjall::Result<()> {
    const PAGE: usize = 4_096;

    let folder = tempfile::tempdir()?;
    let damaged = folder.path().join("damaged");

    {
        let path = folder.path().join("db");
        let db = Database::builder(&path).open()?;
        let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
        keyspace.insert("synced", "ok")?;
        db.persist(PersistMode::SyncAll)?;
        keyspace.insert("torn", noise(4 * PAGE))?;
        copy(&path, &damaged)?;

        let mut journal = std::fs::read(damaged.join("0.jnl"))?;
        journal[2 * PAGE..3 * PAGE].fill(0);
        std::fs::write(damaged.join("0.jnl"), journal)?;
    }

    let copies = || -> std::io::Result<Vec<Vec<u8>>> {
        std::fs::read_dir(damaged.join("discarded-journal-tails"))?
            .map(|dirent| std::fs::read(dirent?.path()))
            .collect()
    };

    {
        let db = Database::builder(&damaged).open()?;
        let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert!(keyspace.contains_key("synced")?);
        assert!(!keyspace.contains_key("torn")?);
    }
    let kept = copies()?;
    assert_eq!(1, kept.len());

    {
        let db = fjall_3_1_13::Database::builder(&damaged)
            .open()
            .expect("should open");
        let keyspace = db
            .keyspace("default", fjall_3_1_13::KeyspaceCreateOptions::default)
            .expect("should open keyspace");
        assert!(keyspace.contains_key("synced").expect("should read"));
        assert!(!keyspace.contains_key("torn").expect("should read"));
        keyspace.insert("released", "ok").expect("should write");
    }
    assert!(kept == copies()?);

    let db = Database::builder(&damaged).open()?;
    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
    assert!(keyspace.contains_key("synced")?);
    assert!(keyspace.contains_key("released")?);
    assert!(kept == copies()?);
    Ok(())
}

/// In eight tests, because every bit needs a database to open.
#[test]
fn journal_start_marker_is_checked_1() -> fjall::Result<()> {
    check_start_markers(0)
}

#[test]
fn journal_start_marker_is_checked_2() -> fjall::Result<()> {
    check_start_markers(1)
}

#[test]
fn journal_start_marker_is_checked_3() -> fjall::Result<()> {
    check_start_markers(2)
}

#[test]
fn journal_start_marker_is_checked_4() -> fjall::Result<()> {
    check_start_markers(3)
}

#[test]
fn journal_start_marker_is_checked_5() -> fjall::Result<()> {
    check_start_markers(4)
}

#[test]
fn journal_start_marker_is_checked_6() -> fjall::Result<()> {
    check_start_markers(5)
}

#[test]
fn journal_start_marker_is_checked_7() -> fjall::Result<()> {
    check_start_markers(6)
}

#[test]
fn journal_start_marker_is_checked_8() -> fjall::Result<()> {
    check_start_markers(7)
}

/// A damaged start marker is never replayed, see upstream issue 364.
fn check_start_markers(part: usize) -> fjall::Result<()> {
    const START_BYTES: usize = 13;

    let folder = tempfile::tempdir()?;
    let path = folder.path().join("db").join("0.jnl");
    let mut starts = vec![];

    {
        let db = Database::builder(folder.path().join("db")).open()?;
        let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;

        for i in 0..3u8 {
            // The batch is written after everything that is not zero
            let journal = std::fs::read(&path)?;
            starts.push(journal.iter().rposition(|x| *x != 0).map_or(0, |x| x + 1));

            keyspace.insert("last", [i])?;
            db.persist(PersistMode::SyncAll)?;
        }
    }

    // It is refused every time, and stays as it is, so one copy is enough
    let damaged = folder.path().join("damaged");
    copy(&folder.path().join("db"), &damaged)?;
    let path = damaged.join("0.jnl");
    let journal = std::fs::read(&path)?;
    let mut case = 0;

    for start in starts {
        for at in start..start + START_BYTES {
            for bit in 0..8 {
                case += 1;
                if case % 8 != part {
                    continue;
                }

                let mut journal = journal.clone();
                journal[at] ^= 1 << bit;
                std::fs::write(&path, &journal)?;

                assert!(
                    matches!(
                        Database::builder(&damaged).open(),
                        Err(Error::JournalRecovery(_)),
                    ),
                    "bit {bit} of byte {at}",
                );
                assert!(journal == std::fs::read(&path)?);
            }
        }
    }

    Ok(())
}
