use fjall::{Database, Error, JournalRecoveryError, KeyspaceCreateOptions, PersistMode};
use std::path::Path;
use test_log::test;

const PAGE: usize = 4_096;

fn noise(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;

    std::iter::repeat_with(|| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()[0] | 1
    })
    .take(len)
    .collect()
}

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

/// Copies the database, as it is on disk while it is open, and zeroes a page of its journal.
fn lose_page(from: &Path, to: &Path, page: usize) -> std::io::Result<()> {
    copy(from, to)?;
    let path = to.join("0.jnl");
    let mut journal = std::fs::read(&path)?;
    journal[page * PAGE..(page + 1) * PAGE].fill(0);
    std::fs::write(path, journal)
}

#[test]
fn journal_torn_last_batch_is_discarded() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(folder.path().join("db")).open()?;
    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;

    keyspace.insert("committed", "ok")?;
    db.persist(PersistMode::SyncAll)?;

    keyspace.insert("unfinished", noise(4 * PAGE))?;

    // The first page holds the committed write too, so it did reach the disk
    for page in 1..4 {
        let copy = folder.path().join(format!("lost-{page}"));
        lose_page(&folder.path().join("db"), &copy, page)?;

        for _ in 0..2 {
            let db = Database::builder(&copy).open()?;
            let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
            assert_eq!(b"ok", &*keyspace.get("committed")?.expect("should exist"));
            assert!(!keyspace.contains_key("unfinished")?);

            keyspace.insert("after", "ok")?;
        }
    }

    Ok(())
}

#[test]
fn journal_damage_before_intact_batch_is_refused() -> fjall::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(folder.path().join("db")).open()?;
    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;

    keyspace.insert("damaged", noise(4 * PAGE))?;
    db.persist(PersistMode::SyncAll)?;
    keyspace.insert("after", "ok")?;
    db.persist(PersistMode::SyncAll)?;

    for page in 0..4 {
        let copy = folder.path().join(format!("lost-{page}"));
        lose_page(&folder.path().join("db"), &copy, page)?;
        let journal = std::fs::read(copy.join("0.jnl"))?;

        // It stays refused, and nothing is cut off
        for _ in 0..2 {
            assert!(matches!(
                Database::builder(&copy).open(),
                Err(Error::JournalRecovery(
                    JournalRecoveryError::MidJournalCorruption
                )),
            ));
            assert!(journal == std::fs::read(copy.join("0.jnl"))?);
        }
    }

    Ok(())
}
