//! What recovery cuts off a journal is kept, whatever happens in between.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    discarded::{FOLDER, MAX_COPIES, MAX_LEFTOVER_COPIES},
    reader::JournalReader,
    writer::{PersistMode, Writer},
};
use crate::{
    step::{Step, STOP_AT},
    test_disk,
    test_parts::{in_parts, Part},
    Error,
};
use lsm_tree::ValueType;
use std::path::{Path, PathBuf};
use test_log::test;

/// Writes a batch that is synced and one that is not, and loses a page of the last one.
///
/// Returns the journal, and what is expected to be cut off.
fn torn_journal(path: &Path, fill: u8) -> crate::Result<(Vec<u8>, Vec<u8>)> {
    let mut writer = Writer::create_new(path)?;
    writer.write_raw(1, b"a", b"synced", ValueType::Value, 100)?;
    writer.persist(PersistMode::SyncAll)?;
    let mark = writer.pos()? as usize;
    writer.write_raw(1, b"a", &[fill; 10_000], ValueType::Value, 101)?;
    writer.persist(PersistMode::Buffer)?;
    let end = writer.pos()? as usize;
    drop(writer);

    let mut bytes = std::fs::read(path)?;
    bytes.truncate(end + 1_000);
    bytes[4_096..8_192].fill(0);
    std::fs::write(path, &bytes)?;

    let tail = bytes[mark..end].to_vec();
    Ok((bytes, tail))
}

fn recover(path: &Path) -> crate::Result<Vec<u64>> {
    JournalBatchReader::new(JournalReader::new(path)?, JournalState::Active)
        .map(|batch| batch.map(|batch| batch.seqno))
        .collect()
}

/// Names and contents of the files in the folder, oldest copy first.
fn files(folder: &Path) -> Vec<(String, Vec<u8>)> {
    let Ok(dirents) = std::fs::read_dir(folder.join(FOLDER)) else {
        return vec![];
    };
    let mut files = dirents
        .map(|dirent| {
            let path = dirent.expect("should list").path();
            let name = path
                .file_name()
                .expect("should have name")
                .to_string_lossy();
            (name.to_string(), std::fs::read(&path).expect("should read"))
        })
        .collect::<Vec<_>>();
    files.sort_by_key(|(name, _)| {
        name.split('-')
            .next()
            .and_then(|number| number.parse::<u64>().ok())
            .unwrap_or_default()
    });
    files
}

#[test]
fn discarded_tail_is_kept() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("7.jnl");
    let (bytes, tail) = torn_journal(&path, 1)?;

    for _ in 0..2 {
        assert_eq!(vec![100], recover(&path)?);

        let position = std::fs::metadata(&path)?.len();
        assert_eq!(
            vec![(format!("1-7-{position}.tail"), tail.clone())],
            files(folder.path()),
        );

        // The copy fits where it was
        let mut restored = std::fs::read(&path)?;
        restored.extend(&tail);
        assert!(bytes.starts_with(&restored));
    }
    Ok(())
}

/// Nothing is kept of a write that was cut short, because it is certain what it is.
#[test]
fn cut_off_batch_is_not_kept() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let (mut bytes, _) = torn_journal(&path, 1)?;
    bytes[4_096..].fill(0);
    std::fs::write(&path, &bytes)?;

    assert_eq!(vec![100], recover(&path)?);
    assert!(!folder.path().join(FOLDER).try_exists()?);
    Ok(())
}

in_parts!(stopped_at_every_step, check_stopped_at_every_step, 4);

/// Stopped at any step, and at the same step again and again, recovery gets to the same end.
fn check_stopped_at_every_step(mut part: Part) -> crate::Result<()> {
    test_disk::start();

    for step in [
        Step::FolderCreated,
        Step::CopyWritten,
        Step::CopySynced,
        Step::CopyNamed,
        Step::CopyDurable,
        Step::OldCopyRemoved,
        Step::JournalTruncated,
    ] {
        for stops in 1..=3 {
            if !part.has_next() {
                continue;
            }
            let folder = tempfile::tempdir()?;
            let what = format!("stopped {stops} times at {step:?}");

            // Older copies, so that one is removed
            let mut older = vec![];
            for fill in 0..MAX_COPIES as u8 {
                let path = folder.path().join(format!("{fill}.jnl"));
                older.push(torn_journal(&path, 100 + fill)?.1);
                recover(&path)?;
            }

            let path = folder.path().join("9.jnl");
            let (bytes, tail) = torn_journal(&path, 9)?;

            if step == Step::FolderCreated {
                std::fs::remove_dir_all(folder.path().join(FOLDER))?;
                older.clear();
            }

            let mut stopped = 0;
            for _ in 0..stops {
                STOP_AT.set(Some(step));
                let result = recover(&path);
                let did_stop = STOP_AT.take().is_none();
                assert_eq!(did_stop, result.is_err(), "{what}");
                stopped += u32::from(did_stop);

                // What is cut off is in the journal or in a finished copy
                let journal = std::fs::read(&path)?;
                let is_kept = files(folder.path())
                    .iter()
                    .any(|(name, copy)| name.ends_with(".tail") && *copy == tail);
                assert!(journal == bytes || is_kept, "{what}");
                assert!(files(folder.path()).len() <= MAX_COPIES + 1, "{what}");
            }
            assert!(stopped >= 1, "{what}: should have stopped");

            assert_eq!(vec![100], recover(&path)?, "{what}");

            let copies = files(folder.path());
            assert!(
                copies.iter().all(|(name, _)| name.ends_with(".tail")),
                "{what}"
            );

            let copies = copies.into_iter().map(|(_, copy)| copy).collect::<Vec<_>>();
            older.push(tail);
            let expected = older.split_off(older.len().saturating_sub(MAX_COPIES));
            assert!(expected == copies, "{what}: should have each copy once");
        }
    }
    Ok(())
}

/// Without a copy, the journal is not changed, and the database does not open.
#[test]
fn copy_fails() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let (bytes, tail) = torn_journal(&path, 1)?;

    // A file where the folder goes
    std::fs::write(folder.path().join(FOLDER), b"")?;
    for _ in 0..2 {
        assert!(matches!(recover(&path), Err(Error::Io(_))));
        assert!(bytes == std::fs::read(&path)?);
    }

    std::fs::remove_file(folder.path().join(FOLDER))?;
    assert_eq!(vec![100], recover(&path)?);
    assert_eq!(1, files(folder.path()).len());
    assert!(files(folder.path())[0].1 == tail);
    Ok(())
}

/// An old copy that cannot be removed does not matter once the new one is durable, until there are
/// too many.
#[test]
fn old_copy_cannot_be_removed() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let copies = folder.path().join(FOLDER);

    // A folder is not removed like a file
    for number in 1..=MAX_COPIES {
        std::fs::create_dir_all(copies.join(format!("{number}-0-1.tail")).join("stuck"))?;
    }

    for count in MAX_COPIES + 1..=MAX_LEFTOVER_COPIES {
        let path = folder.path().join(format!("{count}.jnl"));
        torn_journal(&path, count as u8)?;
        assert_eq!(vec![100], recover(&path)?);
        assert_eq!(count, std::fs::read_dir(&copies)?.count());
    }

    let path = folder.path().join("99.jnl");
    let (bytes, _) = torn_journal(&path, 99)?;
    for _ in 0..2 {
        assert!(matches!(recover(&path), Err(Error::Io(_))));
        assert!(bytes == std::fs::read(&path)?);
        assert_eq!(MAX_LEFTOVER_COPIES, std::fs::read_dir(&copies)?.count());
    }

    // Once they can be removed, the next open does that by itself
    for number in 1..=MAX_COPIES {
        let stuck = copies.join(format!("{number}-0-1.tail"));
        std::fs::remove_dir_all(&stuck)?;
        std::fs::write(&stuck, b"old")?;
    }
    assert_eq!(MAX_LEFTOVER_COPIES, std::fs::read_dir(&copies)?.count());
    assert_eq!(vec![100], recover(&path)?);
    assert_eq!(MAX_COPIES, std::fs::read_dir(&copies)?.count());
    assert!(std::fs::read_dir(&copies)?.all(|copy| {
        std::fs::read(copy.expect("should list folder").path()).expect("should read") != b"old"
    }));
    Ok(())
}

/// The names of old copies are gone for good once the database is open.
#[test]
fn removed_copies_stay_removed() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let copies = folder.path().join(FOLDER);
    test_disk::start();

    for id in 0..MAX_COPIES + 3 {
        let path = folder.path().join(format!("{id}.jnl"));
        torn_journal(&path, 1 + id as u8)?;
        assert_eq!(vec![100], recover(&path)?);

        // What a power loss leaves are the names from the last sync
        assert_eq!(
            test_disk::names(&copies),
            test_disk::synced_names(&copies).expect("should be synced"),
        );
        assert!(test_disk::names(&copies).len() <= MAX_COPIES);
        let database = test_disk::synced_names(folder.path()).expect("should be synced");
        assert!(database.contains(std::ffi::OsStr::new(FOLDER)));
    }
    Ok(())
}

/// The copy is on the disk before it has its name, and the journal once it is cut off.
#[test]
fn copy_and_journal_are_synced() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    test_disk::start();
    let (_, tail) = torn_journal(&path, 1)?;

    STOP_AT.set(Some(Step::CopySynced));
    assert!(recover(&path).is_err());
    assert_eq!(None, STOP_AT.take());
    let copy = folder.path().join(FOLDER).join("unfinished");
    assert!(std::fs::read(&copy)?.starts_with(&tail));
    assert_eq!(
        Some(std::fs::read(&copy)?),
        test_disk::synced_contents(&copy)
    );

    assert_eq!(vec![100], recover(&path)?);
    let journal = test_disk::synced_contents(&path).expect("should be synced");
    assert_eq!(std::fs::read(&path)?.len(), journal.len());
    Ok(())
}

/// Only copies are counted and removed.
#[test]
fn other_files_are_not_removed() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let notes: PathBuf = folder.path().join(FOLDER).join("notes.txt");
    std::fs::create_dir(folder.path().join(FOLDER))?;
    std::fs::write(&notes, b"keep")?;

    for id in 0..MAX_COPIES + 2 {
        let path = folder.path().join(format!("{id}.jnl"));
        torn_journal(&path, 1 + id as u8)?;
        recover(&path)?;
    }

    assert_eq!(b"keep", &*std::fs::read(&notes)?);
    assert_eq!(MAX_COPIES + 1, files(folder.path()).len());
    Ok(())
}
