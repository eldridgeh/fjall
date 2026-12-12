//! An ingestion that fails loses nothing that was written before or after it.

use crate::{
    flush::worker::run as run_flush, worker_pool::sync_for_flush, AbstractTree, Database, Keyspace,
    KeyspaceCreateOptions, PersistMode,
};
use std::path::{Path, PathBuf};
use test_log::test;

/// Without workers, so that nothing else is flushed
pub fn open(path: &Path) -> crate::Result<(Database, Keyspace)> {
    let db = Database::builder(path).worker_threads_unchecked(0).open()?;
    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
    Ok((db, keyspace))
}

pub fn flush(db: &Database, keyspace: &Keyspace) -> crate::Result<()> {
    let synced = sync_for_flush(&db.supervisor, keyspace)?;
    run_flush(
        keyspace,
        &synced,
        &db.supervisor.write_buffer_size,
        &db.supervisor.snapshot_tracker,
    )
}

/// The highest number of the files in a folder that are named with a prefix and a number
pub fn highest(folder: &Path, prefix: &str) -> u64 {
    std::fs::read_dir(folder)
        .expect("should list folder")
        .filter_map(|dirent| {
            let name = dirent.expect("should list folder").file_name();
            name.to_str()?.strip_prefix(prefix)?.parse().ok()
        })
        .max()
        .expect("should have a file")
}

/// Takes a name, so that the tree cannot create the file that it wants to write next.
pub fn block(path: PathBuf) -> std::io::Result<PathBuf> {
    std::fs::create_dir(&path)?;
    Ok(path)
}

/// Writes and flushes more, and opens the database again as a killed process leaves it.
fn assert_keeps_all(
    folder: &Path,
    db: &Database,
    keyspace: &Keyspace,
    before: &[&str],
) -> crate::Result<()> {
    for key in ["after", "later"] {
        keyspace.insert(key, "value")?;
        keyspace.rotate_memtable()?;
        flush(db, keyspace)?;
        assert_eq!(0, keyspace.tree.sealed_memtable_count(), "{key}");
        assert!(keyspace.sealed_memtables.all().is_empty(), "{key}");
    }
    db.persist(PersistMode::SyncAll)?;

    let copy = folder.join("copy");
    crate::power_loss_test::copy(&folder.join("db"), &copy)?;
    let (_db, reopened) = open(&copy)?;

    for keyspace in [keyspace, &reopened] {
        for key in before.iter().chain(&["after", "later"]) {
            assert!(keyspace.contains_key(key)?, "{key} is gone");
        }
        assert!(!keyspace.contains_key("ingested")?);
    }
    Ok(())
}

/// The memtable with the last writes is sealed, but cannot be written to a table.
#[test]
fn flush_in_ingestion_fails() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (db, keyspace) = open(&folder.path().join("db"))?;
    keyspace.insert("before", "value")?;
    db.persist(PersistMode::SyncAll)?;

    let mut ingestion = keyspace.start_ingestion()?;
    ingestion.write("ingested", "value")?;

    let tables = keyspace.path().join("tables");
    let blocked = block(tables.join((highest(&tables, "") + 1).to_string()))?;
    assert!(ingestion.finish().is_err());
    std::fs::remove_dir(blocked)?;

    assert_eq!(1, keyspace.tree.sealed_memtable_count());
    assert_eq!(1, keyspace.sealed_memtables.all().len());

    assert_keeps_all(folder.path(), &db, &keyspace, &["before"])
}

/// The memtables are flushed, but then the ingested table cannot be registered.
#[test]
fn ingestion_fails_after_its_flush() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (db, keyspace) = open(&folder.path().join("db"))?;
    keyspace.insert("sealed", "value")?;
    keyspace.rotate_memtable()?;
    keyspace.insert("before", "value")?;
    db.persist(PersistMode::SyncAll)?;

    let mut ingestion = keyspace.start_ingestion()?;
    ingestion.write("ingested", "value")?;

    // The flush makes the next version of the tree, and the ingestion the one after that
    let next = highest(keyspace.path(), "v") + 2;
    let blocked = block(keyspace.path().join(format!("v{next}")))?;
    assert!(ingestion.finish().is_err());
    std::fs::remove_dir(blocked)?;

    assert_eq!(0, keyspace.tree.sealed_memtable_count());
    assert!(keyspace.sealed_memtables.all().is_empty());

    assert_keeps_all(folder.path(), &db, &keyspace, &["sealed", "before"])
}

/// If anything seals a memtable without the list, nothing is flushed until that is resolved.
#[test]
fn unknown_sealed_memtable_stops_flushes() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (db, keyspace) = open(&folder.path().join("db"))?;
    keyspace.insert("unknown", "value")?;
    keyspace.tree.rotate_memtable();
    keyspace.insert("after", "value")?;
    keyspace.rotate_memtable()?;

    for _ in 0..2 {
        assert!(matches!(
            flush(&db, &keyspace),
            Err(crate::Error::Unrecoverable),
        ));
        assert_eq!(2, keyspace.tree.sealed_memtable_count());
        assert_eq!(0, keyspace.tree.table_count());
    }
    Ok(())
}

#[test]
fn empty_ingestion_does_nothing() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let (_db, keyspace) = open(&folder.path().join("db"))?;
    keyspace.insert("key", "value")?;
    keyspace.start_ingestion()?.finish()?;
    assert_eq!(0, keyspace.tree.table_count());
    assert!(keyspace.contains_key("key")?);
    Ok(())
}

/// What is ingested is not in the journal, so replaying a clear from before it must not remove it.
#[test]
fn ingestion_after_clear_stays() -> crate::Result<()> {
    for seal_journal in [false, true] {
        for flush_before in [false, true] {
            let what = format!("sealed journal: {seal_journal}, flushed before: {flush_before}");
            let folder = tempfile::tempdir()?;
            let path = folder.path().join("db");
            {
                let (db, keyspace) = open(&path)?;
                keyspace.insert("cleared", "value")?;
                if flush_before {
                    keyspace.rotate_memtable()?;
                    flush(&db, &keyspace)?;
                }
                keyspace.clear()?;

                let mut ingestion = keyspace.start_ingestion()?;
                ingestion.write("ingested", "value")?;
                ingestion.finish()?;

                if seal_journal {
                    db.supervisor.journal.get_writer()?.rotate()?;
                }
                keyspace.insert("after", "value")?;
            }

            for _ in 0..3 {
                let (_db, keyspace) = open(&path)?;
                assert!(!keyspace.contains_key("cleared")?, "{what}");
                assert!(keyspace.contains_key("ingested")?, "{what}");
                assert!(keyspace.contains_key("after")?, "{what}");
                assert_eq!(2, keyspace.len()?, "{what}");
            }
        }
    }
    Ok(())
}

/// The process stopped between the journal and the tree, so the clear still has to happen.
#[test]
fn unfinished_clear_is_replayed() -> crate::Result<()> {
    for seal_journal in [false, true] {
        let folder = tempfile::tempdir()?;
        let path = folder.path().join("db");
        {
            let (db, keyspace) = open(&path)?;
            keyspace.insert("flushed", "value")?;
            keyspace.rotate_memtable()?;
            flush(&db, &keyspace)?;
            keyspace.insert("in memory", "value")?;

            let mut journal_writer = db.supervisor.journal.get_writer()?;
            journal_writer.write_clear(keyspace.id(), db.supervisor.seqno.next())?;
            if seal_journal {
                journal_writer.rotate()?;
            }
        }

        for _ in 0..2 {
            let (_db, keyspace) = open(&path)?;
            assert!(keyspace.is_empty()?, "sealed journal: {seal_journal}");
        }
    }
    Ok(())
}
