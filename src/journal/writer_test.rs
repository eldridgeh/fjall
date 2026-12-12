//! What a journal reports and holds after a write, a sync or a rotation fails.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    reader::JournalReader,
    writer::{Fault, PersistMode, Writer},
};
use crate::Error;
use lsm_tree::ValueType;
use std::path::Path;
use test_log::test;

fn write(writer: &mut Writer, seqno: u64) -> crate::Result<usize> {
    writer.write_raw(1, b"key", &[7; 1_000], ValueType::Value, seqno)
}

fn read(path: &Path, state: JournalState) -> crate::Result<Vec<u64>> {
    JournalBatchReader::new(JournalReader::new(path)?, state)
        .map(|batch| batch.map(|batch| batch.seqno))
        .collect()
}

/// Nothing is written or reported as synced after a failure.
fn assert_stays_broken(writer: &mut Writer) {
    for _ in 0..2 {
        assert!(matches!(write(writer, 900), Err(Error::Poisoned)));
        assert!(matches!(writer.write_clear(1, 901), Err(Error::Poisoned),));
        for mode in [
            PersistMode::Buffer,
            PersistMode::SyncData,
            PersistMode::SyncAll,
        ] {
            assert!(matches!(writer.persist(mode), Err(Error::Poisoned)));
        }
        assert!(matches!(writer.rotate(), Err(Error::Poisoned)));
    }
}

#[test]
fn failed_write_is_final() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    write(&mut writer, 100)?;
    writer.persist(PersistMode::SyncAll)?;

    writer.fault = Some(Fault::Write);
    assert!(write(&mut writer, 101).is_err());
    assert_stays_broken(&mut writer);
    drop(writer);

    assert!(!folder.path().join("1.jnl").try_exists()?);
    assert_eq!(vec![100], read(&path, JournalState::Active)?);
    Ok(())
}

/// A sync that succeeds after one that failed says nothing about the pages before it.
#[test]
fn failed_sync_is_final() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    write(&mut writer, 100)?;
    writer.fault = Some(Fault::Sync);
    assert!(matches!(
        writer.persist(PersistMode::SyncAll),
        Err(Error::Io(_)),
    ));
    let end = writer.pos()?;
    assert_stays_broken(&mut writer);
    assert_eq!(end, writer.pos()?, "should not write a sync mark");
    assert!(!folder.path().join("1.jnl").try_exists()?);
    Ok(())
}

/// The batch is durable, so its sync is not reported as failed. Only what comes after it is.
#[test]
fn failed_sync_mark_does_not_fail_the_sync() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    write(&mut writer, 100)?;
    writer.persist(PersistMode::SyncAll)?;
    write(&mut writer, 101)?;
    writer.fault = Some(Fault::SyncMark);
    writer.persist(PersistMode::SyncAll)?;
    assert_eq!(None, writer.fault, "should have tried to write the mark");

    assert_stays_broken(&mut writer);
    drop(writer);

    // The half of the mark that was written is cut off
    assert_eq!(vec![100, 101], read(&path, JournalState::Active)?);
    Ok(())
}

/// How many marks and batches start in `bytes`: what the item of every guard starts with, from the
/// length of its key on.
fn guards(bytes: &[u8]) -> usize {
    let start = b"\x05\x00\x24\x00\x00\x00\x24\x00\x00\x00batch";
    bytes.windows(start.len()).filter(|x| x == start).count()
}

/// A large batch is written in parts, so some of it can be in the journal when a later part fails.
/// None of it is there after the database is opened again.
#[test]
fn failed_write_of_a_later_part_is_final() -> crate::Result<()> {
    const ITEMS: usize = 40;

    // A part is written out as soon as it has 8 KiB, so each one has 8 items of 1,000 bytes, and the
    // end marker is written alone
    for parts_before in 1..=ITEMS / 8 {
        let what = format!("{parts_before} parts before");
        let folder = tempfile::tempdir()?;

        {
            let db = crate::Database::builder(&folder)
                .worker_threads_unchecked(0)
                .open()?;
            let a = db.keyspace("a", Default::default)?;
            let b = db.keyspace("b", Default::default)?;
            a.insert("before", "ok")?;
            b.insert("before", "ok")?;
            db.persist(PersistMode::SyncAll)?;

            let (path, start) = {
                let mut writer = db.supervisor.journal.get_writer()?;
                writer.fault = Some(Fault::LaterWrite(parts_before));
                (writer.path.clone(), writer.pos()?)
            };
            let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
            for i in 0..ITEMS {
                let keyspace = if i % 2 == 0 { &a } else { &b };
                batch.insert(keyspace, format!("during {i}"), [7; 1_000]);
            }
            assert!(matches!(batch.commit(), Err(Error::Io(_))), "{what}");

            let end = {
                let mut writer = db.supervisor.journal.get_writer()?;
                assert_eq!(None, writer.fault, "{what}: should have failed there");
                assert_stays_broken(&mut writer);
                writer.pos()?
            };
            assert!(start + parts_before as u64 * 8 * 1_024 < end, "{what}");

            for keyspace in [&a, &b] {
                assert!(keyspace.insert("after", "ok").is_err(), "{what}");
                assert_eq!(1, keyspace.len()?, "{what}");
            }
            assert!(db.persist(PersistMode::SyncAll).is_err(), "{what}");

            // The batch has the only guard, so there is no mark after it
            drop((a, b, db));
            let journal = std::fs::read(path)?;
            assert_eq!(1, guards(&journal[start as usize..]), "{what}");
            assert_eq!(0, guards(&journal[end as usize..]), "{what}");
        }

        for _ in 0..2 {
            let db = crate::Database::builder(&folder).open()?;
            for name in ["a", "b"] {
                let keyspace = db.keyspace(name, Default::default)?;
                assert!(keyspace.contains_key("before")?, "{what}");
                assert!(!keyspace.contains_key("after")?, "{what}");
                assert_eq!(0, keyspace.prefix("during").count(), "{what}");
                keyspace.insert("reopened", "ok")?;
            }
            db.persist(PersistMode::SyncAll)?;
        }
    }
    Ok(())
}

/// Once the next journal may exist, this one counts as sealed, so it is not written to again.
#[test]
fn failed_rotation_is_final() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    write(&mut writer, 100)?;
    writer.fault = Some(Fault::Rotate);
    assert!(matches!(writer.rotate(), Err(Error::Io(_))));
    assert!(folder.path().join("1.jnl").try_exists()?);

    let sealed = std::fs::read(&path)?;
    assert_stays_broken(&mut writer);
    drop(writer);
    assert!(sealed == std::fs::read(&path)?);

    assert_eq!(vec![100], read(&path, JournalState::Sealed)?);
    assert!(read(&folder.path().join("1.jnl"), JournalState::Active)?.is_empty());
    Ok(())
}

/// What recovery has not read yet can still be cut off, and it may not have the key of the
/// journal, so nothing can be written before that. What is written after it reaches the file.
#[test]
fn reopened_journal_is_written_after_it_was_read() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    write(&mut writer, 100)?;
    writer.persist(PersistMode::SyncAll)?;
    drop(writer);

    let mut writer = Writer::from_file(&path)?;
    let before = std::fs::read(&path)?;
    assert!(matches!(write(&mut writer, 101), Err(Error::Unrecoverable),));
    assert!(matches!(
        writer.write_clear(1, 101),
        Err(Error::Unrecoverable),
    ));
    writer.persist(PersistMode::SyncAll)?;
    assert!(before == std::fs::read(&path)?);

    let mut reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
    assert_eq!(1, reader.by_ref().count());
    writer.resume(reader.key(), reader.ends_in_proof())?;

    for seqno in 101..104 {
        let end = std::fs::metadata(&path)?.len() + write(&mut writer, seqno)? as u64;
        writer.persist(PersistMode::Buffer)?;
        assert_eq!(end, std::fs::metadata(&path)?.len());
        assert_eq!(end, writer.pos()?);

        writer.persist(PersistMode::SyncAll)?;
        assert!(end < std::fs::metadata(&path)?.len(), "should write a mark");
    }
    drop(writer);
    assert_eq!(vec![100, 101, 102, 103], read(&path, JournalState::Active)?);
    Ok(())
}

/// The database stops taking writes, and opens again with everything that was reported as synced.
#[test]
fn database_after_failed_writes() -> crate::Result<()> {
    for fault in [Fault::Write, Fault::Sync, Fault::SyncMark] {
        let folder = tempfile::tempdir()?;

        {
            let db = crate::Database::builder(&folder).open()?;
            let keyspace = db.keyspace("default", Default::default)?;
            keyspace.insert("before", "ok")?;
            db.persist(PersistMode::SyncAll)?;

            db.supervisor.journal.get_writer()?.fault = Some(fault);
            let result = keyspace
                .insert("during", "ok")
                .and_then(|()| db.persist(PersistMode::SyncAll));
            assert_eq!(fault == Fault::SyncMark, result.is_ok(), "{fault:?}");

            assert!(keyspace.insert("after", "ok").is_err(), "{fault:?}");
            assert!(db.persist(PersistMode::SyncAll).is_err(), "{fault:?}");
        }

        let db = crate::Database::builder(&folder).open()?;
        let keyspace = db.keyspace("default", Default::default)?;
        assert!(keyspace.contains_key("before")?, "{fault:?}");
        if fault == Fault::SyncMark {
            assert!(keyspace.contains_key("during")?);
        }
        assert!(!keyspace.contains_key("after")?, "{fault:?}");
        keyspace.insert("after", "ok")?;
        db.persist(PersistMode::SyncAll)?;
    }
    Ok(())
}
