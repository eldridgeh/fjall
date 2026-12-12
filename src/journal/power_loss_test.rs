//! What was reported as synced, or recovered once, is there after a power loss.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    reader::JournalReader,
    recover_journals,
    writer::{Fault, PersistMode, Writer},
    Journal,
};
use crate::{file::fsync_directory, test_disk, Error};
use lsm_tree::{CompressionType, ValueType};
use std::path::Path;
use test_log::test;

fn write(writer: &mut Writer, seqno: u64) -> crate::Result<usize> {
    writer.write_raw(
        1,
        b"key",
        &[seqno as u8 | 1; 1_000],
        ValueType::Value,
        seqno,
    )
}

/// Opens a journal like the database does, and returns the seqnos of its batches.
fn open(path: &Path) -> crate::Result<(Writer, Vec<u64>)> {
    let mut reader = JournalBatchReader::new(JournalReader::new(path)?, JournalState::Active);
    let mut seqnos = vec![];
    for batch in reader.by_ref() {
        seqnos.push(batch?.seqno);
    }
    reader.write_back()?;

    let mut writer = Writer::from_file(path)?;
    writer.resume(reader.key(), reader.ends_in_proof())?;
    Ok((writer, seqnos))
}

/// A journal with a synced batch, and one whose sync failed, after the process stopped.
fn after_failed_sync(folder: &Path) -> crate::Result<std::path::PathBuf> {
    test_disk::start();
    let path = folder.join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    fsync_directory(folder)?;

    write(&mut writer, 100)?;
    writer.persist(PersistMode::SyncAll)?;
    write(&mut writer, 101)?;
    writer.fault = Some(Fault::Sync);
    assert!(matches!(
        writer.persist(PersistMode::SyncAll),
        Err(Error::Io(_)),
    ));
    Ok(path)
}

/// The batch whose sync failed is still in the cache of the operating system, so it is recovered.
/// What is synced after that is not lost with it.
#[test]
fn failed_sync_then_reopen_then_power_loss() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = after_failed_sync(folder.path())?;

    let (mut writer, seqnos) = open(&path)?;
    assert_eq!(vec![100, 101], seqnos);
    write(&mut writer, 102)?;
    writer.persist(PersistMode::SyncAll)?;
    drop(writer);

    test_disk::lose_power(folder.path(), || false);
    assert_eq!(vec![100, 101, 102], open(&path)?.1);
    Ok(())
}

/// Recovery itself is enough, without a write after it.
#[test]
fn failed_sync_then_reopen_twice() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = after_failed_sync(folder.path())?;

    drop(open(&path)?);
    test_disk::lose_power(folder.path(), || false);
    assert_eq!(vec![100, 101], open(&path)?.1);
    Ok(())
}

/// Without the recovery, the batch is gone. This checks the model, not the journal.
#[test]
fn failed_sync_then_power_loss() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = after_failed_sync(folder.path())?;

    test_disk::lose_power(folder.path(), || true);
    assert_eq!(vec![100], open(&path)?.1);
    Ok(())
}

/// Power is lost when only a part was written back.
#[test]
fn write_back_stops_halfway() -> crate::Result<()> {
    for written in (0..1_200).step_by(100) {
        let folder = tempfile::tempdir()?;
        let path = after_failed_sync(folder.path())?;

        let mut reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
        assert_eq!(2, reader.by_ref().count());
        let end = std::fs::metadata(&path)?.len();
        JournalReader::new(&path)?.write_back(end - 1_200, end - 1_200 + written)?;

        test_disk::lose_power(folder.path(), || false);
        let (mut writer, seqnos) = open(&path)?;
        assert!(
            seqnos == [100] || seqnos == [100, 101],
            "{written}: {seqnos:?}"
        );

        let seqno = 100 + seqnos.len() as u64;
        write(&mut writer, seqno)?;
        writer.persist(PersistMode::SyncAll)?;
        drop(writer);
        test_disk::lose_power(folder.path(), || false);
        assert_eq!(
            (100..=seqno).collect::<Vec<_>>(),
            open(&path)?.1,
            "{written}"
        );
    }
    Ok(())
}

/// Recovers all journals in a folder like the database does, and returns the seqnos of their
/// batches.
fn open_all(folder: &Path) -> crate::Result<(Journal, Vec<u64>)> {
    let recovery = recover_journals(folder, CompressionType::None, 0)?;
    let mut seqnos = vec![];

    for (_, path) in &recovery.sealed {
        for batch in JournalBatchReader::new(JournalReader::new(path)?, JournalState::Sealed) {
            seqnos.push(batch?.seqno);
        }
    }

    if !recovery.was_active_created {
        let mut reader = recovery.active.get_reader()?;
        for batch in reader.by_ref() {
            seqnos.push(batch?.seqno);
        }
        recovery.active.resume(&mut reader)?;
    }

    Ok((recovery.active, seqnos))
}

fn kill(journal: Journal) -> crate::Result<()> {
    journal.get_writer()?.kill()?;
    drop(journal);
    Ok(())
}

/// The process stops after it created the next journal, and before it synced the folder.
#[test]
fn unfinished_rotation_then_reopen_then_power_loss() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    test_disk::start();
    let journal = Journal::create_new(folder.path().join("0.jnl"))?;

    {
        let mut writer = journal.get_writer()?;
        write(&mut writer, 100)?;
        writer.fault = Some(Fault::Rotate);
        assert!(writer.rotate().is_err());
    }
    kill(journal)?;
    assert!(folder.path().join("1.jnl").try_exists()?);

    let (journal, seqnos) = open_all(folder.path())?;
    assert_eq!(vec![100], seqnos);
    {
        let mut writer = journal.get_writer()?;
        write(&mut writer, 101)?;
        writer.persist(PersistMode::SyncAll)?;
    }
    kill(journal)?;

    test_disk::lose_power(folder.path(), || false);
    let (journal, seqnos) = open_all(folder.path())?;
    assert_eq!(vec![100, 101], seqnos);
    kill(journal)?;
    Ok(())
}

/// Writes, syncs, failures, rotations, restarts and power losses in any order.
///
/// What was reported as synced, or was there when the journals were opened, is always there
/// later, and nothing keeps the journals from opening.
///
/// In several tests, because each one syncs the disk thousands of times.
#[test]
fn random_failures_1() -> crate::Result<()> {
    random_failures(1..=50)
}

#[test]
fn random_failures_2() -> crate::Result<()> {
    random_failures(51..=100)
}

#[test]
fn random_failures_3() -> crate::Result<()> {
    random_failures(101..=150)
}

fn random_failures(seeds: std::ops::RangeInclusive<u64>) -> crate::Result<()> {
    for seed in seeds {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let mut random = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 8) % bound
        };

        let folder = tempfile::tempdir()?;
        test_disk::start();
        let mut journal = Journal::create_new(folder.path().join("0.jnl"))?;

        // The batches that were written, and how many of them have to be there
        let mut written = 0_u64;
        let mut durable = 0_u64;
        let mut history = vec![];

        for _ in 0..40 {
            let action = random(16);
            history.push(action);

            let is_broken = {
                let mut writer = journal.get_writer()?;
                match action {
                    0..=6 => {
                        let len = random(3_000) as usize;
                        let value = vec![written as u8 | 1; len];
                        writer.write_raw(1, b"key", &value, ValueType::Value, written)?;
                        written += 1;
                        false
                    }
                    7 => {
                        writer.persist(PersistMode::Buffer)?;
                        false
                    }
                    8 | 9 => {
                        writer.persist(PersistMode::SyncAll)?;
                        durable = written;
                        false
                    }
                    10 => {
                        writer.rotate()?;
                        durable = written;
                        false
                    }
                    11 => {
                        writer.fault = Some(Fault::Sync);
                        assert!(writer.persist(PersistMode::SyncAll).is_err());
                        true
                    }
                    12 => {
                        writer.fault = Some(Fault::Write);
                        assert!(write(&mut writer, written).is_err());
                        true
                    }
                    13 => {
                        writer.fault = Some(Fault::Rotate);
                        assert!(writer.rotate().is_err());
                        durable = written;
                        true
                    }
                    _ => true,
                }
            };

            if !is_broken {
                continue;
            }

            kill(journal)?;
            if random(2) == 0 {
                history.push(100);
                let keep = random(4);
                test_disk::lose_power(folder.path(), || random(4) < keep);
            }

            let (reopened, seqnos) = open_all(folder.path())
                .unwrap_or_else(|e| panic!("seed {seed}, {history:?}: should open: {e:?}"));
            journal = reopened;

            let count = seqnos.len() as u64;
            assert_eq!(
                (0..count).collect::<Vec<_>>(),
                seqnos,
                "seed {seed}, {history:?}",
            );
            assert!(
                (durable..=written).contains(&count),
                "seed {seed}, {history:?}: has {count} batches of {written}, {durable} were synced",
            );
            written = count;
            durable = count;
        }
        kill(journal)?;
    }
    Ok(())
}
