//! What was reported as synced, or recovered once, is there after a power loss.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    reader::JournalReader,
    writer::{Fault, PersistMode, Writer},
};
use crate::{file::fsync_directory, test_disk, Error};
use lsm_tree::ValueType;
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
