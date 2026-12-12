//! What recovery makes of a journal whose end was not written completely, or that is damaged.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    entry::{Entry, END_BYTES, ITEM_HEADER_BYTES, START_BYTES},
    reader::JournalReader,
    tail::check_batch,
    writer::{PersistMode, Writer},
};
use crate::{batch::item::Item as BatchItem, Error, JournalRecoveryError};
use lsm_tree::ValueType;
use std::path::PathBuf;
use test_log::test;

const SECTOR: usize = 512;

/// Size of a sync mark: a start marker, the guard and an end marker
const MARK_BYTES: usize = START_BYTES + ITEM_HEADER_BYTES + 5 + 28 + END_BYTES;

/// A journal up to the end of its last batch
struct Image {
    bytes: Vec<u8>,

    /// Where each batch ends
    ends: Vec<usize>,
}

impl Image {
    fn last_start(&self) -> usize {
        self.ends.iter().rev().nth(1).copied().unwrap_or_default()
    }
}

/// Bytes that are never zero, so that a missing sector always changes them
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

/// Writes one batch of two items for each length, with values of that length, without a sync.
fn write(value_lens: &[usize]) -> crate::Result<Image> {
    write_with(value_lens, PersistMode::Buffer)
}

fn write_with(value_lens: &[usize], mode: PersistMode) -> crate::Result<Image> {
    let folder = tempfile::tempdir()?;
    let db = crate::Database::builder(folder.path().join("db")).open()?;
    let keyspace = db.keyspace("default", Default::default)?;

    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    let mut ends = vec![];

    for (i, len) in value_lens.iter().enumerate() {
        let items = [
            BatchItem::new(keyspace.clone(), *b"a", noise(*len), ValueType::Value),
            BatchItem::new(keyspace.clone(), *b"b", [i as u8], ValueType::Value),
        ];
        writer.write_batch(items.iter(), items.len(), 100 + i as u64)?;
        writer.persist(mode)?;
        ends.push(writer.pos()? as usize);
    }

    let mut bytes = std::fs::read(&path)?;
    bytes.truncate(*ends.last().expect("should have a batch"));

    Ok(Image { bytes, ends })
}

struct Recovered {
    /// Seqnos of the batches
    seqnos: Vec<u64>,
    error: Option<Error>,

    /// What the journal holds afterwards
    bytes: Vec<u8>,
    path: PathBuf,
    _folder: tempfile::TempDir,
}

fn recover(bytes: &[u8], state: JournalState) -> crate::Result<Recovered> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    std::fs::write(&path, bytes)?;

    let mut reader = JournalBatchReader::new(JournalReader::new(&path)?, state);
    let mut seqnos = vec![];
    let mut error = None;

    for batch in reader.by_ref() {
        match batch {
            Ok(batch) => {
                assert_eq!(2, batch.items.len());
                assert_eq!(*batch.items[1].value, [(seqnos.len()) as u8]);
                seqnos.push(batch.seqno);
            }
            Err(e) => error = Some(e),
        }
    }
    assert!(reader.next().is_none(), "should stay finished");

    Ok(Recovered {
        seqnos,
        error,
        bytes: std::fs::read(&path)?,
        path,
        _folder: folder,
    })
}

/// The journal opens with its first `count` batches, and can be written to again.
fn assert_ends_after(image: &Image, bytes: &[u8], count: usize, what: &str) -> crate::Result<()> {
    let recovered = recover(bytes, JournalState::Active)?;
    assert!(
        recovered.error.is_none(),
        "{what}: should open, but got {:?}",
        recovered.error,
    );
    assert_eq!(
        (100..100 + count as u64).collect::<Vec<_>>(),
        recovered.seqnos,
        "{what}",
    );

    let end = count.checked_sub(1).map_or(0, |i| image.ends[i]);
    assert_eq!(image.bytes[..end], recovered.bytes, "{what}");

    Ok(())
}

/// The journal is refused with one of `reasons`, and left as it is.
fn assert_refused(
    bytes: &[u8],
    state: JournalState,
    reasons: &[JournalRecoveryError],
    what: &str,
) -> crate::Result<()> {
    let recovered = recover(bytes, state)?;
    assert!(
        matches!(&recovered.error, Some(Error::JournalRecovery(e)) if reasons.contains(e)),
        "{what}: should be refused with one of {reasons:?}, but got {:?}",
        recovered.error,
    );
    assert_eq!(bytes, recovered.bytes, "{what}: should not be changed");
    Ok(())
}

const ANY: &[JournalRecoveryError] = &[
    JournalRecoveryError::ChecksumMismatch,
    JournalRecoveryError::InsufficientLength,
    JournalRecoveryError::InvalidEntry,
    JournalRecoveryError::MidJournalCorruption,
    JournalRecoveryError::TooManyItems,
];

#[test]
fn intact_journal() -> crate::Result<()> {
    let image = write(&[10, 5_000, 10])?;
    assert_ends_after(&image, &image.bytes, 3, "without preallocated bytes")?;

    let mut bytes = image.bytes.clone();
    bytes.resize(bytes.len() + 200_000, 0);
    assert_ends_after(&image, &bytes, 3, "with preallocated bytes")
}

#[test]
fn empty_journal() -> crate::Result<()> {
    for len in [0, 1, 200_000] {
        let recovered = recover(&vec![0; len], JournalState::Active)?;
        assert!(recovered.error.is_none());
        assert!(recovered.seqnos.is_empty());
        assert!(recovered.bytes.is_empty());
    }
    Ok(())
}

/// A power loss can keep any of the sectors written since the last sync.
#[test]
fn missing_sectors_of_the_last_batch() -> crate::Result<()> {
    // The last batch starts at a different place in its first sector each time
    for first_len in [10, 300, 420, 433, 700] {
        let image = write(&[first_len, 10, 2_000])?;
        let start = image.last_start();
        let end = image.bytes.len();

        let sectors = (start / SECTOR..end.div_ceil(SECTOR)).collect::<Vec<_>>();
        assert!((4..=6).contains(&sectors.len()));

        for missing in 1_u32..(1 << sectors.len()) {
            let mut bytes = image.bytes.clone();
            for (i, sector) in sectors.iter().enumerate() {
                if missing & (1 << i) != 0 {
                    let from = (sector * SECTOR).max(start);
                    let to = ((sector + 1) * SECTOR).min(end);
                    bytes[from..to].fill(0);
                }
            }
            bytes.resize(bytes.len() + 10_000, 0);

            assert_ends_after(
                &image,
                &bytes,
                2,
                &format!("first_len={first_len}, missing={missing:b}"),
            )?;
        }
    }
    Ok(())
}

/// A process can stop after any byte, and so can a file that grows.
#[test]
fn cut_off_last_batch() -> crate::Result<()> {
    let image = write(&[10, 600, 200])?;

    for end in image.last_start()..image.bytes.len() {
        let mut bytes = image.bytes[..end].to_vec();
        assert_ends_after(&image, &bytes, 2, &format!("file ends at {end}"))?;

        bytes.resize(image.bytes.len() + 10_000, 0);
        assert_ends_after(&image, &bytes, 2, &format!("zeros from {end}"))?;
    }
    Ok(())
}

/// A sealed journal was synced as a whole, but its last write may have failed.
#[test]
fn sealed_journal() -> crate::Result<()> {
    let image = write(&[10, 10, 5_000])?;

    let mut cut_off = image.bytes[..image.last_start() + 2_000].to_vec();
    cut_off.resize(image.bytes.len() + 10_000, 0);
    let recovered = recover(&cut_off, JournalState::Sealed)?;
    assert!(recovered.error.is_none());
    assert_eq!(vec![100, 101], recovered.seqnos);

    let mut missing_page = image.bytes;
    missing_page[1_024..2_048].fill(0);
    assert_refused(
        &missing_page,
        JournalState::Sealed,
        &[JournalRecoveryError::ChecksumMismatch],
        "missing page",
    )
}

/// Batches that were written since the same sync can be lost in any order.
#[test]
fn missing_sectors_before_unsynced_batches() -> crate::Result<()> {
    let image = write(&[10, 5_000, 10])?;
    let damaged = image.ends[0]..image.ends[1];

    for sector in damaged.start / SECTOR..damaged.end.div_ceil(SECTOR) {
        let from = (sector * SECTOR).max(damaged.start);
        let to = ((sector + 1) * SECTOR).min(damaged.end);

        let mut bytes = image.bytes.clone();
        bytes[from..to].fill(0);
        bytes.resize(bytes.len() + 10_000, 0);

        if to == damaged.end {
            // The next batch starts in the same sector, so that did reach the disk
            assert_refused(
                &bytes,
                JournalState::Active,
                &[JournalRecoveryError::MidJournalCorruption],
                &format!("damaged sector {sector}"),
            )?;
        } else {
            assert_ends_after(&image, &bytes, 1, &format!("missing sector {sector}"))?;
            assert_refused(
                &bytes,
                JournalState::Sealed,
                &[JournalRecoveryError::MidJournalCorruption],
                &format!("missing sector {sector} of a sealed journal"),
            )?;
        }
    }
    Ok(())
}

/// Releases without guards do not say what was synced before a batch.
#[test]
fn missing_sector_before_batch_without_guard() -> crate::Result<()> {
    let mut image = write(&[10, 5_000])?;

    let mut items = vec![];
    Entry::Item {
        keyspace_id: 1,
        key: (*b"a").into(),
        value: (*b"a").into(),
        value_type: ValueType::Value,
        compression: lsm_tree::CompressionType::None,
    }
    .encode_into(&mut items)?;

    Entry::Start {
        item_count: 1,
        seqno: 102,
    }
    .encode_into(&mut image.bytes)?;
    image.bytes.extend(&items);
    Entry::End(xxhash_rust::xxh3::xxh3_64(&items)).encode_into(&mut image.bytes)?;

    image.bytes[1_024..2_048].fill(0);

    assert_refused(
        &image.bytes,
        JournalState::Active,
        &[JournalRecoveryError::MidJournalCorruption],
        "missing page",
    )
}

/// Whatever a power loss keeps of the sectors written since the last sync, the journal opens
/// with everything up to that sync, and the batches after it up to the first unfinished one.
#[test]
fn power_loss_during_unsynced_batches() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    writer.write_raw(1, b"a", b"synced", ValueType::Value, 100)?;
    let synced = writer.pos()? as usize;
    writer.persist(PersistMode::SyncAll)?;

    for (i, len) in [10, 700, 10, 900, 10].into_iter().enumerate() {
        writer.write_raw(1, b"a", &noise(len), ValueType::Value, 101 + i as u64)?;
        writer.persist(PersistMode::Buffer)?;
    }
    let end = writer.pos()? as usize;

    let mut written = std::fs::read(&path)?;
    written.truncate(end);

    let sectors = (synced / SECTOR..end.div_ceil(SECTOR)).collect::<Vec<_>>();
    assert!((4..=8).contains(&sectors.len()));

    for missing in 0_u32..(1 << sectors.len()) {
        let mut bytes = written.clone();
        for (i, sector) in sectors.iter().enumerate() {
            if missing & (1 << i) != 0 {
                bytes[(sector * SECTOR).max(synced)..((sector + 1) * SECTOR).min(end)].fill(0);
            }
        }
        bytes.resize(bytes.len() + 10_000, 0);
        std::fs::write(&path, &bytes)?;

        let reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
        let seqnos = reader
            .map(|batch| batch.map(|batch| batch.seqno))
            .collect::<crate::Result<Vec<_>>>()
            .unwrap_or_else(|e| panic!("missing={missing:b}: should open, but got {e:?}"));

        assert!(!seqnos.is_empty(), "missing={missing:b}");
        assert_eq!(
            (100..100 + seqnos.len() as u64).collect::<Vec<_>>(),
            seqnos,
            "missing={missing:b}",
        );
        if missing == 0 {
            assert_eq!(6, seqnos.len());
        }
    }
    Ok(())
}

/// One flipped bit is never an unfinished write, not even in the last batch.
#[test]
fn flipped_bits() -> crate::Result<()> {
    let image = write(&[30, 300, 30])?;

    for at in 0..image.bytes.len() {
        for bit in 0..8 {
            let mut bytes = image.bytes.clone();
            bytes[at] ^= 1 << bit;
            bytes.resize(bytes.len() + 10_000, 0);

            assert_refused(
                &bytes,
                JournalState::Active,
                ANY,
                &format!("bit {bit} of byte {at}"),
            )?;
        }
    }
    Ok(())
}

/// Values that look like many batches do not make recovery slow.
#[test]
fn misleading_values() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;

    // A clear marker, whose keyspace ID holds the start of a batch that goes on with the clear
    // markers after it
    let value = [4, 1, 0xff, 0xff, 0xff, 0x7f, 4, 4, 4].repeat(100_000);

    writer.write_raw(1, b"a", &value, ValueType::Value, 100)?;
    writer.persist(PersistMode::Buffer)?;
    let end = writer.pos()? as usize;

    let mut bytes = std::fs::read(&path)?;
    bytes.truncate(end);
    bytes[end - END_BYTES - 1] ^= 1;

    assert_refused(&bytes, JournalState::Active, ANY, "misleading value")
}

#[test]
fn journal_is_written_after_a_discarded_batch() -> crate::Result<()> {
    let image = write(&[10, 10, 5_000])?;
    let mut bytes = image.bytes.clone();
    bytes[1_024..2_048].fill(0);
    bytes.resize(bytes.len() + 10_000, 0);

    let recovered = recover(&bytes, JournalState::Active)?;
    assert!(recovered.error.is_none());

    let mut writer = Writer::from_file(&recovered.path)?;
    writer.write_raw(1, b"after", b"", ValueType::Value, 102)?;
    writer.persist(PersistMode::SyncAll)?;

    let reader =
        JournalBatchReader::new(JournalReader::new(&recovered.path)?, JournalState::Active);
    let batches = reader.collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(
        vec![100, 101, 102],
        batches.iter().map(|x| x.seqno).collect::<Vec<_>>(),
    );
    assert_eq!(b"after", &*batches[2].items[0].key);

    Ok(())
}

/// Once a sync mark was written, what is missing before it was lost after the sync.
#[test]
fn missing_sectors_before_sync_mark() -> crate::Result<()> {
    let image = write_with(&[10, 5_000], PersistMode::SyncAll)?;
    let start = image.last_start();
    let end = image.bytes.len() - MARK_BYTES;

    for sector in start / SECTOR..end.div_ceil(SECTOR) {
        let mut bytes = image.bytes.clone();
        bytes[(sector * SECTOR).max(start)..((sector + 1) * SECTOR).min(end)].fill(0);
        bytes.resize(bytes.len() + 10_000, 0);

        assert_refused(
            &bytes,
            JournalState::Active,
            &[JournalRecoveryError::MidJournalCorruption],
            &format!("missing sector {sector}"),
        )?;
    }
    Ok(())
}

/// The mark itself is not synced, so it can be unfinished. It holds no data.
#[test]
fn unfinished_sync_mark() -> crate::Result<()> {
    let image = write_with(&[10, 300], PersistMode::SyncAll)?;
    let batch_end = image.bytes.len() - MARK_BYTES;

    for end in batch_end..=image.bytes.len() {
        let mut bytes = image.bytes[..end].to_vec();
        bytes.resize(image.bytes.len() + 10_000, 0);

        let recovered = recover(&bytes, JournalState::Active)?;
        assert!(recovered.error.is_none(), "zeros from {end}");
        assert_eq!(vec![100, 101], recovered.seqnos, "zeros from {end}");

        let kept = if end == image.bytes.len() {
            end
        } else {
            batch_end
        };
        assert_eq!(image.bytes[..kept], recovered.bytes, "zeros from {end}");
    }
    Ok(())
}

/// A sync without a write before it does not make the journal longer.
#[test]
fn sync_marks_are_written_once() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let mut writer = Writer::create_new(folder.path().join("0.jnl"))?;

    writer.persist(PersistMode::SyncAll)?;
    assert_eq!(0, writer.pos()?);

    writer.write_raw(1, b"a", b"a", ValueType::Value, 100)?;
    let end = writer.pos()?;
    writer.persist(PersistMode::Buffer)?;
    assert_eq!(end, writer.pos()?);

    for _ in 0..3 {
        writer.persist(PersistMode::SyncData)?;
        assert_eq!(end + MARK_BYTES as u64, writer.pos()?);
    }
    Ok(())
}

/// Guards know where their batch is and what was synced before it, also in a reopened journal.
#[test]
fn guard_positions() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");

    // Where each batch starts, and what was synced before it
    let mut expected = vec![];
    let mut synced = 0;
    let mut end = 0;

    let mut writer = Writer::create_new(&path)?;

    for round in 0..3 {
        if round > 0 {
            drop(writer);

            let reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
            assert_eq!(round * 3, reader.map(|x| x.expect("should read")).count());
            assert_eq!(end, std::fs::metadata(&path)?.len());

            writer = Writer::from_file(&path)?;
            synced = end;
        }

        writer.write_raw(1, b"a", &noise(10_000), ValueType::Value, 100)?;
        expected.push((end, synced));
        end = writer.pos()?;

        writer.write_clear(1, 101)?;
        expected.push((end, synced));
        end = writer.pos()?;

        writer.persist(PersistMode::SyncAll)?;
        synced = end;
        expected.push((end, synced));
        end = writer.pos()?;

        writer.write_raw(1, b"b", b"", ValueType::Tombstone, 102)?;
        expected.push((end, synced));
        end = writer.pos()?;
        writer.persist(PersistMode::Buffer)?;
    }

    let bytes = std::fs::read(&path)?;
    for (position, synced) in expected {
        let mut work = usize::MAX;
        let guard = check_batch(&bytes[position as usize..], &mut work)
            .expect("should be intact")
            .guard
            .expect("should have a guard");
        assert_eq!((position, synced), (guard.position, guard.synced));
    }
    Ok(())
}

/// A journal can be a value. A batch inside of one does not follow the batch it is in.
#[test]
fn journal_inside_of_a_value() -> crate::Result<()> {
    let value = write_with(&[10, 10, 10], PersistMode::SyncAll)?.bytes;

    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    writer.write_raw(1, b"a", b"a", ValueType::Value, 100)?;
    let start = writer.pos()? as usize;
    writer.write_raw(1, b"journal", &value, ValueType::Value, 101)?;
    writer.persist(PersistMode::Buffer)?;

    let mut bytes = std::fs::read(&path)?;
    let end = writer.pos()? as usize;
    bytes[end - 2..end].fill(0);

    std::fs::write(&path, &bytes)?;
    let reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
    let batches = reader.collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(1, batches.len());
    assert_eq!(start as u64, std::fs::metadata(&path)?.len());
    Ok(())
}
