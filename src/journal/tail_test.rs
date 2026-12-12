//! What recovery makes of a journal whose end was not written completely, or that is damaged.

use super::{
    batch_reader::{JournalBatchReader, JournalState},
    discarded::FOLDER,
    entry::{Entry, END_BYTES, ITEM_HEADER_BYTES, START_BYTES},
    reader::JournalReader,
    tail::check_batch,
    writer::{PersistMode, Writer},
};
use crate::{file::MAGIC_BYTES, Error, JournalRecoveryError};
use lsm_tree::{CompressionType, ValueType};
use std::{ops::Range, path::PathBuf};
use test_log::test;
use xxhash_rust::xxh3::xxh3_64;

const SECTOR: usize = 512;

/// Size of a mark: a start marker, the guard and an end marker
const MARK_BYTES: usize = START_BYTES + ITEM_HEADER_BYTES + GUARD_BYTES + END_BYTES;

/// Size of the key and the value of a guard
const GUARD_BYTES: usize = 5 + 36;

/// Zeros after the last batch, like in a preallocated journal. More than two sectors
const ZEROS: usize = 2_000;

const ANY: &[JournalRecoveryError] = &[
    JournalRecoveryError::ChecksumMismatch,
    JournalRecoveryError::InsufficientLength,
    JournalRecoveryError::InvalidEntry,
    JournalRecoveryError::MidJournalCorruption,
    JournalRecoveryError::TooManyItems,
];

const MID_JOURNAL: &[JournalRecoveryError] = &[JournalRecoveryError::MidJournalCorruption];

/// Deterministic numbers
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

/// Bytes that are never zero, so that a missing sector always changes them
fn noise(len: usize) -> Vec<u8> {
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    std::iter::repeat_with(|| random.next() as u8 | 1)
        .take(len)
        .collect()
}

/// A journal up to the end of its last batch or mark. The batches have the seqnos 100, 101, ..
#[derive(Clone)]
struct Image {
    bytes: Vec<u8>,

    /// Where each batch is, without the mark after it
    batches: Vec<Range<usize>>,
}

impl Image {
    fn with_zeros(&self) -> Vec<u8> {
        let mut bytes = self.bytes.clone();
        bytes.resize(bytes.len() + ZEROS, 0);
        bytes
    }

    /// Which bits to flip to see what recovery makes of damage, as the byte and the bit.
    ///
    /// All bits of the bytes that tell how to go on reading: the start marker, the headers of the
    /// items and the end marker. The others are only ever compared or hashed, so there it is one
    /// bit of each byte, a different one each time. Every case opens a journal, so all bits of
    /// all bytes would take too long.
    fn bits(&self) -> Vec<(usize, u32)> {
        // The batches, and the marks between them
        let mut parts = vec![];
        let mut end = 0;
        for batch in &self.batches {
            parts.push(end..batch.start);
            parts.push(batch.clone());
            end = batch.end;
        }
        parts.push(end..self.bytes.len());

        let mut bits = vec![];
        for part in parts.into_iter().filter(|part| !part.is_empty()) {
            let first_item = part.start + START_BYTES;
            let has_guard = self.bytes[first_item + ITEM_HEADER_BYTES..].starts_with(b"batch");
            let second_item = first_item
                + if has_guard {
                    ITEM_HEADER_BYTES + GUARD_BYTES
                } else {
                    0
                };

            for at in part.clone() {
                let is_structure = at < first_item + ITEM_HEADER_BYTES
                    || (second_item..second_item + ITEM_HEADER_BYTES).contains(&at)
                    || at >= part.end - END_BYTES;

                if is_structure {
                    bits.extend((0..8).map(|bit| (at, bit)));
                } else {
                    bits.push((at, at as u32 % 8));
                }
            }
        }
        bits
    }

    /// Appends a batch as a release without guards writes it.
    fn push_without_guard(&mut self, value: &[u8]) {
        let batch = batch_without_guard(100 + self.batches.len() as u64, value);
        let start = self.bytes.len();
        self.bytes.extend(batch);
        self.batches.push(start..self.bytes.len());
    }
}

fn batch_without_guard(seqno: u64, value: &[u8]) -> Vec<u8> {
    let item = Entry::Item {
        keyspace_id: 1,
        key: (*b"a").into(),
        value: value.into(),
        value_type: ValueType::Value,
        compression: CompressionType::None,
    }
    .encode_into_vec();

    let start = Entry::Start {
        item_count: 1,
        seqno,
    };
    let end = Entry::End(xxh3_64(&item));
    [start.encode_into_vec(), item, end.encode_into_vec()].concat()
}

/// Writes one batch for each value.
fn write(values: &[Vec<u8>], mode: PersistMode) -> crate::Result<Image> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    let mut batches = vec![];

    for value in values {
        let start = writer.pos()? as usize;
        let seqno = 100 + batches.len() as u64;
        let len = writer.write_raw(1, b"a", value, ValueType::Value, seqno)?;
        batches.push(start..start + len);
        writer.persist(mode)?;
    }

    let mut bytes = std::fs::read(&path)?;
    bytes.truncate(writer.pos()? as usize);

    Ok(Image { bytes, batches })
}

fn write_noise(lens: &[usize], mode: PersistMode) -> crate::Result<Image> {
    let values = lens.iter().map(|len| noise(*len)).collect::<Vec<_>>();
    write(&values, mode)
}

fn write_without_guards(lens: &[usize]) -> Image {
    let mut image = Image {
        bytes: vec![],
        batches: vec![],
    };
    for len in lens {
        image.push_without_guard(&noise(*len));
    }
    image
}

/// Which cases of a test are in one of its parts
struct Part {
    part: usize,
    case: usize,
}

impl Part {
    const COUNT: usize = 4;

    /// Whether the next case is in this part.
    fn has_next(&mut self) -> bool {
        self.case += 1;
        self.case % Self::COUNT == self.part
    }
}

/// Makes several tests of one, each with a part of its cases.
///
/// Every case syncs a few files, so all of them together would take longer than one test may.
macro_rules! in_parts {
    ($name:ident, $check:ident) => {
        mod $name {
            use super::{$check, Part};

            #[test_log::test]
            fn part_0() -> crate::Result<()> {
                $check(Part { part: 0, case: 0 })
            }

            #[test_log::test]
            fn part_1() -> crate::Result<()> {
                $check(Part { part: 1, case: 0 })
            }

            #[test_log::test]
            fn part_2() -> crate::Result<()> {
                $check(Part { part: 2, case: 0 })
            }

            #[test_log::test]
            fn part_3() -> crate::Result<()> {
                $check(Part { part: 3, case: 0 })
            }
        }
    };
}

struct Recovered {
    seqnos: Vec<u64>,
    error: Option<Error>,

    /// What the journal holds afterwards
    bytes: Vec<u8>,

    /// What was cut off and kept
    copies: Vec<Vec<u8>>,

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
                assert_eq!(1, batch.items.len());
                seqnos.push(batch.seqno);
            }
            Err(e) => error = Some(e),
        }
    }
    assert!(reader.next().is_none(), "should stay finished");

    let copies = match std::fs::read_dir(folder.path().join(FOLDER)) {
        Ok(dirents) => dirents
            .map(|dirent| std::fs::read(dirent?.path()))
            .collect::<std::io::Result<_>>()?,
        Err(_) => vec![],
    };

    Ok(Recovered {
        seqnos,
        error,
        bytes: std::fs::read(&path)?,
        copies,
        path,
        _folder: folder,
    })
}

/// The journal opens, with exactly its first batches. Returns how many.
///
/// What is cut off is copied as it was, unless it is only the beginning of a batch: then it has no
/// missing sector, and no end marker.
fn assert_opens(bytes: &[u8], what: &str) -> crate::Result<usize> {
    let recovered = recover(bytes, JournalState::Active)?;
    assert!(
        recovered.error.is_none(),
        "{what}: should open, but got {:?}",
        recovered.error,
    );

    let count = recovered.seqnos.len();
    assert_eq!(
        (100..100 + count as u64).collect::<Vec<_>>(),
        recovered.seqnos,
        "{what}",
    );
    assert!(bytes.starts_with(&recovered.bytes), "{what}");

    let cut_off = &bytes[recovered.bytes.len()..];
    let len = cut_off
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |x| x + 1);
    let cut_off = &cut_off[..len];

    match recovered.copies.as_slice() {
        [] if len == 0 => {}
        [] => {
            let has_missing_sector = sectors(recovered.bytes.len()..recovered.bytes.len() + len)
                .into_iter()
                .any(|sector| bytes[sector].iter().all(|byte| *byte == 0));
            let has_end_marker = cut_off
                .windows(END_BYTES)
                .any(|end| end[0] == 3 && end.ends_with(MAGIC_BYTES));
            assert!(
                !has_missing_sector && !has_end_marker,
                "{what}: should keep a copy",
            );
        }
        [copy] => assert!(cut_off == copy, "{what}: should copy what is cut off"),
        _ => panic!("{what}: should not keep more than one copy"),
    }
    Ok(count)
}

/// The journal is refused with one of `reasons`, and left as it is.
fn assert_refused(
    bytes: &[u8],
    state: JournalState,
    reasons: &[JournalRecoveryError],
    what: &str,
) -> crate::Result<()> {
    check_refused(&recover(bytes, state)?, bytes, reasons, what);
    Ok(())
}

fn check_refused(
    recovered: &Recovered,
    bytes: &[u8],
    reasons: &[JournalRecoveryError],
    what: &str,
) {
    assert!(
        matches!(&recovered.error, Some(Error::JournalRecovery(e)) if reasons.contains(e)),
        "{what}: should be refused with one of {reasons:?}, but got {:?}",
        recovered.error,
    );
    assert!(bytes == recovered.bytes, "{what}: should not be changed");
    assert!(recovered.copies.is_empty(), "{what}");
}

/// The sectors that hold a part of `range`, as the parts of them in it.
fn sectors(range: Range<usize>) -> Vec<Range<usize>> {
    (range.start / SECTOR..range.end.div_ceil(SECTOR))
        .map(|sector| (sector * SECTOR).max(range.start)..((sector + 1) * SECTOR).min(range.end))
        .collect()
}

/// Values that look like parts of a journal.
fn hostile_values(len: usize) -> crate::Result<Vec<(&'static str, Vec<u8>)>> {
    let repeat = |bytes: &[u8]| {
        let mut value = bytes.repeat(len.div_ceil(bytes.len()));
        value.truncate(len);
        value
    };

    Ok(vec![
        ("noise", noise(len)),
        ("zeros", vec![0; len]),
        // Valid, but without a guard
        ("batches", repeat(&batch_without_guard(500, b"fake"))),
        // Valid, with the key of another journal
        (
            "guarded batches",
            repeat(&write_noise(&[1, 1], PersistMode::SyncAll)?.bytes),
        ),
        (
            "end markers",
            repeat(&Entry::End(0x0101_0101_0101_0101).encode_into_vec()),
        ),
        // Clear markers, whose keyspace ID holds the start of a batch that goes on with the
        // clear markers after it
        ("starts", repeat(&[4, 1, 0xff, 0xff, 0xff, 0x7f, 4, 4, 4])),
    ])
}

#[test]
fn intact_journal() -> crate::Result<()> {
    for mode in [PersistMode::Buffer, PersistMode::SyncAll] {
        let image = write_noise(&[10, 5_000, 10], mode)?;

        for bytes in [image.bytes.clone(), image.with_zeros()] {
            for state in [JournalState::Active, JournalState::Sealed] {
                let recovered = recover(&bytes, state)?;
                assert!(recovered.error.is_none());
                assert_eq!(vec![100, 101, 102], recovered.seqnos);
                assert!(image.bytes == recovered.bytes);
            }
        }
    }
    Ok(())
}

#[test]
fn empty_journal() -> crate::Result<()> {
    for len in [0, 1, 200_000] {
        assert_eq!(0, assert_opens(&vec![0; len], "only zeros")?);
    }

    // The mark with the key is written before a new journal is used
    let image = write(&[], PersistMode::Buffer)?;
    assert_eq!(MARK_BYTES, image.bytes.len());
    for end in 0..=MARK_BYTES {
        let mut bytes = image.bytes[..end].to_vec();
        assert_eq!(0, assert_opens(&bytes, "file ends in mark")?);
        bytes.resize(ZEROS, 0);
        assert_eq!(0, assert_opens(&bytes, "zeros from mark")?);
    }
    Ok(())
}

in_parts!(cut_off_batch, check_cut_off_batch);

/// A process can stop after any byte, and so can a file that grows.
fn check_cut_off_batch(mut part: Part) -> crate::Result<()> {
    for (name, value) in hostile_values(100)? {
        let image = write(&[noise(10), noise(600), value], PersistMode::Buffer)?;
        let last = image.batches[2].clone();

        for end in last {
            if !part.has_next() {
                continue;
            }
            let what = format!("{name}, cut off at {end}");
            let mut bytes = image.bytes[..end].to_vec();
            assert_eq!(2, assert_opens(&bytes, &what)?);
            bytes.resize(image.bytes.len() + ZEROS, 0);
            assert_eq!(2, assert_opens(&bytes, &what)?);
        }
    }
    Ok(())
}

in_parts!(power_loss, check_power_loss);

/// Whatever a power loss keeps of the sectors written since the last sync, and whatever the
/// values are, the journal opens with everything up to that sync.
fn check_power_loss(mut part: Part) -> crate::Result<()> {
    for (name, written, sectors) in synced_and_unsynced()? {
        for missing in 0_u32..(1 << sectors.len()) {
            if !part.has_next() {
                continue;
            }
            let mut bytes = written.clone();
            for (i, sector) in sectors.iter().enumerate() {
                if missing & (1 << i) != 0 {
                    bytes[sector.clone()].fill(0);
                }
            }

            let count = assert_opens(&bytes, &format!("{name}, missing={missing:b}"))?;
            assert!(count >= 1);
            assert!(missing != 0 || count == 6);
        }
    }
    Ok(())
}

in_parts!(
    power_loss_with_partial_sectors,
    check_power_loss_with_partial_sectors
);

/// A sector can also be written while only a part of it is filled, and then not again.
fn check_power_loss_with_partial_sectors(mut part: Part) -> crate::Result<()> {
    for (name, written, sectors) in synced_and_unsynced()? {
        let mut random = Random(0xdead_beef_cafe);
        for round in 0..200 {
            let mut bytes = written.clone();
            for sector in &sectors {
                if random.below(2) == 0 {
                    let from = sector.start + random.below(sector.len());
                    bytes[from..sector.end].fill(0);
                }
            }
            if !part.has_next() {
                continue;
            }
            let count = assert_opens(&bytes, &format!("{name}, partial sectors {round}"))?;
            assert!(count >= 1);
        }
    }
    Ok(())
}

/// For each value, a journal with one synced batch and five that were only written, and the
/// sectors that those five are in.
#[expect(clippy::type_complexity)]
fn synced_and_unsynced() -> crate::Result<Vec<(&'static str, Vec<u8>, Vec<Range<usize>>)>> {
    let mut journals = vec![];

    for (name, value) in hostile_values(900)? {
        let folder = tempfile::tempdir()?;
        let path = folder.path().join("0.jnl");
        let mut writer = Writer::create_new(&path)?;

        writer.write_raw(1, b"a", b"synced", ValueType::Value, 100)?;
        let synced = writer.pos()? as usize;
        writer.persist(PersistMode::SyncAll)?;

        let values = [noise(10), value.clone(), noise(10), value, noise(10)];
        for (i, value) in values.iter().enumerate() {
            writer.write_raw(1, b"a", value, ValueType::Value, 101 + i as u64)?;
        }
        writer.persist(PersistMode::Buffer)?;

        let end = writer.pos()? as usize;
        let mut written = std::fs::read(&path)?;
        written.truncate(end + ZEROS);

        let sectors = sectors(synced..end);
        assert!((4..=8).contains(&sectors.len()));
        journals.push((name, written, sectors));
    }
    Ok(journals)
}

/// What was synced is followed by a mark, so it is never taken for an unfinished write.
#[test]
fn missing_sectors_of_synced_batches() -> crate::Result<()> {
    let image = write_noise(&[10, 5_000], PersistMode::SyncAll)?;

    for state in [JournalState::Active, JournalState::Sealed] {
        for batch in &image.batches {
            for sector in sectors(batch.clone()) {
                let mut bytes = image.with_zeros();
                bytes[sector.clone()].fill(0);
                assert_refused(
                    &bytes,
                    state,
                    MID_JOURNAL,
                    &format!("missing sector {sector:?}"),
                )?;
            }
        }
    }
    Ok(())
}

in_parts!(
    flipped_bits_of_synced_batches,
    check_flipped_bits_of_synced_batches
);

/// One flipped bit in what was synced is always found.
fn check_flipped_bits_of_synced_batches(mut part: Part) -> crate::Result<()> {
    let image = write_noise(&[5, 20, 5], PersistMode::SyncAll)?;
    let last_mark = image.bytes.len() - MARK_BYTES;

    for (at, bit) in image.bits() {
        if !part.has_next() {
            continue;
        }
        let what = format!("bit {bit} of byte {at}");
        let mut bytes = image.with_zeros();
        bytes[at] ^= 1 << bit;

        if at < last_mark {
            assert_refused(&bytes, JournalState::Active, ANY, &what)?;
        } else {
            // The mark holds no data
            assert_eq!(3, assert_opens(&bytes, &what)?);
        }
    }
    Ok(())
}

/// A synced batch with a damaged length seems to go on after the end of the journal. If the mark
/// after it is not whole, nothing proves that it was synced, but it is kept.
#[test]
fn damaged_length_before_unfinished_mark() -> crate::Result<()> {
    let image = write_noise(&[10, 300], PersistMode::SyncAll)?;
    let batch = image.batches[1].clone();

    // The highest byte of the on-disk length, which comes before the key, "a"
    let guard = START_BYTES + ITEM_HEADER_BYTES + 5 + 36;
    let length = batch.start + guard + ITEM_HEADER_BYTES - 1;

    for end in batch.end..image.bytes.len() {
        for at in [length, length - 4] {
            let what = format!("mark ends at {end}, length at {at}");
            let mut bytes = image.with_zeros();
            bytes[end..].fill(0);
            bytes[at] ^= 1;

            let recovered = recover(&bytes, JournalState::Active)?;
            assert!(recovered.error.is_none(), "{what}");
            assert_eq!(vec![100], recovered.seqnos, "{what}");
            assert_eq!(1, recovered.copies.len(), "{what}");
            assert!(recovered.copies[0].len() >= batch.len(), "{what}");
            assert_eq!(1, assert_opens(&bytes, &what)?);
        }
    }
    Ok(())
}

in_parts!(
    flipped_bits_of_unsynced_batches,
    check_flipped_bits_of_unsynced_batches
);

/// Without a sync, the journal ends at the damaged batch.
fn check_flipped_bits_of_unsynced_batches(mut part: Part) -> crate::Result<()> {
    let image = write_noise(&[5, 20, 5], PersistMode::Buffer)?;

    for (at, bit) in image.bits() {
        if !part.has_next() {
            continue;
        }
        let what = format!("bit {bit} of byte {at}");
        let mut bytes = image.with_zeros();
        bytes[at] ^= 1 << bit;

        if let Some(batch) = image.batches.iter().position(|batch| batch.contains(&at)) {
            assert_eq!(batch, assert_opens(&bytes, &what)?);
        } else {
            // The mark that a journal starts with is synced
            assert_refused(&bytes, JournalState::Active, ANY, &what)?;
        }
    }
    Ok(())
}

/// This version ends a sealed journal in a mark, and syncs it. Older ones may have sealed one
/// after a write to it had failed.
#[test]
fn sealed_journal() -> crate::Result<()> {
    let image = write_noise(&[10, 10, 5_000], PersistMode::Buffer)?;
    let last = image.batches[2].clone();

    let mut cut_off = image.with_zeros();
    cut_off[last.start + 2_000..].fill(0);
    assert_refused(&cut_off, JournalState::Sealed, ANY, "cut off")?;

    let mut missing_page = image.with_zeros();
    missing_page[1_024..2_048].fill(0);
    assert_refused(&missing_page, JournalState::Sealed, ANY, "missing page")?;

    let image = write_without_guards(&[10, 10, 5_000]);
    let last = image.batches[2].clone();

    let mut cut_off = image.with_zeros();
    cut_off[last.start + 2_000..].fill(0);
    let recovered = recover(&cut_off, JournalState::Sealed)?;
    assert!(recovered.error.is_none());
    assert_eq!(vec![100, 101], recovered.seqnos);

    let mut missing_page = image.with_zeros();
    missing_page[1_024..2_048].fill(0);
    assert_refused(&missing_page, JournalState::Sealed, ANY, "missing page")
}

/// Nothing is decompressed before its checksum is checked, so damage to a compressed value is a
/// wrong checksum, whatever the decompression would make of it. A batch that matches its checksum
/// and cannot be decoded is not cut off either.
#[test]
#[cfg(feature = "lz4")]
fn damaged_compressed_value() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let value = b"compressible ".repeat(1_000);
    let mut item = Entry::Item {
        keyspace_id: 1,
        key: (*b"a").into(),
        value: value.clone().into(),
        value_type: ValueType::Value,
        compression: CompressionType::Lz4,
    }
    .encode_into_vec();

    let batch = |item: &[u8]| {
        let start = Entry::Start {
            item_count: 1,
            seqno: 100,
        };
        let end = Entry::End(xxh3_64(item));
        [
            start.encode_into_vec(),
            item.to_vec(),
            end.encode_into_vec(),
        ]
        .concat()
    };
    let intact = batch(&item);

    std::fs::write(&path, &intact)?;
    let mut reader = JournalBatchReader::new(JournalReader::new(&path)?, JournalState::Active);
    let read = reader.next().expect("should have a batch")?;
    assert_eq!(value, &*read.items[0].value);

    let on_disk_value = START_BYTES + ITEM_HEADER_BYTES + 1;
    for at in on_disk_value..intact.len() - END_BYTES {
        for bit in 0..8 {
            let mut bytes = intact.clone();
            bytes[at] ^= 1 << bit;
            assert_refused(
                &bytes,
                JournalState::Active,
                &[JournalRecoveryError::ChecksumMismatch],
                &format!("bit {bit} of byte {at}"),
            )?;
        }
    }

    // An unknown compression, with the right checksum
    item[2] = 77;
    let recovered = recover(&batch(&item), JournalState::Active)?;
    assert!(matches!(recovered.error, Some(Error::Storage(_))));
    assert_eq!(batch(&item), recovered.bytes);
    Ok(())
}

in_parts!(journal_without_guards, check_journal_without_guards);

/// Older releases leave no marks, so only what an unfinished write looks like is discarded.
fn check_journal_without_guards(mut part: Part) -> crate::Result<()> {
    let image = write_without_guards(&[10, 600, 2_000]);
    let last = image.batches[2].clone();

    for end in last.step_by(7) {
        if !part.has_next() {
            continue;
        }
        let mut bytes = image.with_zeros();
        bytes[end..].fill(0);
        assert_eq!(2, assert_opens(&bytes, &format!("cut off at {end}"))?);
    }
    Ok(())
}

#[test]
fn power_loss_without_guards() -> crate::Result<()> {
    let image = write_without_guards(&[10, 600, 2_000]);
    let last = image.batches[2].clone();

    let sectors = sectors(last);
    for missing in 1_u32..(1 << sectors.len()) {
        let mut bytes = image.with_zeros();
        for (i, sector) in sectors.iter().enumerate() {
            if missing & (1 << i) != 0 {
                bytes[sector.clone()].fill(0);
            }
        }
        assert_eq!(2, assert_opens(&bytes, &format!("missing={missing:b}"))?);
    }

    Ok(())
}

in_parts!(
    flipped_bits_without_guards,
    check_flipped_bits_without_guards
);

fn check_flipped_bits_without_guards(mut part: Part) -> crate::Result<()> {
    let image = write_without_guards(&[10, 100, 300]);

    for (at, bit) in image.bits() {
        if !part.has_next() {
            continue;
        }
        let batch = image
            .batches
            .iter()
            .position(|batch| batch.contains(&at))
            .expect("should be in a batch");

        // The seqno is not checked
        if (5..START_BYTES).contains(&(at - image.batches[batch].start)) {
            continue;
        }

        let what = format!("bit {bit} of byte {at}");
        let mut bytes = image.with_zeros();
        bytes[at] ^= 1 << bit;

        let recovered = recover(&bytes, JournalState::Active)?;
        if recovered.error.is_some() {
            check_refused(&recovered, &bytes, ANY, &what);
        } else {
            // A longer length in the last batch looks like one that was cut off
            assert_eq!(2, batch, "{what}");
            assert_eq!(vec![100, 101], recovered.seqnos, "{what}");
        }
    }
    Ok(())
}

/// They do not say what was synced either, so nothing is dropped if a batch follows the damage.
#[test]
fn damage_before_batch_without_guard() -> crate::Result<()> {
    // The whole journal, the last batch, and the last two batches are from an older release
    let mut without = write_without_guards(&[10, 5_000]);
    without.push_without_guard(b"after");

    let mut last = write_noise(&[10], PersistMode::SyncAll)?;
    last.push_without_guard(&noise(5_000));
    last.push_without_guard(b"after");

    for image in [&without, &last] {
        let damaged = image.batches[1].clone();
        for sector in sectors(damaged.clone()).into_iter().skip(1) {
            let mut bytes = image.with_zeros();
            bytes[sector.clone()].fill(0);
            assert_refused(
                &bytes,
                JournalState::Active,
                MID_JOURNAL,
                &format!("missing sector {sector:?}"),
            )?;
        }
        for at in [damaged.start + 50, damaged.end - 1] {
            let mut bytes = image.with_zeros();
            bytes[at] ^= 1;
            assert_refused(&bytes, JournalState::Active, MID_JOURNAL, "flipped bit")?;
        }
    }
    Ok(())
}

/// The exception is the first batch that an older release writes to a journal that has a key. If
/// its beginning is lost, it cannot be told from an unfinished one of this version. A copy is kept
/// of it and of all that follows.
#[test]
fn lost_beginning_of_the_first_batch_without_guard() -> crate::Result<()> {
    let mut image = write_noise(&[10], PersistMode::SyncAll)?;
    image.push_without_guard(&noise(5_000));
    image.push_without_guard(b"after");
    image.push_without_guard(b"and after that");

    let first = sectors(image.batches[1].clone()).remove(0);
    let mut bytes = image.with_zeros();
    bytes[first].fill(0);

    let recovered = recover(&bytes, JournalState::Active)?;
    assert!(recovered.error.is_none());
    assert_eq!(vec![100], recovered.seqnos);
    let start = image.batches[1].start;
    assert!(recovered.copies == [bytes[start..image.bytes.len()].to_vec()]);

    // The beginning of any other one tells nothing either, but the batch before it does
    let first = sectors(image.batches[2].clone()).remove(0);
    let mut bytes = image.with_zeros();
    bytes[first].fill(0);
    assert_refused(
        &bytes,
        JournalState::Active,
        MID_JOURNAL,
        "beginning of the second one",
    )
}

/// Looking for batches after the damage takes no longer for values that look like many.
#[test]
fn many_misleading_starts() -> crate::Result<()> {
    let (_, value) = hostile_values(900_000)?.remove(5);

    let image = write(&[noise(10), value.clone()], PersistMode::Buffer)?;
    let mut bytes = image.with_zeros();
    let last = image.batches[1].clone();
    bytes[last.start + SECTOR..last.start + 3 * SECTOR].fill(0);
    assert_eq!(1, assert_opens(&bytes, "with a key")?);

    let mut image = write_without_guards(&[10]);
    image.push_without_guard(&value);
    let mut bytes = image.with_zeros();
    bytes[image.bytes.len() - END_BYTES - 1] ^= 1;
    assert_refused(&bytes, JournalState::Active, ANY, "without a key")
}

/// A journal can be a value, even a copy of the one it is written to.
#[test]
fn journal_inside_of_itself() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    for seqno in 100..103 {
        writer.write_raw(1, b"a", &noise(100), ValueType::Value, seqno)?;
        writer.persist(PersistMode::SyncAll)?;
    }

    let start = writer.pos()? as usize;
    let copy = std::fs::read(&path)?[..start].to_vec();
    writer.write_raw(1, b"journal", &copy, ValueType::Value, 103)?;
    writer.persist(PersistMode::Buffer)?;
    let end = writer.pos()? as usize;

    let mut written = std::fs::read(&path)?;
    written.truncate(end + ZEROS);

    for sector in sectors(start..end) {
        let mut bytes = written.clone();
        bytes[sector.clone()].fill(0);
        assert_eq!(3, assert_opens(&bytes, &format!("missing {sector:?}"))?);
    }
    Ok(())
}

/// A sync without a write before it does not make the journal longer.
#[test]
fn sync_marks_are_written_once() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let mut writer = Writer::create_new(folder.path().join("0.jnl"))?;
    let mark = MARK_BYTES as u64;

    assert_eq!(mark, writer.pos()?);
    writer.persist(PersistMode::SyncAll)?;
    assert_eq!(mark, writer.pos()?);

    writer.write_raw(1, b"a", b"a", ValueType::Value, 100)?;
    let end = writer.pos()?;
    writer.persist(PersistMode::Buffer)?;
    assert_eq!(end, writer.pos()?);

    for _ in 0..3 {
        writer.persist(PersistMode::SyncData)?;
        assert_eq!(end + mark, writer.pos()?);
    }
    Ok(())
}

fn resume(path: &std::path::Path) -> crate::Result<(Writer, usize)> {
    let mut reader = JournalBatchReader::new(JournalReader::new(path)?, JournalState::Active);
    let mut count = 0;
    for batch in reader.by_ref() {
        batch?;
        count += 1;
    }

    reader.write_back()?;
    let mut writer = Writer::from_file(path)?;
    writer.resume(reader.key(), reader.ends_in_proof())?;
    Ok((writer, count))
}

/// Guards know where their batch is and what was synced before it, and have the same key, also
/// in a journal that was opened again.
#[test]
fn guards() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");

    // Where each batch starts, and what was synced before it
    let mut expected = vec![(0, 0)];
    let mut writer = Writer::create_new(&path)?;
    let mut end = std::fs::read(&path)?
        .iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |last| last as u64 + 1);
    let mut synced = end;

    for round in 0..3_usize {
        if round > 0 {
            drop(writer);

            let (resumed, count) = resume(&path)?;
            assert_eq!(round * 3, count);
            writer = resumed;

            // The journal did not end in a mark
            expected.push((end, end));
            end = std::fs::metadata(&path)?.len();
            synced = end;

            // Now it does
            drop(writer);
            writer = resume(&path)?.0;
            assert_eq!(end, std::fs::metadata(&path)?.len());
        }

        let mut push = |len: usize, synced: u64| {
            expected.push((end, synced));
            end += len as u64;
        };

        push(
            writer.write_raw(1, b"a", &noise(10_000), ValueType::Value, 100)?,
            synced,
        );
        push(writer.write_clear(1, 101)?, synced);

        writer.persist(PersistMode::SyncAll)?;
        synced = end;
        expected.push((end, synced));
        end += MARK_BYTES as u64;

        expected.push((end, synced));
        end += writer.write_raw(1, b"b", b"", ValueType::Tombstone, 102)? as u64;
        writer.persist(PersistMode::Buffer)?;
    }

    let bytes = std::fs::read(&path)?;
    let mut keys = vec![];
    for (position, synced) in expected {
        let mut work = usize::MAX;
        let guard = check_batch(&bytes[position as usize..], &mut work)
            .expect("should be intact")
            .guard
            .expect("should have a guard");
        assert_eq!((position, synced), (guard.position, guard.synced));
        keys.push(guard.key);
    }
    keys.dedup();
    assert_eq!(1, keys.len());
    Ok(())
}

/// Keys cannot be known from outside, so every journal has its own.
#[test]
fn journals_have_different_keys() -> crate::Result<()> {
    let key = |image: &Image| {
        let mut work = usize::MAX;
        check_batch(&image.bytes, &mut work)
            .expect("should be intact")
            .guard
            .expect("should have a guard")
            .key
    };
    let first = write(&[], PersistMode::Buffer)?;
    let second = write(&[], PersistMode::Buffer)?;
    assert_ne!(key(&first), key(&second));
    Ok(())
}

/// Once a journal of an older release was recovered, what it holds counts as synced.
#[test]
fn recovered_journal_without_guards_is_marked() -> crate::Result<()> {
    let image = write_without_guards(&[10, 5_000]);
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    std::fs::write(&path, image.with_zeros())?;

    let (writer, count) = resume(&path)?;
    assert_eq!(2, count);
    drop(writer);

    let bytes = std::fs::read(&path)?;
    assert_eq!(image.bytes.len() + MARK_BYTES, bytes.len());
    assert_eq!(2, assert_opens(&bytes, "with a mark")?);

    for sector in sectors(image.batches[1].clone()) {
        let mut bytes = bytes.clone();
        bytes[sector.clone()].fill(0);
        assert_refused(
            &bytes,
            JournalState::Active,
            MID_JOURNAL,
            &format!("missing sector {sector:?}"),
        )?;
    }
    Ok(())
}

/// The mark that ends a sealed journal is written before its sync. If the next journal was not
/// created, nothing proves that the sync happened, so recovery adds a mark that does.
#[test]
fn mark_of_an_unfinished_rotation_proves_nothing() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    let batch = writer.write_raw(1, b"a", &noise(5_000), ValueType::Value, 100)?;
    writer.rotate()?;
    drop(writer);
    std::fs::remove_file(folder.path().join("1.jnl"))?;

    let (writer, count) = resume(&path)?;
    assert_eq!(1, count);
    drop(writer);

    // The first mark, the batch, the mark of the rotation and the one of the recovery
    let bytes = std::fs::read(&path)?;
    assert_eq!(MARK_BYTES + batch + 2 * MARK_BYTES, bytes.len());

    let mut work = usize::MAX;
    let guard = |at: usize, work: &mut usize| {
        check_batch(&bytes[at..], work)
            .expect("should be intact")
            .guard
            .expect("should have a guard")
    };
    let rotation = guard(MARK_BYTES + batch, &mut work);
    assert!(rotation.synced < rotation.position);
    let recovery = guard(2 * MARK_BYTES + batch, &mut work);
    assert_eq!(recovery.position, recovery.synced);
    Ok(())
}

#[test]
fn journal_is_written_after_a_discarded_batch() -> crate::Result<()> {
    let image = write_noise(&[10, 10, 5_000], PersistMode::Buffer)?;
    let mut bytes = image.with_zeros();
    bytes[1_024..2_048].fill(0);

    let recovered = recover(&bytes, JournalState::Active)?;
    assert!(recovered.error.is_none());

    let (mut writer, count) = resume(&recovered.path)?;
    assert_eq!(2, count);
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
