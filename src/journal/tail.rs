// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Tells an unfinished write at the end of a journal from damage.
//!
//! Until a journal is synced, the pages written since the last sync reach the disk in any
//! order, or not at all. A power loss then leaves zeros where a page is missing, because
//! journals are preallocated with zeros (or grow past their end, which reads as zeros too) and
//! journal files are never reused. A process that stops in the middle of a write leaves the
//! beginning of a batch, followed by zeros or the end of the file.
//!
//! Anything else did not come from an unfinished write, and neither did a damaged batch that is
//! followed by a batch that was written after it was synced. Cutting those off would drop
//! batches that were reported as durable.

use super::{
    batch_reader::JournalState,
    entry::{Tag, CLEAR_BYTES, END_BYTES, ITEM_HEADER_BYTES, START_BYTES},
    guard::Guard,
};
use crate::{file::MAGIC_BYTES, JournalRecoveryError};
use xxhash_rust::xxh3::xxh3_64;

/// The smallest unit a disk writes as a whole
const SECTOR_BYTES: usize = 512;

/// What a journal holds after its last intact batch
pub struct Tail<'a> {
    /// Everything up to the last byte that is not zero
    pub bytes: &'a [u8],

    /// Position of `bytes` in the journal
    pub start: u64,

    /// Where the entry that could not be accepted ends, in the journal
    pub reached: u64,

    pub state: JournalState,
}

impl Tail<'_> {
    /// Returns what is wrong with the journal, or `None` if it ends in an unfinished write.
    ///
    /// `reason` is why the batch at the start of the tail was not accepted.
    pub fn damage(&self, reason: JournalRecoveryError) -> Option<JournalRecoveryError> {
        match self.following_batches() {
            Following::None => {}
            // Like the damaged batch, they were written since the last sync. Pages reach the disk
            // in any order, so a power loss can keep them and lose sectors before them.
            Following::Unsynced { first }
                if self.state == JournalState::Active
                    && self.has_missing_sector(self.sector_start(first)) =>
            {
                return None;
            }
            Following::Unsynced { .. } | Following::Synced => {
                return Some(JournalRecoveryError::MidJournalCorruption);
            }
        }

        let is_unfinished = if self.ends_in_end_marker() {
            // The batch was written as a whole, so it is unfinished only if a part of it did not
            // reach the disk. All of a sealed journal did.
            self.state == JournalState::Active && self.has_missing_sector(self.bytes.len())
        } else {
            let end = self.start + self.bytes.len() as u64;

            // The batch goes on where nothing was written
            self.reached > end
                || (self.state == JournalState::Active && self.has_missing_sector(self.bytes.len()))
                // No batch was ever completed here: there is no end marker, nor all the items of a
                // batch with something else in the place of one
                || (reason != JournalRecoveryError::TooManyItems && !self.has_end_marker())
        };

        (!is_unfinished).then_some(reason)
    }

    fn ends_in_end_marker(&self) -> bool {
        self.bytes
            .last_chunk::<END_BYTES>()
            .is_some_and(|end| parse_end(end).is_some())
    }

    fn has_end_marker(&self) -> bool {
        self.bytes
            .windows(END_BYTES)
            .filter_map(|bytes| bytes.first_chunk())
            .any(|end| parse_end(end).is_some())
    }

    /// Returns where the sector that holds the byte at `at` starts in the tail.
    ///
    /// The sector that an intact batch starts in did reach the disk.
    fn sector_start(&self, at: usize) -> usize {
        #[expect(clippy::cast_possible_truncation, reason = "less than SECTOR_BYTES")]
        let offset = ((self.start + at as u64) % SECTOR_BYTES as u64) as usize;
        at.saturating_sub(offset)
    }

    /// Whether a sector in the first `len` bytes holds only zeros.
    fn has_missing_sector(&self, len: usize) -> bool {
        let bytes = self.bytes.get(..len).unwrap_or(self.bytes);

        // The batch shares its first sector with the batch before it. A single zero there is as
        // likely a damaged byte as a missing sector, so it does not count.
        #[expect(clippy::cast_possible_truncation, reason = "less than SECTOR_BYTES")]
        let used = (self.start % SECTOR_BYTES as u64) as usize;
        let shared = (SECTOR_BYTES - used) % SECTOR_BYTES;
        let (first, rest) = bytes.split_at_checked(shared).unwrap_or((bytes, &[]));

        let is_zero = |sector: &[u8]| sector.iter().all(|byte| *byte == 0);

        (first.len() > 1 && is_zero(first)) || rest.chunks(SECTOR_BYTES).any(is_zero)
    }

    /// Looks for intact batches that start anywhere after the start of the tail.
    fn following_batches(&self) -> Following {
        // A value can hold anything, including many beginnings of batches that all run on to the
        // end of the tail. Bounding the work keeps recovery linear: past it, the tail counts as
        // damaged, which loses nothing.
        let mut work = self.bytes.len().saturating_mul(16).saturating_add(1 << 20);

        let mut following = Following::None;
        let mut at = 1;

        while let Some(bytes) = self.bytes.get(at..).filter(|bytes| !bytes.is_empty()) {
            match check_batch(bytes, &mut work) {
                // A batch at another position is a copy inside of a value
                Ok(batch)
                    if batch
                        .guard
                        .is_some_and(|guard| guard.position != self.start + at as u64) =>
                {
                    at += 1;
                }
                Ok(batch) => {
                    // When it was written, was it known that the damaged batch was synced?
                    if batch.guard.is_none_or(|guard| guard.synced > self.start) {
                        return Following::Synced;
                    }
                    if matches!(following, Following::None) {
                        following = Following::Unsynced { first: at };
                    }
                    at += batch.len;
                }
                Err(NotIntact) if work == 0 => return Following::Synced,
                Err(NotIntact) => at += 1,
            }
        }

        following
    }
}

/// The intact batches after a damaged one
enum Following {
    None,

    /// Every one of them was written before the damaged batch was synced
    Unsynced {
        /// Where the first one starts in the tail
        first: usize,
    },

    /// The damaged batch was synced before one of them was written, or may have been
    Synced,
}

/// Returns the checksum in an end marker, if it is one.
pub fn parse_end(bytes: &[u8; END_BYTES]) -> Option<u64> {
    let (tag, rest) = bytes.split_first()?;
    let (checksum, magic) = rest.split_first_chunk()?;
    (*tag == u8::from(Tag::End) && magic == MAGIC_BYTES).then(|| u64::from_le_bytes(*checksum))
}

/// A batch that matches its checksum
#[derive(Debug)]
pub struct IntactBatch {
    pub guard: Option<Guard>,

    /// Size of the whole batch
    pub len: usize,
}

#[derive(Debug)]
pub struct NotIntact;

/// Checks whether `bytes` start with a batch that matches its checksum.
///
/// Takes what it looks at from `work`, and stops when that is used up.
pub fn check_batch(bytes: &[u8], work: &mut usize) -> Result<IntactBatch, NotIntact> {
    let (start, body) = bytes.split_first_chunk::<START_BYTES>().ok_or(NotIntact)?;
    let [tag, item_count @ .., _, _, _, _, _, _, _, _] = start;
    if *tag != u8::from(Tag::Start) {
        return Err(NotIntact);
    }
    let item_count = u32::from_le_bytes(*item_count);

    let mut guard = None;
    let mut rest = body;
    for i in 0..item_count {
        spend(work, 1)?;

        let entry = rest;
        let entry_bytes = entry_bytes(entry).ok_or(NotIntact)?;
        rest = entry.get(entry_bytes..).ok_or(NotIntact)?;

        if i == 0 {
            guard = entry.get(..entry_bytes).and_then(decode_guard);
        }
    }

    let checksum = rest.first_chunk().and_then(parse_end).ok_or(NotIntact)?;
    let items = body.get(..body.len() - rest.len()).ok_or(NotIntact)?;
    spend(work, items.len())?;

    // A start marker that does not match its guard is damaged too
    let seqno = start.last_chunk().map(|bytes| u64::from_le_bytes(*bytes));
    let is_start_intact =
        guard.is_none_or(|guard| guard.item_count == item_count && Some(guard.seqno) == seqno);

    if is_start_intact && xxh3_64(items) == checksum {
        Ok(IntactBatch {
            guard,
            len: START_BYTES + items.len() + END_BYTES,
        })
    } else {
        Err(NotIntact)
    }
}

fn spend(work: &mut usize, amount: usize) -> Result<(), NotIntact> {
    *work = work.saturating_sub(amount);
    if *work == 0 {
        Err(NotIntact)
    } else {
        Ok(())
    }
}

/// Returns the size of the item or clear marker that `bytes` start with.
fn entry_bytes(bytes: &[u8]) -> Option<usize> {
    match Tag::try_from(*bytes.first()?).ok()? {
        Tag::Item => {
            let header = bytes.first_chunk::<ITEM_HEADER_BYTES>()?;
            let (key_len, value_lens) = header.last_chunk::<10>()?.split_first_chunk()?;
            let on_disk_value_len = value_lens.last_chunk()?;

            ITEM_HEADER_BYTES
                .checked_add(usize::from(u16::from_le_bytes(*key_len)))?
                .checked_add(u32::from_le_bytes(*on_disk_value_len) as usize)
        }
        Tag::Clear => Some(CLEAR_BYTES),
        Tag::Start | Tag::End => None,
    }
}

fn decode_guard(item: &[u8]) -> Option<Guard> {
    let (header, rest) = item.split_first_chunk::<ITEM_HEADER_BYTES>()?;
    let keyspace_id = u64::from_le_bytes(*header.get(3..)?.first_chunk()?);
    let key_len = u16::from_le_bytes(*header.get(11..)?.first_chunk()?);
    let (key, value) = rest.split_at_checked(usize::from(key_len))?;

    (header.first() == Some(&u8::from(Tag::Item)) && Guard::is_guard(keyspace_id, key))
        .then(|| Guard::decode(value))
        .flatten()
}
