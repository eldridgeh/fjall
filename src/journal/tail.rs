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
//! Anything else did not come from an unfinished write, and neither did a damaged batch that
//! intact batches follow. Cutting those off would drop batches that were reported as durable.

use super::{
    batch_reader::JournalState,
    entry::{Tag, CLEAR_BYTES, END_BYTES, ITEM_HEADER_BYTES, START_BYTES},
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
        if self.has_intact_batch() {
            return Some(JournalRecoveryError::MidJournalCorruption);
        }

        let is_unfinished = if self.ends_in_end_marker() {
            // The batch was written as a whole, so it is unfinished only if a part of it did not
            // reach the disk. All of a sealed journal did.
            self.state == JournalState::Active && self.has_missing_sector()
        } else {
            let end = self.start + self.bytes.len() as u64;

            // The batch goes on where nothing was written
            self.reached > end
                || (self.state == JournalState::Active && self.has_missing_sector())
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

    /// Whether a sector holds only zeros.
    fn has_missing_sector(&self) -> bool {
        // The batch shares its first sector with the batch before it. A single zero there is as
        // likely a damaged byte as a missing sector, so it does not count.
        #[expect(clippy::cast_possible_truncation, reason = "less than SECTOR_BYTES")]
        let used = (self.start % SECTOR_BYTES as u64) as usize;
        let shared = (SECTOR_BYTES - used) % SECTOR_BYTES;
        let (first, rest) = self
            .bytes
            .split_at_checked(shared)
            .unwrap_or((self.bytes, &[]));

        let is_zero = |sector: &[u8]| sector.iter().all(|byte| *byte == 0);

        (first.len() > 1 && is_zero(first)) || rest.chunks(SECTOR_BYTES).any(is_zero)
    }

    /// Whether an intact batch starts anywhere after the start of the tail.
    fn has_intact_batch(&self) -> bool {
        // A value can hold anything, including many beginnings of batches that all run on to the
        // end of the tail. Bounding the work keeps recovery linear: past it, the tail counts as
        // damaged, which loses nothing.
        let mut work = self.bytes.len().saturating_mul(16).saturating_add(1 << 20);

        (1..self.bytes.len()).any(|at| {
            let Some(bytes) = self.bytes.get(at..) else {
                return false;
            };
            is_intact_batch(bytes, &mut work)
        })
    }
}

/// Returns the checksum in an end marker, if it is one.
pub fn parse_end(bytes: &[u8; END_BYTES]) -> Option<u64> {
    let (tag, rest) = bytes.split_first()?;
    let (checksum, magic) = rest.split_first_chunk()?;
    (*tag == u8::from(Tag::End) && magic == MAGIC_BYTES).then(|| u64::from_le_bytes(*checksum))
}

/// Whether `bytes` start with a batch that matches its checksum.
///
/// Also returns `true` once `work` is used up.
fn is_intact_batch(bytes: &[u8], work: &mut usize) -> bool {
    check_batch(bytes, work).unwrap_or_default()
}

fn check_batch(bytes: &[u8], work: &mut usize) -> Option<bool> {
    let (start, body) = bytes.split_first_chunk::<START_BYTES>()?;
    if *start.first()? != u8::from(Tag::Start) {
        return None;
    }
    let item_count = u32::from_le_bytes(*start.get(1..)?.first_chunk()?);

    let mut rest = body;
    for _ in 0..item_count {
        let Some(left) = work.checked_sub(1) else {
            return Some(true);
        };
        *work = left;

        let entry_bytes = match Tag::try_from(*rest.first()?).ok()? {
            Tag::Item => {
                let header = rest.first_chunk::<ITEM_HEADER_BYTES>()?;
                let lens = header.last_chunk::<10>()?;
                let (key_len, value_lens) = lens.split_first_chunk::<2>()?;
                let on_disk_value_len = value_lens.last_chunk::<4>()?;

                ITEM_HEADER_BYTES
                    .checked_add(usize::from(u16::from_le_bytes(*key_len)))?
                    .checked_add(u32::from_le_bytes(*on_disk_value_len) as usize)?
            }
            Tag::Clear => CLEAR_BYTES,
            Tag::Start | Tag::End => return None,
        };
        rest = rest.get(entry_bytes..)?;
    }

    let checksum = parse_end(rest.first_chunk()?)?;
    let items = body.get(..body.len() - rest.len())?;

    let Some(left) = work.checked_sub(items.len()) else {
        return Some(true);
    };
    *work = left;

    Some(xxh3_64(items) == checksum)
}
