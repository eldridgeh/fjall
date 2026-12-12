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
//! A damaged batch that was synced did not come from an unfinished write. Cutting it off would
//! drop batches that were reported as durable. Every batch says how much of the journal was synced
//! before it, and a mark is written after every sync, so what follows the damaged batch tells.
//!
//! What a value holds never turns an unfinished write into damage: otherwise, whoever chooses a
//! value could keep the database from opening after a power loss. A value can look like a batch
//! or the end of one, so only the key of the journal (see [`Guard`]) proves that something is a
//! batch.
//!
//! Releases without guards did not write any of this. For what they wrote last in a journal, all
//! there is to go by is what an unfinished write looks like. Anything else is taken as damage.

use super::{
    batch_reader::JournalState,
    entry::{Tag, CLEAR_BYTES, END_BYTES, ITEM_HEADER_BYTES, START_BYTES},
    guard::Guard,
};
use crate::{file::MAGIC_BYTES, keyspace::InternalKeyspaceId, JournalRecoveryError};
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

    /// The key of the journal, if the tail was written with it
    pub key: Option<u64>,
}

/// Whether `bytes` start with a batch of a release without guards.
///
/// What is missing is zero, like the keyspace ID of a guard, so an unfinished batch that should
/// have a guard never looks like this.
///
/// If such a release went on with a journal that has a key, and the beginning of its first batch is
/// lost, this cannot tell. The batch then counts as one with a guard. Nothing proves that it was
/// synced, because that release writes no marks, so it is cut off with all batches after it, and a
/// copy is kept. Its other batches follow one without a guard, so they are not affected.
pub fn is_batch_without_guard(bytes: &[u8]) -> bool {
    let Some((start, entry)) = bytes.split_first_chunk::<START_BYTES>() else {
        return false;
    };
    if start.first() != Some(&u8::from(Tag::Start)) {
        return false;
    }

    match entry.first().map(|tag| Tag::try_from(*tag)) {
        Some(Ok(Tag::Item)) => split_item(entry)
            .is_some_and(|(keyspace_id, key, ..)| keyspace_id != 0 && !Guard::is_key(key)),
        Some(Ok(Tag::Clear)) => true,
        _ => false,
    }
}

/// What to make of a tail
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
    /// The process stopped while it wrote the batch, so that was never synced
    CutOff,

    /// An unfinished write, as far as can be told, so a copy is kept
    ///
    /// If the mark of the last sync did not reach the disk, damage after that sync looks the same.
    Unfinished,

    Damaged(JournalRecoveryError),
}

impl Tail<'_> {
    /// `reason` is why the batch at the start of the tail was not accepted.
    pub fn examine(&self, reason: JournalRecoveryError) -> Verdict {
        let following = self.following_batches();

        if matches!(following, Following::Synced) {
            return Verdict::Damaged(JournalRecoveryError::MidJournalCorruption);
        }

        // The batch goes on where nothing was written. If there is the end of one anywhere, a
        // damaged length may have skipped it, so this may have been a whole batch, and even a
        // synced one, if the mark after it is not whole. The end can also be a part of a value.
        let is_cut_off = matches!(following, Following::None)
            && self.reached > self.start + self.bytes.len() as u64;
        let is_plainly_cut_off = is_cut_off && !self.has_missing_sector() && !self.has_end_marker();

        match self.state {
            JournalState::Active if is_plainly_cut_off => Verdict::CutOff,

            // Every sync is followed by a mark, so nothing here is known to have been synced
            JournalState::Active if self.key.is_some() => Verdict::Unfinished,

            // There are no marks to go by, only what an unfinished write looks like
            JournalState::Active if is_cut_off || self.has_missing_sector() => Verdict::Unfinished,

            // Sealed journals end in a mark, and all of it did reach the disk
            JournalState::Sealed if self.key.is_some() => Verdict::Damaged(reason),

            // Older releases went on to seal a journal after a write to it had failed
            JournalState::Sealed if is_cut_off => Verdict::Unfinished,

            // This can have been a batch: there are others after it, or an end marker, or all the
            // items with something else in the place of one
            _ if matches!(following, Following::Unsynced) => {
                Verdict::Damaged(JournalRecoveryError::MidJournalCorruption)
            }
            _ if reason == JournalRecoveryError::TooManyItems || self.has_end_marker() => {
                Verdict::Damaged(reason)
            }
            _ => Verdict::Unfinished,
        }
    }

    fn has_end_marker(&self) -> bool {
        self.bytes
            .windows(END_BYTES)
            .filter_map(|bytes| bytes.first_chunk())
            .any(|end| parse_end(end).is_some())
    }

    /// Whether a sector holds only zeros.
    fn has_missing_sector(&self) -> bool {
        // The batch shares its first sector with the batch before it
        #[expect(clippy::cast_possible_truncation, reason = "less than SECTOR_BYTES")]
        let used = (self.start % SECTOR_BYTES as u64) as usize;
        let shared = (SECTOR_BYTES - used) % SECTOR_BYTES;
        let (first, rest) = self
            .bytes
            .split_at_checked(shared)
            .unwrap_or((self.bytes, &[]));

        let is_zero = |sector: &[u8]| sector.iter().all(|byte| *byte == 0);

        (!first.is_empty() && is_zero(first)) || rest.chunks(SECTOR_BYTES).any(is_zero)
    }

    /// Looks for intact batches that start anywhere after the start of the tail.
    fn following_batches(&self) -> Following {
        // Without a key, anything that looks like a batch has to be checked, and a value can hold
        // many beginnings of batches that all run on to the end of the tail. Past this much work
        // the tail counts as damaged, which loses nothing.
        //
        // With a key, only what is a batch is checked. Batches do not overlap, so that takes one
        // pass over the tail, and has no limit.
        let mut work = if self.key.is_some() {
            usize::MAX
        } else {
            self.bytes.len().saturating_mul(16).saturating_add(1 << 20)
        };

        let mut following = Following::None;
        let mut at = 1;

        while let Some(bytes) = self.bytes.get(at..).filter(|bytes| !bytes.is_empty()) {
            let is_candidate = match (peek_guard(bytes), self.key) {
                // A batch at another position is a copy inside of a value
                (Some(guard), key) => {
                    guard.position == self.start + at as u64
                        && key.is_none_or(|key| key == guard.key)
                }
                (None, key) => key.is_none(),
            };

            if !is_candidate {
                at += 1;
                continue;
            }

            match check_batch(bytes, &mut work) {
                Ok(batch) => {
                    // When it was written, was it known that the damaged batch was synced?
                    if batch.guard.is_none_or(|guard| guard.synced > self.start) {
                        return Following::Synced;
                    }
                    following = Following::Unsynced;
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
    Unsynced,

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

    let mut rest = body;
    for _ in 0..item_count {
        spend(work, 1)?;
        rest = entry_bytes(rest)
            .and_then(|len| rest.get(len..))
            .ok_or(NotIntact)?;
    }

    let checksum = rest.first_chunk().and_then(parse_end).ok_or(NotIntact)?;
    let items = body.get(..body.len() - rest.len()).ok_or(NotIntact)?;
    spend(work, items.len())?;

    // A start marker that does not match its guard is damaged too
    let guard = peek_guard(bytes);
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

/// Whether `bytes` are one mark, and nothing else.
pub fn is_mark(bytes: &[u8]) -> bool {
    let mut work = usize::MAX;
    check_batch(bytes, &mut work).is_ok_and(|batch| {
        batch.len == bytes.len() && batch.guard.is_some_and(|guard| guard.item_count == 1)
    })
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

/// Returns the guard of the batch that `bytes` seem to start with, without checking the batch.
fn peek_guard(bytes: &[u8]) -> Option<Guard> {
    let (start, items) = bytes.split_first_chunk::<START_BYTES>()?;
    if *start.first()? != u8::from(Tag::Start) {
        return None;
    }

    let (keyspace_id, key, value_len, rest) = split_item(items)?;

    (*items.first()? == u8::from(Tag::Item) && Guard::is_guard(keyspace_id, key))
        .then(|| rest.get(..value_len as usize).and_then(Guard::decode))
        .flatten()
}

/// Returns the keyspace ID, the key and the on-disk value length of an item, and what follows.
fn split_item(bytes: &[u8]) -> Option<(InternalKeyspaceId, &[u8], u32, &[u8])> {
    let (header, rest) = bytes.split_first_chunk::<ITEM_HEADER_BYTES>()?;
    let keyspace_id = u64::from_le_bytes(*header.get(3..)?.first_chunk()?);
    let key_len = u16::from_le_bytes(*header.get(11..)?.first_chunk()?);
    let on_disk_value_len = u32::from_le_bytes(*header.last_chunk()?);

    let (key, rest) = rest.split_at_checked(usize::from(key_len))?;

    Some((keyspace_id, key, on_disk_value_len, rest))
}
