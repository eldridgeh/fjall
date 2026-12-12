// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    discarded,
    entry::{RawEntry, END_BYTES},
    guard::Guard,
    reader::JournalReader,
    tail::{self, Tail, Verdict},
};
use crate::{
    keyspace::InternalKeyspaceId,
    step::{step, Step},
    JournalRecoveryError,
};
use lsm_tree::{SeqNo, UserKey, UserValue, ValueType};
use xxhash_rust::xxh3::Xxh3;

#[derive(Debug)]
pub struct ReadBatchItem {
    pub keyspace_id: InternalKeyspaceId,
    pub key: UserKey,
    pub value: UserValue,
    pub value_type: ValueType,
}

#[derive(Debug)]
pub struct Batch {
    pub(crate) seqno: SeqNo,
    pub(crate) items: Vec<ReadBatchItem>,
    pub(crate) cleared_keyspaces: Vec<InternalKeyspaceId>,
}

/// Whether a journal was still written to when the database was last open
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalState {
    Active,

    /// The journal was synced as a whole before the next one was created
    Sealed,
}

/// What was found instead of a batch to replay
enum Stop {
    /// Reading failed, which says nothing about what the journal holds
    Failed(crate::Error),

    /// The batch at this position is a mark
    Mark,

    /// There is no intact batch at this position
    NoBatch {
        reason: JournalRecoveryError,

        /// Where the entry that could not be accepted ends
        reached: u64,
    },
}

/// Reads the batches in a journal file.
///
/// Where no further batch can be read, the journal either ends (cleanly, or in a batch that
/// was still being written when the process or the machine stopped), or it is damaged. The end
/// is cut off, so that the next batch is written after the last intact one. Damage is an
/// error, and leaves the file as it is. [`Tail`] tells the two apart.
#[expect(clippy::module_name_repetitions)]
pub struct JournalBatchReader {
    reader: JournalReader,
    state: JournalState,

    /// End of the last intact batch
    last_valid_pos: u64,

    /// The key in the last guard that was read, see [`Guard`]
    key: Option<u64>,

    /// Whether the last intact batch has a guard
    is_key_current: bool,

    /// Whether the last intact batch is a mark that proves that everything before it was synced
    ///
    /// The mark that ends a sealed journal does not: it is written before the sync. Only the next
    /// journal proves that, and it does not exist if the process stopped in between.
    ends_in_proof: bool,

    /// Up to where the journal is proven to be synced, which is where a batch ends
    proven: u64,

    is_finished: bool,
}

impl JournalBatchReader {
    pub fn new(reader: JournalReader, state: JournalState) -> Self {
        Self {
            reader,
            state,
            last_valid_pos: 0,
            key: None,
            is_key_current: false,
            ends_in_proof: false,
            proven: 0,
            is_finished: false,
        }
    }

    /// Returns the key of the journal, if it has one.
    pub(crate) fn key(&self) -> Option<u64> {
        self.key
    }

    /// Whether the journal ends in a mark that proves that everything before it was synced.
    pub(crate) fn ends_in_proof(&self) -> bool {
        self.ends_in_proof
    }

    /// Makes certain that all batches that were read are on the disk.
    ///
    /// The process that wrote them may have stopped because a sync failed. The operating system can
    /// then still have them in its cache, but take them for written, so a sync alone does nothing.
    /// What no later batch or mark proves to be synced is written again, where it was, with the
    /// same bytes. If that stops halfway, the disk has some sectors more than before, and nothing
    /// says yet that they are synced, so the next recovery can handle the rest.
    pub(crate) fn write_back(&mut self) -> crate::Result<()> {
        let end = self.last_valid_pos;
        self.reader.write_back(self.proven, end)?;

        // The cache may have lost the bytes after they were read for the first time. Then they were
        // read from the disk again to be written back, so they have to be checked again.
        self.reader.rewind(self.proven)?;
        while self.reader.pos() < end {
            match self.read_batch() {
                Ok(_) | Err(Stop::Mark) => {}
                Err(Stop::Failed(e)) => return Err(e),
                Err(Stop::NoBatch { reason, .. }) => {
                    log::error!(
                        "Journal {} could not be written back: {reason}",
                        self.reader.path.display(),
                    );
                    return Err(crate::Error::JournalRecovery(reason));
                }
            }
        }

        Ok(())
    }

    fn read_entry(&mut self, hasher: &mut Xxh3) -> Result<RawEntry, Stop> {
        self.reader
            .read_entry(hasher)
            .map_err(|e| stop(e, self.reader.pos()))
    }

    fn read_batch(&mut self) -> Result<Batch, Stop> {
        // The checksum covers the items only
        let RawEntry::Start { item_count, seqno } = self.read_entry(&mut Xxh3::new())? else {
            return Err(self.no_batch(JournalRecoveryError::InvalidEntry));
        };

        let mut hasher = Xxh3::new();
        let mut raw_items = Vec::with_capacity(10);
        let mut cleared_keyspaces = Vec::new();

        let mut guard = None;

        for i in 0..item_count {
            match self.read_entry(&mut hasher)? {
                RawEntry::Item(item) if i == 0 && Guard::is_guard(item.keyspace_id, &item.key) => {
                    guard = Guard::decode(&item.on_disk_value)
                        .filter(|guard| (guard.item_count, guard.seqno) == (item_count, seqno));
                    if guard.is_none() {
                        return Err(self.no_batch(JournalRecoveryError::ChecksumMismatch));
                    }
                }
                RawEntry::Item(item) => raw_items.push(item),
                RawEntry::Clear { keyspace_id } => cleared_keyspaces.push(keyspace_id),
                RawEntry::Start { .. } | RawEntry::End => {
                    return Err(self.no_batch(JournalRecoveryError::InsufficientLength));
                }
            }
        }

        // Read as a whole, so that `reached` is the end of the batch whatever these bytes are
        let mut end = [0; END_BYTES];
        self.reader
            .read_raw(&mut end)
            .map_err(|e| stop(e.into(), self.reader.pos()))?;

        let Some(checksum) = tail::parse_end(&end) else {
            return Err(self.no_batch(JournalRecoveryError::TooManyItems));
        };
        if checksum != hasher.digest() {
            return Err(self.no_batch(JournalRecoveryError::ChecksumMismatch));
        }

        // The batch is what was written, so if it cannot be decoded, it is not damaged: this
        // version does not know how, and must not cut it off
        let items = raw_items
            .into_iter()
            .map(|item| {
                let (keyspace_id, key, value, value_type) = item.decode()?;
                Ok(ReadBatchItem {
                    keyspace_id,
                    key,
                    value,
                    value_type,
                })
            })
            .collect::<crate::Result<Vec<_>>>()
            .map_err(Stop::Failed)?;

        self.last_valid_pos = self.reader.pos();
        self.is_key_current = guard.is_some();
        self.key = guard.map(|guard| guard.key).or(self.key);

        if let Some(guard) = guard {
            self.proven = self.proven.max(guard.synced);
        }
        self.ends_in_proof = false;

        if let Some(guard) = guard.filter(|_| item_count == 1) {
            self.ends_in_proof = guard.synced == guard.position;
            return Err(Stop::Mark);
        }

        Ok(Batch {
            seqno,
            items,
            cleared_keyspaces,
        })
    }

    fn no_batch(&self, reason: JournalRecoveryError) -> Stop {
        Stop::NoBatch {
            reason,
            reached: self.reader.pos(),
        }
    }

    /// Ends the journal after the last intact batch, unless what follows is damage.
    fn finish(&mut self, reason: JournalRecoveryError, reached: u64) -> crate::Result<()> {
        let start = self.last_valid_pos;
        let bytes = self.reader.read_tail(start)?;

        if !bytes.is_empty() {
            let path = self.reader.path.display();
            let tail = Tail {
                bytes: &bytes,
                start,
                reached,
                state: self.state,
                key: self
                    .key
                    .filter(|_| self.is_key_current && !tail::is_batch_without_guard(&bytes)),
            };

            let len = bytes.len();

            match tail.examine(reason) {
                Verdict::Damaged(reason) => {
                    log::error!(
                        "Journal {path} is damaged at {start}, and what follows is not an unfinished write: {reason}",
                    );
                    return Err(crate::Error::JournalRecovery(reason));
                }
                Verdict::CutOff => {
                    log::warn!(
                        "Journal {path} ends in an unfinished write at {start}, discarding {len} bytes",
                    );
                }
                Verdict::Unfinished => {
                    let copy = discarded::keep(&self.reader.path, start, &bytes).inspect_err(|e| {
                        log::error!(
                            "Journal {path} has {len} bytes at {start} that are to be discarded, but they could not be copied, so it is left as it is: {e:?}",
                        );
                    })?;
                    log::error!(
                        "Journal {path} ends in {len} bytes at {start} that are not intact. Nothing shows that they were synced, so they are taken for a write that was interrupted, and discarded. A copy is in {}",
                        copy.display(),
                    );
                }
            }
        }

        self.reader.truncate(start)?;
        step(Step::JournalTruncated)?;

        Ok(())
    }
}

fn stop(error: crate::Error, pos: u64) -> Stop {
    match error {
        crate::Error::Io(e) | crate::Error::Storage(lsm_tree::Error::Io(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Stop::NoBatch {
                    reason: JournalRecoveryError::InsufficientLength,
                    reached: u64::MAX,
                }
            } else {
                Stop::Failed(e.into())
            }
        }
        _ => Stop::NoBatch {
            reason: JournalRecoveryError::InvalidEntry,
            reached: pos,
        },
    }
}

impl Iterator for JournalBatchReader {
    type Item = crate::Result<Batch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.is_finished {
            return None;
        }

        loop {
            match self.read_batch() {
                Ok(batch) => return Some(Ok(batch)),
                Err(Stop::Mark) => {}
                Err(Stop::Failed(e)) => {
                    self.is_finished = true;
                    return Some(Err(e));
                }
                Err(Stop::NoBatch { reason, reached }) => {
                    self.is_finished = true;
                    return self.finish(reason, reached).err().map(Err);
                }
            }
        }
    }
}
