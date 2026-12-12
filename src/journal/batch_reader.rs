// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    entry::END_BYTES,
    guard::Guard,
    reader::JournalReader,
    tail::{self, Tail},
};
use crate::{journal::entry::Entry, keyspace::InternalKeyspaceId, JournalRecoveryError};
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

    /// The batch at this position is a sync mark
    SyncMark,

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

    is_finished: bool,
}

impl JournalBatchReader {
    pub fn new(reader: JournalReader, state: JournalState) -> Self {
        Self {
            reader,
            state,
            last_valid_pos: 0,
            is_finished: false,
        }
    }

    fn read_entry(&mut self, hasher: &mut Xxh3) -> Result<Entry, Stop> {
        self.reader
            .read_entry(hasher)
            .map_err(|e| stop(e, self.reader.pos()))
    }

    fn read_batch(&mut self) -> Result<Batch, Stop> {
        // The checksum covers the items only
        let Entry::Start { item_count, seqno } = self.read_entry(&mut Xxh3::new())? else {
            return Err(self.no_batch(JournalRecoveryError::InvalidEntry));
        };

        let mut hasher = Xxh3::new();
        let mut items = Vec::with_capacity(10);
        let mut cleared_keyspaces = Vec::new();

        let mut has_guard = false;

        for i in 0..item_count {
            match self.read_entry(&mut hasher)? {
                Entry::Item {
                    keyspace_id,
                    key,
                    value,
                    ..
                } if i == 0 && Guard::is_guard(keyspace_id, &key) => {
                    if Guard::decode(&value)
                        .is_none_or(|guard| (guard.item_count, guard.seqno) != (item_count, seqno))
                    {
                        return Err(self.no_batch(JournalRecoveryError::ChecksumMismatch));
                    }
                    has_guard = true;
                }
                Entry::Item {
                    keyspace_id,
                    key,
                    value,
                    value_type,
                    compression: _,
                } => items.push(ReadBatchItem {
                    keyspace_id,
                    key,
                    value,
                    value_type,
                }),
                Entry::Clear { keyspace_id } => cleared_keyspaces.push(keyspace_id),
                Entry::Start { .. } | Entry::End(_) => {
                    return Err(self.no_batch(JournalRecoveryError::InsufficientLength));
                }
            }
        }

        // Read as a whole, so that `reached` is the end of the batch whatever these bytes are
        let mut end = [0; END_BYTES];
        self.reader
            .read_raw(&mut end)
            .map_err(|e| stop(e.into(), self.reader.pos()))?;

        match tail::parse_end(&end) {
            Some(checksum) if checksum != hasher.digest() => {
                Err(self.no_batch(JournalRecoveryError::ChecksumMismatch))
            }
            Some(_) if has_guard && item_count == 1 => Err(Stop::SyncMark),
            Some(_) => Ok(Batch {
                seqno,
                items,
                cleared_keyspaces,
            }),
            None => Err(self.no_batch(JournalRecoveryError::TooManyItems)),
        }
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
            };

            if let Some(reason) = tail.damage(reason) {
                log::error!(
                    "Journal {path} is damaged at {start}, and what follows is not an unfinished write: {reason}",
                );
                return Err(crate::Error::JournalRecovery(reason));
            }

            log::warn!(
                "Journal {path} ends in an unfinished write at {start}, discarding {} bytes",
                bytes.len(),
            );
        }

        self.reader.truncate(start)?;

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
                Ok(batch) => {
                    self.last_valid_pos = self.reader.pos();
                    return Some(Ok(batch));
                }
                Err(Stop::SyncMark) => {
                    self.last_valid_pos = self.reader.pos();
                }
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
