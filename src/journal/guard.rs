// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::entry::serialize_marker_item;
use crate::keyspace::InternalKeyspaceId;
use lsm_tree::{CompressionType, SeqNo, ValueType};

/// The meta keyspace, which never writes to the journal
const KEYSPACE_ID: InternalKeyspaceId = 0;

const KEY: &[u8] = b"batch";

/// The first item of every batch, which repeats what the start marker says.
///
/// A batch's checksum covers its items, but not its start marker. Repeated in an item, the item
/// count and the seqno are covered too.
///
/// It is an ordinary item of the meta keyspace. Every 3.x release reads it as part of the
/// batch and skips it, because ID 0 is never the ID of a named keyspace. So older releases can
/// open a journal that has guards, and batches they write, without one, are still accepted.
///
/// This does not help 3.0.0 and 3.0.1 with a journal that has a [`Clear`](super::entry::Entry)
/// marker. They do not know it, whether there are guards or not, and cut the journal off there.
///
/// A batch that has no other item is a mark. One is written after a sync, and says how much of
/// the journal was synced.
///
/// Values are stored as they are, and can hold anything, batches with a valid checksum
/// included. So what looks like a batch in a damaged part of a journal may be a part of a value.
/// The key tells them apart: it is random, is never handed out, and is in a synced part of the
/// journal before the first value that could be mistaken for a batch is written.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Guard {
    /// Number of items in the batch, with this one
    pub item_count: u32,

    pub seqno: SeqNo,

    /// Position of the batch in the journal
    ///
    /// Tells a batch from a copy of one inside of a value.
    pub position: u64,

    /// How much of the journal was known to be synced when the batch was written
    pub synced: u64,

    /// Random number that all guards of a journal share
    pub key: u64,
}

impl Guard {
    pub fn encode_into(&self, writer: &mut Vec<u8>) -> crate::Result<()> {
        let mut value = Vec::with_capacity(4 + 8 + 8 + 8 + 8);
        value.extend(self.item_count.to_le_bytes());
        value.extend(self.seqno.to_le_bytes());
        value.extend(self.position.to_le_bytes());
        value.extend(self.synced.to_le_bytes());
        value.extend(self.key.to_le_bytes());

        serialize_marker_item(
            writer,
            KEYSPACE_ID,
            KEY,
            &value,
            ValueType::Value,
            CompressionType::None,
        )?;

        Ok(())
    }

    pub fn is_guard(keyspace_id: InternalKeyspaceId, key: &[u8]) -> bool {
        keyspace_id == KEYSPACE_ID && Self::is_key(key)
    }

    pub fn is_key(key: &[u8]) -> bool {
        key == KEY
    }

    /// Reads a guard from an item's value.
    ///
    /// Ignores anything after the known fields.
    pub fn decode(value: &[u8]) -> Option<Self> {
        let (item_count, value) = value.split_first_chunk()?;
        let (seqno, value) = value.split_first_chunk()?;
        let (position, value) = value.split_first_chunk()?;
        let (synced, value) = value.split_first_chunk()?;
        let (key, _) = value.split_first_chunk()?;

        Some(Self {
            item_count: u32::from_le_bytes(*item_count),
            seqno: SeqNo::from_le_bytes(*seqno),
            position: u64::from_le_bytes(*position),
            synced: u64::from_le_bytes(*synced),
            key: u64::from_le_bytes(*key),
        })
    }
}
