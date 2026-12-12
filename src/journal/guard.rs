// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::entry::ITEM_HEADER_BYTES;
use crate::keyspace::InternalKeyspaceId;
use lsm_tree::SeqNo;

/// The meta keyspace, which never writes to the journal
const KEYSPACE_ID: InternalKeyspaceId = 0;

const KEY: &[u8] = b"batch";

/// What the item of every guard starts with, up to its value
const ITEM_START: [u8; ITEM_HEADER_BYTES + 5] = [
    2, // Item
    0, // Value
    0, // Not compressed
    0, 0, 0, 0, 0, 0, 0, 0, // Keyspace ID
    5, 0, // Length of the key
    36, 0, 0, 0, // Length of the value
    36, 0, 0, 0, // The same on the disk
    b'b', b'a', b't', b'c', b'h',
];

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
    /// Writes the guard as an item, like `serialize_marker_item` does.
    ///
    /// Every batch has one, so this is written out instead.
    pub fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&ITEM_START);
        buf.extend_from_slice(&self.item_count.to_le_bytes());
        buf.extend_from_slice(&self.seqno.to_le_bytes());
        buf.extend_from_slice(&self.position.to_le_bytes());
        buf.extend_from_slice(&self.synced.to_le_bytes());
        buf.extend_from_slice(&self.key.to_le_bytes());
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
