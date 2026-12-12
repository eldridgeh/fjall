// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{file::MAGIC_BYTES, keyspace::InternalKeyspaceId, Slice};
use byteorder::{LittleEndian, ReadBytesExt, WriteBytesExt};
use lsm_tree::{
    coding::{Decode, Encode},
    CompressionType, SeqNo, UserKey, UserValue, ValueType,
};
use std::io::{Read, Write};

/// Journal entry. Every batch is composed as a Start, followed by N items, followed by an End.
///
/// - The start entry contains the numbers of items. If the numbers of items following doesn't match, the batch is broken.
///
/// - The first item is a [`Guard`](super::guard::Guard), which repeats the start entry, because the checksum only
///   covers the items. Batches written by releases before it was added have none.
///
/// - The end entry contains a checksum value. If the checksum of the items doesn't match that, the batch is broken.
///
/// - The end entry terminates each batch with the magic string: [`TRAILER_MAGIC`].
///
/// - If a start entry is detected, while inside a batch, the batch is broken.
#[derive(Debug, Eq, PartialEq)]
pub enum Entry {
    Start {
        item_count: u32,
        seqno: SeqNo,
    },
    /// The writer uses [`serialize_marker_item`] instead, which does not copy the value
    #[cfg(test)]
    Item {
        keyspace_id: InternalKeyspaceId,
        key: UserKey,
        value: UserValue,
        value_type: ValueType,
        compression: CompressionType,
    },
    End(u64),
    Clear {
        keyspace_id: InternalKeyspaceId,
    },
}

/// Size of a start marker: its tag, the item count and the seqno
pub const START_BYTES: usize = 1 + 4 + 8;

/// Size of an end marker: its tag, the checksum and the trailer
pub const END_BYTES: usize = 1 + 8 + MAGIC_BYTES.len();

/// Size of an item before its key: its tag, value type, compression, keyspace ID, key length,
/// value length and on-disk value length
pub const ITEM_HEADER_BYTES: usize = 1 + 1 + 1 + 8 + 2 + 4 + 4;

/// Size of a clear marker: its tag and the keyspace ID
pub const CLEAR_BYTES: usize = 1 + 8;

pub fn serialize_marker_item<W: Write>(
    writer: &mut W,
    keyspace_id: InternalKeyspaceId,
    key: &[u8],
    value: &[u8],
    value_type: ValueType,
    compression: CompressionType,
) -> Result<(), lsm_tree::Error> {
    writer.write_u8(Tag::Item.into())?;

    writer.write_u8(u8::from(value_type))?;

    compression.encode_into(writer)?;

    let compressed_value = match compression {
        CompressionType::None => std::borrow::Cow::Borrowed(value),

        #[cfg(feature = "lz4")]
        CompressionType::Lz4 => {
            let compressed = lz4_flex::compress(value);
            std::borrow::Cow::Owned(compressed)
        }
    };

    // NOTE: Truncation is okay and actually needed
    writer.write_u64::<LittleEndian>(keyspace_id)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u16::<LittleEndian>(key.len() as u16)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u32::<LittleEndian>(value.len() as u32)?;

    // NOTE: Truncation is okay and actually needed
    #[expect(clippy::cast_possible_truncation)]
    writer.write_u32::<LittleEndian>(compressed_value.len() as u32)?;

    writer.write_all(key)?;

    writer.write_all(&compressed_value)?;

    Ok(())
}

#[derive(Clone, Copy)]
pub enum Tag {
    Start = 1,
    Item = 2,
    End = 3,
    Clear = 4,
}

impl TryFrom<u8> for Tag {
    type Error = crate::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        use Tag::{Clear, End, Item, Start};

        match value {
            1 => Ok(Start),
            2 => Ok(Item),
            3 => Ok(End),
            4 => Ok(Clear),
            _ => Err(crate::Error::InvalidTag(("JournalMarkerTag", value))),
        }
    }
}

impl From<Tag> for u8 {
    fn from(val: Tag) -> Self {
        val as Self
    }
}

impl Entry {
    #[cfg(test)]
    pub fn encode_into_vec(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.encode_into(&mut buf).expect("should encode");
        buf
    }

    pub(crate) fn encode_into<W: Write>(&self, writer: &mut W) -> Result<(), crate::Error> {
        match self {
            Self::Start { item_count, seqno } => {
                writer.write_u8(Tag::Start.into())?;
                writer.write_u32::<LittleEndian>(*item_count)?;
                writer.write_u64::<LittleEndian>(*seqno)?;
            }
            #[cfg(test)]
            Self::Item {
                keyspace_id,
                key,
                value,
                value_type,
                compression,
            } => {
                serialize_marker_item(writer, *keyspace_id, key, value, *value_type, *compression)?;
            }
            Self::End(val) => {
                writer.write_u8(Tag::End.into())?;
                writer.write_u64::<LittleEndian>(*val)?;

                // NOTE: Write some fixed trailer bytes so we know the end marker is fully written
                // Otherwise we couldn't know if the checksum value is maybe mangled
                // (only partially written, with the rest being padding zeroes)
                writer.write_all(MAGIC_BYTES)?;
            }
            Self::Clear { keyspace_id } => {
                writer.write_u8(Tag::Clear.into())?;
                writer.write_u64::<LittleEndian>(*keyspace_id)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn decode_from<R: Read>(reader: &mut R) -> Result<Self, crate::Error> {
        let tag = reader.read_u8()?.try_into()?;

        Ok(match RawEntry::decode_body(tag, reader, u64::MAX)? {
            RawEntry::Start { item_count, seqno } => Self::Start { item_count, seqno },
            RawEntry::Item(item) => {
                let compression = item.compression()?;
                let (keyspace_id, key, value, value_type) = item.decode()?;
                Self::Item {
                    keyspace_id,
                    key,
                    value,
                    value_type,
                    compression,
                }
            }
            RawEntry::End => Self::End(reader.read_u64::<LittleEndian>()?),
            RawEntry::Clear { keyspace_id } => Self::Clear { keyspace_id },
        })
    }
}

/// An entry as it was read, before the checksum of its batch is checked
pub enum RawEntry {
    Start {
        item_count: u32,
        seqno: SeqNo,
    },
    Item(RawItem),
    /// Only its tag was read
    End,
    Clear {
        keyspace_id: InternalKeyspaceId,
    },
}

/// An item as it is on disk
///
/// Any of it can be damaged until the checksum of its batch is checked, so nothing is made of it
/// before that. After that, what cannot be decoded was written like that.
pub struct RawItem {
    value_type: u8,
    compression: u8,
    pub keyspace_id: InternalKeyspaceId,
    pub key: UserKey,
    value_len: u32,
    pub on_disk_value: Slice,
}

impl RawItem {
    fn compression(&self) -> crate::Result<CompressionType> {
        CompressionType::decode_from(&mut [self.compression].as_slice()).map_err(Into::into)
    }

    /// Returns the keyspace ID, the key, the decompressed value and the value type.
    ///
    /// Only for items of a batch that matches its checksum.
    pub fn decode(self) -> crate::Result<(InternalKeyspaceId, UserKey, UserValue, ValueType)> {
        let value_type = self
            .value_type
            .try_into()
            .map_err(|()| lsm_tree::Error::InvalidTag(("ValueType", self.value_type)))?;

        let value = match self.compression()? {
            CompressionType::None if self.on_disk_value.len() == self.value_len as usize => {
                self.on_disk_value
            }
            CompressionType::None => {
                log::error!("Uncompressed value has two different lengths");
                return Err(crate::Error::JournalRecovery(
                    crate::JournalRecoveryError::InvalidEntry,
                ));
            }

            #[cfg(feature = "lz4")]
            CompressionType::Lz4 => {
                #[warn(unsafe_code)]
                let mut value = unsafe { Slice::builder_unzeroed(self.value_len as usize) };

                let size =
                    lz4_flex::decompress_into(&self.on_disk_value, &mut value).map_err(|e| {
                        log::error!("LZ4 decompression failed: {e}");
                        crate::Error::Decompress(CompressionType::Lz4)
                    })?;

                if size != value.len() {
                    log::error!("Decompressed size does not match expected value size");
                    return Err(crate::Error::Decompress(CompressionType::Lz4));
                }

                Slice::from(value.freeze())
            }
        };

        Ok((self.keyspace_id, self.key, value, value_type))
    }
}

impl RawEntry {
    /// Reads the entry that follows `tag`.
    ///
    /// `remaining` is how many bytes the journal holds after the tag. An item that runs past the
    /// end of the journal is refused before anything is allocated for it.
    pub(crate) fn decode_body<R: Read>(
        tag: Tag,
        reader: &mut R,
        remaining: u64,
    ) -> Result<Self, crate::Error> {
        match tag {
            Tag::Start => {
                let item_count = reader.read_u32::<LittleEndian>()?;
                let seqno = reader.read_u64::<LittleEndian>()?;
                Ok(Self::Start { item_count, seqno })
            }
            Tag::Item => {
                let value_type = reader.read_u8()?;
                let compression = reader.read_u8()?;

                // Read keyspace ID
                let keyspace_id = reader.read_u64::<LittleEndian>()?;

                // Read key len
                let key_len = reader.read_u16::<LittleEndian>()?;

                // Read real value size
                let value_len = reader.read_u32::<LittleEndian>()?;

                // Read on-disk value size
                let on_disk_value_len = reader.read_u32::<LittleEndian>()?;

                if u64::from(key_len) + u64::from(on_disk_value_len) > remaining {
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
                }

                let key = Slice::from_reader(reader, usize::from(key_len))?;
                let on_disk_value = Slice::from_reader(reader, on_disk_value_len as usize)?;

                Ok(Self::Item(RawItem {
                    value_type,
                    compression,
                    keyspace_id,
                    key,
                    value_len,
                    on_disk_value,
                }))
            }
            Tag::End => Ok(Self::End),
            Tag::Clear => {
                let keyspace_id = reader.read_u64::<LittleEndian>()?;
                Ok(Self::Clear { keyspace_id })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn test_serialize_and_deserialize_success() -> crate::Result<()> {
        let item = Entry::Item {
            keyspace_id: 0,
            key: vec![1, 2, 3].into(),
            value: vec![].into(),
            value_type: ValueType::Value,
            compression: CompressionType::None,
        };

        let serialized_data = item.encode_into_vec();
        let mut reader = &serialized_data[..];
        let deserialized_item = Entry::decode_from(&mut reader)?;

        assert_eq!(item, deserialized_item);

        Ok(())
    }

    #[test]
    fn test_invalid_deserialize() {
        let invalid_data = [Tag::Start as u8; 1]; // Should be followed by a u32

        // Try to deserialize with invalid data
        let mut reader = &invalid_data[..];
        let result = Entry::decode_from(&mut reader);

        match result {
            Ok(_) => panic!("should error"),
            Err(error) => match error {
                crate::Error::Io(e) => match e.kind() {
                    std::io::ErrorKind::UnexpectedEof => {}
                    _ => panic!("should throw UnexpectedEof"),
                },
                _ => panic!("should throw UnexpectedEof"),
            },
        }
    }

    #[test]
    fn test_invalid_tag() {
        let invalid_data = [5u8; 1]; // Invalid tag

        // Try to deserialize with invalid data
        let mut reader = &invalid_data[..];
        let result = Entry::decode_from(&mut reader);

        match result {
            Ok(_) => panic!("should error"),
            Err(error) => match error {
                crate::Error::InvalidTag(("JournalMarkerTag", 5)) => {}
                _ => panic!("should throw InvalidTag"),
            },
        }
    }
}
