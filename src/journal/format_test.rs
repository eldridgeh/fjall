//! The journal has the same bytes as with the version that introduced the guards.

use super::{
    entry::{serialize_marker_item, Entry, ITEM_HEADER_BYTES, START_BYTES},
    guard::Guard,
    writer::{PersistMode, Writer, JOURNAL_BUFFER_BYTES},
};
use crate::{batch::item::Item, Database, Keyspace, KeyspaceCreateOptions};
use lsm_tree::{CompressionType, ValueType};
use test_log::test;
use xxhash_rust::xxh3::Xxh3;

/// Writes a journal the way that version did, item by item
struct Before {
    bytes: Vec<u8>,
    synced: u64,
    key: u64,
    is_unmarked: bool,
}

impl Before {
    /// A new journal starts with a mark.
    fn new(key: u64) -> Self {
        let mut journal = Self {
            bytes: vec![],
            synced: 0,
            key,
            is_unmarked: false,
        };
        journal.write(0, &[]);
        journal.synced = journal.bytes.len() as u64;
        journal
    }

    fn write(&mut self, seqno: u64, items: &[Vec<u8>]) {
        let item_count = items.len() as u32 + 1;
        let position = self.bytes.len() as u64;
        let mut hasher = Xxh3::default();

        let start = Entry::Start { item_count, seqno };
        self.bytes.extend(start.encode_into_vec());

        let mut value = Vec::with_capacity(4 + 8 + 8 + 8 + 8);
        value.extend(item_count.to_le_bytes());
        value.extend(seqno.to_le_bytes());
        value.extend(position.to_le_bytes());
        value.extend(self.synced.to_le_bytes());
        value.extend(self.key.to_le_bytes());
        let guard = item(0, b"batch", &value, ValueType::Value, CompressionType::None);
        hasher.update(&guard);
        self.bytes.extend(guard);

        for item in items {
            hasher.update(item);
            self.bytes.extend(item);
        }
        self.bytes
            .extend(Entry::End(hasher.digest()).encode_into_vec());
        self.is_unmarked = !items.is_empty();
    }

    fn sync(&mut self) {
        self.synced = self.bytes.len() as u64;
        if self.is_unmarked {
            self.write(0, &[]);
        }
    }
}

fn item(
    keyspace_id: u64,
    key: &[u8],
    value: &[u8],
    value_type: ValueType,
    compression: CompressionType,
) -> Vec<u8> {
    let mut bytes = vec![];
    serialize_marker_item(&mut bytes, keyspace_id, key, value, value_type, compression)
        .expect("should encode");
    bytes
}

/// Batches of all kinds and sizes, above all around the size at which a part is written out.
fn batches(keyspace: &Keyspace) -> Vec<Vec<Item>> {
    let value = |len: usize| (0..len).map(|i| (i / 3) as u8).collect::<Vec<_>>();
    let put =
        |key: &str, len: usize| Item::new(keyspace.clone(), key, value(len), ValueType::Value);
    let remove = |key: &str| Item::new(keyspace.clone(), key, vec![], ValueType::Tombstone);
    let remove_weak =
        |key: &str| Item::new(keyspace.clone(), key, vec![], ValueType::WeakTombstone);

    let mut batches = vec![
        vec![put("a", 0)],
        vec![remove("a"), remove_weak("b"), put("c", 1)],
        (0..1_000).map(|i| put(&format!("key {i}"), i)).collect(),
        vec![put("large", 300_000), put("small", 5), put("large", 70_000)],
    ];
    for len in JOURNAL_BUFFER_BYTES - 150..JOURNAL_BUFFER_BYTES + 10 {
        batches.push(vec![put("a", len)]);
        batches.push(vec![put("a", len), put("b", 1)]);
    }
    batches
}

fn assert_same_bytes(compression: CompressionType, threshold: usize) -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(folder.path().join("db"))
        .worker_threads_unchecked(0)
        .open()?;
    let keyspace = db.keyspace("a", KeyspaceCreateOptions::default)?;
    crate::test_disk::start();

    let path = folder.path().join("0.jnl");
    let mut writer = Writer::create_new(&path)?;
    writer.set_compression(compression, threshold);
    let compression_for = |value: &[u8]| {
        if threshold > 0 && value.len() >= threshold {
            compression
        } else {
            CompressionType::None
        }
    };

    // The last field of the guard in the mark that the journal starts with
    let key_at = START_BYTES + ITEM_HEADER_BYTES + 5 + 28;
    let key = std::fs::read(&path)?[key_at..key_at + 8].try_into();
    let mut before = Before::new(u64::from_le_bytes(key.expect("should have 8 bytes")));

    for (i, batch) in batches(&keyspace).into_iter().enumerate() {
        let seqno = 1_000 + i as u64;
        let items = batch
            .iter()
            .map(|x| {
                let compression = compression_for(&x.value);
                item(keyspace.id(), &x.key, &x.value, x.value_type, compression)
            })
            .collect::<Vec<_>>();

        let start = before.bytes.len();
        let written = match (batch.as_slice(), i % 2) {
            // What is not written as a batch
            ([x], 0) => writer.write_raw(keyspace.id(), &x.key, &x.value, x.value_type, seqno)?,
            _ => writer.write_batch(batch.iter(), batch.len(), seqno)?,
        };
        before.write(seqno, &items);
        assert_eq!(before.bytes.len() - start, written, "batch {i}");

        if i % 3 == 0 {
            writer.write_clear(7, seqno)?;
            let clear = Entry::Clear { keyspace_id: 7 };
            before.write(seqno, &[clear.encode_into_vec()]);
        }

        match i % 5 {
            0 | 1 => {
                writer.persist(PersistMode::SyncAll)?;
                before.sync();
            }
            2 => writer.persist(PersistMode::Buffer)?,
            _ => {}
        }
        assert_eq!(before.bytes.len() as u64, writer.pos()?, "batch {i}");
    }

    writer.persist(PersistMode::Buffer)?;
    let mut bytes = std::fs::read(&path)?;
    bytes.truncate(before.bytes.len());
    assert!(before.bytes == bytes);
    Ok(())
}

#[test]
fn the_bytes_are_the_same() -> crate::Result<()> {
    assert_same_bytes(CompressionType::None, 0)
}

#[test]
#[cfg(feature = "lz4")]
fn the_bytes_are_the_same_compressed() -> crate::Result<()> {
    assert_same_bytes(CompressionType::Lz4, 1)?;
    assert_same_bytes(CompressionType::Lz4, 4_000)
}

/// The guard is written out by hand, and has to be an item like any other.
#[test]
fn guard_is_an_item() {
    let guard = Guard {
        item_count: 0x0403_0201,
        seqno: 0x1817_1615_1413_1211,
        position: 0x2827_2625_2423_2221,
        synced: 0x3837_3635_3433_3231,
        key: 0x4847_4645_4443_4241,
    };
    let mut bytes = vec![];
    guard.encode_into(&mut bytes);

    let value = &bytes[ITEM_HEADER_BYTES + 5..];
    assert_eq!(Some(guard), Guard::decode(value));
    assert_eq!(
        item(0, b"batch", value, ValueType::Value, CompressionType::None),
        bytes,
    );
}

/// A journal, byte by byte.
///
/// The tests above share code with the writer, so a change of that code would change both sides.
/// Nothing here comes from the writer: the checksums are from another implementation of XXH3.
#[rustfmt::skip]
const JOURNAL: &[u8] = &[
    // A mark, at 0
    0x01, // start
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x03, // end
    0x87, 0x91, 0xfa, 0xcc, 0x03, 0x23, 0x5e, 0xdd, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer

    // A single value, at 88
    0x01, // start
    0x02, 0x00, 0x00, 0x00, // item count
    0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x02, 0x00, 0x00, 0x00, // item count
    0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01, // seqno
    0x58, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0x58, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, // keyspace ID
    0x03, 0x00, // length of the key
    0x05, 0x00, 0x00, 0x00, // length of the value
    0x05, 0x00, 0x00, 0x00, // the same on the disk
    0x6b, 0x65, 0x79, // key
    0x76, 0x61, 0x6c, 0x75, 0x65, // value
    0x03, // end
    0x7a, 0x62, 0x70, 0xa3, 0xcb, 0x80, 0x74, 0x20, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer

    // A mark, at 205
    0x01, // start
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0xcd, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0xcd, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x03, // end
    0x73, 0x5c, 0x9a, 0x27, 0xb9, 0x71, 0x2d, 0x6e, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer

    // A batch of a removal, a weak one and a value, at 293
    0x01, // start
    0x04, 0x00, 0x00, 0x00, // item count
    0x12, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x04, 0x00, 0x00, 0x00, // item count
    0x12, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x25, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0xcd, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x02, // item
    0x01, // tombstone
    0x00, // not compressed
    0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x01, 0x00, // length of the key
    0x00, 0x00, 0x00, 0x00, // length of the value
    0x00, 0x00, 0x00, 0x00, // the same on the disk
    0x61, // key
    0x02, // item
    0x02, // weak tombstone
    0x00, // not compressed
    0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x01, 0x00, // length of the key
    0x00, 0x00, 0x00, 0x00, // length of the value
    0x00, 0x00, 0x00, 0x00, // the same on the disk
    0x62, // key
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x01, 0x00, // length of the key
    0x01, 0x00, 0x00, 0x00, // length of the value
    0x01, 0x00, 0x00, 0x00, // the same on the disk
    0x63, // key
    0x31, // value
    0x03, // end
    0x2a, 0xef, 0xe2, 0x8e, 0x86, 0x8c, 0x37, 0xdf, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer

    // A keyspace is cleared, at 448
    0x01, // start
    0x02, 0x00, 0x00, 0x00, // item count
    0x13, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x02, 0x00, 0x00, 0x00, // item count
    0x13, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0xc0, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0xcd, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x04, // clear
    0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x03, // end
    0x58, 0x14, 0x68, 0x0e, 0xa4, 0xdc, 0x3f, 0x25, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer

    // A mark, at 545
    0x01, // start
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x02, // item
    0x00, // value
    0x00, // not compressed
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // keyspace ID
    0x05, 0x00, // length of the key
    0x24, 0x00, 0x00, 0x00, // length of the value
    0x24, 0x00, 0x00, 0x00, // the same on the disk
    0x62, 0x61, 0x74, 0x63, 0x68, // key: "batch"
    0x01, 0x00, 0x00, 0x00, // item count
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // seqno
    0x21, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // position
    0x21, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // synced up to
    0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, // key of the journal
    0x03, // end
    0xdc, 0xa1, 0x73, 0xe4, 0xc9, 0x2e, 0x74, 0x7d, // checksum
    0x46, 0x4a, 0x4c, 0x03, // trailer
];

#[test]
fn the_bytes_are_these() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(folder.path().join("db"))
        .worker_threads_unchecked(0)
        .open()?;
    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
    assert_eq!((1, 2), (a.id(), b.id()));

    // With a key that is not random
    let path = folder.path().join("0.jnl");
    std::fs::File::create_new(&path)?;
    let mut writer = Writer::from_file(&path)?;
    writer.resume(Some(0x4847_4645_4443_4241), false)?;

    writer.write_raw(
        0x1817_1615_1413_1211,
        b"key",
        b"value",
        ValueType::Value,
        0x0102_0304_0506_0708,
    )?;
    writer.persist(PersistMode::SyncAll)?;

    let batch = [
        Item::new(a, "a", "", ValueType::Tombstone),
        Item::new(b.clone(), "b", "", ValueType::WeakTombstone),
        Item::new(b, "c", "1", ValueType::Value),
    ];
    writer.write_batch(batch.iter(), batch.len(), 0x1112)?;
    writer.write_clear(7, 0x1113)?;
    writer.persist(PersistMode::SyncAll)?;

    assert_eq!(JOURNAL, std::fs::read(&path)?);
    Ok(())
}
