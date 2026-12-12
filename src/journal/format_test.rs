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
