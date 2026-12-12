// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    snapshot_tracker::SnapshotTracker, write_buffer_manager::WriteBufferManager, Keyspace,
};
use lsm_tree::{
    merge::Merger, AbstractTree, AnyTree, BlobFile, InternalValue, Memtable, SeqNo, Table,
    ValueType,
};
use std::{iter::Peekable, sync::Arc};

/// Writes sealed memtables of a keyspace to tables.
///
/// `synced` are the memtables to write, from [`Keyspace::synced_memtables`]. Others may have been
/// sealed since, with writes that are not synced in the journal yet. If those were written to a
/// table, a power loss could keep one part of a batch, in the table, and lose the parts in other
/// keyspaces with the journal.
pub fn run(
    keyspace: &Keyspace,
    synced: &[Arc<Memtable>],
    write_buffer_manager: &WriteBufferManager,
    snapshot_tracker: &SnapshotTracker,
) -> crate::Result<()> {
    log::debug!("Flushing keyspace {:?}", keyspace.name);

    let gc_watermark = snapshot_tracker.get_seqno_safe_to_gc();

    let flush_lock = keyspace.tree.get_flush_lock();

    // Another flush may have written some of them, while this one waited for the lock
    let memtables = keyspace
        .sealed_memtables
        .still_sealed(&keyspace.tree, synced)?;

    if memtables.is_empty() {
        log::trace!("Nothing to flush");
        return Ok(());
    }

    let flushed_bytes = memtables.iter().map(|memtable| memtable.size()).sum();

    if let Some((tables, blob_files)) = write_tables(&keyspace.tree, &memtables, gc_watermark)
        .inspect_err(|e| {
            log::error!("Flush of keyspace {:?} failed: {e:?}", keyspace.name);
        })?
    {
        keyspace
            .sealed_memtables
            .replace(
                &keyspace.tree,
                &memtables,
                &tables,
                blob_files.as_deref(),
                gc_watermark,
            )
            .inspect_err(|e| {
                log::error!("Flush of keyspace {:?} failed: {e:?}", keyspace.name);
            })?;
    }

    drop(flush_lock);

    write_buffer_manager.free(flushed_bytes);

    log::debug!("Flush completed");

    Ok(())
}

type Tables = (Vec<Table>, Option<Vec<BlobFile>>);

/// Writes memtables to tables, which are not in the tree yet.
fn write_tables(
    tree: &AnyTree,
    memtables: &[Arc<Memtable>],
    gc_watermark: SeqNo,
) -> crate::Result<Option<Tables>> {
    let merger = Merger::new(
        memtables
            .iter()
            .map(|memtable| memtable.iter().map(Ok))
            .collect::<Vec<_>>(),
    );

    tree.flush_to_tables(LiveVersions::new(merger, gc_watermark))
        .map_err(Into::into)
}

/// Leaves out the versions of a key that no snapshot can read any more.
///
/// Does what `CompactionStream` does in lsm-tree for a flush, which is not exported.
struct LiveVersions<I: Iterator<Item = lsm_tree::Result<InternalValue>>> {
    /// Sorted by key, and from the newest to the oldest version of each
    inner: Peekable<I>,

    /// Of the versions below this seqno, only the newest one can be read
    gc_watermark: SeqNo,
}

impl<I: Iterator<Item = lsm_tree::Result<InternalValue>>> LiveVersions<I> {
    fn new(inner: I, gc_watermark: SeqNo) -> Self {
        Self {
            inner: inner.peekable(),
            gc_watermark,
        }
    }
}

impl<I: Iterator<Item = lsm_tree::Result<InternalValue>>> Iterator for LiveVersions<I> {
    type Item = lsm_tree::Result<InternalValue>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let head = match self.inner.next()? {
                Ok(head) => head,
                Err(e) => return Some(Err(e)),
            };

            let is_head = |next: &InternalValue| next.key.user_key == head.key.user_key;

            // An error is returned by the next call
            let Some(Ok(next)) = self.inner.peek() else {
                return Some(Ok(head));
            };

            if !is_head(next) || next.key.seqno >= self.gc_watermark {
                return Some(Ok(head));
            }

            // No open snapshot needs the next version any more, nor the ones before it
            let is_removed_for_good = head.key.value_type == ValueType::WeakTombstone
                && next.key.value_type == ValueType::Value;

            while let Some(item) = self
                .inner
                .next_if(|item| item.as_ref().map_or(true, is_head))
            {
                if let Err(e) = item {
                    return Some(Err(e));
                }
            }

            if !is_removed_for_good {
                return Some(Ok(head));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_parts::{in_parts, Part};
    use lsm_tree::SequenceNumberCounter;

    in_parts!(
        tables_are_the_same_as_from_lsm_tree,
        check_tables_are_the_same_as_from_lsm_tree,
        8
    );

    /// Writes random versions of a few keys to two trees, and flushes one with lsm-tree.
    fn check_tables_are_the_same_as_from_lsm_tree(mut part: Part) -> crate::Result<()> {
        for seed in 1..=60_u64 {
            if !part.has_next() {
                continue;
            }
            let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut random = move |bound: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 8) % bound
            };

            let folder = tempfile::tempdir()?;
            let trees = ["ours", "lsm-tree"].map(|name| {
                lsm_tree::Config::new(
                    folder.path().join(name),
                    SequenceNumberCounter::default(),
                    SequenceNumberCounter::default(),
                )
                .open()
                .expect("should open tree")
            });
            let [ours, theirs] = &trees;

            let mut sealed = vec![];
            let count = 1 + random(80);

            for seqno in 0..count {
                let key = vec![b'a' + random(5) as u8];
                let kind = random(4);
                for tree in &trees {
                    match kind {
                        0 => tree.remove(key.clone(), seqno),
                        1 => tree.remove_weak(key.clone(), seqno),
                        _ => tree.insert(key.clone(), seqno.to_be_bytes(), seqno),
                    };
                }
                if random(20) == 0 || seqno + 1 == count {
                    sealed.extend(ours.rotate_memtable());
                    theirs.rotate_memtable();
                }
            }

            let gc_watermark = random(count + 2);
            {
                let _lock = ours.get_flush_lock();
                let (tables, _) =
                    write_tables(ours, &sealed, gc_watermark)?.expect("should write tables");
                let ids = sealed.iter().map(|x| x.id()).collect::<Vec<_>>();
                ours.register_tables(&tables, None, None, &ids, gc_watermark)?;
            }
            let lock = theirs.get_flush_lock();
            theirs.flush(&lock, gc_watermark)?;

            assert_eq!(0, ours.sealed_memtable_count());
            assert_eq!(
                theirs.approximate_len(),
                ours.approximate_len(),
                "seed {seed}"
            );
            assert_eq!(
                theirs.tombstone_count(),
                ours.tombstone_count(),
                "seed {seed}"
            );
            assert_eq!(
                theirs.weak_tombstone_count(),
                ours.weak_tombstone_count(),
                "seed {seed}",
            );
            for seqno in gc_watermark..=count {
                for key in b'a'..=b'e' {
                    assert_eq!(
                        theirs.get([key], seqno)?,
                        ours.get([key], seqno)?,
                        "seed {seed}, key {key}, seqno {seqno}",
                    );
                }
            }
        }
        Ok(())
    }
}
