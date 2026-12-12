// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use lsm_tree::{AbstractTree, AnyTree, BlobFile, Memtable, SeqNo, Table};
use std::sync::{Arc, Mutex, MutexGuard};

/// The sealed memtables of a tree, oldest first
///
/// The tree does not hand them out, but a flush has to choose between them.
///
/// Whenever the lock is free, these are exactly the sealed memtables of the tree. Everything that
/// changes those goes through here, and changes both while it holds the lock. The tree only tells
/// how many it has, so that is compared before and after every flush. If it does not match, the
/// flush fails and nothing is forgotten: a newer memtable in a table would make recovery skip the
/// batches of an older one, and let its journal be removed.
#[derive(Default)]
pub struct SealedMemtables(Mutex<Vec<Arc<Memtable>>>);

impl SealedMemtables {
    #[expect(clippy::expect_used)]
    fn lock(&self) -> MutexGuard<'_, Vec<Arc<Memtable>>> {
        self.0.lock().expect("lock is poisoned")
    }

    /// Returns an error unless the tree has `count` sealed memtables.
    ///
    /// Only for callers that hold the lock.
    fn check(tree: &AnyTree, count: usize) -> crate::Result<()> {
        let in_tree = tree.sealed_memtable_count();

        if in_tree != count {
            log::error!(
                "The tree at {} has {in_tree} sealed memtables, but should have {count}. Nothing is flushed, because that could lose data",
                tree.tree_config().path.display(),
            );
            return Err(crate::Error::Unrecoverable);
        }
        Ok(())
    }

    /// Returns all of them.
    pub fn all(&self) -> Vec<Arc<Memtable>> {
        self.lock().clone()
    }

    /// Seals the active memtable of the tree.
    pub fn seal(&self, tree: &AnyTree) -> Option<Arc<Memtable>> {
        let mut sealed = self.lock();
        let memtable = tree.rotate_memtable()?;
        sealed.push(memtable.clone());
        Some(memtable)
    }

    /// Removes everything from the tree.
    pub fn clear(&self, tree: &AnyTree) -> crate::Result<()> {
        let mut sealed = self.lock();
        tree.clear()?;
        sealed.clear();
        Ok(())
    }

    /// Removes all memtables from the tree, but keeps its tables. Used in recovery.
    pub fn clear_memtables(&self, tree: &AnyTree) -> crate::Result<()> {
        let mut sealed = self.lock();
        Self::check(tree, sealed.len())?;

        // Removes the sealed ones too, but nothing if the active one is empty
        tree.clear_active_memtable();

        if tree.sealed_memtable_count() > 0 {
            let ids = sealed
                .iter()
                .map(|memtable| memtable.id())
                .collect::<Vec<_>>();
            tree.register_tables(&[], None, None, &ids, 0)?;
        }

        Self::check(tree, 0)?;
        sealed.clear();
        Ok(())
    }

    /// Returns those of `memtables` that are still sealed: others were flushed or cleared.
    pub fn still_sealed(
        &self,
        tree: &AnyTree,
        memtables: &[Arc<Memtable>],
    ) -> crate::Result<Vec<Arc<Memtable>>> {
        let sealed = self.lock();
        Self::check(tree, sealed.len())?;

        let still_sealed = memtables
            .iter()
            .filter(|memtable| sealed.iter().any(|sealed| sealed.id() == memtable.id()))
            .cloned()
            .collect::<Vec<_>>();

        // Nothing newer may be flushed before something older
        let is_oldest = sealed
            .iter()
            .zip(&still_sealed)
            .all(|(sealed, memtable)| sealed.id() == memtable.id());

        if is_oldest {
            Ok(still_sealed)
        } else {
            log::error!("Memtables would be flushed before older ones");
            Err(crate::Error::Unrecoverable)
        }
    }

    /// Puts tables in the place of the memtables they were written from.
    ///
    /// Does nothing if those were cleared in the meantime.
    pub fn replace(
        &self,
        tree: &AnyTree,
        memtables: &[Arc<Memtable>],
        tables: &[Table],
        blob_files: Option<&[BlobFile]>,
        gc_watermark: SeqNo,
    ) -> crate::Result<()> {
        let mut sealed = self.lock();
        Self::check(tree, sealed.len())?;

        let is_flushed = |sealed: &Arc<Memtable>| {
            memtables
                .iter()
                .any(|memtable| memtable.id() == sealed.id())
        };
        let flushed_count = sealed.iter().filter(|sealed| is_flushed(sealed)).count();

        if flushed_count < memtables.len() {
            log::debug!("Not registering tables, because their memtables were cleared");
            return Ok(());
        }

        let ids = memtables
            .iter()
            .map(|memtable| memtable.id())
            .collect::<Vec<_>>();
        tree.register_tables(tables, blob_files, None, &ids, gc_watermark)?;

        // The tree registers nothing, and does not say so, if it does not have one of them
        Self::check(tree, sealed.len() - flushed_count)?;
        sealed.retain(|sealed| !is_flushed(sealed));

        Ok(())
    }
}
