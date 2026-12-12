// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{worker_pool::WorkerMessage, Keyspace};
use lsm_tree::{AnyIngestion, UserKey, UserValue};

pub struct Ingestion<'a> {
    keyspace: &'a Keyspace,
    inner: AnyIngestion<'a>,
    is_empty: bool,
}

impl<'a> Ingestion<'a> {
    pub fn new(keyspace: &'a Keyspace) -> crate::Result<Self> {
        let inner = keyspace.tree.ingestion()?;
        Ok(Self {
            keyspace,
            inner,
            is_empty: true,
        })
    }

    pub fn write<K: Into<UserKey>, V: Into<UserValue>>(
        &mut self,
        key: K,
        value: V,
    ) -> crate::Result<()> {
        self.is_empty = false;
        self.inner.write(key, value).map_err(Into::into)
    }

    pub fn write_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        self.is_empty = false;
        self.inner.write_tombstone(key).map_err(Into::into)
    }

    #[doc(hidden)]
    pub fn write_weak_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        self.is_empty = false;
        self.inner.write_weak_tombstone(key).map_err(Into::into)
    }

    pub fn finish(self) -> crate::Result<()> {
        if self.is_empty {
            return Ok(());
        }

        // NOTE: We hold to avoid a race condition with concurrent writes:
        //
        // write         ingest
        // lock journal
        // |
        // next seqno=1
        // |
        // --------------finish
        //                 flush
        //                 seqno=2
        //                 register
        //                 |
        // -----------------
        // |
        // insert seqno=1
        let mut journal_writer = self.keyspace.supervisor.journal.get_writer()?;

        // IMPORTANT: The memtables have to be in tables before what is ingested. The tree would
        // seal and flush them itself, but only `SealedMemtables` may do that, so nothing is left
        // for the tree to do. What is in them has to be synced first, see `flush::worker::run`.
        journal_writer.persist(crate::PersistMode::SyncAll)?;
        self.keyspace.seal_memtable();
        if let Err(e) = crate::flush::worker::run(
            self.keyspace,
            &self.keyspace.synced_memtables(&journal_writer),
            &self.keyspace.supervisor.write_buffer_size,
            &self.keyspace.supervisor.snapshot_tracker,
        ) {
            // The memtables are still sealed, and nothing else may come to flush them. This waits
            // if there is a lot to do for the workers, and they need the journal.
            drop(journal_writer);
            self.keyspace.request_flush();
            return Err(e);
        }

        self.inner
            .finish()
            .inspect(|()| {
                self.keyspace
                    .supervisor
                    .snapshot_tracker
                    .publish_version_upgrades(&self.keyspace.supervisor.seqno);

                self.keyspace
                    .worker_messager
                    .try_send(WorkerMessage::Compact(self.keyspace.clone()))
                    .ok();

                self.keyspace.supervisor.snapshot_tracker.gc();
            })
            .map_err(Into::into)
    }
}
