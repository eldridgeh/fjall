// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    file::{fsync_directory, KEYSPACES_FOLDER, LSM_CURRENT_VERSION_MARKER},
    journal::{
        batch_reader::{Batch, JournalBatchReader, JournalState},
        manager::{EvictionWatermark, JournalManager},
        reader::JournalReader,
    },
    keyspace::{
        apply_to_base_config, options::CreateOptions as KeyspaceCreateOptions, InternalKeyspaceId,
    },
    meta_keyspace::MetaKeyspace,
    Database, HashMap, Keyspace,
};
use lsm_tree::{AbstractTree, SeqNo};
use std::path::{Path, PathBuf};

/// Syncs the folder of a tree before the tree is opened.
///
/// A tree names its current version in a file that it replaces, and then syncs the folder. If the
/// process stopped in between, the tree opens with the new version, but a power loss could bring
/// the old one back. By then, the journal with what only the new version has in tables may be gone.
pub fn sync_tree_folder(folder: &Path) -> crate::Result<()> {
    fsync_directory(folder)?;
    Ok(())
}

/// Recovers keyspaces
pub fn recover_keyspaces(db: &Database, meta_keyspace: &MetaKeyspace) -> crate::Result<()> {
    let keyspaces_folder = db.config.path.join(KEYSPACES_FOLDER);

    log::trace!("Recovering keyspaces in {}", keyspaces_folder.display());

    #[expect(clippy::expect_used)]
    let mut keyspaces_lock = db.supervisor.keyspaces.write().expect("lock is poisoned");

    let mut highest_keyspace_id = 1;

    for dirent in std::fs::read_dir(&keyspaces_folder)? {
        let dirent = dirent?;
        let keyspace_path = dirent.path();

        if dirent.file_type()?.is_file() {
            log::warn!(
                "Found stray file {} in keyspaces folder",
                keyspace_path.display(),
            );
            continue;
        }

        let keyspace_id = dirent
            .file_name()
            .to_str()
            .expect("should be valid keyspace name")
            .parse::<InternalKeyspaceId>()
            .expect("should be valid integer");

        // NOTE: Is meta keyspace
        if keyspace_id == 0 {
            continue;
        }

        highest_keyspace_id = highest_keyspace_id.max(keyspace_id);

        let Some(keyspace_name) = meta_keyspace.resolve_id(keyspace_id)? else {
            log::debug!("Deleting unreferenced keyspace id={keyspace_id}");
            std::fs::remove_dir_all(keyspace_path)?;
            continue;
        };

        log::trace!("Recovering keyspace with id={keyspace_id}");

        // NOTE: Check for marker, maybe the keyspace is not fully initialized
        if !keyspace_path
            .join(LSM_CURRENT_VERSION_MARKER)
            .try_exists()?
        {
            log::debug!("Deleting uninitialized keyspace {keyspace_name:?}");
            std::fs::remove_dir_all(keyspace_path)?;
            continue;
        }

        let path = keyspaces_folder.join(keyspace_id.to_string());
        sync_tree_folder(&path)?;

        let mut recovered_config = KeyspaceCreateOptions::from_kvs(keyspace_id, &db.meta_keyspace)?;

        // Install compaction filter factory if needed
        if let Some(f) = db
            .config
            .compaction_filter_factory_assigner
            .as_ref()
            .and_then(|f| f(&keyspace_name))
        {
            recovered_config = recovered_config.with_compaction_filter_factory(f);
        }

        let base_config = lsm_tree::Config::new(
            path,
            db.supervisor.seqno.clone(),
            // A counter of the tree's own, see `Keyspace::create_new`.
            lsm_tree::SequenceNumberCounter::default(),
        )
        .use_descriptor_table(db.config.descriptor_table.clone())
        .use_cache(db.config.cache.clone());

        let base_config = apply_to_base_config(base_config, &recovered_config);

        let tree = base_config.open()?;

        let keyspace = Keyspace::from_database(
            keyspace_id,
            db,
            tree,
            keyspace_name.clone(),
            recovered_config,
        );

        // Add keyspace to dictionary
        keyspaces_lock.insert(keyspace_name.clone(), keyspace.clone());

        log::trace!("Recovered keyspace {keyspace_name:?}");
    }

    db.keyspace_id_counter.set(highest_keyspace_id + 1);

    log::trace!(
        "Set keyspace id counter to {}",
        db.keyspace_id_counter.get(),
    );

    Ok(())
}

/// Makes sure that no seqno is given out again that a batch in a journal has.
///
/// The trees do not tell how far the seqnos got: a clear leaves nothing in them, and removes what
/// was written before it. What is written from now on must not look older than that.
pub fn restore_seqno(db: &Database, batch: &Batch) {
    db.supervisor.seqno.fetch_max(batch.seqno + 1);
}

/// Whether the database was opened again after a batch was written.
///
/// `journals` are the journal with that batch and all later ones, and `read` is the number of
/// batches in the first one, up to and including that batch.
///
/// Seqnos are given out under the journal lock, so they go up from batch to batch as long as the
/// database is open. But earlier versions did not restore the seqno of a clear, so with those they
/// could go back when the database was opened again.
fn was_reopened_after(
    journals: &[(&Path, JournalState)],
    mut read: usize,
    seqno: SeqNo,
) -> crate::Result<bool> {
    for (path, state) in journals {
        let reader = JournalBatchReader::new(JournalReader::new(path)?, *state);

        for (idx, batch) in reader.enumerate() {
            let batch = batch?;

            if idx >= read && batch.seqno <= seqno {
                return Ok(true);
            }
        }

        read = 0;
    }

    Ok(false)
}

/// Replays the clear of a keyspace, which is the last batch that was read, see
/// [`was_reopened_after`].
pub fn replay_clear(
    keyspace: &Keyspace,
    journal_manager: &mut JournalManager,
    journals: &[(&Path, JournalState)],
    read: usize,
    seqno: SeqNo,
) -> crate::Result<()> {
    keyspace.replay_clear(seqno, || was_reopened_after(journals, read, seqno))?;

    // The journals until here are no longer needed for this keyspace. Nothing that is flushed from
    // now on would tell that: it can have a lower seqno than what was cleared.
    journal_manager.forget_keyspace(keyspace.id());

    Ok(())
}

#[expect(clippy::too_many_lines)]
pub fn recover_sealed_memtables(
    db: &Database,
    sealed_journal_paths: &[PathBuf],
) -> crate::Result<()> {
    let mut highest_encountered_keyspace_id = 0;

    #[expect(clippy::expect_used)]
    let mut journal_manager_lock = db
        .supervisor
        .journal_manager
        .write()
        .expect("lock is poisoned");

    #[expect(clippy::expect_used)]
    let keyspaces_lock = db.supervisor.keyspaces.read().expect("lock is poisoned");

    let mut persisted_seqnos: HashMap<_, _> = HashMap::default();

    let active_journal_path = db.supervisor.journal.path()?;
    let journals = sealed_journal_paths
        .iter()
        .map(|path| (path.as_path(), JournalState::Sealed))
        .chain([(active_journal_path.as_path(), JournalState::Active)])
        .collect::<Vec<_>>();

    for (journal_idx, journal_path) in sealed_journal_paths.iter().enumerate() {
        log::debug!("Recovering sealed journal: {}", journal_path.display());

        let journal_size = journal_path.metadata()?.len();

        log::debug!("Replaying sealed journal at {}", journal_path.display());

        let raw_reader = JournalReader::new(journal_path)?;
        let reader = JournalBatchReader::new(raw_reader, JournalState::Sealed);

        let mut watermarks: HashMap<_, EvictionWatermark> = HashMap::default();

        for (batch_idx, batch) in reader.enumerate() {
            let batch = batch?;
            restore_seqno(db, &batch);

            for item in batch.items {
                highest_encountered_keyspace_id =
                    highest_encountered_keyspace_id.max(item.keyspace_id);

                let Some(keyspace_name) = db.meta_keyspace.resolve_id(item.keyspace_id)? else {
                    continue;
                };

                let Some(handle) = keyspaces_lock.get(&keyspace_name) else {
                    continue;
                };

                let tree = &handle.tree;

                watermarks
                    .entry(item.keyspace_id)
                    .and_modify(|prev| {
                        prev.lsn = prev.lsn.max(batch.seqno);
                    })
                    .or_insert_with(|| EvictionWatermark {
                        keyspace: handle.clone(),
                        lsn: batch.seqno,
                    });

                // NOTE: Skip items that were already flushed, otherwise the next flush
                // writes them again into a table that overlaps the existing one
                let persisted_seqno = *persisted_seqnos
                    .entry(item.keyspace_id)
                    .or_insert_with(|| tree.get_highest_persisted_seqno());

                if persisted_seqno.is_some_and(|seqno| batch.seqno <= seqno) {
                    continue;
                }

                match item.value_type {
                    lsm_tree::ValueType::Value => {
                        tree.insert(item.key, item.value, batch.seqno);
                    }
                    lsm_tree::ValueType::Tombstone => {
                        tree.remove(item.key, batch.seqno);
                    }
                    lsm_tree::ValueType::WeakTombstone => {
                        tree.remove_weak(item.key, batch.seqno);
                    }
                    lsm_tree::ValueType::Indirection => {
                        unreachable!()
                    }
                }
            }

            for keyspace_id in &batch.cleared_keyspaces {
                let Some(keyspace_name) = db.meta_keyspace.resolve_id(*keyspace_id)? else {
                    continue;
                };

                let Some(handle) = keyspaces_lock.get(&keyspace_name) else {
                    continue;
                };

                replay_clear(
                    handle,
                    &mut journal_manager_lock,
                    journals.get(journal_idx..).unwrap_or_default(),
                    batch_idx + 1,
                    batch.seqno,
                )?;

                watermarks.remove(keyspace_id);
                persisted_seqnos.remove(keyspace_id);
            }
        }

        log::debug!("Sealing recovered memtables");
        let mut recovered_count = 0;

        for wm in watermarks.values() {
            // NOTE: The memtable is empty if all of it was flushed already
            if let Some(sealed_memtable) = wm.keyspace.seal_memtable() {
                log::trace!("Sealed active memtable of keyspace {:?}", wm.keyspace.name);

                // NOTE: Not checked in production, where it would stop the database from being
                // opened: if the watermark is too high, the journal is only kept for longer
                debug_assert_eq!(
                    Some(wm.lsn),
                    sealed_memtable.get_highest_seqno(),
                    "memtable lsn does not match what was recovered - this is a bug",
                );

                // IMPORTANT: Add sealed memtable size to current write buffer size
                db.supervisor
                    .write_buffer_size
                    .allocate(sealed_memtable.size());

                // TODO: unit test write buffer size after recovery

                recovered_count += 1;
            }
        }

        log::debug!("Recovered {recovered_count} sealed memtables");

        // IMPORTANT: Add sealed journal to journal manager
        journal_manager_lock.enqueue(crate::journal::manager::Item {
            watermarks: watermarks.into_values().collect(),
            path: journal_path.clone(),
            size_in_bytes: journal_size,
        });

        log::debug!("Requeued sealed journal at {}", journal_path.display());
    }

    db.keyspace_id_counter
        .fetch_max(highest_encountered_keyspace_id + 1);

    log::trace!(
        "Set keyspace id counter to {}",
        db.keyspace_id_counter.get(),
    );

    Ok(())
}
