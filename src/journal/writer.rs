// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{
    entry::{serialize_marker_item, Entry},
    guard::Guard,
};
use crate::{
    batch::item::Item as BatchItem,
    file::{fsync_directory, sync_file},
    journal::recovery::JournalId,
    keyspace::InternalKeyspaceId,
};
use lsm_tree::{CompressionType, SeqNo, ValueType};
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Seek, Write},
    path::{Path, PathBuf},
};
use xxhash_rust::xxh3::{xxh3_64, Xxh3};

// TODO: this should be a database configuration
#[cfg(not(test))]
pub const PRE_ALLOCATED_BYTES: u64 = 64 * 1_024 * 1_024;

// Tests read journals as a whole, many times
#[cfg(test)]
pub const PRE_ALLOCATED_BYTES: u64 = 256 * 1_024;

pub const JOURNAL_BUFFER_BYTES: usize = 8 * 1_024;

pub struct Writer {
    pub(crate) path: PathBuf,
    file: BufWriter<File>,
    buf: Vec<u8>,
    is_buffer_dirty: bool,

    /// Where the next batch starts
    ///
    /// Not known in a journal that was opened again, until recovery has read it to its end.
    /// Nothing can be written before that.
    position: Option<u64>,

    /// How much of the journal is known to be synced
    synced: u64,

    /// Goes into every guard, see [`Guard`]
    key: u64,

    /// Whether a batch was written since the last sync mark
    is_sync_unmarked: bool,

    /// Whether a write, a sync or a rotation failed
    ///
    /// What the journal holds is not known then, and it stays that way: a later sync can
    /// succeed although pages from before it were dropped. So nothing is written to the journal
    /// and nothing is reported as synced until the database is opened again.
    is_broken: bool,

    /// Whether the journal was synced since the lock was taken, see `WriterLock`
    has_synced: bool,

    /// Where the next test fault happens
    #[cfg(test)]
    pub(crate) fault: Option<Fault>,

    compression: CompressionType,
    compression_threshold: usize,
}

/// What the checksum of a batch does not cover yet
struct Unhashed {
    /// Where that starts in `Writer::buf`
    from: usize,

    /// What was written out before, if anything was
    before: Option<Xxh3>,
}

fn new_key() -> std::io::Result<u64> {
    getrandom::u64().map_err(std::io::Error::other)
}

/// Where a test makes the writer fail
#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    /// A write stops halfway
    Write,
    /// That many writes succeed, and the next one stops halfway
    ///
    /// Large batches are written in parts.
    LaterWrite(usize),
    Sync,
    /// A sync mark is written halfway
    SyncMark,
    /// The next journal is created, but its folder is not synced
    Rotate,
    /// The next write or sync panics
    Panic,
}

/// The persist mode allows setting the durability guarantee of previous writes
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PersistMode {
    /// Flushes data to OS buffers. This allows the OS to write out data in case of an
    /// application crash.
    ///
    /// When this function returns, data is **not** guaranteed to be persisted in case
    /// of a power loss event or OS crash.
    Buffer,

    /// Flushes data using `fdatasync`.
    ///
    /// Use if you know that `fdatasync` is sufficient for your file system and/or operating system.
    SyncData,

    /// Flushes data + metadata using `fsync`.
    SyncAll,
}

impl Writer {
    pub fn set_compression(&mut self, comp: CompressionType, threshold: usize) {
        self.compression = comp;
        self.compression_threshold = threshold;
    }

    pub fn pos(&mut self) -> crate::Result<u64> {
        self.file.stream_position().map_err(Into::into)
    }

    pub fn len(&self) -> crate::Result<u64> {
        Ok(self.file.get_ref().metadata()?.len())
    }

    /// Returns an error if an earlier failure left the journal in an unknown state.
    fn check_usable(&self) -> crate::Result<()> {
        if self.is_broken {
            return Err(crate::Error::Poisoned);
        }
        Ok(())
    }

    /// Returns whether the journal was synced since this was called the last time.
    pub(crate) fn take_has_synced(&mut self) -> bool {
        std::mem::take(&mut self.has_synced)
    }

    /// Leaves the journal as if the process was killed: what was not handed to the operating
    /// system is gone, and nothing is synced.
    #[cfg(test)]
    pub(crate) fn kill(&mut self) -> std::io::Result<()> {
        let file = self.file.get_ref().try_clone()?;
        let killed = std::mem::replace(&mut self.file, BufWriter::new(file));
        drop(killed.into_parts());
        self.is_broken = true;
        Ok(())
    }

    #[cfg(test)]
    fn record_write(&self, len: usize) {
        if let Some(position) = self.position {
            crate::test_disk::wrote(&self.path, position..position + len as u64);
        }
    }

    #[cfg(test)]
    fn fail_at(&mut self, at: Fault) -> std::io::Result<()> {
        if self.fault.take_if(|fault| *fault == at).is_some() {
            return Err(std::io::Error::other(format!("test fault: {at:?}")));
        }
        Ok(())
    }

    #[cfg(test)]
    fn panic_at_fault(&mut self) {
        assert!(self.fail_at(Fault::Panic).is_ok(), "test fault: panic");
    }

    /// Seals this journal and goes on with the next one.
    ///
    /// Recovery takes every journal but the last one as sealed, and as synced as a whole. So the
    /// next one is only created after a sync that succeeded, and once it may exist, nothing is
    /// written to this one again, whether the rotation succeeds or not.
    pub fn rotate(&mut self) -> crate::Result<(PathBuf, PathBuf)> {
        self.check_usable()?;

        // The mark that ends the journal is synced with it
        if self.is_sync_unmarked {
            self.write_sync_mark()?;
        }
        self.persist(PersistMode::SyncAll)?;

        log::debug!(
            "Sealing active journal at {}, len={}B",
            self.path.display(),
            self.path
                .metadata()
                .inspect_err(|e| {
                    log::error!(
                        "Failed to get file metadata of journal file at {}: {e:?}",
                        self.path.display()
                    );
                })?
                .len(),
        );

        let prev_path = self.path.clone();

        let folder = self
            .path
            .parent()
            .expect("should have parent")
            .to_path_buf();

        let Some(basename) = self
            .path
            .file_name()
            .expect("should be valid file name")
            .to_str()
            .expect("should be valid utf-8")
            .strip_suffix(".jnl")
        else {
            log::error!("Invalid journal file name: {}", self.path.display());
            return Err(crate::Error::JournalRecovery(
                crate::JournalRecoveryError::InvalidFileName,
            ));
        };

        let journal_id = basename.parse::<JournalId>().map_err(|_| {
            log::error!("Invalid journal file name: {}", self.path.display());
            crate::Error::JournalRecovery(crate::JournalRecoveryError::InvalidFileName)
        })?;

        let new_path = folder.join(format!("{}.jnl", journal_id + 1));
        log::debug!("Rotating active journal to {}", new_path.display());

        self.is_broken = true;

        let mut next = Self::create_new(new_path.clone())?;
        next.set_compression(self.compression, self.compression_threshold);

        #[cfg(test)]
        self.fail_at(Fault::Rotate)?;

        // IMPORTANT: fsync folder on Unix
        //
        // Before the next journal is used: what is synced in a file is lost with the file
        fsync_directory(&folder)?;

        *self = next;

        Ok((prev_path, new_path))
    }

    pub fn create_new<P: Into<PathBuf>>(path: P) -> crate::Result<Self> {
        let path = path.into();

        let file = File::create_new(&path).inspect_err(|e| {
            log::error!("Failed to create journal file at {}: {e:?}", path.display());
        })?;

        file.set_len(PRE_ALLOCATED_BYTES).inspect_err(|e| {
            log::error!(
                "Failed to set journal file size to {PRE_ALLOCATED_BYTES}B at {}: {e:?}",
                path.display(),
            );
        })?;

        let mut writer = Self {
            path,
            file: BufWriter::new(file),
            buf: Vec::new(),
            is_buffer_dirty: false,
            position: Some(0),
            synced: 0,
            key: new_key()?,
            is_sync_unmarked: false,
            is_broken: false,
            has_synced: false,
            #[cfg(test)]
            fault: None,
            compression: CompressionType::None,
            compression_threshold: 0,
        };

        // NOTE: This also syncs the file, with its size
        writer.write_proof()?;

        Ok(writer)
    }

    pub fn from_file<P: AsRef<Path>>(path: P) -> crate::Result<Self> {
        let path = path.as_ref();

        if !path.try_exists()? {
            return Self::create_new(path);
        }

        let file = OpenOptions::new()
            .append(true)
            .open(path)
            .inspect_err(|e| {
                log::error!("Failed to open journal file at {}: {e:?}", path.display());
            })?;

        Ok(Self {
            path: path.into(),
            file: BufWriter::with_capacity(JOURNAL_BUFFER_BYTES, file),
            buf: Vec::new(),
            is_buffer_dirty: false,
            position: None,
            synced: 0,
            key: new_key()?,
            is_sync_unmarked: false,
            is_broken: false,
            has_synced: false,
            #[cfg(test)]
            fault: None,
            compression: CompressionType::None,
            compression_threshold: 0,
        })
    }

    /// Goes on with a journal that was read to its end, and is certain to be synced.
    ///
    /// `key` is the key of the journal, if one was found. Unless the journal ends in a mark that
    /// proves that all of it was synced, one is written: the batches before it were recovered, so
    /// they are never taken for an unfinished write after this.
    pub(crate) fn resume(&mut self, key: Option<u64>, ends_in_proof: bool) -> crate::Result<()> {
        if let Some(key) = key {
            self.key = key;
        }

        // It is opened for appending, so what is written goes to its end
        let len = self.len()?;
        self.position = Some(len);
        self.synced = len;

        if !ends_in_proof {
            self.write_proof()?;
        }
        Ok(())
    }

    /// Writes a mark that has the key, and proves that all before it is synced, and syncs it.
    fn write_proof(&mut self) -> crate::Result<()> {
        self.write_sync_mark()
            .and_then(|()| Ok(self.flush()?))
            .and_then(|()| Ok(self.sync(PersistMode::SyncAll)?))
            .inspect_err(|e| {
                self.is_broken = true;
                log::error!(
                    "Failed to start writing to journal file at {}: {e:?}",
                    self.path.display(),
                );
            })?;

        self.synced = self.position.unwrap_or_default();

        Ok(())
    }

    /// Persists the journal file.
    pub(crate) fn persist(&mut self, mode: PersistMode) -> crate::Result<()> {
        log::trace!(
            "Persisting journal at {} with mode={mode:?}",
            self.path.display(),
        );

        self.check_usable()?;

        if self.is_buffer_dirty {
            self.flush()?;
        }

        if mode == PersistMode::Buffer {
            return Ok(());
        }
        self.sync(mode)?;

        if let Some(position) = self.position {
            self.synced = position;
        }

        if self.is_sync_unmarked {
            // The sync succeeded, and is reported as such even if its mark cannot be written
            if let Err(e) = self.write_sync_mark().and_then(|()| Ok(self.flush()?)) {
                self.is_broken = true;
                log::error!(
                    "Failed to mark a sync in journal file at {}, so it is not written to again: {e:?}",
                    self.path.display(),
                );
            }
        }

        Ok(())
    }

    /// Syncs the file, as far as the bytes in it are known to the operating system.
    fn sync(&mut self, mode: PersistMode) -> std::io::Result<()> {
        self.has_synced = true;

        #[cfg(test)]
        self.panic_at_fault();

        #[cfg(test)]
        if let Err(e) = self.fail_at(Fault::Sync) {
            crate::test_disk::sync_failed(&self.path);
            self.is_broken = true;
            return Err(e);
        }

        let file = self.file.get_ref();

        let sync = if mode == PersistMode::SyncData {
            File::sync_data
        } else {
            File::sync_all
        };

        sync_file(file, &self.path, sync).inspect_err(|e| {
            self.is_broken = true;
            log::error!(
                "Failed to sync journal file at {} with mode={mode:?}: {e:?}",
                self.path.display(),
            );
        })
    }

    /// Hands the written bytes to the operating system.
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush().inspect_err(|e| {
            self.is_broken = true;
            log::error!(
                "Failed to flush journal IO buffers at {}: {e:?}",
                self.path.display(),
            );
        })?;
        self.is_buffer_dirty = false;
        Ok(())
    }

    /// Writes out `buf`, and clears it.
    fn write_buf(&mut self) -> std::io::Result<usize> {
        let len = self.buf.len();
        self.is_buffer_dirty = true;

        #[cfg(test)]
        self.panic_at_fault();

        #[cfg(test)]
        if let Some(Fault::LaterWrite(writes)) = self.fault {
            self.fault = Some(match writes {
                0 => Fault::Write,
                _ => Fault::LaterWrite(writes - 1),
            });
        }

        #[cfg(test)]
        if self.fault == Some(Fault::Write) {
            self.file.write_all(self.buf.split_at(len / 2).0)?;
            self.record_write(len / 2);
            self.is_broken = true;
            self.fail_at(Fault::Write)?;
        }

        self.file.write_all(&self.buf).inspect_err(|_| {
            self.is_broken = true;
        })?;
        self.buf.clear();

        #[cfg(test)]
        self.record_write(len);

        if let Some(position) = &mut self.position {
            *position += len as u64;
        }

        Ok(len)
    }

    /// Puts what every batch starts with into `buf`: the start marker, and the guard that repeats it.
    ///
    /// `item_count` does not include the guard. The items have to be put into `buf` after that.
    fn begin_batch(&mut self, item_count: usize, seqno: SeqNo) -> crate::Result<Unhashed> {
        self.check_usable()?;

        let item_count = u32::try_from(item_count)
            .ok()
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "a batch cannot have that many items",
                )
            })?;

        let Some(position) = self.position else {
            log::error!(
                "Journal file at {} cannot be written to before it was read",
                self.path.display(),
            );
            return Err(crate::Error::Unrecoverable);
        };

        self.buf.clear();
        Entry::Start { item_count, seqno }.encode_into(&mut self.buf)?;

        // The checksum does not cover the start marker
        let from = self.buf.len();

        Guard {
            item_count,
            seqno,
            position,
            synced: self.synced,
            key: self.key,
        }
        .encode_into(&mut self.buf);

        Ok(Unhashed { from, before: None })
    }

    /// Writes out the items in `buf` if there are many, so that a large batch is not held in memory
    /// twice. Returns how many bytes were written.
    fn write_full_buf(&mut self, unhashed: &mut Unhashed) -> crate::Result<usize> {
        if self.buf.len() < JOURNAL_BUFFER_BYTES {
            return Ok(0);
        }

        unhashed
            .before
            .get_or_insert_with(Xxh3::default)
            .update(self.buf.get(unhashed.from..).unwrap_or_default());
        unhashed.from = 0;

        self.write_buf().map_err(Into::into)
    }

    /// Adds the end marker to the batch and writes out what is left of it. Returns how many bytes
    /// were written.
    fn end_batch(&mut self, unhashed: Unhashed) -> crate::Result<usize> {
        let rest = self.buf.get(unhashed.from..).unwrap_or_default();

        // Most batches are small, and hashing them in one go takes less time
        let checksum = match unhashed.before {
            Some(mut hasher) => {
                hasher.update(rest);
                hasher.digest()
            }
            None => xxh3_64(rest),
        };
        Entry::End(checksum).encode_into(&mut self.buf)?;

        self.write_buf().map_err(Into::into)
    }

    /// Writes a batch that only has a guard.
    ///
    /// What is synced and then damaged would otherwise look like a write that never reached the
    /// disk, if no other batch follows. The mark itself is not synced: it does not have to
    /// survive a power loss right after the sync, only be there when the bytes before it are
    /// damaged later.
    fn write_sync_mark(&mut self) -> crate::Result<()> {
        let unhashed = self.begin_batch(0, 0)?;

        #[cfg(test)]
        if self.fault == Some(Fault::SyncMark) {
            self.write_buf()?;
            self.fail_at(Fault::SyncMark)?;
        }

        self.end_batch(unhashed)?;

        self.is_sync_unmarked = false;

        Ok(())
    }

    fn compression_for(&self, value: &[u8]) -> CompressionType {
        if self.compression_threshold > 0 && value.len() >= self.compression_threshold {
            self.compression
        } else {
            CompressionType::None
        }
    }

    pub(crate) fn write_raw(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        key: &[u8],
        value: &[u8],
        value_type: ValueType,
        seqno: u64,
    ) -> crate::Result<usize> {
        let unhashed = self.begin_batch(1, seqno)?;
        self.is_sync_unmarked = true;

        let compression = self.compression_for(value);
        serialize_marker_item(
            &mut self.buf,
            keyspace_id,
            key,
            value,
            value_type,
            compression,
        )?;

        self.end_batch(unhashed)
    }

    pub(crate) fn write_clear(
        &mut self,
        keyspace_id: InternalKeyspaceId,
        seqno: SeqNo,
    ) -> crate::Result<usize> {
        let unhashed = self.begin_batch(1, seqno)?;
        self.is_sync_unmarked = true;

        Entry::Clear { keyspace_id }.encode_into(&mut self.buf)?;

        self.end_batch(unhashed)
    }

    pub fn write_batch<'a>(
        &mut self,
        items: impl Iterator<Item = &'a BatchItem>,
        batch_size: usize,
        seqno: SeqNo,
    ) -> crate::Result<usize> {
        if batch_size == 0 {
            return Ok(0);
        }

        let mut unhashed = self.begin_batch(batch_size, seqno)?;
        self.is_sync_unmarked = true;

        let mut byte_count = 0;

        for item in items {
            let compression = self.compression_for(&item.value);
            serialize_marker_item(
                &mut self.buf,
                item.keyspace.id,
                &item.key,
                &item.value,
                item.value_type,
                compression,
            )?;
            byte_count += self.write_full_buf(&mut unhashed)?;
        }

        byte_count += self.end_batch(unhashed)?;

        Ok(byte_count)
    }
}
