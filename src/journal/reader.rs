// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::entry::{RawEntry, Tag};
use crate::file::sync_file;
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use xxhash_rust::xxh3::Xxh3;

/// Bytes read at a time when looking at the rest of a journal
const CHUNK_BYTES: usize = 64 * 1_024;

/// Reads the entries in a journal file, but doesn't check the validity of batches.
///
/// It never changes the file: whether the end of a journal may be cut off is decided by the
/// batch reader.
#[expect(clippy::module_name_repetitions)]
pub struct JournalReader {
    pub(crate) path: PathBuf,
    reader: BufReader<File>,

    /// Bytes consumed so far
    pos: u64,

    /// Length of the file
    len: u64,
}

/// Hashes and counts the bytes it reads
struct HashingReader<'a> {
    inner: &'a mut BufReader<File>,
    hasher: &'a mut Xxh3,
    pos: &'a mut u64,
}

impl Read for HashingReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(buf.get(..n).unwrap_or_default());
        *self.pos += n as u64;
        Ok(n)
    }
}

impl JournalReader {
    pub fn new<P: AsRef<Path>>(path: P) -> crate::Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len();

        Ok(Self {
            path: path.as_ref().into(),
            reader: BufReader::new(file),
            pos: 0,
            len,
        })
    }

    /// Returns how many bytes were consumed.
    pub(crate) fn pos(&self) -> u64 {
        self.pos
    }

    /// Reads the next entry, adding its bytes as they are on disk to `hasher`.
    pub(crate) fn read_entry(&mut self, hasher: &mut Xxh3) -> crate::Result<RawEntry> {
        let mut tag = [0; 1];
        self.read_raw(&mut tag)?;
        hasher.update(&tag);

        let [tag] = tag;
        let tag = Tag::try_from(tag)?;
        let remaining = self.len.saturating_sub(self.pos);

        let mut reader = HashingReader {
            inner: &mut self.reader,
            hasher,
            pos: &mut self.pos,
        };
        RawEntry::decode_body(tag, &mut reader, remaining)
    }

    /// Reads bytes as they are on disk.
    pub(crate) fn read_raw(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        self.reader.read_exact(buf)?;
        self.pos += buf.len() as u64;
        Ok(())
    }

    /// Returns what the journal holds from `start` up to its last byte that is not zero.
    ///
    /// Journals are preallocated, so nothing was ever written to the zeros at the end.
    pub(crate) fn read_tail(&mut self, start: u64) -> std::io::Result<Vec<u8>> {
        // Compared as a whole, because the rest of a fresh journal is 64 MiB of zeros
        let zeros = vec![0; CHUNK_BYTES];
        let mut chunk = vec![0; CHUNK_BYTES];

        let mut pos = start;
        let mut end = start;

        self.reader.seek(SeekFrom::Start(start))?;
        loop {
            let n = self.reader.read(&mut chunk)?;
            if n == 0 {
                break;
            }
            let read = chunk.get(..n).unwrap_or_default();
            if zeros.get(..n) != Some(read) {
                if let Some(last) = read.iter().rposition(|byte| *byte != 0) {
                    end = pos + last as u64 + 1;
                }
            }
            pos += n as u64;
        }

        self.reader.seek(SeekFrom::Start(start))?;
        let mut tail =
            Vec::with_capacity(usize::try_from(end - start).map_err(std::io::Error::other)?);
        self.reader
            .by_ref()
            .take(end - start)
            .read_to_end(&mut tail)?;
        Ok(tail)
    }

    /// Writes the bytes from `start` up to `end` again, as they are, and syncs the file.
    ///
    /// For bytes that may only be in the cache of the operating system, with nothing left that
    /// would write them.
    pub(crate) fn write_back(&mut self, start: u64, end: u64) -> std::io::Result<()> {
        let file = self.reader.get_mut();
        let mut chunk = vec![0; CHUNK_BYTES];
        let mut pos = start;

        while pos < end {
            let len = usize::try_from(end - pos).map_or(CHUNK_BYTES, |len| len.min(CHUNK_BYTES));
            let bytes = chunk.get_mut(..len).unwrap_or_default();

            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(bytes)?;
            file.seek(SeekFrom::Start(pos))?;
            file.write_all(bytes)?;

            #[cfg(test)]
            crate::test_disk::wrote(&self.path, pos..pos + len as u64);

            pos += len as u64;
        }

        sync_file(file, File::sync_all)?;

        #[cfg(test)]
        crate::test_disk::synced(&self.path);

        Ok(())
    }

    /// Goes back to `pos`, to read from there again.
    pub(crate) fn rewind(&mut self, pos: u64) -> std::io::Result<()> {
        self.reader.seek(SeekFrom::Start(pos))?;
        self.pos = pos;
        Ok(())
    }

    /// Cuts the journal off at `pos`, so that the next batch is written there.
    pub(crate) fn truncate(&mut self, pos: u64) -> std::io::Result<()> {
        if self.len != pos {
            log::debug!("Truncating journal {} to {pos}", self.path.display());
            self.reader.get_mut().set_len(pos)?;
            sync_file(self.reader.get_ref(), File::sync_all)?;
            self.len = pos;

            #[cfg(test)]
            crate::test_disk::synced(&self.path);
        }
        Ok(())
    }
}
