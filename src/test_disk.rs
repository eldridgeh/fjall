// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! What a power loss leaves of journals, for tests.
//!
//! Files in a test are never lost, so this keeps what would be on the disk beside them: what was
//! written since the last sync, as sectors that may or may not have reached it, and the names that
//! a folder had when it was last synced. After a sync that failed, Linux can keep the pages in its
//! cache as if they were written, so the next sync succeeds without writing them.
//!
//! Only the thread that started it is recorded. Its files are not really synced either: what that
//! would do is what this keeps, and with thousands of cases most of the time would go into it.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    ops::Range,
    path::{Path, PathBuf},
};

const SECTOR: u64 = 512;

#[derive(Default)]
struct File {
    /// What is certain to be on the disk
    synced: Vec<u8>,

    /// What was written since
    pending: Vec<Range<u64>>,
}

#[derive(Default)]
struct Disk {
    files: BTreeMap<PathBuf, File>,
    folders: BTreeMap<PathBuf, BTreeSet<OsString>>,

    /// Files that were replaced by renaming another one, with what they held when their folder was
    /// last synced
    replaced: BTreeMap<PathBuf, Vec<u8>>,
}

thread_local! {
    static DISK: RefCell<Option<Disk>> = const { RefCell::new(None) };
}

/// Returns whether this takes the place of the disk, on this thread.
fn with(f: impl FnOnce(&mut Disk)) -> bool {
    DISK.with_borrow_mut(|disk| disk.as_mut().map(f).is_some())
}

/// Starts to record, before any file exists.
pub fn start() {
    DISK.set(Some(Disk::default()));
}

/// Starts to record with the files of a process that stopped. All of them are on the disk.
pub fn start_with(folder: &Path) {
    start();
    with(|disk| {
        for name in names(folder) {
            let path = folder.join(&name);
            if is_journal(&path) {
                let synced = std::fs::read(&path).expect("should read file");
                disk.files.insert(
                    path,
                    File {
                        synced,
                        pending: vec![],
                    },
                );
            }
        }
        disk.folders.insert(folder.into(), names(folder));
    });
}

/// A file was replaced by renaming another one, and its folder was not synced since.
///
/// `before` is what it held until then.
pub fn replaced(path: &Path, before: Vec<u8>) {
    with(|disk| {
        disk.replaced.entry(path.into()).or_insert(before);
    });
}

fn is_journal(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "jnl")
}

pub fn wrote(path: &Path, range: Range<u64>) {
    with(|disk| {
        disk.files
            .entry(path.into())
            .or_default()
            .pending
            .push(range);
    });
}

/// Returns whether this takes the place of the disk. Only for `file::sync_file`.
pub fn synced(path: &Path) -> bool {
    with(|disk| {
        let current = std::fs::read(path).expect("should read file");
        let file = disk.files.entry(path.into()).or_default();

        // What is written is only known for journals
        if !is_journal(path) {
            file.synced = current;
            return;
        }
        file.synced.resize(current.len(), 0);

        for range in std::mem::take(&mut file.pending) {
            copy(&current, &mut file.synced, range);
        }
    })
}

/// What is certain to be on the disk of a file that was synced
pub fn synced_contents(path: &Path) -> Option<Vec<u8>> {
    let mut contents = None;
    with(|disk| contents = disk.files.get(path).map(|file| file.synced.clone()));
    contents
}

pub fn sync_failed(path: &Path) {
    with(|disk| {
        disk.files.entry(path.into()).or_default().pending.clear();
    });
}

/// Returns whether this takes the place of the disk. Only for `file::fsync_directory`.
pub fn folder_synced(path: &Path) -> bool {
    with(|disk| {
        disk.folders.insert(path.into(), names(path));
        disk.replaced.retain(|file, _| file.parent() != Some(path));
    })
}

/// The names that a folder had when it was last synced
pub fn synced_names(folder: &Path) -> Option<BTreeSet<OsString>> {
    let mut names = None;
    with(|disk| names = disk.folders.get(folder).cloned());
    names
}

pub fn names(folder: &Path) -> BTreeSet<OsString> {
    std::fs::read_dir(folder)
        .expect("should list folder")
        .map(|dirent| dirent.expect("should list folder").file_name())
        .collect()
}

#[expect(clippy::cast_possible_truncation)]
fn copy(from: &[u8], to: &mut [u8], range: Range<u64>) {
    let end = (range.end as usize).min(from.len()).min(to.len());
    let start = (range.start as usize).min(end);
    if let (Some(to), Some(from)) = (to.get_mut(start..end), from.get(start..end)) {
        to.copy_from_slice(from);
    }
}

/// Loses power: the journals in `folder`, and all files that were replaced, become what is on the
/// disk.
///
/// `keep` decides for each sector that was written since the last sync, and each name that is new
/// or stands for another file since then, whether it reached the disk. Nothing in memory may write to the files any more.
pub fn lose_power(folder: &Path, mut keep: impl FnMut() -> bool) {
    with(|disk| {
        for (path, before) in std::mem::take(&mut disk.replaced) {
            if !keep() {
                std::fs::write(path, before).expect("should write file");
            }
        }

        let durable = disk.folders.entry(folder.into()).or_default();

        for name in names(folder) {
            let path = folder.join(&name);
            if !is_journal(&path) {
                continue;
            }

            if !durable.contains(&name) && !keep() {
                std::fs::remove_file(&path).expect("should remove file");
                disk.files.remove(&path);
                continue;
            }
            durable.insert(name);

            let current = std::fs::read(&path).expect("should read file");
            let file = disk.files.entry(path.clone()).or_default();

            for range in std::mem::take(&mut file.pending) {
                let mut start = range.start;
                while start < range.end {
                    let end = ((start / SECTOR + 1) * SECTOR).min(range.end);
                    if keep() {
                        #[expect(clippy::cast_possible_truncation)]
                        let len = (end as usize).min(current.len());
                        if file.synced.len() < len {
                            file.synced.resize(len, 0);
                        }
                        copy(&current, &mut file.synced, start..end);
                    }
                    start = end;
                }
            }

            std::fs::write(&path, &file.synced).expect("should write file");
        }
    });
}
