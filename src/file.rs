// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::{fs::File, path::Path};

pub const MAGIC_BYTES: &[u8] = &[b'F', b'J', b'L', 3];

pub const KEYSPACES_FOLDER: &str = "keyspaces";

pub const LOCK_FILE: &str = "lock";
pub const VERSION_MARKER: &str = "version";

pub const LSM_CURRENT_VERSION_MARKER: &str = "current";

/// What syncs a file, [`File::sync_all`] or [`File::sync_data`]
type SyncFn = fn(&File) -> std::io::Result<()>;

/// Syncs the file at `path`, which is open as `file`.
pub fn sync_file(file: &File, path: &Path, sync: SyncFn) -> std::io::Result<()> {
    // The model of a disk only learns of a sync here, so it knows nothing of one that is left out
    #[cfg(test)]
    if crate::test_disk::synced(path) {
        return Ok(());
    }

    #[cfg(not(test))]
    let _ = path;

    sync(file)
}

pub fn fsync_directory<P: AsRef<Path>>(path: P) -> std::io::Result<()> {
    sync_folder(path.as_ref(), File::sync_all)
}

fn sync_folder(path: &Path, sync: SyncFn) -> std::io::Result<()> {
    #[cfg(test)]
    if crate::test_disk::folder_synced(path) {
        return Ok(());
    }

    // Cannot fsync directory on Windows
    if cfg!(target_os = "windows") {
        return Ok(());
    }

    let file = File::open(path).inspect_err(|e| {
        log::error!("Failed to open directory at {}: {e:?}", path.display());
    })?;

    debug_assert!(file.metadata()?.is_dir());

    sync(&file).inspect_err(|e| {
        log::error!("Failed to fsync directory at {}: {e:?}", path.display());
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    fn fail(_: &File) -> std::io::Result<()> {
        Err(std::io::Error::other("synced"))
    }

    /// The other tests of what is synced have a model instead of the disk.
    #[test]
    fn the_disk_is_synced_without_a_model() -> std::io::Result<()> {
        let folder = tempfile::tempdir()?;
        let path = folder.path().join("file");
        let file = File::create(&path)?;

        assert!(sync_file(&file, &path, fail).is_err());
        assert_eq!(
            cfg!(not(target_os = "windows")),
            sync_folder(folder.path(), fail).is_err(),
        );

        crate::test_disk::start();
        sync_file(&file, &path, fail)?;
        sync_folder(folder.path(), fail)
    }
}
