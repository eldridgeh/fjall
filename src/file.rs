// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use std::{fs::File, path::Path};

pub const MAGIC_BYTES: &[u8] = &[b'F', b'J', b'L', 3];

pub const KEYSPACES_FOLDER: &str = "keyspaces";

pub const LOCK_FILE: &str = "lock";
pub const VERSION_MARKER: &str = "version";

pub const LSM_CURRENT_VERSION_MARKER: &str = "current";

/// Syncs a file with `sync`, which is [`File::sync_all`] or [`File::sync_data`].
pub fn sync_file(file: &File, sync: fn(&File) -> std::io::Result<()>) -> std::io::Result<()> {
    #[cfg(test)]
    if crate::test_disk::is_started() {
        return Ok(());
    }

    sync(file)
}

#[cfg(not(target_os = "windows"))]
pub fn fsync_directory<P: AsRef<Path>>(path: P) -> std::io::Result<()> {
    let path = path.as_ref();

    let file = File::open(path).inspect_err(|e| {
        log::error!("Failed to open directory at {}: {e:?}", path.display());
    })?;

    debug_assert!(file.metadata()?.is_dir());

    sync_file(&file, File::sync_all).inspect_err(|e| {
        log::error!("Failed to fsync directory at {}: {e:?}", path.display());
    })?;

    #[cfg(test)]
    crate::test_disk::folder_synced(path);

    Ok(())
}

#[cfg(target_os = "windows")]
pub fn fsync_directory<P: AsRef<Path>>(_path: P) -> std::io::Result<()> {
    #[cfg(test)]
    crate::test_disk::folder_synced(_path.as_ref());

    // Cannot fsync directory on Windows
    Ok(())
}
