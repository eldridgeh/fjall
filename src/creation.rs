// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Creating a database in a folder, also if that was started before and stopped.
//!
//! The version marker comes last. Without it there is no database yet, and whatever the folder has
//! of one is what a creation left behind. That is removed, and the database is created again, but
//! only if nothing in it can be data: a marker can also be missing because a file was lost.

use crate::{
    file::{
        fsync_directory, sync_file, KEYSPACES_FOLDER, LSM_CURRENT_VERSION_MARKER, MAGIC_BYTES,
        VERSION_MARKER,
    },
    journal,
    step::{step, Step},
    version::FormatVersion,
};
use std::{io::Write, path::Path};

/// The version marker until it is whole
const UNFINISHED_MARKER: &str = "version.unfinished";

pub const FIRST_JOURNAL: &str = "0.jnl";

/// Whether there is a version marker that is not just the beginning of one.
///
/// Older releases wrote the marker in place, so a stop can have left a part of it.
pub fn has_marker(database: &Path) -> std::io::Result<bool> {
    match std::fs::read(database.join(VERSION_MARKER)) {
        Ok(bytes) => {
            let is_beginning = bytes.len() < MAGIC_BYTES.len() && MAGIC_BYTES.starts_with(&bytes);
            let is_missing = bytes.len() <= MAGIC_BYTES.len() && bytes.iter().all(|x| *x == 0);
            Ok(!is_beginning && !is_missing)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Removes what a creation that stopped has left in the folder.
///
/// The caller must hold the lock of the database.
///
/// # Errors
///
/// Returns an error and removes nothing if anything in the folder could be data.
pub fn remove_leftovers(database: &Path) -> crate::Result<()> {
    if has_marker(database)? || could_hold_data(database)? {
        log::error!(
            "{} has no database that can be opened, but files of one. Nothing is created there, because they could hold data",
            database.display(),
        );
        return Err(crate::Error::Unrecoverable);
    }

    for name in [VERSION_MARKER, UNFINISHED_MARKER, FIRST_JOURNAL] {
        ignore_missing(std::fs::remove_file(database.join(name)))?;
        step(Step::LeftoverRemoved)?;
    }
    ignore_missing(std::fs::remove_dir_all(database.join(KEYSPACES_FOLDER)))?;

    fsync_directory(database)?;

    Ok(())
}

/// Makes the folder a database, once everything else in it is there and synced.
pub fn write_marker(database: &Path) -> crate::Result<()> {
    let unfinished = database.join(UNFINISHED_MARKER);

    let mut marker = std::fs::File::create(&unfinished)?;
    FormatVersion::V3.write_file_header(&mut marker)?;
    marker.flush()?;
    step(Step::MarkerWritten)?;
    sync_file(&marker, &unfinished, std::fs::File::sync_all)?;
    drop(marker);
    step(Step::MarkerSynced)?;

    std::fs::rename(unfinished, database.join(VERSION_MARKER))?;
    step(Step::MarkerNamed)?;
    fsync_directory(database)?;

    Ok(())
}

fn ignore_missing(result: std::io::Result<()>) -> std::io::Result<()> {
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Whether the folder has anything of a database that a creation does not leave behind.
///
/// Files of others are not looked at.
fn could_hold_data(database: &Path) -> crate::Result<bool> {
    for dirent in std::fs::read_dir(database)? {
        let dirent = dirent?;
        let name = dirent.file_name();
        let name = name.to_string_lossy();

        let could_hold_data = if name == KEYSPACES_FOLDER {
            !is_new_keyspaces_folder(&dirent.path())?
        } else if name == FIRST_JOURNAL {
            !journal::is_new(&dirent.path())?
        } else {
            name == journal::DISCARDED_FOLDER
                || Path::new(&*name)
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("jnl"))
        };

        if could_hold_data {
            log::error!("{} could hold data", dirent.path().display());
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether there is at most the meta keyspace, and nothing was ever written to it.
fn is_new_keyspaces_folder(folder: &Path) -> std::io::Result<bool> {
    for dirent in std::fs::read_dir(folder)? {
        let dirent = dirent?;
        if dirent.file_name() != "0" {
            return Ok(false);
        }

        for dirent in std::fs::read_dir(dirent.path())? {
            let dirent = dirent?;
            let name = dirent.file_name();
            let name = name.to_string_lossy();

            let is_new = if name == "tables" {
                std::fs::read_dir(dirent.path())?.next().is_none()
            } else {
                // The first version of the tree. It is written to a temporary file first.
                name == LSM_CURRENT_VERSION_MARKER || name == "v0" || name.starts_with(".tmp")
            };

            if !is_new {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
