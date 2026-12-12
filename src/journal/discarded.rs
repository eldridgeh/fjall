// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Keeps what recovery cuts off a journal, if that is not certain to be an unfinished write.
//!
//! The last copies are in the folder [`FOLDER`] next to the journals, which every 3.x release
//! ignores, because the name does not have the extension of a journal. Each file holds the bytes
//! as they were in the journal, up to the last one that was not zero, and is named
//! `<number>-<journal ID>-<position>.tail`. The highest number is the newest.

use crate::{
    file::{fsync_directory, sync_file},
    step::{step, Step},
};
use std::{
    fs::File,
    io::{Error, ErrorKind, Read, Result, Write},
    path::{Path, PathBuf},
};

pub const FOLDER: &str = "discarded-journal-tails";

/// Copies that are kept. Older ones are removed.
pub const MAX_COPIES: usize = 4;

/// Copies that there can be at all, if older ones cannot be removed. No other one is made then.
pub const MAX_LEFTOVER_COPIES: usize = 2 * MAX_COPIES;

struct Copy {
    number: u64,
    path: PathBuf,
}

/// Makes a durable copy of the bytes that `journal` holds from `position`, and returns its path.
///
/// The journal may only be cut off once this succeeded. If the process stops in between, the
/// journal is recovered again, and the copy is found instead of made twice.
pub fn keep(journal: &Path, position: u64, bytes: &[u8]) -> Result<PathBuf> {
    let database = journal
        .parent()
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "journal has no folder"))?;
    let journal_id = journal
        .file_stem()
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "journal has no name"))?
        .to_string_lossy();
    let suffix = format!("-{journal_id}-{position}.tail");

    let folder = database.join(FOLDER);
    if !folder.is_dir() {
        std::fs::create_dir(&folder)?;
    }
    step(Step::FolderCreated)?;
    // Also if it existed: the process may have stopped right after creating it
    fsync_directory(database)?;

    let mut copies = list(&folder)?;

    // Copies that could not be removed before, or that a power loss brought back. If there are still
    // too many after this, no other one is made.
    remove_surplus(&folder, &mut copies)?;

    let path = match copies.last() {
        Some(newest)
            if newest.path.to_string_lossy().ends_with(&suffix) && holds(&newest.path, bytes)? =>
        {
            newest.path.clone()
        }
        _ if copies.len() >= MAX_LEFTOVER_COPIES => {
            return Err(Error::other(format!(
                "{} already holds {} copies, and older ones could not be removed",
                folder.display(),
                copies.len(),
            )));
        }
        newest => {
            let number = newest.map_or(0, |copy| copy.number) + 1;
            let path = folder.join(format!("{number}{suffix}"));

            // There is at most one, left behind if the process stopped, and it is replaced
            let unfinished = folder.join("unfinished");
            let mut file = File::create(&unfinished)?;
            file.write_all(bytes)?;
            step(Step::CopyWritten)?;
            sync_file(&file, &unfinished, File::sync_all)?;
            drop(file);
            step(Step::CopySynced)?;

            std::fs::rename(&unfinished, &path)?;
            step(Step::CopyNamed)?;
            copies.push(Copy {
                number,
                path: path.clone(),
            });
            path
        }
    };

    fsync_directory(&folder)?;
    step(Step::CopyDurable)?;

    // Only now, so that there are never fewer copies than before
    remove_surplus(&folder, &mut copies)?;

    Ok(path)
}

/// Removes the oldest copies if there are too many.
///
/// What has to be kept is kept, so a copy that cannot be removed is only logged. The next copy
/// tries it again.
fn remove_surplus(folder: &Path, copies: &mut Vec<Copy>) -> Result<()> {
    let mut surplus = copies.len().saturating_sub(MAX_COPIES);
    if surplus == 0 {
        return Ok(());
    }

    let mut kept = vec![];
    for copy in copies.drain(..) {
        if surplus == 0 {
            kept.push(copy);
            continue;
        }
        surplus -= 1;

        if let Err(e) = std::fs::remove_file(&copy.path) {
            log::error!(
                "Failed to remove {}, an old copy of discarded journal bytes: {e:?}",
                copy.path.display(),
            );
            kept.push(copy);
        }
        step(Step::OldCopyRemoved)?;
    }
    *copies = kept;

    // A power loss would bring them back otherwise
    if let Err(e) = fsync_directory(folder) {
        log::error!(
            "Failed to sync {} after old copies of discarded journal bytes were removed: {e:?}",
            folder.display(),
        );
    }

    Ok(())
}

/// Whether the file at `path` holds `bytes`, without reading it as a whole.
fn holds(path: &Path, bytes: &[u8]) -> Result<bool> {
    let mut file = File::open(path)?;
    if file.metadata()?.len() != bytes.len() as u64 {
        return Ok(false);
    }

    let mut buf = vec![0; 64 * 1_024];
    for expected in bytes.chunks(buf.len()) {
        let Some(read) = buf.get_mut(..expected.len()) else {
            return Ok(false);
        };
        file.read_exact(read)?;
        if read != expected {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Returns the finished copies, oldest first. Other files are not touched.
fn list(folder: &Path) -> Result<Vec<Copy>> {
    let mut copies = vec![];

    for dirent in std::fs::read_dir(folder)? {
        let path = dirent?.path();

        let number = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".tail"))
            .and_then(|name| name.split('-').next())
            .and_then(|number| number.parse().ok());

        if let Some(number) = number {
            copies.push(Copy { number, path });
        }
    }

    copies.sort_by_key(|copy| copy.number);
    Ok(copies)
}
