// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Where tests stop what has to survive a stop at any point

/// Where a test stops, as if the process was killed there
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Step {
    // Keeping a copy of discarded journal bytes
    FolderCreated,
    CopyWritten,
    CopySynced,
    CopyNamed,
    CopyDurable,
    OldCopyRemoved,
    JournalTruncated,

    // Creating a database
    LeftoverRemoved,
    DatabaseLocked,
    KeyspacesFolderCreated,
    MetaKeyspaceCreated,
    JournalCreated,
    MarkerWritten,
    MarkerSynced,
    MarkerNamed,
}

#[cfg(test)]
thread_local! {
    pub static STOP_AT: std::cell::Cell<Option<Step>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub fn step(step: Step) -> std::io::Result<()> {
    if STOP_AT.get() == Some(step) {
        STOP_AT.set(None);
        return Err(std::io::Error::other(format!("test stopped at {step:?}")));
    }
    Ok(())
}

#[cfg(not(test))]
#[expect(clippy::unnecessary_wraps, reason = "fails in tests")]
pub fn step(_: Step) -> std::io::Result<()> {
    Ok(())
}
