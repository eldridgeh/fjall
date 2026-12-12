// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::writer::Writer;
use parking_lot::{Mutex, MutexGuard};
use std::{
    ops::{Deref, DerefMut},
    sync::atomic::{AtomicBool, Ordering},
    thread::panicking,
};

/// The lock that everything that writes to the journal or syncs it has to hold
///
/// Whoever writes and syncs in a loop gives it up for an instant only. With the lock of the
/// standard library, the thread that waits for it is too late every time, for as long as that goes
/// on. So the lock is handed to the thread that waits longest after every sync. After a write it is
/// not, because that would switch threads for every write. `parking_lot` sees to it that nobody
/// waits for long there either: it hands the lock over after a random time of up to 1 ms.
pub struct WriterLock {
    writer: Mutex<Writer>,

    /// Whether a thread panicked while it held the lock, so what it did may be unfinished
    ///
    /// The lock of the standard library does this by itself.
    is_poisoned: AtomicBool,

    /// How often the lock was handed over after a sync
    ///
    /// `parking_lot` does it by itself after a while, so a test cannot tell from who gets the lock.
    #[cfg(test)]
    pub(crate) handed_over: std::sync::atomic::AtomicUsize,
}

impl WriterLock {
    pub fn new(writer: Writer) -> Self {
        Self {
            writer: Mutex::new(writer),
            is_poisoned: AtomicBool::new(false),
            #[cfg(test)]
            handed_over: std::sync::atomic::AtomicUsize::default(),
        }
    }

    /// Waits for the lock.
    ///
    /// # Errors
    ///
    /// Returns an error if a thread panicked while it held the lock.
    pub fn lock(&self) -> crate::Result<WriterGuard<'_>> {
        let writer = self.writer.lock();

        if self.is_poisoned.load(Ordering::Acquire) {
            return Err(crate::Error::Poisoned);
        }

        Ok(WriterGuard {
            writer: Some(writer),
            lock: self,
            was_panicking: panicking(),
        })
    }

    #[cfg(test)]
    pub fn is_locked(&self) -> bool {
        self.writer.is_locked()
    }
}

/// Write access to the journal
pub struct WriterGuard<'a> {
    /// Only taken when this is dropped
    writer: Option<MutexGuard<'a, Writer>>,
    lock: &'a WriterLock,
    was_panicking: bool,
}

impl Deref for WriterGuard<'_> {
    type Target = Writer;

    #[expect(clippy::expect_used)]
    fn deref(&self) -> &Writer {
        self.writer.as_ref().expect("should hold the lock")
    }
}

impl DerefMut for WriterGuard<'_> {
    #[expect(clippy::expect_used)]
    fn deref_mut(&mut self) -> &mut Writer {
        self.writer.as_mut().expect("should hold the lock")
    }
}

impl Drop for WriterGuard<'_> {
    fn drop(&mut self) {
        // Before the lock is given up, so that the next thread sees it
        if !self.was_panicking && panicking() {
            log::error!("A thread panicked while it held the journal, so it is not used any more");
            self.lock.is_poisoned.store(true, Ordering::Release);
        }

        if let Some(mut writer) = self.writer.take() {
            if writer.take_has_synced() {
                #[cfg(test)]
                self.lock.handed_over.fetch_add(1, Ordering::AcqRel);

                MutexGuard::unlock_fair(writer);
            }
        }
    }
}
