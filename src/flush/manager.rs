// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::flush::Task;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

pub struct FlushManager {
    sender: flume::Sender<Arc<Task>>,
    receiver: flume::Receiver<Arc<Task>>,

    /// Flushes dequeued and not yet finished, including freeing their write buffer bytes.
    running: AtomicUsize,
}

/// A dequeued flush task, which counts as running until it is dropped.
pub struct Dequeued<'a> {
    pub task: Arc<Task>,
    manager: &'a FlushManager,
}

impl Drop for Dequeued<'_> {
    fn drop(&mut self) {
        self.manager.running.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FlushManager {
    pub fn new() -> Self {
        // Without a limit, like the queue of the workers: there is one task for each message to flush
        let (tx, rx) = flume::unbounded();

        Self {
            sender: tx,
            receiver: rx,
            running: AtomicUsize::new(0),
        }
    }

    pub fn len(&self) -> usize {
        self.receiver.len()
    }

    pub fn clear(&self) {
        let _ = self.receiver.drain().count();
    }

    pub fn wait_for_empty(&self) {
        while !self.receiver.is_empty() {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// Waits until no dequeued flush is still running.
    pub fn wait_for_running(&self) {
        while self.running.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    pub fn enqueue(&self, task: Arc<Task>) {
        self.sender.send(task).ok();
    }

    pub fn dequeue(&self) -> Option<Dequeued<'_>> {
        let task = self.receiver.try_recv().ok()?;
        // Counted before the flush can remove its sealed memtable, so a waiter that sees
        // the memtable gone also sees the flush running until it has freed its bytes.
        self.running.fetch_add(1, Ordering::SeqCst);
        Some(Dequeued {
            task,
            manager: self,
        })
    }
}
