//! Nothing waits for room in the queue of the workers, and what is in it is limited.

use crate::{
    ingestion_test::flush, power_loss_test::copy, AbstractTree, Database, Keyspace,
    KeyspaceCreateOptions,
};
use std::{
    path::Path,
    sync::mpsc,
    time::{Duration, Instant},
};
use test_log::test;

/// More than the 1,000 messages that the queues had room for before
const KEYSPACES: u64 = 1_010;

/// For what takes seconds. If it waits for something that never comes, the test fails.
const TIME_LIMIT: Duration = Duration::from_secs(300);

/// Runs something on another thread, which is left behind if it does not finish.
fn with_time_limit<T: Send + 'static>(
    what: &str,
    f: impl FnOnce() -> crate::Result<T> + Send + 'static,
) -> crate::Result<T> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || sender.send(f()).ok());
    receiver
        .recv_timeout(TIME_LIMIT)
        .unwrap_or_else(|e| panic!("{what} does not finish: {e}"))
}

fn open(path: &Path, workers: usize) -> crate::Result<Database> {
    let path = path.to_path_buf();
    with_time_limit("opening", move || {
        Database::builder(path)
            .worker_threads_unchecked(workers)
            .open()
    })
}

fn keyspaces(db: &Database) -> Vec<Keyspace> {
    db.supervisor
        .keyspaces
        .read()
        .expect("lock is poisoned")
        .values()
        .cloned()
        .collect()
}

fn wait_until(what: &str, is_done: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_done() {
        assert!(start.elapsed() < TIME_LIMIT, "{what} does not finish");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Creates one keyspace with a table in level 0, and the others as copies of it. The next process
/// recovers another write to each of them as a sealed memtable.
fn create(path: &Path, count: u64) -> crate::Result<()> {
    let db = open(path, 0)?;
    let first = db.keyspace("first", KeyspaceCreateOptions::default)?;
    first.insert("key", "value")?;
    first.rotate_memtable()?;
    flush(&db, &first)?;

    let ids = first.id() + 1..first.id() + count;
    let folder = first.path().parent().expect("should have parent");
    for id in ids.clone() {
        copy(first.path(), &folder.join(id.to_string()))?;
    }
    db.meta_keyspace.add_copies(&first, ids)?;
    drop((first, db));

    // Without workers, everything stays in the queue
    let db = open(path, 0)?;
    let keyspaces = keyspaces(&db);
    assert_eq!(count as usize, keyspaces.len());
    assert!(keyspaces
        .iter()
        .all(|keyspace| keyspace.tree.l0_run_count() > 0));
    assert_eq!(count as usize, db.worker_pool.rx.len());

    // It is recovered like that because it is in a sealed journal
    let mut batch = db.batch();
    for keyspace in &keyspaces {
        batch.insert(keyspace, "key", "new value");
    }
    batch.commit()?;
    db.supervisor.journal.get_writer()?.rotate()?;
    Ok(())
}

/// First every keyspace has a table in level 0 that may have to be compacted, then a sealed
/// memtable to flush as well.
#[test]
fn open_with_work_for_many_keyspaces() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("db");
    create(&path, KEYSPACES)?;

    let db = open(&path, 3)?;
    let keyspaces = keyspaces(&db);
    for keyspace in &keyspaces {
        assert_eq!(Some("new value".as_bytes().into()), keyspace.get("key")?);
    }

    // Not until all of them are flushed, because each one is synced several times. The next test
    // does that
    wait_until("flushing", || {
        keyspaces
            .iter()
            .filter(|keyspace| keyspace.tree.sealed_memtable_count() == 0)
            .count()
            >= 10
    });
    Ok(())
}

/// The same with few keyspaces, until there is nothing left to do.
#[test]
fn all_work_from_before_the_open_is_done() -> crate::Result<()> {
    const FEW_KEYSPACES: u64 = 30;

    let folder = tempfile::tempdir()?;
    let path = folder.path().join("db");
    create(&path, FEW_KEYSPACES)?;

    // First what is queued, and then what the workers make of it
    {
        let db = open(&path, 0)?;
        let keyspaces = keyspaces(&db);
        assert!(keyspaces
            .iter()
            .all(|keyspace| keyspace.tree.sealed_memtable_count() == 1));
        assert_eq!(FEW_KEYSPACES as usize, db.supervisor.flush_manager.len());
        assert_eq!(2, db.journal_count());
    }

    let db = open(&path, 3)?;
    let keyspaces = keyspaces(&db);
    assert_eq!(FEW_KEYSPACES as usize, keyspaces.len());
    wait_until("the work", || {
        db.worker_pool.rx.is_empty()
            && db.supervisor.flush_manager.is_empty()
            && !db.supervisor.flush_manager.is_running()
            && keyspaces.iter().all(|keyspace| {
                keyspace.tree.sealed_memtable_count() == 0 && keyspace.pending_compactions() == 0
            })
    });

    for keyspace in &keyspaces {
        assert!(keyspace.sealed_memtables.all().is_empty());
        assert!(keyspace.tree.active_memtable().is_empty());
        assert_eq!(Some("new value".as_bytes().into()), keyspace.get("key")?);
    }
    // All of it is in tables, so the sealed journal is gone
    assert_eq!(1, db.journal_count());
    Ok(())
}

/// However often something is requested, and although nobody takes it, no request waits, and there
/// is one of each kind.
#[test]
fn requests_do_not_wait_or_pile_up() -> crate::Result<()> {
    const REQUESTS: usize = 5_000;

    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder)
        .worker_threads_unchecked(0)
        .open()?;
    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;

    // An empty memtable is not sealed, so that is not requested
    keyspace.request_rotation();
    assert_eq!(0, db.worker_pool.rx.len());
    keyspace.insert("key", "value")?;

    let db = with_time_limit("requesting", {
        let keyspace = keyspace.clone();
        move || {
            for _ in 0..REQUESTS {
                keyspace.request_rotation();
                keyspace.request_compaction();
                keyspace.request_flush();
            }
            assert_eq!(3, db.worker_pool.rx.len());
            assert_eq!(1, db.supervisor.flush_manager.len());

            // Not if every request is for another memtable either
            for _ in 0..10 {
                keyspace.rotate_memtable()?;
                keyspace.tree.insert("key", "value", 0);
                keyspace.request_rotation();
            }
            assert_eq!(3, db.worker_pool.rx.len());
            assert_eq!(1, db.supervisor.flush_manager.len());
            Ok(db)
        }
    })?;

    // The newest memtable is the one that is sealed
    let active_memtable_id = keyspace.tree.active_memtable().id();
    assert_eq!(Some(active_memtable_id), keyspace.rotation_started());
    assert_eq!(None, keyspace.rotation_started());

    // Once they were taken, they can be requested again
    keyspace.compaction_started();
    keyspace.flush_started();
    for _ in 0..REQUESTS {
        keyspace.request_rotation();
        keyspace.request_compaction();
        keyspace.request_flush();
    }
    assert_eq!(6, db.worker_pool.rx.len());
    assert_eq!(2, db.supervisor.flush_manager.len());
    Ok(())
}

/// Memtables that are full are sealed and flushed, and the counters go back to zero.
#[test]
fn requests_are_done() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).worker_threads(2).open()?;
    let keyspace = db.keyspace("default", || {
        KeyspaceCreateOptions::default().max_memtable_size(10_000)
    })?;

    for i in 0..2_000_u32 {
        keyspace.insert(i.to_be_bytes(), [0; 100])?;
    }
    // A worker may have taken the last message and not be done with it, so this waits for what the
    // messages are about
    wait_until("working", || {
        keyspace.tree.table_count() > 0
            && keyspace.tree.active_memtable().size() <= 10_000
            && keyspace.tree.sealed_memtable_count() == 0
            && keyspace.pending_compactions() == 0
            && db.worker_pool.rx.is_empty()
    });
    assert_eq!(2_000, keyspace.len()?);
    Ok(())
}
