// A worker that fails a flush or compaction poisons the database and exits.
// Writers waiting on that worker, and the close, must then return instead of
// waiting forever. The failure is forced by taking the names of the next
// tables, which fails the same way on every system, and for every user.

use fjall::{AbstractTree, Database, KeyspaceCreateOptions};
use std::{
    fs,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

const DEADLINE: Duration = Duration::from_secs(10);

/// Puts folders where the next tables would be written, so that no flush and no
/// compaction can write one.
fn block_tables(ks: &fjall::Keyspace) -> std::io::Result<()> {
    let folder = ks.path().join("tables");
    let mut next = 0;
    for dirent in fs::read_dir(&folder)? {
        let name = dirent?.file_name();
        let id = name.to_str().and_then(|name| name.parse::<u64>().ok());
        next = next.max(id.expect("tables should have numbers") + 1);
    }
    for id in next..next + 100 {
        fs::create_dir(folder.join(id.to_string()))?;
    }
    Ok(())
}

/// Writers waiting for sealed memtables to flush return `Poisoned` once the
/// only worker dies of a failed flush.
#[test_log::test]
fn writers_in_backpressure_return_when_the_flush_fails() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::builder(&dir).worker_threads(1).open()?;
    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;

    // Holding the flush lock keeps the worker from flushing, so the sealed
    // memtables pile up to the backpressure threshold.
    let flush_lock = ks.tree.get_flush_lock();

    for i in 0..4u32 {
        ks.insert("a", i.to_be_bytes())?;
        assert!(ks.rotate_memtable()?);
    }
    assert_eq!(4, ks.tree.sealed_memtable_count());

    let (tx, rx) = mpsc::channel();

    let writer = ks.clone();
    let insert_tx = tx.clone();
    thread::spawn(move || insert_tx.send(("insert", writer.insert("b", "b"))).unwrap());

    let mut batch = db.batch();
    batch.insert(&ks, "c", "c");
    thread::spawn(move || tx.send(("batch", batch.commit())).unwrap());

    assert!(
        rx.recv_timeout(Duration::from_millis(500)).is_err(),
        "writers should wait in backpressure while the flush is held",
    );

    block_tables(&ks)?;
    drop(flush_lock);

    for _ in 0..2 {
        let (writer, result) = rx
            .recv_timeout(DEADLINE)
            .expect("a writer still waits in backpressure after the worker died");
        assert!(
            matches!(result, Err(fjall::Error::Poisoned)),
            "{writer} returned {result:?}",
        );
    }

    Ok(())
}

/// A writer held at the L0 write halt returns `Poisoned` once the compaction
/// it requests fails and kills the worker.
#[test_log::test]
fn writer_at_the_write_halt_returns_when_the_compaction_fails() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::builder(&dir).worker_threads(1).open()?;
    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;

    for i in 0..30u32 {
        // Keys at both ends make every table overlap, so each flush is its own run.
        ks.insert("a", i.to_be_bytes())?;
        ks.insert("z", i.to_be_bytes())?;
        ks.tree.flush_active_memtable(0)?; // adds a run without queueing a compaction
    }
    assert_eq!(30, ks.tree.l0_run_count());

    block_tables(&ks)?;

    let (tx, rx) = mpsc::channel();
    let writer = ks.clone();
    thread::spawn(move || tx.send(writer.insert("final", "value")).unwrap());

    let result = rx
        .recv_timeout(DEADLINE)
        .expect("the writer still waits at the write halt after the worker died");
    assert!(
        matches!(result, Err(fjall::Error::Poisoned)),
        "the write returned {result:?}",
    );

    Ok(())
}

/// Waiting for a flush returns `Poisoned` once it failed, and does not wait at all after that.
#[test_log::test]
fn waiting_for_a_flush_returns_when_it_fails() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::builder(&dir).worker_threads(1).open()?;
    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
    let other = db.keyspace("other", KeyspaceCreateOptions::default)?;
    ks.insert("a", "a")?;
    other.insert("a", "a")?;
    block_tables(&ks)?;

    for ks in [&ks, &other] {
        let (tx, rx) = mpsc::channel();
        let ks = ks.clone();
        thread::spawn(move || tx.send(ks.rotate_memtable_and_wait()).unwrap());

        let result = rx
            .recv_timeout(DEADLINE)
            .expect("still waits for the flush after the worker died");
        assert!(
            matches!(result, Err(fjall::Error::Poisoned)),
            "returned {result:?}",
        );
    }

    // What was written can still be read
    assert!(ks.contains_key("a")?);
    assert!(other.contains_key("a")?);

    Ok(())
}

/// Closing the database returns after its only worker died of a failed flush.
#[test_log::test]
fn close_returns_after_the_worker_died() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::builder(&dir).worker_threads(1).open()?;
    let ks = db.keyspace("items", KeyspaceCreateOptions::default)?;
    block_tables(&ks)?;

    ks.insert("a", "a")?;
    assert!(ks.rotate_memtable()?);

    let start = Instant::now();
    loop {
        match ks.insert("b", "b") {
            Err(fjall::Error::Poisoned) => break,
            result => result?,
        }
        assert!(
            start.elapsed() < DEADLINE,
            "the failed flush never poisoned"
        );
        thread::sleep(Duration::from_millis(10));
    }

    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        drop(ks);
        drop(db);
        tx.send(()).unwrap();
    });

    rx.recv_timeout(DEADLINE)
        .expect("closing the database still waits after the worker died");

    Ok(())
}
