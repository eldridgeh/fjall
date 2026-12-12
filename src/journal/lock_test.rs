//! Everybody gets the journal in turn, and nobody after a thread panicked with it.

use super::{
    lock::WriterLock,
    writer::{Fault, PersistMode, Writer},
};
use crate::{
    step::{Step, LOOK_AT},
    test_disk,
    test_parts::{in_parts, Part},
    Database, Error, Keyspace, KeyspaceCreateOptions,
};
use lsm_tree::ValueType;
use std::{
    cell::Cell,
    panic::{catch_unwind, AssertUnwindSafe},
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
use test_log::test;

/// One thread syncs, gives up the lock and takes it again at once. Another one that waits gets it
/// in between.
///
/// This counts syncs and not time, so it does not matter how slow the machine is. The thread that
/// waits has half a second to get as far as waiting.
#[test]
fn who_waits_is_next_after_a_sync() -> crate::Result<()> {
    const SYNCS: usize = 10;

    let folder = tempfile::tempdir()?;
    test_disk::start();
    let lock = WriterLock::new(Writer::create_new(folder.path().join("0.jnl"))?);
    let had_its_turn = AtomicBool::new(false);

    std::thread::scope(|scope| -> crate::Result<()> {
        let (about_to_wait, waits) = mpsc::channel();
        let mut writer = lock.lock()?;
        scope.spawn(|| {
            let about_to_wait = about_to_wait;
            about_to_wait.send(()).expect("should be received");
            let _writer = lock.lock().expect("should not be poisoned");
            had_its_turn.store(true, Ordering::Release);
        });
        waits.recv().expect("thread panicked");

        for seqno in 0..SYNCS as u64 {
            std::thread::sleep(Duration::from_millis(50));
            writer.write_raw(1, b"key", b"value", ValueType::Value, seqno)?;
            writer.persist(PersistMode::SyncAll)?;
            drop(writer);
            writer = lock.lock()?;

            if had_its_turn.load(Ordering::Acquire) {
                return Ok(());
            }
        }
        // Or else it would wait forever
        drop(writer);
        panic!("still waits after {SYNCS} syncs");
    })
}

/// The lock is handed over after a sync, whether it succeeds or not, and after nothing else.
#[test]
fn lock_is_handed_over_after_a_sync_only() -> crate::Result<()> {
    type Use = fn(&mut Writer) -> crate::Result<()>;
    let write: Use = |writer| {
        writer.write_raw(1, b"key", b"value", ValueType::Value, 0)?;
        Ok(())
    };
    let uses: [(&str, usize, Use); 9] = [
        ("nothing", 0, |_| Ok(())),
        ("write", 0, write),
        ("clear", 0, |writer| writer.write_clear(1, 0).map(drop)),
        ("flush", 0, |writer| writer.persist(PersistMode::Buffer)),
        ("sync", 1, |writer| writer.persist(PersistMode::SyncAll)),
        ("write after a sync", 0, write),
        ("sync of the data", 1, |writer| {
            writer.persist(PersistMode::SyncData)
        }),
        ("rotation", 1, |writer| writer.rotate().map(drop)),
        ("failed sync", 1, |writer| {
            writer.fault = Some(Fault::Sync);
            assert!(writer.persist(PersistMode::SyncAll).is_err());
            Ok(())
        }),
    ];

    let folder = tempfile::tempdir()?;
    test_disk::start();
    let lock = WriterLock::new(Writer::create_new(folder.path().join("0.jnl"))?);

    // A new journal is synced
    drop(lock.lock()?);
    assert_eq!(1, lock.handed_over.load(Ordering::Acquire));

    for (what, expected, use_it) in uses {
        let before = lock.handed_over.load(Ordering::Acquire);
        use_it(&mut *lock.lock()?)?;
        let after = lock.handed_over.load(Ordering::Acquire);
        assert_eq!(expected, after - before, "{what}");
    }
    Ok(())
}

/// A keyspace is deleted while another thread writes and syncs without a pause.
///
/// How many syncs a deletion has to wait for does not depend on how long they take. The one that
/// goes on has to end, and if the deletion came before it waited for that, one more.
///
/// There are few deletions because each one syncs several times, which takes much longer while
/// another thread keeps the disk busy, whatever file that one syncs: on Windows in CI, a sync takes
/// 16 ms then instead of 2 to 4, and creating and deleting a keyspace 200 ms instead of 50 to 90.
#[test]
fn deletion_gets_the_journal_beside_a_busy_writer() -> crate::Result<()> {
    const DELETIONS: usize = 7;

    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;
    let busy = db.keyspace("busy", KeyspaceCreateOptions::default)?;
    let syncs = std::sync::Arc::new(AtomicUsize::new(0));
    let stop = AtomicBool::new(false);

    let mut waited = std::thread::scope(|scope| -> crate::Result<Vec<usize>> {
        scope.spawn(|| {
            while !stop.load(Ordering::Acquire) {
                busy.insert("key", "value").expect("should write");
                db.persist(PersistMode::SyncAll).expect("should sync");
                syncs.fetch_add(1, Ordering::AcqRel);
            }
        });

        let delete_all = || -> crate::Result<Vec<usize>> {
            let mut waited = vec![];
            for i in 0..DELETIONS {
                let name = format!("deleted-{i}");
                let keyspace = db.keyspace(&name, KeyspaceCreateOptions::default)?;

                let seen = Rc::new(Cell::new(None));
                LOOK_AT.set(Some((Step::DeletionHasJournal, {
                    let (seen, syncs) = (seen.clone(), syncs.clone());
                    Box::new(move || seen.set(Some(syncs.load(Ordering::Acquire))))
                })));
                let before = syncs.load(Ordering::Acquire);
                db.delete_keyspace(keyspace)?;
                LOOK_AT.take();
                waited.push(seen.get().expect("should have the journal") - before);
            }
            Ok(waited)
        };
        let waited = delete_all();
        stop.store(true, Ordering::Release);
        waited
    })?;

    waited.sort_unstable();
    assert!(waited[DELETIONS / 2] <= 3, "waited for {waited:?} syncs");
    Ok(())
}

/// Without workers, so that only the test uses the journal.
fn open(folder: &tempfile::TempDir) -> crate::Result<(Database, Keyspace, Keyspace)> {
    let db = Database::builder(folder)
        .worker_threads_unchecked(0)
        .open()?;
    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
    Ok((db, a, b))
}

/// Nothing is written or reported as synced any more.
fn assert_poisoned(what: &str, db: &Database, keyspace: &Keyspace) {
    let is_poisoned = |result: crate::Result<()>| {
        assert!(matches!(result, Err(Error::Poisoned)), "{what}: {result:?}");
    };

    for _ in 0..2 {
        is_poisoned(db.supervisor.journal.get_writer().map(drop));
        is_poisoned(keyspace.insert("after", "value"));
        is_poisoned(keyspace.remove("before"));
        is_poisoned(keyspace.clear());
        is_poisoned(keyspace.flush(true));
        is_poisoned(keyspace.rotate_memtable().map(drop));
        is_poisoned(db.persist(PersistMode::Buffer));
        is_poisoned(db.persist(PersistMode::SyncAll));

        let mut batch = db.batch();
        batch.insert(keyspace, "after", "value");
        is_poisoned(batch.commit());
    }
    assert!(keyspace.contains_key("before").expect("should read"));
}

/// Everything that holds the journal while it writes or syncs panics in between.
fn assert_nobody_uses_the_journal(mut part: Part) -> crate::Result<()> {
    type Holder = fn(&Database, &Keyspace, &Keyspace) -> crate::Result<()>;
    let holders: [(&str, Holder); 10] = [
        ("insert", |_, a, _| a.insert("during", "value")),
        ("remove", |_, a, _| a.remove("before")),
        ("weak remove", |_, a, _| a.remove_weak("before")),
        ("clear", |_, a, _| a.clear()),
        ("batch", |db, a, b| {
            let mut batch = db.batch();
            batch.insert(a, "during", "value");
            batch.insert(b, "during", "value");
            batch.commit()
        }),
        ("durable batch", |db, a, _| {
            let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
            batch.insert(a, "during", "value");
            batch.commit()
        }),
        ("ingestion", |_, a, _| {
            let mut ingestion = a.start_ingestion()?;
            ingestion.write("during", "value")?;
            ingestion.finish()
        }),
        ("deletion", |db, a, _| db.delete_keyspace(a.clone())),
        ("flush", |_, a, _| a.flush(true)),
        ("sync", |db, _, _| db.persist(PersistMode::SyncAll)),
    ];

    for (what, holder) in holders {
        if !part.has_next() {
            continue;
        }

        let folder = tempfile::tempdir()?;
        {
            let (db, a, b) = open(&folder)?;
            a.insert("before", "value")?;
            b.insert("before", "value")?;
            db.persist(PersistMode::SyncAll)?;

            db.supervisor.journal.get_writer()?.fault = Some(Fault::Panic);
            let result = catch_unwind(AssertUnwindSafe(|| holder(&db, &a, &b)));
            assert!(result.is_err(), "{what}: should have panicked");
            assert!(!db.supervisor.journal.is_locked(), "{what}");

            assert_poisoned(what, &db, &b);
        }

        // All that was synced before is there
        let (_db, a, b) = open(&folder)?;
        assert!(a.contains_key("before")?, "{what}");
        assert!(b.contains_key("before")?, "{what}");
        assert!(!b.contains_key("after")?, "{what}");
        b.insert("after", "value")?;
    }
    Ok(())
}

in_parts!(
    nobody_uses_the_journal_after_a_panic,
    assert_nobody_uses_the_journal,
    4
);

/// The same for a worker, which syncs the journal before a flush.
#[test]
fn nobody_uses_the_journal_after_a_worker_panicked() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).worker_threads(1).open()?;
    let keyspace = db.keyspace("a", KeyspaceCreateOptions::default)?;
    keyspace.insert("before", "value")?;
    db.persist(PersistMode::SyncAll)?;

    db.supervisor.journal.get_writer()?.fault = Some(Fault::Panic);
    keyspace.rotate_memtable()?;

    let start = Instant::now();
    while db.supervisor.journal.get_writer().is_ok() {
        assert!(start.elapsed() < Duration::from_secs(10), "should panic");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_poisoned("worker", &db, &keyspace);
    Ok(())
}
