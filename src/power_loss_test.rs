//! A power loss keeps a batch in all keyspaces or in none, whatever writes it to tables.

use crate::{
    flush::worker::run as run_flush,
    ingestion_test::{block, highest},
    step::{Step, LOOK_AT},
    supervisor::Supervisor,
    test_disk,
    test_parts::{in_parts, Part},
    worker_pool::sync_for_flush,
    AbstractTree, Database, Keyspace, KeyspaceCreateOptions,
};
use std::{cell::Cell, path::Path, rc::Rc};
use test_log::test;

struct Fixture {
    db: Database,
    a: Keyspace,
    b: Keyspace,

    /// Last, so that it is removed after the database has written to it for the last time
    folder: tempfile::TempDir,
}

impl Fixture {
    /// Without workers, so that the tests decide when something is flushed
    fn new() -> crate::Result<Self> {
        let folder = tempfile::tempdir()?;
        test_disk::start();
        let db = Database::builder(folder.path().join("db"))
            .worker_threads_unchecked(0)
            .open()?;
        let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
        let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
        Ok(Self { folder, db, a, b })
    }

    /// Writes the same value to both keyspaces, without a sync.
    fn write(&self, value: &str) -> crate::Result<()> {
        let mut batch = self.db.batch();
        batch.insert(&self.a, "key", value);
        batch.insert(&self.b, "key", value);
        batch.commit()
    }

    fn flush(&self, keyspace: &Keyspace) -> crate::Result<()> {
        keyspace.rotate_memtable()?;
        let synced = sync_for_flush(&self.db.supervisor, keyspace)?;
        self.run_flush(keyspace, &synced)
    }

    fn run_flush(
        &self,
        keyspace: &Keyspace,
        synced: &[std::sync::Arc<lsm_tree::Memtable>],
    ) -> crate::Result<()> {
        run_flush(
            keyspace,
            synced,
            &self.db.supervisor.write_buffer_size,
            &self.db.supervisor.snapshot_tracker,
        )
    }

    /// Loses power, and returns what both keyspaces hold after the next start.
    ///
    /// Nothing that was not synced reached the disk.
    fn after_power_loss(self) -> crate::Result<(Option<String>, Option<String>)> {
        let from = self.folder.path().join("db");
        let to = self.folder.path().join("after");
        test_disk::lose_power(&from, || false);
        copy(&from, &to)?;

        let db = Database::builder(&to).open()?;
        let get = |name: &str| -> crate::Result<_> {
            let value = db
                .keyspace(name, KeyspaceCreateOptions::default)?
                .get("key")?;
            Ok(value.map(|value| String::from_utf8_lossy(&value).to_string()))
        };
        Ok((get("a")?, get("b")?))
    }
}

pub fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for dirent in std::fs::read_dir(from)? {
        let dirent = dirent?;
        let target = to.join(dirent.file_name());
        if dirent.file_type()?.is_dir() {
            copy(&dirent.path(), &target)?;
        } else if dirent.file_name() == crate::file::LOCK_FILE {
            // Cannot be read while it is locked on Windows
            std::fs::File::create(target)?;
        } else {
            std::fs::copy(dirent.path(), target)?;
        }
    }
    Ok(())
}

fn some(value: &str) -> Option<String> {
    Some(value.to_string())
}

/// While a worker is between the sync of the journal and the flush, a batch is written and another
/// worker seals the memtable it is in.
#[test]
fn flush_does_not_write_what_is_not_synced() -> crate::Result<()> {
    for flush_again in [false, true] {
        let fixture = Fixture::new()?;
        fixture.write("first")?;
        fixture.a.rotate_memtable()?;
        let synced = sync_for_flush(&fixture.db.supervisor, &fixture.a)?;

        fixture.write("second")?;
        fixture.a.rotate_memtable()?;
        fixture.run_flush(&fixture.a, &synced)?;
        assert_eq!(1, fixture.a.tree.sealed_memtable_count());

        if flush_again {
            let synced = sync_for_flush(&fixture.db.supervisor, &fixture.a)?;
            fixture.run_flush(&fixture.a, &synced)?;
            assert_eq!(0, fixture.a.tree.sealed_memtable_count());

            // Flushed already
            let before = fixture.db.write_buffer_size();
            fixture.run_flush(&fixture.a, &synced)?;
            assert_eq!(before, fixture.db.write_buffer_size());
            assert_eq!(2, fixture.a.tree.table_count());
        }

        let expected = if flush_again { "second" } else { "first" };
        assert_eq!(
            (some(expected), some(expected)),
            fixture.after_power_loss()?
        );
    }
    Ok(())
}

/// `clear` removes tables at once, so what was written before it has to be synced.
#[test]
fn clear_does_not_outrun_the_journal() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;
    fixture.flush(&fixture.a)?;
    fixture.flush(&fixture.b)?;

    // The first batch is only in tables
    evict_journals(&fixture.db)?;
    assert_eq!(1, fixture.db.journal_count());

    fixture.write("second")?;
    fixture.a.clear()?;

    assert_eq!((None, some("second")), fixture.after_power_loss()?);
    Ok(())
}

/// An ingestion writes the memtables to tables first, so what is in them has to be synced.
#[test]
fn ingestion_does_not_outrun_the_journal() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;
    fixture.db.persist(crate::PersistMode::SyncAll)?;
    fixture.write("second")?;

    let mut ingestion = fixture.a.start_ingestion()?;
    ingestion.write("other", "value")?;
    ingestion.finish()?;

    assert_eq!(
        (some("second"), some("second")),
        fixture.after_power_loss()?,
    );
    Ok(())
}

/// A deleted keyspace is gone at once, so what was written before that has to be synced.
#[test]
fn delete_does_not_outrun_the_journal() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;
    fixture.db.persist(crate::PersistMode::SyncAll)?;
    fixture.write("second")?;
    fixture.db.delete_keyspace(fixture.a.clone())?;

    assert_eq!((None, some("second")), fixture.after_power_loss()?);
    Ok(())
}

/// If they cannot be synced, nothing is deleted.
#[test]
fn delete_fails_if_the_sync_fails() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;
    fixture.db.persist(crate::PersistMode::SyncAll)?;
    fixture.write("second")?;

    fixture.db.supervisor.journal.get_writer()?.fault = Some(crate::journal::writer::Fault::Sync);
    assert!(fixture.db.delete_keyspace(fixture.a.clone()).is_err());
    assert!(matches!(
        fixture.db.delete_keyspace(fixture.a.clone()),
        Err(crate::Error::Poisoned),
    ));
    assert!(fixture.db.keyspace_exists("a"));

    assert_eq!((some("first"), some("first")), fixture.after_power_loss()?);
    Ok(())
}

/// Whether the keyspace is gone is only known after a restart, so nothing is written until then.
#[test]
fn delete_fails_halfway() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;

    // The deletion makes the next version of the meta keyspace
    let meta_folder = fixture
        .folder
        .path()
        .join("db")
        .join(crate::file::KEYSPACES_FOLDER)
        .join("0");
    let next = highest(&meta_folder, "v") + 1;
    let blocked = block(meta_folder.join(format!("v{next}")))?;
    assert!(fixture.db.delete_keyspace(fixture.a.clone()).is_err());
    std::fs::remove_dir(blocked)?;

    assert!(matches!(
        fixture.a.insert("key", "second"),
        Err(crate::Error::Poisoned),
    ));
    assert!(matches!(
        fixture.write("second"),
        Err(crate::Error::Poisoned)
    ));
    assert!(matches!(
        fixture.db.persist(crate::PersistMode::SyncAll),
        Err(crate::Error::Poisoned),
    ));
    Ok(())
}

fn assert_writes_can_go_on(supervisor: &Supervisor) {
    assert!(!supervisor.journal.is_locked());
    assert!(supervisor.keyspaces.try_write().is_ok());
}

/// Every commit and every sync waits for the journal, and a commit for the keyspaces.
#[test]
fn create_and_delete_hold_no_lock_for_long() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    let compactions = Rc::new(Cell::new(0));

    let look = {
        let compactions = compactions.clone();
        let supervisor = fixture.db.supervisor.clone();
        move || {
            assert_writes_can_go_on(&supervisor);
            compactions.set(compactions.get() + 1);
        }
    };
    LOOK_AT.set(Some((Step::MetaKeyspaceMaintenance, Box::new(look))));

    fixture.db.keyspace("c", || {
        assert_writes_can_go_on(&fixture.db.supervisor);
        KeyspaceCreateOptions::default()
    })?;
    assert_eq!(1, compactions.get());

    fixture.db.delete_keyspace(fixture.a.clone())?;
    assert_eq!(2, compactions.get());

    LOOK_AT.take();
    Ok(())
}

#[test]
fn create_and_delete_hold_no_lock_while_they_wait() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    let db = &fixture.db;

    std::thread::scope(|scope| -> crate::Result<()> {
        let other = db.meta_keyspace.lock_changes();
        let a = fixture.a.clone();
        let deletion = scope.spawn(move || db.delete_keyspace(a));
        let creation = scope.spawn(move || db.keyspace("c", KeyspaceCreateOptions::default));

        for _ in 0..50 {
            assert_writes_can_go_on(&db.supervisor);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(!deletion.is_finished());
        assert!(!creation.is_finished());

        drop(other);
        deletion.join().expect("deletion panicked")?;
        creation.join().expect("creation panicked")?;
        Ok(())
    })?;

    assert!(!db.keyspace_exists("a"));
    assert!(db.keyspace_exists("c"));
    Ok(())
}

/// A handle that is left over from a deleted keyspace does not delete the one that took its name.
#[test]
fn delete_twice() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.db.delete_keyspace(fixture.a.clone())?;
    let new = fixture.db.keyspace("a", KeyspaceCreateOptions::default)?;
    fixture.db.delete_keyspace(fixture.a.clone())?;

    assert!(fixture.db.keyspace_exists("a"));
    new.insert("key", "value")
}

/// Writes that wait for the journal while a keyspace is deleted come too late, like later ones.
#[test]
fn nothing_is_written_to_a_deleted_keyspace() -> crate::Result<()> {
    fn assert_deleted(what: &str, result: crate::Result<()>) {
        assert!(
            matches!(result, Err(crate::Error::KeyspaceDeleted)),
            "{what}: {result:?}",
        );
    }

    type Write = fn(&Fixture) -> crate::Result<()>;
    let writes: [(&str, Write); 6] = [
        ("insert", |fixture| fixture.a.insert("key", "late")),
        ("remove", |fixture| fixture.a.remove("key")),
        ("weak remove", |fixture| fixture.a.remove_weak("key")),
        ("clear", |fixture| fixture.a.clear()),
        ("batch", |fixture| fixture.write("late")),
        ("ingestion", |fixture| {
            let mut ingestion = fixture.a.start_ingestion()?;
            ingestion.write("key", "late")?;
            ingestion.finish()
        }),
    ];

    let fixture = Fixture::new()?;
    fixture.write("first")?;

    std::thread::scope(|scope| -> crate::Result<()> {
        let journal_writer = fixture.db.supervisor.journal.get_writer()?;
        let waiting = writes.map(|(what, write)| {
            (
                what,
                scope.spawn({
                    let fixture = &fixture;
                    move || write(fixture)
                }),
            )
        });
        std::thread::sleep(std::time::Duration::from_millis(200));

        // What a deletion does while it holds the lock
        fixture
            .a
            .is_deleted
            .store(true, std::sync::atomic::Ordering::Release);
        drop(journal_writer);

        for (what, write) in waiting {
            assert_deleted(what, write.join().expect("write panicked"));
        }
        Ok(())
    })?;

    for (what, write) in writes {
        assert_deleted(what, write(&fixture));
    }
    assert_eq!(Some("first".as_bytes().into()), fixture.b.get("key")?);
    Ok(())
}

in_parts!(
    delete_and_write_at_the_same_time,
    check_delete_and_write_at_the_same_time,
    8
);

/// Commits and flushes go on while keyspaces are created and deleted.
fn check_delete_and_write_at_the_same_time(mut part: Part) -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let db = Database::builder(&folder).open()?;
    let keyspace = db.keyspace("a", KeyspaceCreateOptions::default)?;

    std::thread::scope(|scope| -> crate::Result<()> {
        let writers = [0_u8, 1].map(|writer| {
            let (db, keyspace) = (&db, &keyspace);
            scope.spawn(move || -> crate::Result<()> {
                for i in 0..200_u32 {
                    let mut batch = db.batch();
                    batch.insert(
                        keyspace,
                        [&[writer][..], &i.to_be_bytes()].concat(),
                        "value",
                    );
                    batch.commit()?;
                    if i % 50 == 0 {
                        keyspace.rotate_memtable()?;
                        db.persist(crate::PersistMode::SyncAll)?;
                    }
                }
                Ok(())
            })
        });

        for i in 0..30 {
            if !part.has_next() {
                continue;
            }
            let other = db.keyspace(&format!("other-{i}"), KeyspaceCreateOptions::default)?;
            other.insert("key", "value")?;
            other.rotate_memtable()?;
            db.delete_keyspace(other)?;
        }

        for writer in writers {
            writer.join().expect("writer panicked")?;
        }
        Ok(())
    })?;

    assert_eq!(400, keyspace.len()?);
    assert_eq!(1, db.keyspace_count());
    Ok(())
}

fn open_without_workers(path: &Path) -> crate::Result<Database> {
    Database::builder(path).worker_threads_unchecked(0).open()
}

fn evict_journals(db: &Database) -> crate::Result<()> {
    let supervisor = &db.supervisor;
    let mut journal_writer = supervisor.journal.get_writer()?;
    let watermarks =
        supervisor.build_seqno_map(&supervisor.keyspaces.read().expect("lock is poisoned"));
    let mut journal_manager = supervisor
        .journal_manager
        .write()
        .expect("lock is poisoned");
    journal_manager.rotate_journal(&mut journal_writer, watermarks)?;
    journal_manager.maintenance()
}

/// The process stops after a flush made its table the current version of the tree, and before it
/// synced the folder. The next process removes the journal, because the batch is in a table.
#[test]
fn unfinished_flush_then_reopen_then_power_loss() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let stopped = folder.path().join("stopped");

    let (id, before, version) = {
        let fixture = Fixture::new()?;
        fixture.write("first")?;
        let current = fixture.a.path().join("current");
        let before = std::fs::read(&current)?;
        let version = std::fs::read(fixture.a.path().join("v0"))?;
        fixture.flush(&fixture.a)?;
        fixture.flush(&fixture.b)?;
        assert!(before != std::fs::read(&current)?);

        copy(&fixture.folder.path().join("db"), &stopped)?;
        (fixture.a.id(), before, version)
    };
    let tree = stopped.join("keyspaces").join(id.to_string());

    test_disk::start_with(&stopped);
    test_disk::replaced(&tree.join("current"), before);

    let copied = folder.path().join("after");
    {
        let db = open_without_workers(&stopped)?;
        evict_journals(&db)?;
        assert_eq!(1, db.journal_count());

        test_disk::lose_power(&stopped, || false);
        // Removing the version before was not synced either
        std::fs::write(tree.join("v0"), version)?;
        copy(&stopped, &copied)?;
    }

    let db = open_without_workers(&copied)?;
    for name in ["a", "b"] {
        let keyspace = db.keyspace(name, KeyspaceCreateOptions::default)?;
        assert!(keyspace.contains_key("key")?, "{name}");
    }
    Ok(())
}

/// Every folder that has a tree is synced before the tree is used.
#[test]
fn recovery_syncs_tree_folders() -> crate::Result<()> {
    let fixture = Fixture::new()?;
    fixture.write("first")?;
    let stopped = fixture.folder.path().join("stopped");
    copy(&fixture.folder.path().join("db"), &stopped)?;

    test_disk::start_with(&stopped);
    let db = open_without_workers(&stopped)?;
    let keyspaces = stopped.join("keyspaces");
    assert!(test_disk::synced_names(&keyspaces).is_some());
    for dirent in std::fs::read_dir(&keyspaces)? {
        let path = dirent?.path();
        assert!(
            test_disk::synced_names(&path).is_some(),
            "{}",
            path.display()
        );
    }
    assert_eq!(2, db.keyspace_count());
    Ok(())
}

/// If a clear fails when it is replayed, the database does not open with the cleared data.
#[test]
fn failed_clear_in_recovery_is_reported() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path;

    {
        let db = Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()?;
        let keyspace = db.keyspace("a", KeyspaceCreateOptions::default)?;
        path = keyspace.path().to_path_buf();
        keyspace.insert("key", "value")?;
        keyspace.clear()?;
    }

    // The replayed clear makes the next version of the tree. A folder is in the place of its file.
    let newest = std::fs::read_dir(&path)?
        .filter_map(|dirent| {
            let name = dirent.expect("should list folder").file_name();
            name.to_str()?.strip_prefix('v')?.parse::<u64>().ok()
        })
        .max()
        .expect("should have a version");
    let next = path.join(format!("v{}", newest + 1));
    std::fs::create_dir(&next)?;

    for _ in 0..2 {
        assert!(Database::builder(&folder)
            .worker_threads_unchecked(0)
            .open()
            .is_err());
    }

    std::fs::remove_dir(&next)?;
    let db = Database::builder(&folder).open()?;
    let keyspace = db.keyspace("a", KeyspaceCreateOptions::default)?;
    assert!(keyspace.is_empty()?);
    Ok(())
}
