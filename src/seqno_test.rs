//! Seqnos do not go back when a database is opened again, and where they did, nothing is lost.

use crate::{
    ingestion_test::{flush, open},
    test_disk,
    test_parts::{in_parts, Part},
    AbstractTree, Database, Keyspace,
};
use lsm_tree::SeqNo;
use std::path::Path;
use test_log::test;

/// Enough that the seqno of the clear is above all that comes after it, if seqnos go back
const ROWS: u64 = 50;

fn next_seqno(db: &Database) -> SeqNo {
    db.supervisor.seqno.get()
}

fn rotate_journal(db: &Database) -> crate::Result<()> {
    db.supervisor.journal.get_writer()?.rotate()?;
    Ok(())
}

fn ingest(keyspace: &Keyspace) -> crate::Result<()> {
    let mut ingestion = keyspace.start_ingestion()?;
    ingestion.write("ingested", "value")?;
    ingestion.finish()
}

fn write_rows(keyspace: &Keyspace) -> crate::Result<()> {
    for row in 0..ROWS {
        keyspace.insert(format!("row {row}"), "value")?;
    }
    Ok(())
}

/// Sets the next seqno to what earlier versions took after they opened a database: only what the
/// trees have counted, but not a clear.
fn go_back(db: &Database, keyspace: &Keyspace) {
    let highest = db
        .meta_keyspace
        .highest_seqno()
        .max(keyspace.tree.get_highest_seqno());
    db.supervisor
        .seqno
        .set(highest.map_or(0, |seqno| seqno + 1));
}

fn assert_has(path: &Path, expected: &[&str], what: &str) -> crate::Result<()> {
    for _ in 0..2 {
        let (_db, keyspace) = open(path)?;
        for key in expected {
            assert!(keyspace.contains_key(key)?, "{key} is gone, {what}");
        }
        assert_eq!(expected.len(), keyspace.len()?, "{what}");
    }
    Ok(())
}

#[test]
fn clear_is_counted() -> crate::Result<()> {
    for seal_journal in [false, true] {
        let what = format!("sealed journal: {seal_journal}");
        let folder = tempfile::tempdir()?;
        let path = folder.path().join("db");

        let clear = {
            let (db, keyspace) = open(&path)?;
            write_rows(&keyspace)?;
            let clear = next_seqno(&db);
            keyspace.clear()?;
            if seal_journal {
                rotate_journal(&db)?;
            }
            clear
        };
        {
            let (db, keyspace) = open(&path)?;
            assert!(next_seqno(&db) > clear, "{what}");
            ingest(&keyspace)?;
        }

        assert_has(&path, &["ingested"], &what)?;
    }
    Ok(())
}

in_parts!(
    opens_where_seqnos_went_back,
    check_opens_where_seqnos_went_back,
    16
);

/// An earlier version cleared the keyspace, was opened again, and wrote more with lower seqnos.
fn check_opens_where_seqnos_went_back(mut part: Part) -> crate::Result<()> {
    // Nothing loses power here, so the journals do not have to be synced
    test_disk::start();

    for case in 0..32_u8 {
        if !part.has_next() {
            continue;
        }
        let is_set = |bit: u8| case & (1 << bit) != 0;
        let (flush_rows, seal_before_clear, seal_after_clear) = (is_set(0), is_set(1), is_set(2));
        let (with_ingestion, flush_after) = (is_set(3), is_set(4));
        let what = format!(
            "rows flushed: {flush_rows}, sealed before clear: {seal_before_clear}, sealed after clear: {seal_after_clear}, ingestion: {with_ingestion}, flushed after: {flush_after}",
        );

        let folder = tempfile::tempdir()?;
        let path = folder.path().join("db");

        let clear = {
            let (db, keyspace) = open(&path)?;
            write_rows(&keyspace)?;
            if flush_rows {
                keyspace.rotate_memtable()?;
                flush(&db, &keyspace)?;
            }
            if seal_before_clear {
                rotate_journal(&db)?;
            }
            let clear = next_seqno(&db);
            keyspace.clear()?;
            if seal_after_clear {
                rotate_journal(&db)?;
            }
            clear
        };

        let mut expected = vec!["after", "later"];
        {
            let (db, keyspace) = open(&path)?;
            go_back(&db, &keyspace);
            if with_ingestion {
                ingest(&keyspace)?;
                expected.push("ingested");
            }
            keyspace.insert("after", "value")?;
            if flush_after {
                // Does not look for journals to remove, because earlier versions kept these
                keyspace.seal_memtable();
                flush(&db, &keyspace)?;
            }
            keyspace.insert("later", "value")?;
            assert!(next_seqno(&db) < clear, "{what}");
            rotate_journal(&db)?;
        }

        assert_has(&path, &expected, &what)?;

        // The journals are kept for what is not flushed yet, and only for that
        {
            let (db, keyspace) = open(&path)?;
            assert!(next_seqno(&db) > clear, "{what}");
            assert!(db.journal_count() > 1, "{what}");
            flush(&db, &keyspace)?;
            db.supervisor
                .journal_manager
                .write()
                .expect("lock is poisoned")
                .maintenance()?;
            assert_eq!(1, db.journal_count(), "{what}");
        }
        assert_has(&path, &expected, &what)?;
    }
    Ok(())
}

/// The second clear did not reach the tree, which has older seqnos than the first one.
#[test]
fn unfinished_clear_is_replayed_where_seqnos_went_back() -> crate::Result<()> {
    for seal_journal in [false, true] {
        let folder = tempfile::tempdir()?;
        let path = folder.path().join("db");
        {
            let (_db, keyspace) = open(&path)?;
            write_rows(&keyspace)?;
            keyspace.clear()?;
        }
        {
            let (db, keyspace) = open(&path)?;
            go_back(&db, &keyspace);
            keyspace.insert("flushed", "value")?;
            keyspace.rotate_memtable()?;
            flush(&db, &keyspace)?;
            keyspace.insert("in memory", "value")?;

            let mut journal_writer = db.supervisor.journal.get_writer()?;
            journal_writer.write_clear(keyspace.id(), db.supervisor.seqno.next())?;
            if seal_journal {
                journal_writer.rotate()?;
            }
        }

        assert_has(&path, &[], &format!("sealed journal: {seal_journal}"))?;
    }
    Ok(())
}

/// Without a journal, the seqnos are only in the trees.
#[test]
fn tables_are_counted_without_a_journal() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("db");
    {
        let (db, keyspace) = open(&path)?;
        write_rows(&keyspace)?;
        keyspace.rotate_memtable()?;
        flush(&db, &keyspace)?;
    }
    for dirent in std::fs::read_dir(&path)? {
        let file = dirent?.path();
        if file.extension().is_some_and(|ext| ext == "jnl") {
            std::fs::remove_file(file)?;
        }
    }

    let (db, keyspace) = open(&path)?;
    assert!(Some(next_seqno(&db)) > keyspace.tree.get_highest_seqno());
    assert_eq!(ROWS, keyspace.len()? as u64);
    Ok(())
}
