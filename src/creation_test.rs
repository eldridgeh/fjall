//! A creation that stopped is finished at the next open, and data is never taken for one.

use crate::{
    file::KEYSPACES_FOLDER,
    step::{Step, STOP_AT},
    test_disk,
    test_parts::{in_parts, Part},
    Database, Error, KeyspaceCreateOptions, PersistMode,
};
use std::{ffi::OsStr, path::Path};
use test_log::test;

/// All files in a folder, with what is in them
fn contents(folder: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut contents = vec![];
    let mut folders = vec![folder.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for dirent in std::fs::read_dir(folder).expect("should list folder") {
            let path = dirent.expect("should list folder").path();
            if path.is_dir() {
                folders.push(path);
            } else {
                let bytes = std::fs::read(&path).expect("should read file");
                contents.push((path, bytes));
            }
        }
    }
    contents.sort();
    contents
}

fn assert_works(path: &Path, what: &str) -> crate::Result<()> {
    for round in 0..3_u8 {
        let db = Database::builder(path).open()?;
        assert_eq!(usize::from(round > 0), db.keyspace_count(), "{what}");
        let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
        assert_eq!(usize::from(round), keyspace.len()?, "{what}");
        keyspace.insert([round], "value")?;
        db.persist(PersistMode::SyncAll)?;
    }
    Ok(())
}

in_parts!(
    creation_stopped_at_every_step,
    check_creation_stopped_at_every_step,
    8
);

fn check_creation_stopped_at_every_step(mut part: Part) -> crate::Result<()> {
    for step in [
        Step::DatabaseLocked,
        Step::LeftoverRemoved,
        Step::KeyspacesFolderCreated,
        Step::MetaKeyspaceCreated,
        Step::JournalCreated,
        Step::MarkerWritten,
        Step::MarkerSynced,
        Step::MarkerNamed,
    ] {
        for before in [None, Some(Step::JournalCreated), Some(Step::MarkerSynced)] {
            if !part.has_next() {
                continue;
            }
            let what = format!("stopped at {before:?}, then at {step:?}");
            let folder = tempfile::tempdir()?;
            let path = folder.path().join("db");

            for step in before.into_iter().chain([step]) {
                STOP_AT.set(Some(step));
                assert!(Database::builder(&path).open().is_err(), "{what}");
                assert_eq!(None, STOP_AT.take(), "{what}: should have stopped");
            }

            assert_works(&path, &what)?;
        }
    }
    Ok(())
}

/// Older releases wrote the marker in place, and did not write anything to the first journal.
#[test]
fn creation_of_an_older_release_stopped() -> crate::Result<()> {
    for marker in [
        None,
        Some(&b""[..]),
        Some(b"F"),
        Some(b"FJL"),
        Some(&[0; 4]),
    ] {
        let folder = tempfile::tempdir()?;
        drop(Database::builder(&folder).open()?);

        std::fs::File::create(folder.path().join("0.jnl"))?.set_len(100_000)?;
        match marker {
            Some(marker) => std::fs::write(folder.path().join("version"), marker)?,
            None => std::fs::remove_file(folder.path().join("version"))?,
        }

        assert_works(folder.path(), &format!("marker {marker:?}"))?;
    }
    Ok(())
}

in_parts!(
    data_without_a_marker_is_left_alone,
    check_data_without_a_marker_is_left_alone,
    4
);

/// Without its marker, a database is not opened, and not replaced by a new one.
fn check_data_without_a_marker_is_left_alone(mut part: Part) -> crate::Result<()> {
    type Change = fn(&Path) -> std::io::Result<()>;

    let keep_only_journal: Change = |path| std::fs::remove_dir_all(path.join("keyspaces"));
    let keep_only_keyspaces: Change = |path| std::fs::remove_file(path.join("0.jnl"));
    let empty_journal: Change = |path| std::fs::write(path.join("0.jnl"), b"");
    let keep_later_journal: Change = |path| {
        std::fs::remove_dir_all(path.join("keyspaces"))?;
        std::fs::rename(path.join("0.jnl"), path.join("1.jnl"))
    };
    let keep_discarded_bytes: Change = |path| {
        std::fs::remove_dir_all(path.join("keyspaces"))?;
        std::fs::remove_file(path.join("0.jnl"))?;
        std::fs::create_dir(path.join("discarded-journal-tails"))
    };
    let damage_journal: Change = |path| {
        std::fs::remove_dir_all(path.join("keyspaces"))?;
        std::fs::write(path.join("0.jnl"), b"anything")
    };

    for (what, change) in [
        ("all of it", (|_| Ok(())) as Change),
        ("only a journal", keep_only_journal),
        ("only keyspaces", keep_only_keyspaces),
        ("keyspaces and an empty journal", empty_journal),
        ("only a later journal", keep_later_journal),
        ("only discarded bytes", keep_discarded_bytes),
        ("only a damaged journal", damage_journal),
    ] {
        for marker in [None, Some(&b""[..]), Some(b"FJ")] {
            if !part.has_next() {
                continue;
            }
            let folder = tempfile::tempdir()?;
            {
                let db = Database::builder(&folder).open()?;
                let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
                keyspace.insert("key", "value")?;
            }

            let version = std::fs::read(folder.path().join("version"))?;
            match marker {
                Some(marker) => std::fs::write(folder.path().join("version"), marker)?,
                None => std::fs::remove_file(folder.path().join("version"))?,
            }
            change(folder.path())?;

            let before = contents(folder.path());
            for _ in 0..2 {
                assert!(
                    matches!(Database::builder(&folder).open(), Err(Error::Unrecoverable),),
                    "{what}, marker {marker:?}",
                );
                assert!(
                    before == contents(folder.path()),
                    "{what}: should not change"
                );
            }

            // With its marker, it is what it was
            if what == "all of it" {
                std::fs::write(folder.path().join("version"), version)?;
                let db = Database::builder(&folder).open()?;
                let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
                assert!(keyspace.contains_key("key")?);
            }
        }
    }
    Ok(())
}

/// Files of others in the folder do not matter, and stay.
#[test]
fn other_files_are_left_alone() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    std::fs::write(folder.path().join("settings.json"), b"{}")?;

    STOP_AT.set(Some(Step::JournalCreated));
    assert!(Database::builder(&folder).open().is_err());
    assert_works(folder.path(), "with other files")?;

    assert_eq!(b"{}", &*std::fs::read(folder.path().join("settings.json"))?);
    Ok(())
}

/// Nothing is named or written before what it stands on is synced. A model of the disk says what
/// was synced when the creation stopped.
#[test]
fn creation_syncs_every_step() -> crate::Result<()> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("db");
    let keyspaces = path.join(KEYSPACES_FOLDER);
    let has = |folder: &Path, name: &str| {
        test_disk::synced_names(folder).is_some_and(|names| names.contains(OsStr::new(name)))
    };
    let stop_at = |step| {
        STOP_AT.set(Some(step));
        assert!(Database::builder(&path).open().is_err());
        assert_eq!(None, STOP_AT.take(), "should have stopped at {step:?}");
    };
    test_disk::start();

    stop_at(Step::MetaKeyspaceCreated);
    assert!(has(&keyspaces, "0"));

    stop_at(Step::JournalCreated);
    assert!(has(&path, "0.jnl"));

    // The journal is removed first, and must not come back
    stop_at(Step::KeyspacesFolderCreated);
    assert!(!has(&path, "0.jnl"));

    stop_at(Step::MarkerSynced);
    let marker = path.join("version.unfinished");
    assert_eq!(
        Some(std::fs::read(&marker)?),
        test_disk::synced_contents(&marker)
    );

    let db = Database::builder(&path).open()?;
    assert!(has(&path, "version"));

    let keyspace = db.keyspace("default", KeyspaceCreateOptions::default)?;
    assert!(has(&keyspaces, &keyspace.id().to_string()));
    Ok(())
}
