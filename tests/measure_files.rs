//! Temporary: what the operations on files cost that the tests consist of.

use std::{
    fs::File,
    io::{Read, Write},
    time::{Duration, Instant},
};

const FILES: u32 = 300;

fn measure(what: &str, mut operation: impl FnMut(u32)) {
    let mut samples = (0..FILES)
        .map(|n| {
            let begun = Instant::now();
            operation(n);
            begun.elapsed()
        })
        .collect::<Vec<Duration>>();
    let quarters = samples
        .chunks(FILES as usize / 4)
        .map(|quarter| quarter.iter().sum::<Duration>())
        .collect::<Vec<_>>();
    samples.sort_unstable();
    eprintln!(
        "MEASURE files, {what}: median {:.2?}, 90% {:.2?}, longest {:.2?}, by quarters {quarters:.2?}",
        samples[samples.len() / 2],
        samples[samples.len() * 9 / 10],
        samples[samples.len() - 1],
    );
}

#[test]
#[ignore = "temporary"]
fn files() {
    let folder = tempfile::tempdir().expect("folder");
    let name = |n: u32| folder.path().join(format!("{n}.jnl"));
    let renamed = |n: u32| folder.path().join(format!("{n}.renamed"));
    let bytes = [7; 4_096];

    measure("create a folder", |n| {
        std::fs::create_dir(folder.path().join(format!("folder-{n}"))).expect("create");
    });
    measure("remove a folder", |n| {
        std::fs::remove_dir(folder.path().join(format!("folder-{n}"))).expect("remove");
    });
    measure("create and write 4 KiB", |n| {
        File::create(name(n))
            .expect("create")
            .write_all(&bytes)
            .expect("write");
    });
    measure("open and read", |n| {
        let mut read = vec![];
        File::open(name(n))
            .expect("open")
            .read_to_end(&mut read)
            .expect("read");
    });
    measure("open, write and sync", |n| {
        let mut file = File::options().append(true).open(name(n)).expect("open");
        file.write_all(&bytes).expect("write");
        file.sync_all().expect("sync");
    });
    measure("sync again", |n| {
        let file = File::options().append(true).open(name(n)).expect("open");
        file.sync_all().expect("sync");
    });
    measure("rename", |n| {
        std::fs::rename(name(n), renamed(n)).expect("rename");
    });
    measure("remove", |n| {
        std::fs::remove_file(renamed(n)).expect("remove");
    });
}

/// How long a small database takes, with nothing else going on.
#[test]
#[ignore = "temporary"]
fn opens() {
    let folder = tempfile::tempdir().expect("folder");
    measure("create a database with a keyspace", |n| {
        if n >= 30 {
            return;
        }
        let db = fjall::Database::builder(folder.path().join(n.to_string()))
            .open()
            .expect("open");
        let keyspace = db
            .keyspace("default", fjall::KeyspaceCreateOptions::default)
            .expect("keyspace");
        keyspace.insert("key", "value").expect("insert");
    });
    for n in 0..30 {
        let begun = Instant::now();
        drop(
            fjall::Database::builder(folder.path().join(n.to_string()))
                .open()
                .expect("open"),
        );
        if n % 10 == 0 {
            eprintln!(
                "MEASURE files, reopen database {n}: {:.2?}",
                begun.elapsed()
            );
        }
    }
}
