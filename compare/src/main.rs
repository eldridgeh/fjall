//! Temporary: times commits and deletions in one process, every version in turn, so that whatever
//! else the machine does hits all of them alike.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        mpsc, Condvar, Mutex,
    },
    time::{Duration, Instant},
};

const TIME_LIMIT: Duration = Duration::from_secs(10 * 60);
const TURNS: usize = 150;
const CLIENTS: [(usize, usize); 3] = [(1, 100), (8, 400), (64, 1_280)];

fn at<T: Copy + Default>(sorted: &[T], part: f64) -> T {
    let index = (sorted.len().saturating_sub(1) as f64 * part).round() as usize;
    sorted.get(index).copied().unwrap_or_default()
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    at(&samples, 0.5)
}

fn report(what: &str, name: &str, samples: &[Duration], first: &[Duration]) {
    let mut ratios = samples
        .iter()
        .zip(first)
        .map(|(now, before)| now.as_secs_f64() / before.as_secs_f64())
        .collect::<Vec<_>>();
    ratios.sort_by(f64::total_cmp);
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    println!(
        "TIME {what}, {name}: median {:.1?}, quartiles {:.1?} and {:.1?}, longest {:.1?}; to the first: median {:.3}, quartiles {:.3} and {:.3}, slower in {} of {}",
        at(&sorted, 0.5),
        at(&sorted, 0.25),
        at(&sorted, 0.75),
        at(&sorted, 1.0),
        at(&ratios, 0.5),
        at(&ratios, 0.25),
        at(&ratios, 0.75),
        ratios.iter().filter(|ratio| **ratio > 1.0).count(),
        ratios.len(),
    );
}

/// Commits one at a time and syncs in groups, as the layer does.
#[derive(Default)]
struct Group {
    write: Mutex<()>,
    /// Commits written, commits durable, and whether a sync runs.
    state: Mutex<(u64, u64, bool)>,
    changed: Condvar,
}

impl Group {
    fn commit(&self, write: impl FnOnce(), sync: impl Fn()) {
        let sequence = {
            let _one = self.write.lock().expect("poisoned");
            write();
            let mut state = self.state.lock().expect("poisoned");
            state.0 += 1;
            state.0
        };
        let mut state = self.state.lock().expect("poisoned");
        while state.1 < sequence {
            if state.2 {
                state = self.changed.wait(state).expect("poisoned");
                continue;
            }
            state.2 = true;
            let written = state.0;
            drop(state);
            sync();
            state = self.state.lock().expect("poisoned");
            state.1 = written;
            state.2 = false;
            self.changed.notify_all();
        }
    }
}

trait Side {
    /// The median of `commits` commits, and the number of syncs they took.
    fn burst(&self, clients: usize, commits: usize) -> (Duration, usize);

    /// How long the deletion of a keyspace takes while another thread commits and syncs, with
    /// `gap` after each, and the longest of those that overlapped it.
    fn deletion(&self, gap: Option<Duration>) -> (Duration, Duration);
}

macro_rules! side {
    ($fjall:ident) => {{
        use $fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

        struct Open {
            db: Database,
            data: Keyspace,
            group: Group,
            next: AtomicUsize,
            _dir: tempfile::TempDir,
        }

        impl Side for Open {
            fn burst(&self, clients: usize, commits: usize) -> (Duration, usize) {
                let value = vec![7_u8; 4096];
                let taken = AtomicUsize::new(0);
                let syncs = AtomicUsize::new(0);
                let samples = std::thread::scope(|scope| {
                    let clients = (0..clients)
                        .map(|_| {
                            scope.spawn(|| {
                                let mut samples = Vec::new();
                                while taken.fetch_add(1, Relaxed) < commits {
                                    let n = self.next.fetch_add(1, Relaxed);
                                    let begun = Instant::now();
                                    let mut batch =
                                        self.db.batch().durability(Some(PersistMode::Buffer));
                                    batch.insert(&self.data, n.to_be_bytes(), &value[..]);
                                    self.group.commit(
                                        || batch.commit().expect("commit"),
                                        || {
                                            syncs.fetch_add(1, Relaxed);
                                            self.db.persist(PersistMode::SyncAll).expect("sync");
                                        },
                                    );
                                    samples.push(begun.elapsed());
                                }
                                samples
                            })
                        })
                        .collect::<Vec<_>>();
                    clients
                        .into_iter()
                        .flat_map(|client| client.join().expect("client"))
                        .collect::<Vec<_>>()
                });
                (median(samples), syncs.load(Relaxed))
            }

            fn deletion(&self, gap: Option<Duration>) -> (Duration, Duration) {
                let name = format!("deleted-{}", self.next.fetch_add(1, Relaxed));
                let keyspace = self
                    .db
                    .keyspace(&name, KeyspaceCreateOptions::default)
                    .expect("keyspace");
                keyspace.insert("key", "value").expect("insert");
                let done = AtomicBool::new(false);
                let (ready, committing) = mpsc::channel();
                std::thread::scope(|scope| {
                    let committer = scope.spawn(|| {
                        let ready = ready;
                        let mut longest = Duration::ZERO;
                        while !done.load(Relaxed) {
                            let begun = Instant::now();
                            self.data.insert("ack", "value").expect("insert");
                            self.db.persist(PersistMode::SyncAll).expect("sync");
                            longest = longest.max(begun.elapsed());
                            ready.send(()).ok();
                            if let Some(gap) = gap {
                                std::thread::sleep(gap);
                            }
                        }
                        longest
                    });
                    for _ in 0..3 {
                        committing.recv().expect("committer");
                    }
                    let begun = Instant::now();
                    self.db.delete_keyspace(keyspace).expect("delete");
                    let took = begun.elapsed();
                    done.store(true, Relaxed);
                    (took, committer.join().expect("committer"))
                })
            }
        }

        let dir = tempfile::tempdir().expect("folder");
        let db = Database::builder(dir.path())
            .worker_threads(3)
            .open()
            .expect("open");
        let options = || KeyspaceCreateOptions::default().max_memtable_size(1024 * 1024);
        let data = db.keyspace("data", options).expect("keyspace");
        Box::new(Open {
            db,
            data,
            group: Group::default(),
            next: AtomicUsize::new(0),
            _dir: dir,
        }) as Box<dyn Side>
    }};
}

fn main() {
    let begun = Instant::now();
    let sides = [
        ("before", side!(before)),
        ("now", side!(now)),
        ("without marks", side!(no_marks)),
        ("without guards", side!(no_guards)),
        ("without both", side!(neither)),
    ];

    for (clients, commits) in CLIENTS {
        let mut samples = vec![Vec::new(); sides.len()];
        let mut syncs = vec![0; sides.len()];
        for turn in 0..TURNS {
            for i in 0..sides.len() {
                let i = (i + turn) % sides.len();
                let (median, made) = sides[i].1.burst(clients, commits);
                samples[i].push(median);
                syncs[i] += made;
                std::thread::sleep(Duration::from_millis(20));
            }
            if begun.elapsed() > TIME_LIMIT {
                println!("TIME stopped after {turn} turns");
                break;
            }
        }
        for (i, (name, _)) in sides.iter().enumerate() {
            let what = format!("{clients} clients, {} syncs", syncs[i]);
            report(&what, name, &samples[i], &samples[0]);
        }
    }

    for gap in [None, Some(Duration::from_millis(1))] {
        let mut deletions = vec![Vec::new(); 2];
        let mut waits = vec![Vec::new(); 2];
        for turn in 0..60 {
            for i in 0..2 {
                let i = (i + turn) % 2;
                let (took, longest) = sides[i].1.deletion(gap);
                deletions[i].push(took);
                waits[i].push(longest);
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        for i in 0..2 {
            let name = sides[i].0;
            report(
                &format!("deletion, gap {gap:?}"),
                name,
                &deletions[i],
                &deletions[0],
            );
            report(
                &format!("longest commit beside it, gap {gap:?}"),
                name,
                &waits[i],
                &waits[0],
            );
        }
    }
    println!("TIME all of it: {:.0?}", begun.elapsed());
}
