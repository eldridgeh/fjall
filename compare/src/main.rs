//! Temporary: times commits and deletions on this version and on the one before, in turn, in one
//! process. The runner's disk is its own, so there are more rounds than on a shared one, and the
//! pauses only let background work end.

use std::{
    fs::File,
    io::Write as _,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        Condvar, Mutex,
    },
    time::{Duration, Instant},
};

/// How many syncs the whole run may make.
const MAX_SYNCS: usize = 200_000;
/// When it makes no more bursts.
const TIME_LIMIT: Duration = Duration::from_secs(12 * 60);
/// When the process ends, whatever it waits for.
const HARD_TIME_LIMIT: Duration = Duration::from_secs(14 * 60);
/// The shortest pause after a burst.
const PAUSE: Duration = Duration::from_millis(50);
/// A disk whose syncs take this long at the median is busy already, so nothing starts.
const BUSY: Duration = Duration::from_millis(20);
/// One sync that takes this long ends the run.
const STALLED: Duration = Duration::from_secs(2);
/// Every flush of a memtable syncs a table, the version, the folder and the journal.
const SYNCS_PER_FLUSH: usize = 10;

fn say(line: &str) {
    let _ = writeln!(std::io::stderr(), "fjall timing: {line}");
}

fn at<T: Copy + Default>(sorted: &[T], part: f64) -> T {
    let index = (sorted.len().saturating_sub(1) as f64 * part).round() as usize;
    sorted.get(index).copied().unwrap_or_default()
}

fn spread(samples: &mut [Duration]) -> String {
    samples.sort_unstable();
    format!(
        "median {:.2?}, quartiles {:.2?} and {:.2?}, longest {:.2?} of {}",
        at(samples, 0.5),
        at(samples, 0.25),
        at(samples, 0.75),
        at(samples, 1.0),
        samples.len()
    )
}

/// Watches what the run does to the disk.
struct Guard {
    started: Instant,
    syncs: AtomicUsize,
    probe: Mutex<File>,
    usual: Duration,
    _dir: tempfile::TempDir,
}

impl Guard {
    /// `None` if the disk is too slow to start.
    fn start() -> Option<Self> {
        std::thread::spawn(|| {
            std::thread::sleep(HARD_TIME_LIMIT);
            say("stopped: the hard time limit");
            std::process::exit(3);
        });
        let dir = tempfile::tempdir().expect("folder");
        let mut guard = Self {
            started: Instant::now(),
            syncs: AtomicUsize::new(0),
            probe: Mutex::new(File::create(dir.path().join("probe")).expect("file")),
            usual: Duration::ZERO,
            _dir: dir,
        };
        let (median, longest) = guard.measure(20);
        say(&format!(
            "a sync of 4 KiB: median {median:.2?}, longest {longest:.2?}"
        ));
        if median > BUSY || longest > STALLED {
            say("not started: the disk is busy");
            return None;
        }
        guard.usual = median;
        Some(guard)
    }

    /// The median and the longest of a few single syncs, 50 ms apart.
    fn measure(&self, count: usize) -> (Duration, Duration) {
        let mut samples: Vec<_> = (0..count)
            .map(|_| {
                std::thread::sleep(Duration::from_millis(50));
                let mut file = self.probe.lock().expect("poisoned");
                file.write_all(&[7; 4096]).expect("write");
                self.syncs.fetch_add(1, Relaxed);
                let begun = Instant::now();
                file.sync_all().expect("sync");
                begun.elapsed()
            })
            .collect();
        samples.sort_unstable();
        (at(&samples, 0.5), at(&samples, 1.0))
    }

    fn synced(&self) {
        self.syncs.fetch_add(1, Relaxed);
    }

    /// Pauses after a burst that took `busy`. Returns whether there may be another one.
    fn rest(&self, busy: Duration) -> bool {
        std::thread::sleep(PAUSE.max(busy));
        let (median, longest) = self.measure(3);
        let reason = if median > self.usual * 20 || longest > STALLED {
            format!("a sync takes {median:.2?}, and up to {longest:.2?}")
        } else if self.syncs.load(Relaxed) > MAX_SYNCS {
            "it has made all the syncs it may".to_owned()
        } else if self.started.elapsed() > TIME_LIMIT {
            "the time limit".to_owned()
        } else {
            return true;
        };
        say(&format!("stopped: {reason}"));
        false
    }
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

macro_rules! pin {
    ($module:ident, $fjall:ident) => {
        mod $module {
            use super::*;
            use $fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};

            /// A database that stays open between the bursts.
            pub struct Side {
                db: Database,
                data: Keyspace,
                group: Group,
                next: AtomicUsize,
                _dir: tempfile::TempDir,
            }

            impl Side {
                pub fn new() -> Self {
                    let dir = tempfile::tempdir().expect("folder");
                    let db = Database::builder(dir.path())
                        .worker_threads(3)
                        .open()
                        .expect("open");
                    let options =
                        || KeyspaceCreateOptions::default().max_memtable_size(1024 * 1024);
                    Self {
                        data: db.keyspace("data", options).expect("keyspace"),
                        db,
                        group: Group::default(),
                        next: AtomicUsize::new(0),
                        _dir: dir,
                    }
                }

                /// Commits of 4 KiB, so a memtable is flushed every 256 of them. Returns how long
                /// each one took.
                pub fn burst(
                    &self,
                    guard: &Guard,
                    clients: usize,
                    commits: usize,
                ) -> Vec<Duration> {
                    guard
                        .syncs
                        .fetch_add(commits * SYNCS_PER_FLUSH / 256, Relaxed);
                    let value = vec![7u8; 4096];
                    let left = AtomicUsize::new(commits);
                    let take = || {
                        left.fetch_update(Relaxed, Relaxed, |left| left.checked_sub(1))
                            .is_ok()
                    };
                    std::thread::scope(|scope| {
                        let clients: Vec<_> = (0..clients)
                            .map(|_| {
                                scope.spawn(|| {
                                    let mut samples = Vec::new();
                                    while take() {
                                        let n = self.next.fetch_add(1, Relaxed);
                                        let begun = Instant::now();
                                        let mut batch =
                                            self.db.batch().durability(Some(PersistMode::Buffer));
                                        batch.insert(&self.data, n.to_be_bytes(), &value[..]);
                                        self.group.commit(
                                            || batch.commit().expect("commit"),
                                            || {
                                                guard.synced();
                                                self.db
                                                    .persist(PersistMode::SyncAll)
                                                    .expect("sync");
                                            },
                                        );
                                        samples.push(begun.elapsed());
                                    }
                                    samples
                                })
                            })
                            .collect();
                        clients
                            .into_iter()
                            .flat_map(|client| client.join().expect("client"))
                            .collect()
                    })
                }

                /// How long one deletion of a keyspace takes, and the longest acknowledgement that
                /// waited for it.
                pub fn retirement(&self, guard: &Guard) -> (Duration, Duration) {
                    let n = self.next.fetch_add(1, Relaxed);
                    let name = format!("retired-{n}");
                    let keyspace = self
                        .db
                        .keyspace(&name, KeyspaceCreateOptions::default)
                        .expect("keyspace");
                    keyspace.insert("key", "value").expect("insert");
                    guard.syncs.fetch_add(30, Relaxed);

                    let done = AtomicBool::new(false);
                    std::thread::scope(|scope| {
                        let (ready, committing) = std::sync::mpsc::channel();
                        let committer = scope.spawn(|| {
                            let ready = ready;
                            let mut longest = Duration::ZERO;
                            while !done.load(Relaxed) {
                                let begun = Instant::now();
                                self.data.insert("ack", "value").expect("insert");
                                guard.synced();
                                self.db.persist(PersistMode::SyncAll).expect("sync");
                                longest = longest.max(begun.elapsed());
                                ready.send(()).ok();
                            }
                            longest
                        });
                        committing.recv().expect("committer");
                        let begun = Instant::now();
                        self.db.delete_keyspace(keyspace).expect("delete");
                        let took = begun.elapsed();
                        done.store(true, Relaxed);
                        (took, committer.join().expect("committer"))
                    })
                }
            }
        }
    };
}

pin!(before, fjall_earlier);
pin!(after, fjall);

/// Runs a burst on each version, the first one in turn, with a pause after each. `None` when the
/// run has to stop.
fn pair<T>(guard: &Guard, turn: usize, old: impl Fn() -> T, new: impl Fn() -> T) -> Option<(T, T)> {
    let timed = |burst: &dyn Fn() -> T| {
        let begun = Instant::now();
        let result = burst();
        guard.rest(begun.elapsed()).then_some(result)
    };
    if turn.is_multiple_of(2) {
        let old = timed(&old)?;
        Some((old, timed(&new)?))
    } else {
        let new = timed(&new)?;
        Some((timed(&old)?, new))
    }
}

fn ratio(mut ratios: Vec<f64>) -> String {
    ratios.sort_by(f64::total_cmp);
    format!(
        "after/before by pairs: median {:.3}, quartiles {:.3} and {:.3}, after slower in {} of {}",
        at(&ratios, 0.5),
        at(&ratios, 0.25),
        at(&ratios, 0.75),
        ratios.iter().filter(|ratio| **ratio > 1.0).count(),
        ratios.len()
    )
}

fn main() {
    let Some(guard) = Guard::start() else {
        return;
    };
    let (before, after) = (before::Side::new(), after::Side::new());

    // All client counts in every round, so that a run that stops early has some of each.
    const CLIENTS: [(usize, usize); 3] = [(1, 100), (8, 400), (64, 1_280)];
    let mut commits: [(Vec<Duration>, Vec<Duration>, Vec<f64>); 3] = Default::default();
    let mut retirements: [Vec<Duration>; 4] = Default::default();
    let mut retired = Vec::new();

    'run: for turn in 0..200 {
        for ((clients, count), (old, new, ratios)) in CLIENTS.into_iter().zip(&mut commits) {
            let Some((mut a, mut b)) = pair(
                &guard,
                turn,
                || before.burst(&guard, clients, count),
                || after.burst(&guard, clients, count),
            ) else {
                break 'run;
            };
            a.sort_unstable();
            b.sort_unstable();
            ratios.push(at(&b, 0.5).as_secs_f64() / at(&a, 0.5).as_secs_f64());
            old.append(&mut a);
            new.append(&mut b);
        }
        if turn < 60 {
            let Some((a, b)) = pair(
                &guard,
                turn,
                || before.retirement(&guard),
                || after.retirement(&guard),
            ) else {
                break 'run;
            };
            retired.push(b.1.as_secs_f64() / a.1.as_secs_f64());
            for (samples, took) in retirements.iter_mut().zip([a.0, b.0, a.1, b.1]) {
                samples.push(took);
            }
        }
    }

    for ((clients, _), (old, new, ratios)) in CLIENTS.into_iter().zip(&mut commits) {
        say(&format!(
            "{clients} clients, a commit before: {}",
            spread(old)
        ));
        say(&format!(
            "{clients} clients, a commit after: {}",
            spread(new)
        ));
        say(&format!(
            "{clients} clients, {}",
            ratio(std::mem::take(ratios))
        ));
    }
    let what = [
        "deletion before",
        "deletion after",
        "acknowledgement beside a deletion before",
        "acknowledgement beside a deletion after",
    ];
    for (what, samples) in what.into_iter().zip(&mut retirements) {
        say(&format!("{what}: {}", spread(samples)));
    }
    say(&format!(
        "acknowledgement beside a deletion, {}",
        ratio(retired)
    ));
    say(&format!(
        "{} syncs in {:.0?}",
        guard.syncs.load(Relaxed),
        guard.started.elapsed()
    ));
}
