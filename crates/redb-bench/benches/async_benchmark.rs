// Compares the async read API, which shares the B-tree code with the sync API, against the sync
// API, called directly and through tokio's spawn_blocking(), for each AsyncReadStrategy. Three
// regimes:
// - warm: every page in redb's cache
// - os cache: redb's cache disabled, the file in the OS page cache, so a read is a cheap copy
// - device: redb's cache disabled and the file evicted from the OS page cache before each run,
//   so that reads wait for the storage device. Linux only

use redb::{AsyncReadStrategy, Database, ReadableDatabase, ReadableTable, TableDefinition};
use redb_bench::benchmark_dir;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("x");
const ELEMENTS: usize = 1_000_000;
const KEY_SIZE: usize = 24;
const VALUE_SIZE: usize = 150;
const WORKERS: usize = 4;
const ITERATIONS: usize = 3;
const SCAN_LEN: usize = 10;

const STRATEGIES: [AsyncReadStrategy; 4] = [
    AsyncReadStrategy::BlockingPool,
    AsyncReadStrategy::IoUring,
    AsyncReadStrategy::NoWaitThenBlockingPool,
    AsyncReadStrategy::NoWaitThenIoUring,
];

type Key = [u8; KEY_SIZE];

fn keys() -> Vec<Key> {
    let mut rng = fastrand::Rng::with_seed(3);
    (0..ELEMENTS)
        .map(|_| {
            let mut key = [0u8; KEY_SIZE];
            rng.fill(&mut key);
            key
        })
        .collect()
}

fn sample(keys: &[Key], count: usize, seed: u64) -> Arc<Vec<Key>> {
    let mut rng = fastrand::Rng::with_seed(seed);
    Arc::new((0..count).map(|_| keys[rng.usize(..keys.len())]).collect())
}

fn evict_from_os_cache(path: &Path) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let file = std::fs::File::open(path).unwrap();
        // SAFETY: posix_fadvise() only reads its arguments
        let result =
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        assert_eq!(result, 0);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = path;
}

struct Bench<'a> {
    db: Arc<Database>,
    path: &'a Path,
    // Evict the file from the OS page cache before each run
    evict: bool,
    single: tokio::runtime::Runtime,
    multi: tokio::runtime::Runtime,
}

impl Bench<'_> {
    fn run(&self, name: &str, ops: usize, mut f: impl FnMut() -> Duration) {
        let mut durations: Vec<Duration> = (0..ITERATIONS)
            .map(|_| {
                if self.evict {
                    evict_from_os_cache(self.path);
                }
                f()
            })
            .collect();
        durations.sort();
        let duration = durations[ITERATIONS / 2];
        println!(
            "{name:<62} {:>7}ms {:>10.0} ops/s",
            duration.as_millis(),
            ops as f64 / duration.as_secs_f64()
        );
    }

    fn sync_gets(&self, lookups: &Arc<Vec<Key>>, threads: usize) -> Duration {
        let start = Instant::now();
        std::thread::scope(|s| {
            let db = &self.db;
            for chunk in lookups.chunks(lookups.len().div_ceil(threads)) {
                s.spawn(move || {
                    let txn = db.begin_read().unwrap();
                    let table = txn.open_table(TABLE).unwrap();
                    for key in chunk {
                        table.get(key.as_slice()).unwrap().unwrap();
                    }
                });
            }
        });
        start.elapsed()
    }

    fn async_gets_sequential(&self, lookups: &Arc<Vec<Key>>) -> Duration {
        self.single.block_on(async {
            let txn = self.db.begin_read_async().await.unwrap();
            let table = txn.open_table_async(TABLE).await.unwrap();
            let start = Instant::now();
            for key in lookups.iter() {
                table.get_async(key.as_slice()).await.unwrap().unwrap();
            }
            start.elapsed()
        })
    }

    fn async_gets_tasks(&self, lookups: &Arc<Vec<Key>>, tasks: usize) -> Duration {
        self.multi.block_on(async {
            let start = Instant::now();
            let per_task = lookups.len() / tasks;
            let mut handles = vec![];
            for task in 0..tasks {
                let db = self.db.clone();
                let lookups = lookups.clone();
                handles.push(tokio::spawn(async move {
                    let txn = db.begin_read_async().await.unwrap();
                    let table = txn.open_table_async(TABLE).await.unwrap();
                    for key in &lookups[task * per_task..(task + 1) * per_task] {
                        table.get_async(key.as_slice()).await.unwrap().unwrap();
                    }
                }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
            start.elapsed()
        })
    }

    // What a user of the sync API can do instead: one blocking-pool hop per get()
    fn spawn_blocking_gets_sequential(&self, lookups: &Arc<Vec<Key>>) -> Duration {
        self.single.block_on(async {
            let txn = self.db.begin_read().unwrap();
            let table = Arc::new(txn.open_table(TABLE).unwrap());
            let start = Instant::now();
            for key in lookups.iter() {
                let table = table.clone();
                let key = *key;
                tokio::task::spawn_blocking(move || {
                    table.get(key.as_slice()).unwrap().unwrap();
                })
                .await
                .unwrap();
            }
            start.elapsed()
        })
    }

    fn spawn_blocking_gets_tasks(&self, lookups: &Arc<Vec<Key>>, tasks: usize) -> Duration {
        self.multi.block_on(async {
            let start = Instant::now();
            let per_task = lookups.len() / tasks;
            let mut handles = vec![];
            for task in 0..tasks {
                let db = self.db.clone();
                let lookups = lookups.clone();
                handles.push(tokio::spawn(async move {
                    let txn = db.begin_read().unwrap();
                    let table = Arc::new(txn.open_table(TABLE).unwrap());
                    for key in lookups[task * per_task..(task + 1) * per_task].iter() {
                        let table = table.clone();
                        let key = *key;
                        tokio::task::spawn_blocking(move || {
                            table.get(key.as_slice()).unwrap().unwrap();
                        })
                        .await
                        .unwrap();
                    }
                }));
            }
            for handle in handles {
                handle.await.unwrap();
            }
            start.elapsed()
        })
    }

    // One blocking-pool hop per scan
    fn spawn_blocking_scans(&self, starts: &Arc<Vec<Key>>) -> Duration {
        self.single.block_on(async {
            let txn = self.db.begin_read().unwrap();
            let table = Arc::new(txn.open_table(TABLE).unwrap());
            let start = Instant::now();
            for key in starts.iter() {
                let table = table.clone();
                let key = *key;
                tokio::task::spawn_blocking(move || {
                    let mut range = table.range(key.as_slice()..).unwrap();
                    for _ in 0..SCAN_LEN {
                        range.next();
                    }
                })
                .await
                .unwrap();
            }
            start.elapsed()
        })
    }

    fn sync_scans(&self, starts: &Arc<Vec<Key>>) -> Duration {
        let txn = self.db.begin_read().unwrap();
        let table = txn.open_table(TABLE).unwrap();
        let start = Instant::now();
        for key in starts.iter() {
            let mut range = table.range(key.as_slice()..).unwrap();
            for _ in 0..SCAN_LEN {
                range.next();
            }
        }
        start.elapsed()
    }

    fn async_scans(&self, starts: &Arc<Vec<Key>>) -> Duration {
        self.single.block_on(async {
            let txn = self.db.begin_read_async().await.unwrap();
            let table = txn.open_table_async(TABLE).await.unwrap();
            let start = Instant::now();
            for key in starts.iter() {
                let mut range = table.range(key.as_slice()..).unwrap();
                for _ in 0..SCAN_LEN {
                    range.next_async().await;
                }
            }
            start.elapsed()
        })
    }
}

fn new_bench(path: &Path, cache_size: usize, evict: bool) -> Bench<'_> {
    Bench {
        db: Arc::new(
            Database::builder()
                .set_cache_size(cache_size)
                .create(path)
                .unwrap(),
        ),
        path,
        evict,
        single: tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap(),
        multi: tokio::runtime::Builder::new_multi_thread()
            .worker_threads(WORKERS)
            .build()
            .unwrap(),
    }
}

fn main() {
    let dir = tempfile::TempDir::new_in(benchmark_dir()).unwrap();
    let path = dir.path().join("async.redb");
    let keys = keys();
    {
        let db = Database::create(&path).unwrap();
        let txn = db.begin_write().unwrap();
        {
            let mut table = txn.open_table(TABLE).unwrap();
            let value = [7u8; VALUE_SIZE];
            for key in &keys {
                table.insert(key.as_slice(), value.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    }

    {
        println!("== warm: every page in redb's cache ==");
        let bench = new_bench(&path, 4 << 30, false);
        {
            let txn = bench.db.begin_read().unwrap();
            for entry in txn.open_table(TABLE).unwrap().iter().unwrap() {
                entry.unwrap();
            }
        }
        let lookups = sample(&keys, 1_000_000, 7);
        let starts = sample(&keys, 200_000, 11);
        bench.run("get(), 1 thread", lookups.len(), || {
            bench.sync_gets(&lookups, 1)
        });
        bench.run("get_async(), sequential", lookups.len(), || {
            bench.async_gets_sequential(&lookups)
        });
        bench.run("spawn_blocking(get()), sequential", lookups.len(), || {
            bench.spawn_blocking_gets_sequential(&lookups)
        });
        bench.run(&format!("get(), {WORKERS} threads"), lookups.len(), || {
            bench.sync_gets(&lookups, WORKERS)
        });
        bench.run(
            &format!("get_async(), 32 tasks, {WORKERS} workers"),
            lookups.len(),
            || bench.async_gets_tasks(&lookups, 32),
        );
        bench.run(
            &format!("spawn_blocking(get()), 32 tasks, {WORKERS} workers"),
            lookups.len(),
            || bench.spawn_blocking_gets_tasks(&lookups, 32),
        );
        bench.run(&format!("range() x {SCAN_LEN}"), starts.len(), || {
            bench.sync_scans(&starts)
        });
        bench.run(
            &format!("range() + next_async() x {SCAN_LEN}"),
            starts.len(),
            || bench.async_scans(&starts),
        );
        bench.run(
            &format!("spawn_blocking(range() x {SCAN_LEN})"),
            starts.len(),
            || bench.spawn_blocking_scans(&starts),
        );
    }

    for (label, evict, reads, scans) in [
        (
            "os cache: redb's cache disabled, file in the OS page cache",
            false,
            200_000,
            50_000,
        ),
        (
            "device: redb's cache disabled, file evicted from the OS page cache",
            true,
            20_000,
            5_000,
        ),
    ] {
        if evict && !cfg!(target_os = "linux") {
            continue;
        }
        println!("== {label} ==");
        let bench = new_bench(&path, 0, evict);
        let lookups = sample(&keys, reads, 13);
        let starts = sample(&keys, scans, 17);
        for threads in [1, WORKERS, 64] {
            bench.run(&format!("get(), {threads} threads"), reads, || {
                bench.sync_gets(&lookups, threads)
            });
        }
        bench.run(&format!("range() x {SCAN_LEN}"), scans, || {
            bench.sync_scans(&starts)
        });
        bench.run("spawn_blocking(get()), sequential", reads, || {
            bench.spawn_blocking_gets_sequential(&lookups)
        });
        for tasks in [32, 256] {
            bench.run(
                &format!("spawn_blocking(get()), {tasks} tasks, {WORKERS} workers"),
                reads,
                || bench.spawn_blocking_gets_tasks(&lookups, tasks),
            );
        }
        bench.run(
            &format!("spawn_blocking(range() x {SCAN_LEN})"),
            scans,
            || bench.spawn_blocking_scans(&starts),
        );
        for strategy in STRATEGIES {
            bench.db.set_async_read_strategy(strategy);
            bench.run(
                &format!("{strategy:?}: get_async(), sequential"),
                reads,
                || bench.async_gets_sequential(&lookups),
            );
            for tasks in [32, 256] {
                bench.run(
                    &format!("{strategy:?}: get_async(), {tasks} tasks, {WORKERS} workers"),
                    reads,
                    || bench.async_gets_tasks(&lookups, tasks),
                );
            }
            bench.run(
                &format!("{strategy:?}: range() + next_async() x {SCAN_LEN}"),
                scans,
                || bench.async_scans(&starts),
            );
        }
    }
}
