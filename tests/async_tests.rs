use redb::backends::InMemoryBackend;
use redb::{
    AsyncReadFuture, AsyncStorageBackend, BackendError, Builder, Database, Durability,
    ReadableDatabase, ReadableTable, ReadableTableMetadata, StorageBackend, StorageError,
    TableDefinition,
};
use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::Thread;

const TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("data");
const ENTRIES: u64 = 20_000;

struct ThreadWaker(Thread);

impl Wake for ThreadWaker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

// A minimal executor, so that the tests depend on no async runtime
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        std::thread::park();
    }
}

// Polls `future` once, and drops it
fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    future.as_mut().poll(&mut Context::from_waker(&waker))
}

fn value(key: u64) -> Vec<u8> {
    vec![u8::try_from(key % 251).unwrap(); 100 + usize::try_from(key % 50).unwrap()]
}

// Counts its blocking and async reads. Its async reads complete on another thread, as a read
// through a thread pool would.
struct TestBackend {
    inner: Arc<InMemoryBackend>,
    sync_reads: AtomicU64,
    async_reads: Arc<AtomicU64>,
    fail_async_reads: AtomicBool,
}

impl TestBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemoryBackend::new()),
            sync_reads: AtomicU64::new(0),
            async_reads: Arc::new(AtomicU64::new(0)),
            fail_async_reads: AtomicBool::new(false),
        })
    }
}

impl Debug for TestBackend {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestBackend").finish()
    }
}

// Lets the test keep a handle on the backend it gives the database
#[derive(Debug)]
struct SharedBackend(Arc<TestBackend>);

impl StorageBackend for SharedBackend {
    fn len(&self) -> Result<u64, BackendError> {
        self.0.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.0.sync_reads.fetch_add(1, Ordering::SeqCst);
        StorageBackend::read(self.0.inner.as_ref(), offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.0.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.0.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.0.inner.write(offset, data)
    }

    fn async_reader(&self) -> Option<&dyn AsyncStorageBackend> {
        Some(self)
    }
}

impl AsyncStorageBackend for SharedBackend {
    fn read(&self, offset: u64, len: usize) -> AsyncReadFuture<'_> {
        if self.0.fail_async_reads.load(Ordering::SeqCst) {
            return Box::pin(std::future::ready(Err(BackendError::Io(
                std::io::Error::other("injected failure"),
            ))));
        }
        Box::pin(ThreadRead {
            inner: self.0.inner.clone(),
            counter: self.0.async_reads.clone(),
            offset,
            len,
            shared: None,
        })
    }
}

type ReadSlot = Arc<Mutex<(Option<Result<Vec<u8>, BackendError>>, Waker)>>;

struct ThreadRead {
    inner: Arc<InMemoryBackend>,
    counter: Arc<AtomicU64>,
    offset: u64,
    len: usize,
    shared: Option<ReadSlot>,
}

impl Future for ThreadRead {
    type Output = Result<Vec<u8>, BackendError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(shared) = &self.shared {
            let mut guard = shared.lock().unwrap();
            if let Some(result) = guard.0.take() {
                return Poll::Ready(result);
            }
            guard.1 = cx.waker().clone();
            return Poll::Pending;
        }
        let shared: ReadSlot = Arc::new(Mutex::new((None, cx.waker().clone())));
        self.shared = Some(shared.clone());
        let (inner, counter, offset, len) = (
            self.inner.clone(),
            self.counter.clone(),
            self.offset,
            self.len,
        );
        std::thread::spawn(move || {
            let mut buffer = vec![0; len];
            let result = StorageBackend::read(inner.as_ref(), offset, &mut buffer).map(|()| buffer);
            counter.fetch_add(1, Ordering::SeqCst);
            let mut guard = shared.lock().unwrap();
            guard.0 = Some(result);
            guard.1.wake_by_ref();
        });
        Poll::Pending
    }
}

fn create_db(cache_size: usize) -> (Database, Arc<TestBackend>) {
    let backend = TestBackend::new();
    let db = Builder::new()
        .set_cache_size(cache_size)
        .create_with_backend(SharedBackend(backend.clone()))
        .unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        for key in 0..ENTRIES {
            table.insert(key * 2, value(key * 2).as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
    (db, backend)
}

fn collect_forward(range: &mut redb::AsyncRange<'_, u64, &[u8]>) -> Vec<(u64, Vec<u8>)> {
    let mut result = vec![];
    while let Some(entry) = block_on(range.next()) {
        let (key, value) = entry.unwrap();
        result.push((key.value(), value.value().to_vec()));
    }
    result
}

fn expected(keys: impl Iterator<Item = u64>) -> Vec<(u64, Vec<u8>)> {
    keys.map(|key| (key, value(key))).collect()
}

#[test]
fn async_reads_never_block() {
    // A zero size cache makes every page read a miss, and an async retry cannot rely on the cache
    // to keep the pages it already read
    for cache_size in [0, 1 << 20] {
        let (db, backend) = create_db(cache_size);
        let sync_reads = backend.sync_reads.load(Ordering::SeqCst);

        let txn = block_on(db.begin_read_async()).unwrap();
        let table = block_on(txn.open_table_async(TABLE)).unwrap();
        for key in [0, 1, 2, 777, 2 * ENTRIES - 2, 2 * ENTRIES] {
            let found = block_on(table.get_async(key)).unwrap();
            if key % 2 == 0 && key < 2 * ENTRIES {
                assert_eq!(found.unwrap().value(), value(key).as_slice());
            } else {
                assert!(found.is_none());
            }
        }

        let (first, _) = block_on(table.first_async()).unwrap().unwrap();
        assert_eq!(first.value(), 0);
        let (last, _) = block_on(table.last_async()).unwrap().unwrap();
        assert_eq!(last.value(), 2 * ENTRIES - 2);

        let mut range = table.iter_async().unwrap();
        assert_eq!(
            collect_forward(&mut range),
            expected((0..ENTRIES).map(|key| key * 2))
        );

        let mut range = table.range_async(100..=3001).unwrap();
        let mut backward = vec![];
        while let Some(entry) = block_on(range.next_back()) {
            backward.push(entry.unwrap().0.value());
        }
        assert_eq!(
            backward,
            (50..=1500).rev().map(|key| key * 2).collect::<Vec<_>>()
        );

        assert!(matches!(
            block_on(txn.open_table_async(TableDefinition::<u64, u64>::new("missing"))),
            Err(redb::TableError::TableDoesNotExist(_))
        ));

        assert_eq!(backend.sync_reads.load(Ordering::SeqCst), sync_reads);
        assert!(backend.async_reads.load(Ordering::SeqCst) > 0);
        // Deep enough that iteration steps between leaves of different parents
        assert!(table.stats().unwrap().tree_height() >= 3);
    }
}

#[test]
fn async_range_from_both_ends() {
    let (db, _backend) = create_db(0);
    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(TABLE)).unwrap();
    let mut range = table.range_async(10..).unwrap();
    let mut front = vec![];
    let mut back = vec![];
    loop {
        let Some(entry) = block_on(range.next()) else {
            break;
        };
        front.push(entry.unwrap().0.value());
        let Some(entry) = block_on(range.next_back()) else {
            break;
        };
        back.push(entry.unwrap().0.value());
    }
    back.reverse();
    front.extend(back);
    assert_eq!(front, (5..ENTRIES).map(|key| key * 2).collect::<Vec<_>>());
}

#[test]
fn async_matches_sync() {
    let (db, _backend) = create_db(1 << 16);
    let txn = db.begin_read().unwrap();
    let table = txn.open_table(TABLE).unwrap();
    let sync: Vec<_> = table
        .range(1000..5000)
        .unwrap()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            (key.value(), value.value().to_vec())
        })
        .collect();
    let mut range = table.range_async(1000..5000).unwrap();
    assert_eq!(collect_forward(&mut range), sync);
}

#[test]
fn cancelled_reads_leave_range_intact() {
    let (db, _backend) = create_db(0);
    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(TABLE)).unwrap();
    let mut range = table.iter_async().unwrap();
    let mut keys = vec![];
    loop {
        // The first poll of each step starts a read, and is then dropped
        if let Poll::Ready(entry) = poll_once(range.next()) {
            match entry {
                Some(entry) => keys.push(entry.unwrap().0.value()),
                None => break,
            }
            continue;
        }
        match block_on(range.next()) {
            Some(entry) => keys.push(entry.unwrap().0.value()),
            None => break,
        }
    }
    assert_eq!(keys, (0..ENTRIES).map(|key| key * 2).collect::<Vec<_>>());

    assert!(poll_once(table.get_async(4000)).is_pending());
    assert_eq!(
        block_on(table.get_async(4000)).unwrap().unwrap().value(),
        value(4000).as_slice()
    );
}

#[test]
fn async_read_failure() {
    let (db, backend) = create_db(0);
    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(TABLE)).unwrap();
    let mut range = table.iter_async().unwrap();
    block_on(range.next()).unwrap().unwrap();

    backend.fail_async_reads.store(true, Ordering::SeqCst);
    assert!(matches!(
        block_on(table.get_async(1234)),
        Err(StorageError::Io(_))
    ));
    // The failure is latched, as a failed blocking read's is
    let mut result = None;
    while let Some(entry) = block_on(range.next()) {
        if let Err(err) = entry {
            result = Some(err);
            break;
        }
    }
    assert!(matches!(result, Some(StorageError::PreviousIo)));
    assert!(matches!(table.get(1234), Err(StorageError::PreviousIo)));
}

#[test]
fn async_reads_see_non_durable_commits() {
    let (db, _backend) = create_db(1 << 20);
    let mut txn = db.begin_write().unwrap();
    txn.set_durability(Durability::None).unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        table.insert(1, [7u8; 10].as_slice()).unwrap();
    }
    txn.commit().unwrap();

    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(TABLE)).unwrap();
    assert_eq!(
        block_on(table.get_async(1)).unwrap().unwrap().value(),
        [7u8; 10].as_slice()
    );
    assert_eq!(table.len().unwrap(), ENTRIES + 1);
}

#[test]
fn without_an_async_reader() {
    // The file backend has no async reader, so the async methods read synchronously
    let tmpfile = tempfile::NamedTempFile::new().unwrap();
    let db = Builder::new()
        .set_cache_size(0)
        .create(tmpfile.path())
        .unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(TABLE)
        .unwrap()
        .insert(5, b"five".as_slice())
        .unwrap();
    txn.commit().unwrap();

    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(TABLE)).unwrap();
    assert_eq!(
        block_on(table.get_async(5)).unwrap().unwrap().value(),
        b"five"
    );
}

#[test]
fn futures_are_send() {
    fn assert_send<T: Send>(_: &T) {}
    let (db, _backend) = create_db(0);
    let begin = db.begin_read_async();
    assert_send(&begin);
    let txn = block_on(begin).unwrap();
    let open = txn.open_table_async(TABLE);
    assert_send(&open);
    let table = block_on(open).unwrap();
    assert_send(&table.get_async(1));
    assert_send(&table.first_async());
    let mut range = table.iter_async().unwrap();
    assert_send(&range.next());

    const STR_TABLE: TableDefinition<&str, &str> = TableDefinition::new("strings");
    let write = db.begin_write().unwrap();
    write.open_table(STR_TABLE).unwrap();
    write.commit().unwrap();
    let txn = block_on(db.begin_read_async()).unwrap();
    let table = block_on(txn.open_table_async(STR_TABLE)).unwrap();
    let key = String::from("key");
    assert_send(&table.get_async(key.as_str()));
}

#[test]
fn concurrent_async_readers() {
    let (db, _backend) = create_db(1 << 16);
    let db = Arc::new(db);
    let threads: Vec<_> = (0..4)
        .map(|thread| {
            let db = db.clone();
            std::thread::spawn(move || {
                let txn = block_on(db.begin_read_async()).unwrap();
                let table = block_on(txn.open_table_async(TABLE)).unwrap();
                for key in (thread..ENTRIES).step_by(7) {
                    let key = key * 2;
                    assert_eq!(
                        block_on(table.get_async(key)).unwrap().unwrap().value(),
                        value(key).as_slice()
                    );
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
}
