#![cfg(all(feature = "tokio", not(target_os = "wasi")))]

use redb::{AsyncReadStrategy, Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::future::Future;
use std::pin::pin;
use std::task::Poll;

const TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("data");
// Enough entries for a tree three levels deep, so that range steps cross branch pages
const ENTRIES: u64 = 20_000;

fn value(key: u64) -> Vec<u8> {
    let mut value = vec![0u8; 100];
    value[..8].copy_from_slice(&key.to_le_bytes());
    value
}

// With no cache, every page below a tree's root is read from the file
fn create_database(file: &tempfile::NamedTempFile, strategy: AsyncReadStrategy) -> Database {
    let db = Database::builder()
        .set_cache_size(0)
        .create(file.path())
        .unwrap();
    db.set_async_read_strategy(strategy);
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        for key in 0..ENTRIES {
            table.insert(key * 2, value(key * 2).as_slice()).unwrap();
        }
    }
    txn.commit().unwrap();
    db
}

// Without the file cached by the OS, a read of it waits for the device
fn evict_from_os_cache(file: &tempfile::NamedTempFile) {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: posix_fadvise() only reads its arguments
        let result = unsafe {
            libc::posix_fadvise(file.as_file().as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED)
        };
        assert_eq!(result, 0);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
}

fn assert_send<T: Send>(value: T) -> T {
    value
}

// Polls the future once, then drops it. Returns its output if it completed
async fn poll_once_and_cancel<F: Future>(future: F) -> Option<F::Output> {
    let mut future = pin!(future);
    std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(Some(output)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

async fn get_matches_sync(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);

    let txn = assert_send(db.begin_read_async()).await.unwrap();
    let table = assert_send(txn.open_table_async(TABLE)).await.unwrap();
    let sync_table = db.begin_read().unwrap().open_table(TABLE).unwrap();
    for key in 0..(2 * ENTRIES + 1) {
        let result = assert_send(table.get_async(&key)).await.unwrap();
        let expected = sync_table.get(&key).unwrap();
        assert_eq!(
            result.as_ref().map(|x| x.value()),
            expected.as_ref().map(|x| x.value())
        );
        if key % 2 == 0 && key < 2 * ENTRIES {
            assert_eq!(result.unwrap().value(), value(key).as_slice());
        }
    }
}

async fn missing_table(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);
    let txn = db.begin_read_async().await.unwrap();
    let missing: TableDefinition<u64, u64> = TableDefinition::new("missing");
    assert!(matches!(
        txn.open_table_async(missing).await,
        Err(redb::TableError::TableDoesNotExist(_))
    ));
}

async fn range_matches_sync(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);
    let txn = db.begin_read_async().await.unwrap();
    let table = txn.open_table_async(TABLE).await.unwrap();

    for (start, end) in [(0, 2 * ENTRIES), (1001, 30_017), (500, 501), (7, 7)] {
        let expected: Vec<u64> = table
            .range(start..end)
            .unwrap()
            .map(|x| x.unwrap().0.value())
            .collect();

        let mut range = table.range(start..end).unwrap();
        let mut forward = vec![];
        while let Some(entry) = assert_send(range.next_async()).await {
            let (key, value_guard) = entry.unwrap();
            assert_eq!(value_guard.value(), value(key.value()).as_slice());
            forward.push(key.value());
        }
        assert_eq!(forward, expected);

        let mut range = table.range(start..end).unwrap();
        let mut backward = vec![];
        while let Some(entry) = range.next_back_async().await {
            backward.push(entry.unwrap().0.value());
        }
        backward.reverse();
        assert_eq!(backward, expected);
    }
}

async fn range_alternating_ends(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);
    let txn = db.begin_read_async().await.unwrap();
    let table = txn.open_table_async(TABLE).await.unwrap();

    let expected: Vec<u64> = (0..ENTRIES).map(|x| x * 2).collect();
    let mut range = table.range(..).unwrap();
    let mut front = vec![];
    let mut back = vec![];
    loop {
        let Some(entry) = range.next_async().await else {
            break;
        };
        front.push(entry.unwrap().0.value());
        let Some(entry) = range.next_back_async().await else {
            break;
        };
        back.push(entry.unwrap().0.value());
    }
    back.reverse();
    front.extend(back);
    assert_eq!(front, expected);
}

// A step that is cancelled while its page is being read must leave the range where it was
async fn cancelled_range_step(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);
    let txn = db.begin_read_async().await.unwrap();
    let table = txn.open_table_async(TABLE).await.unwrap();

    let expected: Vec<u64> = (0..ENTRIES).map(|x| x * 2).collect();
    let mut range = table.range(..).unwrap();
    let mut forward = vec![];
    let mut cancelled = 0;
    loop {
        // So that reads which only wait for cached data also suspend
        evict_from_os_cache(&file);
        let entry = match poll_once_and_cancel(range.next_async()).await {
            Some(entry) => entry,
            None => {
                cancelled += 1;
                range.next_async().await
            }
        };
        let Some(entry) = entry else {
            break;
        };
        forward.push(entry.unwrap().0.value());
    }
    assert_eq!(forward, expected);
    assert!(cancelled > 0);

    let mut range = table.range(..).unwrap();
    let mut backward = vec![];
    loop {
        evict_from_os_cache(&file);
        let entry = match poll_once_and_cancel(range.next_back_async()).await {
            Some(entry) => entry,
            None => range.next_back_async().await,
        };
        let Some(entry) = entry else {
            break;
        };
        backward.push(entry.unwrap().0.value());
    }
    backward.reverse();
    assert_eq!(backward, expected);
}

async fn concurrent_tasks(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = std::sync::Arc::new(create_database(&file, strategy));
    let mut tasks = vec![];
    for task in 0..16u64 {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            let txn = db.begin_read_async().await.unwrap();
            let table = txn.open_table_async(TABLE).await.unwrap();
            for i in 0..1000 {
                let key = ((task * 7919 + i * 104_729) % ENTRIES) * 2;
                let result = table.get_async(&key).await.unwrap().unwrap();
                assert_eq!(result.value(), value(key).as_slice());
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

// The sync API keeps working after the async one has been used on the same database
async fn mixed_with_writes(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = create_database(&file, strategy);
    let before = db.begin_read_async().await.unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(TABLE).unwrap();
        table.insert(1, [1u8].as_slice()).unwrap();
        table.remove(0).unwrap();
    }
    txn.commit().unwrap();

    let old = before.open_table_async(TABLE).await.unwrap();
    assert!(old.get_async(&1).await.unwrap().is_none());
    assert!(old.get_async(&0).await.unwrap().is_some());

    let after = db.begin_read_async().await.unwrap();
    let new = after.open_table_async(TABLE).await.unwrap();
    assert_eq!(new.get_async(&1).await.unwrap().unwrap().value(), [1u8]);
    assert!(new.get_async(&0).await.unwrap().is_none());
}

const SLICE_TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("slices");

// Lifetime-generic key types are common, and tokio::spawn requires the futures to be Send for
// every lifetime
async fn spawned_slice_keys(strategy: AsyncReadStrategy) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let db = std::sync::Arc::new(create_database(&file, strategy));
    let txn = db.begin_write().unwrap();
    txn.open_table(SLICE_TABLE)
        .unwrap()
        .insert([1u8].as_slice(), [2u8].as_slice())
        .unwrap();
    txn.commit().unwrap();
    tokio::spawn(async move {
        let txn = db.begin_read_async().await.unwrap();
        let table = txn.open_table_async(SLICE_TABLE).await.unwrap();
        let key = vec![1u8];
        assert_eq!(
            table
                .get_async(key.as_slice())
                .await
                .unwrap()
                .unwrap()
                .value(),
            [2u8]
        );
        let mut range = table.range(..).unwrap();
        assert!(range.next_async().await.is_some());
    })
    .await
    .unwrap();
}

// Every test runs with each way of reading pages
macro_rules! strategy_tests {
    ($($module:ident: $strategy:expr),*) => {
        mod strategies {
            $(mod $module {
                use redb::AsyncReadStrategy;
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn get_matches_sync() {
                super::super::get_matches_sync($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn missing_table() {
                super::super::missing_table($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn range_matches_sync() {
                super::super::range_matches_sync($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn range_alternating_ends() {
                super::super::range_alternating_ends($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn cancelled_range_step() {
                super::super::cancelled_range_step($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn concurrent_tasks() {
                super::super::concurrent_tasks($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn mixed_with_writes() {
                super::super::mixed_with_writes($strategy).await;
            }
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn spawned_slice_keys() {
                super::super::spawned_slice_keys($strategy).await;
            }
            })*
        }
    };
}

strategy_tests!(
    blocking_pool: AsyncReadStrategy::BlockingPool,
    io_uring: AsyncReadStrategy::IoUring,
    nowait_then_blocking_pool: AsyncReadStrategy::NoWaitThenBlockingPool,
    nowait_then_io_uring: AsyncReadStrategy::NoWaitThenIoUring
);
