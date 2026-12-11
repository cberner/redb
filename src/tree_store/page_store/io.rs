// The read path, from the B-tree down to the page cache, is written once as async code that is
// generic over a PageIo. The synchronous API drives it with run_sync() and InlineIo, whose
// futures never suspend; the async API drives it with an implementation that moves backend
// reads off the executor thread.
//
// Invariant: an await in that code must not be reached while a lock is held, since an async
// implementation may suspend there. Futures used by the async API are asserted to be Send, which
// catches a std lock guard held across an await.

use crate::Result;
use crate::tree_store::page_store::cached_file::CheckedBackend;
use alloc::sync::Arc;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};

pub(crate) trait PageIo: Send + Sync + 'static {
    // Reads `len` bytes at `offset` from the backend, bypassing the cache
    fn read(
        file: &Arc<CheckedBackend>,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Arc<[u8]>>> + Send;
}

// Performs reads on the calling thread. Its futures are always ready on their first poll.
pub(crate) struct InlineIo;

impl PageIo for InlineIo {
    #[inline]
    fn read(
        file: &Arc<CheckedBackend>,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Arc<[u8]>>> + Send {
        core::future::ready(file.read_page(offset, len))
    }
}

// Runs a future that never suspends, which is every future whose I/O is InlineIo, to completion
// on the current thread.
#[inline]
pub(crate) fn run_sync<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => unreachable!("synchronous I/O suspended"),
    }
}

/// How the async API reads a page that is not in redb's cache. Experimental.
#[doc(hidden)]
#[cfg(feature = "tokio")]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum AsyncReadStrategy {
    /// A blocking read on tokio's blocking thread pool
    BlockingPool = 0,
    /// A read through a shared `io_uring`. Linux only; elsewhere, as `BlockingPool`
    IoUring = 1,
    /// A read that only succeeds if the OS has the data cached, on the calling thread, and
    /// otherwise as `BlockingPool`. Linux only; elsewhere, as `BlockingPool`
    NoWaitThenBlockingPool = 2,
    /// As `NoWaitThenBlockingPool`, but falling back to `IoUring`. The default
    NoWaitThenIoUring = 3,
}

#[cfg(feature = "tokio")]
impl AsyncReadStrategy {
    pub(crate) const DEFAULT: Self = Self::NoWaitThenIoUring;

    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::IoUring,
            2 => Self::NoWaitThenBlockingPool,
            3 => Self::NoWaitThenIoUring,
            _ => Self::BlockingPool,
        }
    }
}

// Performs backend reads without blocking the executor, as the backend's AsyncReadStrategy says
#[cfg(feature = "tokio")]
pub(crate) struct TokioIo;

#[cfg(feature = "tokio")]
impl PageIo for TokioIo {
    fn read(
        file: &Arc<CheckedBackend>,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Arc<[u8]>>> + Send {
        let file = file.clone();
        async move {
            let strategy = AsyncReadStrategy::from_u8(
                file.async_read_strategy
                    .load(core::sync::atomic::Ordering::Acquire),
            );
            #[cfg(target_os = "linux")]
            {
                use AsyncReadStrategy::{IoUring, NoWaitThenBlockingPool, NoWaitThenIoUring};
                if matches!(strategy, NoWaitThenBlockingPool | NoWaitThenIoUring)
                    && let Some(result) =
                        crate::tree_store::page_store::uring::read_nowait(&file, offset, len)
                {
                    return result;
                }
                if matches!(strategy, IoUring | NoWaitThenIoUring)
                    && let Some(read) =
                        crate::tree_store::page_store::uring::UringRead::new(&file, offset, len)
                {
                    return read.await;
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = strategy;
            read_on_blocking_pool(file, offset, len).await
        }
    }
}

#[cfg(feature = "tokio")]
async fn read_on_blocking_pool(
    file: Arc<CheckedBackend>,
    offset: u64,
    len: usize,
) -> Result<Arc<[u8]>> {
    match tokio::task::spawn_blocking(move || file.read_page(offset, len)).await {
        Ok(result) => result,
        Err(err) => match err.try_into_panic() {
            Ok(payload) => std::panic::resume_unwind(payload),
            // Only happens when the runtime is shutting down
            Err(err) => Err(crate::StorageError::Io(std::io::Error::other(err))),
        },
    }
}
