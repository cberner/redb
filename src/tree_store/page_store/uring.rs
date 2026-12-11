// Page reads for the async API that do not block the executor and do not depend on it. A read of
// data the OS has cached completes on the calling thread. Otherwise the future is woken through
// its Waker, so that any executor can drive it.
//
// One io_uring is shared by the process. Submitters push to its submission queue under a mutex
// and submit; a kernel read of cached data completes during the submission, and the submitter
// finds it when it drains the completion queue. A reaper thread waits for the completions of
// reads that went to the device, and wakes their futures.
//
// The kernel writes into a read's buffer until the read completes, so the buffer belongs to the
// ring's slot for the read, not to the future: a future dropped before its read completes leaves
// the slot to be freed by whoever drains the completion.

use crate::tree_store::page_store::cached_file::{CheckedBackend, zero_filled_arc};
use crate::{Result, StorageError};
use alloc::sync::Arc;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use io_uring::{IoUring, opcode, types};
use std::os::fd::RawFd;
use std::sync::{Mutex, OnceLock};

const RING_ENTRIES: u32 = 1024;

// Reads `len` bytes at `offset` on the calling thread, if the OS has them cached. Returns None
// if it does not, or if the backend has no file descriptor.
pub(crate) fn read_nowait(
    file: &CheckedBackend,
    offset: u64,
    len: usize,
) -> Option<Result<Arc<[u8]>>> {
    let fd = file.raw_fd()?;
    let mut buffer = zero_filled_arc(len);
    let out = Arc::get_mut(&mut buffer).unwrap();
    let result = file.with_gate(|| {
        let iov = libc::iovec {
            iov_base: out.as_mut_ptr().cast(),
            iov_len: len,
        };
        // SAFETY: iov describes `out`, which is valid for writes of `len` bytes
        let read = unsafe {
            libc::preadv2(
                fd,
                &raw const iov,
                1,
                offset.try_into().unwrap(),
                libc::RWF_NOWAIT,
            )
        };
        if read < 0 {
            let err = std::io::Error::last_os_error();
            // EAGAIN: not cached. EOPNOTSUPP: the file system cannot tell
            if matches!(
                err.raw_os_error(),
                Some(libc::EAGAIN | libc::EOPNOTSUPP | libc::EINTR)
            ) {
                return Ok(None);
            }
            return Err(err);
        }
        // A short read is partly cached; the fallback reads it whole
        Ok((usize::try_from(read).unwrap() == len).then_some(()))
    });
    match result {
        Ok(Some(())) => Some(Ok(buffer)),
        Ok(None) => None,
        Err(err) => Some(Err(err)),
    }
}

enum SlotState {
    Waiting(Option<Waker>),
    Done(i32),
    // The future was dropped before the read completed
    Abandoned,
}

struct Slot {
    state: SlotState,
    buffer: Arc<[u8]>,
}

#[derive(Default)]
struct Slots {
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
}

impl Slots {
    fn insert(&mut self, slot: Slot) -> usize {
        if let Some(index) = self.free.pop() {
            self.slots[index] = Some(slot);
            index
        } else {
            self.slots.push(Some(slot));
            self.slots.len() - 1
        }
    }

    fn remove(&mut self, index: usize) -> Slot {
        self.free.push(index);
        self.slots[index].take().unwrap()
    }

    fn get_mut(&mut self, index: usize) -> &mut Slot {
        self.slots[index].as_mut().unwrap()
    }
}

struct Ring {
    ring: IoUring,
    // Guards the submission and completion queues, and the slots
    slots: Mutex<Slots>,
}

impl Ring {
    fn get() -> Option<&'static Ring> {
        static RING: OnceLock<Option<&'static Ring>> = OnceLock::new();
        *RING.get_or_init(|| {
            let ring = IoUring::new(RING_ENTRIES).ok()?;
            let ring: &'static Ring = Box::leak(Box::new(Ring {
                ring,
                slots: Mutex::default(),
            }));
            std::thread::Builder::new()
                .name("redb-io-uring".to_string())
                .spawn(move || ring.reap())
                .ok()?;
            Some(ring)
        })
    }

    fn reap(&self) {
        loop {
            match self.ring.submitter().submit_and_wait(1) {
                Ok(_) => {}
                Err(err) if err.raw_os_error() == Some(libc::EINTR) => {}
                Err(err) if err.raw_os_error() == Some(libc::EBUSY) => {}
                Err(err) => panic!("io_uring wait failed: {err}"),
            }
            let wakers = self.drain(&mut self.slots.lock().unwrap());
            wakers.into_iter().for_each(Waker::wake);
        }
    }

    // Records the completions, returning the wakers to call once the lock is released
    fn drain(&self, slots: &mut Slots) -> Vec<Waker> {
        let mut wakers = vec![];
        // SAFETY: the completion queue is only accessed with the slots lock held
        let completion = unsafe { self.ring.completion_shared() };
        for entry in completion {
            let index = usize::try_from(entry.user_data()).unwrap();
            let slot = slots.get_mut(index);
            match core::mem::replace(&mut slot.state, SlotState::Done(entry.result())) {
                SlotState::Waiting(waker) => wakers.extend(waker),
                SlotState::Abandoned => {
                    slots.remove(index);
                }
                SlotState::Done(_) => unreachable!(),
            }
        }
        wakers
    }

    fn submit(&self, fd: RawFd, offset: u64, len: usize) -> Result<usize> {
        let mut buffer = zero_filled_arc(len);
        let pointer = Arc::get_mut(&mut buffer).unwrap().as_mut_ptr();
        let index = {
            let mut slots = self.slots.lock().unwrap();
            let index = slots.insert(Slot {
                state: SlotState::Waiting(None),
                buffer,
            });
            let entry = opcode::Read::new(types::Fd(fd), pointer, len.try_into().unwrap())
                .offset(offset)
                .build()
                .user_data(index as u64);
            loop {
                // SAFETY: the submission queue is only accessed with the slots lock held. The
                // buffer the entry points to is owned by the slot until the read completes
                let pushed = unsafe { self.ring.submission_shared().push(&entry).is_ok() };
                if pushed {
                    break;
                }
                // Full: submitting frees its entries
                self.ring.submit().map_err(StorageError::Io)?;
            }
            index
        };
        // Outside the lock, so that submitters do not wait for each other's system calls
        if let Err(err) = self.ring.submit() {
            // The entry may have been submitted by another thread, so the slot must wait for its
            // completion
            self.abandon(index);
            return Err(StorageError::Io(err));
        }
        Ok(index)
    }

    // Takes the result of the read, or registers the waker to call when it completes
    fn poll_read(&self, index: usize, cx: &mut Context<'_>) -> Poll<(i32, Arc<[u8]>)> {
        let (result, wakers) = {
            let mut slots = self.slots.lock().unwrap();
            let wakers = self.drain(&mut slots);
            let slot = slots.get_mut(index);
            let result = match &mut slot.state {
                SlotState::Done(result) => {
                    let result = *result;
                    let slot = slots.remove(index);
                    Poll::Ready((result, slot.buffer))
                }
                SlotState::Waiting(waker) => {
                    match waker {
                        Some(waker) if waker.will_wake(cx.waker()) => {}
                        _ => *waker = Some(cx.waker().clone()),
                    }
                    Poll::Pending
                }
                SlotState::Abandoned => unreachable!(),
            };
            (result, wakers)
        };
        wakers.into_iter().for_each(Waker::wake);
        result
    }

    fn abandon(&self, index: usize) {
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(index);
        if matches!(slot.state, SlotState::Done(_)) {
            slots.remove(index);
        } else {
            slot.state = SlotState::Abandoned;
        }
    }
}

pub(crate) struct UringRead {
    file: Arc<CheckedBackend>,
    ring: &'static Ring,
    fd: RawFd,
    offset: u64,
    len: usize,
    // Set once the read has been submitted, until its result is taken
    slot: Option<usize>,
}

impl UringRead {
    // None if the backend has no file descriptor, or io_uring is unavailable
    pub(crate) fn new(file: &Arc<CheckedBackend>, offset: u64, len: usize) -> Option<Self> {
        Some(Self {
            fd: file.raw_fd()?,
            ring: Ring::get()?,
            file: file.clone(),
            offset,
            len,
            slot: None,
        })
    }
}

impl Future for UringRead {
    type Output = Result<Arc<[u8]>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let index = if let Some(index) = this.slot {
            index
        } else {
            this.file.check_failure_pub()?;
            let index = this.ring.submit(this.fd, this.offset, this.len)?;
            this.slot = Some(index);
            index
        };
        let Poll::Ready((result, mut buffer)) = this.ring.poll_read(index, cx) else {
            return Poll::Pending;
        };
        this.slot = None;
        if result < 0 {
            this.file.latch_io_failure();
            return Poll::Ready(Err(StorageError::Io(std::io::Error::from_raw_os_error(
                -result,
            ))));
        }
        let read = usize::try_from(result).unwrap();
        if read < this.len {
            // Rare for a regular file: finish on this thread
            let out = &mut Arc::get_mut(&mut buffer).unwrap()[read..];
            if let Err(err) = this.file.read_into(this.offset + read as u64, out) {
                return Poll::Ready(Err(err));
            }
        }
        Poll::Ready(Ok(buffer))
    }
}

impl Drop for UringRead {
    fn drop(&mut self) {
        if let Some(index) = self.slot {
            self.ring.abandon(index);
        }
    }
}
