//! The disk scheduler's io_uring back end: one thread that keeps many page
//! writes in flight at once, instead of a thread per write.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use common::PageId;
use io_uring::{IoUring, opcode, types};
use parking_lot::Mutex;

use crate::disk::disk_manager::{DiskManager, PageWrite};
use crate::disk::disk_scheduler::{DiskRequest, Pending};
use crate::error::StorageError;
use crate::page::{IoPage, PAGE_SIZE, PageData};

/// Most writes in flight at once.
const DEPTH: usize = 128;

/// The completion that says `wake` was written.
const WOKEN: u64 = u64::MAX;

pub(crate) struct Ring {
    shared: Arc<Shared>,
    thread: Option<JoinHandle<()>>,
}

struct Shared {
    inbox: Mutex<Inbox>,
    /// An eventfd the ring waits on along with its writes.
    wake: File,
}

#[derive(Default)]
struct Inbox {
    pending: Pending,
    /// The thread is about to wait, and has to be woken to see more.
    asleep: bool,
}

impl Ring {
    /// Starts a ring writing to `fd`, the db file `disk_manager` owns. Fails
    /// if the kernel refuses a ring.
    pub(crate) fn start(disk_manager: Arc<DiskManager>, fd: RawFd) -> io::Result<Self> {
        let ring = IoUring::new(DEPTH as u32 * 2)?;
        // SAFETY: `eventfd` returns a new descriptor, which `File` then owns.
        let wake = unsafe {
            match libc::eventfd(0, libc::EFD_CLOEXEC) {
                -1 => return Err(io::Error::last_os_error()),
                fd => File::from_raw_fd(fd),
            }
        };
        let shared = Arc::new(Shared {
            inbox: Mutex::default(),
            wake,
        });
        let thread = {
            let shared = Arc::clone(&shared);
            thread::Builder::new()
                .name("disk-ring".into())
                .spawn(move || Writer::new(disk_manager, shared, ring, fd).run())?
        };
        Ok(Self {
            shared,
            thread: Some(thread),
        })
    }

    pub(crate) fn push(&self, request: DiskRequest, background: bool) {
        let mut inbox = self.shared.inbox.lock();
        inbox.pending.push(request, background);
        let wake = std::mem::take(&mut inbox.asleep);
        drop(inbox);
        if wake {
            self.shared.wake();
        }
    }
}

impl Shared {
    fn wake(&self) {
        // An eventfd write fails only if its counter is about to overflow,
        // and then the ring has a wake-up waiting already.
        let _ = (&self.wake).write_all(&1u64.to_ne_bytes());
    }
}

impl Drop for Ring {
    /// Lets the thread finish every queued request, then joins it.
    fn drop(&mut self) {
        self.shared.inbox.lock().pending.close();
        self.shared.wake();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct InFlight {
    write: PageWrite,
    /// The kernel reads from here until the write completes.
    data: PageData,
    done: std::sync::mpsc::Sender<crate::error::Result<()>>,
}

struct Writer {
    disk_manager: Arc<DiskManager>,
    shared: Arc<Shared>,
    ring: IoUring,
    fd: RawFd,
    in_flight: Vec<Option<InFlight>>,
    free: Vec<usize>,
    /// The pages with a write in flight, each with the requests for it that
    /// came after, which run in order once it is done.
    busy: HashMap<PageId, VecDeque<DiskRequest>>,
    /// Where the wake-up read puts the eventfd's counter.
    counter: Box<u64>,
    wake_armed: bool,
}

impl Writer {
    fn new(disk_manager: Arc<DiskManager>, shared: Arc<Shared>, ring: IoUring, fd: RawFd) -> Self {
        Self {
            disk_manager,
            shared,
            ring,
            fd,
            in_flight: (0..DEPTH).map(|_| None).collect(),
            free: (0..DEPTH).collect(),
            busy: HashMap::new(),
            counter: Box::new(0),
            wake_armed: false,
        }
    }

    fn run(mut self) {
        let mut intake = Vec::new();
        loop {
            let closed = {
                let mut inbox = self.shared.inbox.lock();
                inbox.asleep = false;
                while intake.len() < self.free.len() {
                    let Some(request) = inbox.pending.pop() else {
                        break;
                    };
                    intake.push(request);
                }
                // With no slot free, the next completion comes before any
                // new request matters.
                inbox.asleep = intake.is_empty() && !self.free.is_empty();
                inbox.pending.is_closed() && inbox.pending.is_empty()
            };
            let took = !intake.is_empty();
            for request in intake.drain(..) {
                self.start(request);
            }
            let idle = self.free.len() == DEPTH;
            if closed && idle && !took {
                // The wake-up read points into `self`, so it ends first.
                while self.wake_armed {
                    self.shared.wake();
                    self.submit(1);
                    self.reap();
                }
                return;
            }
            if !self.wake_armed {
                let counter: *mut u64 = &mut *self.counter;
                let read = opcode::Read::new(
                    types::Fd(self.shared.wake.as_raw_fd()),
                    counter.cast(),
                    size_of::<u64>() as u32,
                )
                .build()
                .user_data(WOKEN);
                // SAFETY: `counter` lives as long as the ring.
                unsafe { self.push_entry(&read) };
                self.wake_armed = true;
            }
            // Having taken requests, look for more before waiting.
            self.submit(usize::from(!took && !closed || closed && !idle));
            self.reap();
        }
    }

    /// Starts `request`, or queues it behind the write its page has in
    /// flight. There is a free slot unless the request is queued.
    fn start(&mut self, request: DiskRequest) {
        if let Some(later) = self.busy.get_mut(&request.page_id()) {
            later.push_back(request);
            return;
        }
        match request {
            DiskRequest::Read { page_id, done } => {
                let mut data = IoPage::zeroed();
                let result = self.disk_manager.read_page(page_id, &mut data);
                let _ = done.send(result.map(|()| data));
            }
            DiskRequest::Delete { page_id, done } => {
                self.disk_manager.delete_page(page_id);
                let _ = done.send(Ok(()));
            }
            DiskRequest::Write {
                page_id,
                data,
                done,
            } => {
                let write = match self.disk_manager.begin_write(page_id) {
                    Ok(write) => write,
                    Err(e) => {
                        let _ = done.send(Err(e));
                        return;
                    }
                };
                let slot = self.free.pop().expect("a write was taken without a slot");
                let entry =
                    opcode::Write::new(types::Fd(self.fd), data.0.as_ptr(), PAGE_SIZE as u32)
                        .offset(write.offset)
                        .build()
                        .user_data(slot as u64);
                self.in_flight[slot] = Some(InFlight { write, data, done });
                self.busy.insert(page_id, VecDeque::new());
                // SAFETY: the buffer is boxed in `in_flight` until the
                // completion is reaped, and `fd` is open as long as
                // `disk_manager`.
                unsafe { self.push_entry(&entry) };
            }
        }
    }

    /// # Safety
    /// What `entry` points at must live until its completion is reaped.
    unsafe fn push_entry(&mut self, entry: &io_uring::squeue::Entry) {
        // SAFETY: the caller's contract.
        while unsafe { self.ring.submission().push(entry) }.is_err() {
            self.submit(0);
        }
    }

    fn submit(&mut self, wait_for: usize) {
        loop {
            match self.ring.submit_and_wait(wait_for) {
                Ok(_) => return,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                // The kernel may still be using the buffers of writes in
                // flight, so neither dropping them nor going on is safe.
                Err(e) => {
                    eprintln!("hamilton: fatal: io_uring submit failed: {e}");
                    std::process::abort();
                }
            }
        }
    }

    fn reap(&mut self) {
        loop {
            let Some(completion) = self.ring.completion().next() else {
                return;
            };
            if completion.user_data() == WOKEN {
                self.wake_armed = false;
                continue;
            }
            self.finish(completion.user_data() as usize, completion.result());
        }
    }

    fn finish(&mut self, slot: usize, result: i32) {
        let InFlight { write, data, done } = self.in_flight[slot]
            .take()
            .expect("a completion for no write");
        self.free.push(slot);
        let written = match usize::try_from(result) {
            Ok(PAGE_SIZE) => Ok(()),
            // A short write: write the page again, the ordinary way.
            Ok(_) => self.disk_manager.rewrite(&write, &data),
            Err(_) => Err(StorageError::Io(io::Error::from_raw_os_error(-result))),
        };
        let page_id = write.page_id;
        self.disk_manager.finish_write(write, written.is_ok());
        let _ = done.send(written);

        let mut later = self.busy.remove(&page_id).expect("the page was busy");
        while let Some(request) = later.pop_front() {
            self.start(request);
            // A write is in flight again, and the rest wait behind it.
            if let Some(queue) = self.busy.get_mut(&page_id) {
                queue.append(&mut later);
            }
        }
    }
}
