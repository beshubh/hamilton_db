use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};

use common::PageId;
use parking_lot::{Condvar, Mutex};

use crate::disk::disk_manager::DiskManager;
#[cfg(target_os = "linux")]
use crate::disk::ring::Ring;
use crate::error::{Result, StorageError};
use crate::page::{IoPage, PageData};

/// A unit of work for the background worker. Each request carries the sending
/// half of a one-shot channel that the worker uses to report the result.
pub(crate) enum DiskRequest {
    Read {
        page_id: PageId,
        done: Sender<Result<PageData>>,
    },
    Write {
        page_id: PageId,
        data: PageData,
        done: Sender<Result<()>>,
    },
    Delete {
        page_id: PageId,
        done: Sender<Result<()>>,
    },
}

impl DiskRequest {
    pub(crate) fn page_id(&self) -> PageId {
        match self {
            Self::Read { page_id, .. }
            | Self::Write { page_id, .. }
            | Self::Delete { page_id, .. } => *page_id,
        }
    }
}

/// Handle to the result of a scheduled request.
#[must_use = "a DiskFuture does nothing unless you `wait` on it"]
pub struct DiskFuture<T> {
    rx: Receiver<Result<T>>,
}

impl<T> DiskFuture<T> {
    /// Blocks until the worker has finished the request.
    pub fn wait(self) -> Result<T> {
        self.rx
            .recv()
            .unwrap_or(Err(StorageError::DiskSchedulerShutDown))
    }
}

/// Number of workers a `DiskScheduler` starts with `new`. Each waits for one
/// I/O at a time, and with direct I/O a write waits for the disk, so this
/// many writes are all a checkpoint has in flight.
pub const DEFAULT_NUM_WORKERS: usize = 16;

/// Runs disk I/O on background threads so callers such as the buffer pool can
/// queue a request and wait on it without holding their own locks.
///
/// Each worker has its own queue, and a page's requests always go to queue
/// `page_id % num_workers`. So requests for one page run one at a time in the
/// order they were scheduled: a read always sees an earlier write to the
/// same page, and a delete cannot overtake one. Requests for pages on
/// different queues run in parallel, in no set order.
///
/// The exception is a background write (`write_page_in_background`), which
/// lets up to `URGENT_FIRST` other requests on its queue go first, even later
/// ones, so that a thread waiting for a read is seldom held up by writes
/// nobody waits for urgently. While one is queued its page may have no other
/// request but a write of the same bytes.
///
/// Over a file opened for io_uring (`IoUringFs`), one ring thread takes the
/// place of the workers and keeps the same order for each page.
pub struct DiskScheduler {
    queues: Vec<Arc<Queue>>,
    workers: Vec<JoinHandle<()>>,
    #[cfg(target_os = "linux")]
    ring: Option<Ring>,
}

#[derive(Default)]
struct Queue {
    pending: Mutex<Pending>,
    ready: Condvar,
}

/// Urgent requests a worker runs before a waiting background write. Not
/// more: a background write holds its page's latch, and the checkpoint waits
/// for it.
const URGENT_FIRST: usize = 4;

/// The requests of one queue, in the order they should run.
#[derive(Default)]
pub(crate) struct Pending {
    urgent: VecDeque<DiskRequest>,
    background: VecDeque<DiskRequest>,
    /// Urgent requests run since a background write was queued or run.
    overtaken: usize,
    closed: bool,
}

impl Pending {
    pub(crate) fn push(&mut self, request: DiskRequest, background: bool) {
        if background {
            self.background.push_back(request);
        } else {
            self.urgent.push_back(request);
        }
    }

    pub(crate) fn pop(&mut self) -> Option<DiskRequest> {
        let background_due = self.overtaken >= URGENT_FIRST || self.urgent.is_empty();
        if background_due && let Some(request) = self.background.pop_front() {
            self.overtaken = 0;
            return Some(request);
        }
        let request = self.urgent.pop_front()?;
        if !self.background.is_empty() {
            self.overtaken += 1;
        }
        Some(request)
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.urgent.is_empty() && self.background.is_empty()
    }
}

impl Queue {
    fn push(&self, request: DiskRequest, background: bool) {
        self.pending.lock().push(request, background);
        self.ready.notify_one();
    }

    /// The next request, or `None` once the queue is closed and empty.
    fn pop(&self) -> Option<DiskRequest> {
        let mut pending = self.pending.lock();
        loop {
            if let Some(request) = pending.pop() {
                return Some(request);
            }
            if pending.is_closed() {
                return None;
            }
            self.ready.wait(&mut pending);
        }
    }

    fn close(&self) {
        self.pending.lock().close();
        self.ready.notify_one();
    }
}

impl DiskScheduler {
    pub fn new(disk_manager: Arc<DiskManager>) -> Self {
        #[cfg(target_os = "linux")]
        if let Some(fd) = disk_manager.ring_fd() {
            match Ring::start(Arc::clone(&disk_manager), fd) {
                Ok(ring) => {
                    return Self {
                        queues: Vec::new(),
                        workers: Vec::new(),
                        ring: Some(ring),
                    };
                }
                Err(e) => eprintln!("hamilton: no io_uring, using disk worker threads: {e}"),
            }
        }
        Self::with_workers(disk_manager, DEFAULT_NUM_WORKERS)
    }

    /// Whether this runs on an io_uring.
    pub(crate) fn has_ring(&self) -> bool {
        #[cfg(target_os = "linux")]
        return self.ring.is_some();
        #[cfg(not(target_os = "linux"))]
        false
    }

    /// # Panics
    /// If `num_workers` is 0.
    pub fn with_workers(disk_manager: Arc<DiskManager>, num_workers: usize) -> Self {
        assert!(
            num_workers > 0,
            "a disk scheduler needs at least one worker"
        );
        let (queues, workers) = (0..num_workers)
            .map(|i| {
                let queue = Arc::new(Queue::default());
                let disk_manager = Arc::clone(&disk_manager);
                let worker = {
                    let queue = Arc::clone(&queue);
                    thread::Builder::new()
                        .name(format!("disk-scheduler-{i}"))
                        .spawn(move || run_worker(&disk_manager, &queue))
                        .expect("failed to spawn disk scheduler thread")
                };
                (queue, worker)
            })
            .unzip();
        Self {
            queues,
            workers,
            #[cfg(target_os = "linux")]
            ring: None,
        }
    }

    /// Queues a read of `page_id`. The future yields the page contents.
    pub fn read_page(&self, page_id: PageId) -> DiskFuture<PageData> {
        self.schedule(page_id, false, |done| DiskRequest::Read { page_id, done })
    }

    /// Queues a write of `data` to `page_id`.
    pub fn write_page(&self, page_id: PageId, data: PageData) -> DiskFuture<()> {
        self.schedule(page_id, false, |done| DiskRequest::Write {
            page_id,
            data,
            done,
        })
    }

    /// `write_page`, but behind every other request on its queue, even later
    /// ones. See the type's docs for what that asks of the caller.
    pub fn write_page_in_background(&self, page_id: PageId, data: PageData) -> DiskFuture<()> {
        self.schedule(page_id, true, |done| DiskRequest::Write {
            page_id,
            data,
            done,
        })
    }

    /// Queues freeing `page_id` on disk. Goes through the page's queue so it
    /// cannot overtake an earlier write to the same page.
    pub fn deallocate_page(&self, page_id: PageId) -> DiskFuture<()> {
        self.schedule(page_id, false, |done| DiskRequest::Delete { page_id, done })
    }

    fn schedule<T>(
        &self,
        page_id: PageId,
        background: bool,
        make: impl FnOnce(Sender<Result<T>>) -> DiskRequest,
    ) -> DiskFuture<T> {
        let (done, rx) = mpsc::channel();
        #[cfg(target_os = "linux")]
        if let Some(ring) = &self.ring {
            ring.push(make(done), background);
            return DiskFuture { rx };
        }
        let queue = page_id.rem_euclid(self.queues.len() as PageId) as usize;
        // If the worker has died, `done` is dropped with the request and
        // `wait` reports the error.
        self.queues[queue].push(make(done), background);
        DiskFuture { rx }
    }
}

impl Drop for DiskScheduler {
    /// Lets the workers finish every queued request, then joins them.
    fn drop(&mut self) {
        for queue in &self.queues {
            queue.close();
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

fn run_worker(disk_manager: &DiskManager, queue: &Queue) {
    while let Some(request) = queue.pop() {
        // The caller may have dropped its future; that is not an error.
        match request {
            DiskRequest::Read { page_id, done } => {
                let mut data = IoPage::zeroed();
                let result = disk_manager.read_page(page_id, &mut data).map(|()| data);
                let _ = done.send(result);
            }
            DiskRequest::Write {
                page_id,
                data,
                done,
            } => {
                let _ = done.send(disk_manager.write_page(page_id, &data));
            }
            DiskRequest::Delete { page_id, done } => {
                disk_manager.delete_page(page_id);
                let _ = done.send(Ok(()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::PAGE_SIZE;
    use crate::test_util::{stall_io, within_timeout};
    use common::INVALID_PAGE_ID;
    use tempfile::TempDir;

    fn setup() -> (TempDir, Arc<DiskManager>, DiskScheduler) {
        let dir = TempDir::new().unwrap();
        let dm = Arc::new(DiskManager::new(dir.path().join("test.db")).unwrap());
        let scheduler = DiskScheduler::new(Arc::clone(&dm));
        (dir, dm, scheduler)
    }

    fn page_filled(byte: u8) -> PageData {
        Box::new(IoPage([byte; PAGE_SIZE]))
    }

    #[test]
    fn write_then_read() {
        let (_dir, _dm, scheduler) = setup();
        let mut data = page_filled(0);
        data[..5].copy_from_slice(b"hello");

        scheduler.write_page(0, data.clone()).wait().unwrap();
        let read = scheduler.read_page(0).wait().unwrap();
        assert_eq!(read, data);
    }

    #[test]
    fn requests_run_in_order() {
        let (_dir, _dm, scheduler) = setup();
        // Queue everything before waiting on anything.
        let w1 = scheduler.write_page(1, page_filled(1));
        let w2 = scheduler.write_page(1, page_filled(2));
        let r = scheduler.read_page(1);

        w1.wait().unwrap();
        w2.wait().unwrap();
        assert_eq!(r.wait().unwrap(), page_filled(2));
    }

    #[test]
    fn deallocate_after_write_frees_slot() {
        let (_dir, dm, scheduler) = setup();
        let w = scheduler.write_page(3, page_filled(3));
        let d = scheduler.deallocate_page(3);
        w.wait().unwrap();
        d.wait().unwrap();
        assert_eq!(dm.num_writes(), 1);
        assert_eq!(dm.num_deletes(), 1);
    }

    #[test]
    fn errors_are_reported() {
        let (_dir, _dm, scheduler) = setup();
        let err = scheduler.read_page(INVALID_PAGE_ID).wait().unwrap_err();
        assert!(matches!(err, StorageError::InvalidPageId(INVALID_PAGE_ID)));
    }

    #[test]
    fn drop_finishes_pending_requests() {
        let (_dir, dm, scheduler) = setup();
        for i in 0..32 {
            // Futures dropped on purpose: the work must still happen.
            let _ = scheduler.write_page(i, page_filled(i as u8));
        }
        drop(scheduler);

        assert_eq!(dm.num_writes(), 32);
        let mut buf = IoPage::zeroed();
        dm.read_page(31, &mut buf).unwrap();
        assert_eq!(buf, page_filled(31));
    }

    #[test]
    fn shared_across_threads() {
        let (_dir, _dm, scheduler) = setup();
        let scheduler = Arc::new(scheduler);
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let scheduler = Arc::clone(&scheduler);
                thread::spawn(move || {
                    for i in 0..10 {
                        let id = t * 10 + i;
                        scheduler
                            .write_page(id, page_filled(id as u8))
                            .wait()
                            .unwrap();
                        let read = scheduler.read_page(id).wait().unwrap();
                        assert_eq!(read, page_filled(id as u8));
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn pages_on_different_queues_run_in_parallel() {
        let dir = TempDir::new().unwrap();
        let dm = Arc::new(DiskManager::new(dir.path().join("test.db")).unwrap());
        let scheduler = Arc::new(DiskScheduler::with_workers(Arc::clone(&dm), 2));
        // Pages 0 and 1 go to different queues; 0 and 2 share one.
        for id in 0..3 {
            scheduler
                .write_page(id, page_filled(id as u8))
                .wait()
                .unwrap();
        }

        let stall = stall_io(&dm, 0);
        let stalled = scheduler.read_page(0);
        let same_queue = scheduler.read_page(2);
        stall.wait_started();

        let other = Arc::clone(&scheduler);
        within_timeout(move || assert_eq!(other.read_page(1).wait().unwrap(), page_filled(1)));
        drop(stall);
        assert_eq!(stalled.wait().unwrap(), page_filled(0));
        assert_eq!(same_queue.wait().unwrap(), page_filled(2));
    }

    #[test]
    fn background_writes_wait_for_other_requests() {
        let dir = TempDir::new().unwrap();
        let dm = Arc::new(DiskManager::new(dir.path().join("test.db")).unwrap());
        let scheduler = DiskScheduler::with_workers(Arc::clone(&dm), 1);
        scheduler.write_page(0, page_filled(0)).wait().unwrap();
        scheduler.write_page(1, page_filled(1)).wait().unwrap();

        let stall = stall_io(&dm, 0);
        let stalled = scheduler.read_page(0);
        stall.wait_started();
        let background = scheduler.write_page_in_background(1, page_filled(2));
        let read = scheduler.read_page(1);
        drop(stall);
        stalled.wait().unwrap();
        assert_eq!(read.wait().unwrap(), page_filled(1));
        background.wait().unwrap();
        assert_eq!(scheduler.read_page(1).wait().unwrap(), page_filled(2));
    }

    #[test]
    fn requests_for_one_page_stay_in_order_across_workers() {
        let (_dir, _dm, scheduler) = setup();
        let mut reads = Vec::new();
        for round in 0..20u8 {
            for id in 0..8 {
                let _ = scheduler.write_page(id, page_filled(round + id as u8));
                reads.push((id, round, scheduler.read_page(id)));
            }
        }
        for (id, round, read) in reads {
            assert_eq!(read.wait().unwrap(), page_filled(round + id as u8));
        }
    }
}
