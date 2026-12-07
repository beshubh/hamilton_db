//! A thread that writes back the dirty pages the buffer pool will evict
//! next, so that a miss finds a clean victim instead of writing one itself.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use crate::buffer::buffer_pool_manager::BufferPoolManager;

/// Frames at the cold end of the replacer the flusher keeps clean. Only
/// these are written: a page written while still in use is changed again,
/// and the first change after a write logs the whole page.
pub(crate) const COLD_WINDOW: usize = 1024;

/// Writes the flusher has queued at once, one per disk worker. They queue
/// as background writes, behind sessions' reads, and the log's syncs share
/// the disk with them.
pub(crate) const IN_FLIGHT: usize = 16;

/// How often the flusher looks at the cold end when nobody wakes it. It
/// skips the look if nothing was evicted since the last.
const POLL: Duration = Duration::from_millis(10);

/// How the buffer pool reaches its flusher: whether it runs, and a wake-up
/// for when a miss found the cold end dirty.
#[derive(Default)]
pub(crate) struct FlushSignal {
    running: AtomicBool,
    state: Mutex<SignalState>,
    wake: Condvar,
}

#[derive(Default)]
struct SignalState {
    woken: bool,
    stopping: bool,
}

impl FlushSignal {
    pub(crate) fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    pub(crate) fn wake(&self) {
        if self.is_running() {
            self.state.lock().woken = true;
            self.wake.notify_one();
        }
    }

    /// Waits for `wake` or `POLL`. Returns whether it was woken, or `None`
    /// once the flusher is stopping.
    fn wait(&self) -> Option<bool> {
        let mut state = self.state.lock();
        if !state.woken && !state.stopping {
            self.wake.wait_for(&mut state, POLL);
        }
        if state.stopping {
            return None;
        }
        Some(std::mem::take(&mut state.woken))
    }
}

/// The running flusher thread. Dropping it stops the thread.
pub(crate) struct Flusher {
    bpm: Arc<BufferPoolManager>,
    thread: Option<JoinHandle<()>>,
}

impl Flusher {
    pub(crate) fn start(bpm: Arc<BufferPoolManager>) -> Self {
        let signal = bpm.flush_signal();
        *signal.state.lock() = SignalState::default();
        signal.running.store(true, Ordering::Release);
        let thread = {
            let bpm = Arc::clone(&bpm);
            thread::Builder::new()
                .name("page-flusher".into())
                .spawn(move || run(&bpm))
                .expect("failed to start the page flusher")
        };
        Self {
            bpm,
            thread: Some(thread),
        }
    }
}

fn run(bpm: &BufferPoolManager) {
    let mut seen = bpm.stats().evictions;
    let mut cold = Vec::new();
    while let Some(woken) = bpm.flush_signal().wait() {
        let evictions = bpm.stats().evictions;
        if !woken && evictions == seen {
            continue;
        }
        seen = evictions;
        if let Err(e) = bpm.flush_cold_end(&mut cold) {
            eprintln!("hamilton: page flusher: {e}");
        }
    }
}

impl Drop for Flusher {
    fn drop(&mut self) {
        let signal = self.bpm.flush_signal();
        signal.running.store(false, Ordering::Release);
        signal.state.lock().stopping = true;
        signal.wake.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
