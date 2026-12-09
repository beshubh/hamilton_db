pub mod arc_replacer;
pub mod buffer_pool_manager;
pub(crate) mod flusher;
pub mod replacer;
pub mod traced_buffer_pool_manager;

use parking_lot::{Mutex, MutexGuard};

/// `lock`, but tries for a while before it sleeps. For the locks every page
/// access takes: they are held for well under the time a sleep and wake-up
/// take.
pub(crate) fn lock_spinning<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    const TRIES: u32 = 100;
    for _ in 0..TRIES {
        if let Some(guard) = mutex.try_lock() {
            return guard;
        }
        std::hint::spin_loop();
    }
    mutex.lock()
}
