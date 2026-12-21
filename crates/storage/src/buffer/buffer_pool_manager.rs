use crate::{
    buffer::arc_replacer::AccessType,
    disk::{disk_manager::DiskManager, disk_scheduler::DiskScheduler},
    error::{Result, StorageError},
    page::{
        PageBuf, TEMP_PAGE_BASE,
        page_guard::{PendingFlush, ReadPageGuard, TempPageGuard, WritePageGuard, flush_page},
        page_header::{set_page_lsn, verify_checksum},
    },
    sweep::SweepState,
    wal::{
        checkpoint::{self, Checkpoints},
        log::Log,
        mtr::{Logged, Mtr},
        record::PageRedo,
    },
};
use common::hash::IntKeys;
use common::{FrameId, INVALID_LSN, INVALID_PAGE_ID, Lsn, PageId};
use parking_lot::{ArcRwLockReadGuard, ArcRwLockWriteGuard, Mutex, RawRwLock, RwLock};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI32, AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
};

/// Frames in a buffer pool whose user doesn't choose: 64 MB of pages. The
/// pool is allocated up front, so this is what it costs even when the
/// database is smaller.
pub const DEFAULT_POOL_SIZE: usize = 16_384;

const PAGE_TABLE_SHARDS: usize = 256;
const MAX_USAGE: u8 = 5;

#[repr(align(128))]
struct CachePadded<T>(T);

type PageTableShard = CachePadded<RwLock<HashMap<PageId, FrameId, IntKeys>>>;

pub type FrameReadLatch = ArcRwLockReadGuard<RawRwLock, PageBuf>;
pub type FrameWriteLatch = ArcRwLockWriteGuard<RawRwLock, PageBuf>;

/// One slot of the buffer pool. Frames are shared as `Arc<FrameHeader>`, so
/// everything that changes is either behind the latch (the data) or atomic.
pub struct FrameHeader {
    frame_id: FrameId,
    /// The frame's read/write latch together with the data it protects. It is
    /// in its own `Arc` so page guards can own the lock guard.
    data: Arc<RwLock<PageBuf>>,
    pin_count: AtomicUsize,
    is_dirty: AtomicBool,
    /// The first record that changed the page since it was last written, or
    /// `INVALID_LSN` if none did. Changes only under the frame latch: set
    /// write-latched by the log append, cleared read-latched once the write,
    /// and with it a first write's `finish_first_write`, is done.
    rec_lsn: AtomicU64,
    /// Page currently stored in the frame, or `INVALID_PAGE_ID` if empty.
    page_id: AtomicI32,
    usage_count: AtomicU8,
    /// Set if a failed load left waiters holding pins; CLOCK-sweep reclaims
    /// the frame once `pin_count` hits 0.
    orphaned: AtomicBool,
}

impl FrameHeader {
    pub fn new(frame_id: FrameId) -> Self {
        Self::with_data(frame_id, Arc::new(RwLock::new(PageBuf::zeroed())))
    }

    fn with_data(frame_id: FrameId, data: Arc<RwLock<PageBuf>>) -> Self {
        Self {
            frame_id,
            data,
            pin_count: AtomicUsize::new(0),
            is_dirty: AtomicBool::new(false),
            rec_lsn: AtomicU64::new(INVALID_LSN),
            page_id: AtomicI32::new(INVALID_PAGE_ID),
            usage_count: AtomicU8::new(0),
            orphaned: AtomicBool::new(false),
        }
    }

    pub fn frame_id(&self) -> FrameId {
        self.frame_id
    }

    pub fn page_id(&self) -> Option<PageId> {
        let page_id = self.page_id.load(Ordering::Acquire);
        (page_id != INVALID_PAGE_ID).then_some(page_id)
    }

    pub fn set_page_id(&self, page_id: Option<PageId>) {
        self.page_id
            .store(page_id.unwrap_or(INVALID_PAGE_ID), Ordering::Release);
    }

    pub fn pin_count(&self) -> usize {
        self.pin_count.load(Ordering::Acquire)
    }

    /// Increments the pin count and returns the new value.
    pub fn pin(&self) -> usize {
        self.pin_count.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Decrements the pin count and returns the new value, or `None` if the
    /// frame was not pinned.
    pub fn unpin(&self) -> Option<usize> {
        self.pin_count
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |c| c.checked_sub(1))
            .ok()
            .map(|prev| prev - 1)
    }

    pub fn is_dirty(&self) -> bool {
        self.is_dirty.load(Ordering::Acquire)
    }

    pub(crate) fn mark_dirty(&self) {
        self.is_dirty.store(true, Ordering::Release);
    }

    /// Marks the page as matching its copy on disk, once a write is done.
    pub(crate) fn mark_clean(&self) {
        self.is_dirty.store(false, Ordering::Release);
        self.rec_lsn.store(INVALID_LSN, Ordering::Release);
    }

    pub fn rec_lsn(&self) -> Lsn {
        self.rec_lsn.load(Ordering::Acquire)
    }

    /// Records that the record at `lsn` changed the page, unless an earlier
    /// one did since it was last written.
    pub(crate) fn set_rec_lsn_if_clean(&self, lsn: Lsn) {
        if self.rec_lsn() == INVALID_LSN {
            self.rec_lsn.store(lsn, Ordering::Release);
        }
    }

    /// Takes the frame latch in shared mode. The returned guard keeps the data
    /// alive on its own, so it can be stored in a page guard.
    pub fn get_data(&self) -> FrameReadLatch {
        self.data.read_arc()
    }

    /// Takes the frame latch in exclusive mode. This does not mark the frame
    /// dirty; callers that change the data should call `mark_dirty`.
    pub fn get_data_mut(&self) -> FrameWriteLatch {
        self.data.write_arc()
    }

    pub fn try_get_data(&self) -> Option<FrameReadLatch> {
        self.data.try_read_arc()
    }

    pub fn try_get_data_mut(&self) -> Option<FrameWriteLatch> {
        self.data.try_write_arc()
    }

    /// Records an access for CLOCK-sweep. Scans cap at 1 so they cannot push
    /// hot pages out, and hot pages at `MAX_USAGE` skip the atomic store.
    pub(crate) fn touch(&self, access_type: AccessType) {
        let u = self.usage_count.load(Ordering::Relaxed);
        match access_type {
            AccessType::Scan => {
                if u == 0 {
                    self.usage_count.store(1, Ordering::Relaxed);
                }
            }
            _ => {
                if u < MAX_USAGE {
                    self.usage_count.store(u + 1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Zeroes the data and clears all metadata so the frame can be reused.
    /// Waits for the write latch, so no guard can be looking at the data.
    pub fn reset(&self) {
        let mut data = self.data.write();
        data.fill(0);
        self.pin_count.store(0, Ordering::Release);
        self.is_dirty.store(false, Ordering::Release);
        self.rec_lsn.store(INVALID_LSN, Ordering::Release);
        self.page_id.store(INVALID_PAGE_ID, Ordering::Release);
        self.usage_count.store(0, Ordering::Release);
        self.orphaned.store(false, Ordering::Release);
    }
}

/// Caches disk pages in a fixed number of in-memory frames.
///
/// Lock order is `evict_lock` -> one `page_table` shard -> `free_frames` ->
/// frame latch (only on an exclusively-owned frame). None of the pool locks
/// are held during disk I/O; page guards release their frame latch before
/// unpinning.
///
/// A durable page changes only through an `Mtr` (see `mtr`), and reaches
/// disk only once the log is durable up to its LSN. Temporary pages, from
/// `new_temp_page` on, are changed through `write_temp_page` and never logged.
pub struct BufferPoolManager {
    num_frames: usize,
    next_page_id: AtomicI32,
    next_temp_page_id: AtomicI32,
    frames: Vec<Arc<FrameHeader>>,
    page_table: Box<[PageTableShard; PAGE_TABLE_SHARDS]>,
    free_frames: Mutex<VecDeque<FrameId>>,
    /// Serializes CLOCK-sweep victim selection and owns the clock hand.
    evict_lock: Mutex<usize>,
    disk_scheduler: Arc<DiskScheduler>,
    /// Asked directly whether a page was ever written. One that was not
    /// reads as zeros and has nothing on disk to free, so neither needs a
    /// trip through the scheduler. Writes are waited for with the page in
    /// the page table, so none is in flight for a page being loaded or
    /// deleted.
    disk_manager: Arc<DiskManager>,
    log: Arc<Log>,
    checkpoints: Checkpoints,
    sweep: Arc<SweepState>,
}

impl BufferPoolManager {
    /// A pool over `disk_manager` and `log`, whose page ids continue after
    /// the highest page in the db file. Recovery (`storage::open`) raises
    /// that past every page the log names before anything else runs.
    pub(crate) fn new(num_frames: usize, disk_manager: Arc<DiskManager>, log: Log) -> Self {
        // Pages first, so the headers end up side by side rather than one
        // per page: checkpoints walk every header.
        let pages: Vec<_> = (0..num_frames)
            .map(|_| Arc::new(RwLock::new(PageBuf::zeroed())))
            .collect();
        let frames = pages
            .into_iter()
            .enumerate()
            .map(|(i, data)| Arc::new(FrameHeader::with_data(i as FrameId, data)))
            .collect();
        let page_table: Box<[PageTableShard; PAGE_TABLE_SHARDS]> = (0..PAGE_TABLE_SHARDS)
            .map(|_| CachePadded(RwLock::new(HashMap::default())))
            .collect::<Vec<_>>()
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("exact shard count");
        let next_page_id = disk_manager.next_page_id();
        Self {
            num_frames,
            next_page_id: AtomicI32::new(next_page_id),
            next_temp_page_id: AtomicI32::new(TEMP_PAGE_BASE),
            frames,
            page_table,
            free_frames: Mutex::new((0..num_frames as FrameId).collect()),
            evict_lock: Mutex::new(0),
            disk_scheduler: Arc::new(DiskScheduler::new(Arc::clone(&disk_manager))),
            disk_manager,
            log: Arc::new(log),
            checkpoints: Checkpoints::default(),
            sweep: Arc::new(SweepState::default()),
        }
    }

    /// Opens a mini-transaction, through which durable pages change.
    pub fn mtr<'a>(&'a self, by: Logged<'a>) -> Mtr<'a> {
        Mtr::new(self, by)
    }

    pub fn log(&self) -> &Arc<Log> {
        &self.log
    }

    pub fn disk_manager(&self) -> &Arc<DiskManager> {
        &self.disk_manager
    }

    /// Takes a sharp checkpoint: writes every dirty page, then saves the
    /// page directory and the checkpoint in the `.meta` file, so that a
    /// restart has next to nothing to redo (`wal::checkpoint`).
    pub fn checkpoint(&self) -> Result<()> {
        checkpoint::sharp(self).map(drop)
    }

    pub(crate) fn checkpoints(&self) -> &Checkpoints {
        &self.checkpoints
    }

    /// What the next startup sweep must look at; see `crate::sweep`.
    pub fn sweep(&self) -> &Arc<SweepState> {
        &self.sweep
    }

    /// The page id `new_page` hands out next.
    pub(crate) fn next_page_id(&self) -> PageId {
        self.next_page_id.load(Ordering::Acquire)
    }

    /// Makes `new_page` hand out ids from `page_id` on, unless it already
    /// does from a higher one.
    pub(crate) fn raise_next_page_id(&self, page_id: PageId) {
        self.next_page_id.fetch_max(page_id, Ordering::AcqRel);
    }

    /// Number of frames in the pool.
    pub fn size(&self) -> usize {
        self.num_frames
    }

    /// Allocates a new page id. Space on disk is allocated lazily by the disk
    /// manager, and the page is only brought into memory when first accessed.
    pub fn new_page(&self) -> PageId {
        let page_id = self.next_page_id.fetch_add(1, Ordering::AcqRel);
        assert!(page_id < TEMP_PAGE_BASE, "out of page ids");
        page_id
    }

    /// Allocates a temporary page id, for `write_temp_page`.
    pub fn new_temp_page(&self) -> PageId {
        self.next_temp_page_id.fetch_add(1, Ordering::AcqRel)
    }

    /// Returns an exclusive guard on a temporary page, through which it
    /// changes unlogged. Fails with `InvalidPageId` for a durable page.
    pub fn write_temp_page(&self, page_id: PageId) -> Result<TempPageGuard> {
        if page_id < TEMP_PAGE_BASE {
            return Err(StorageError::InvalidPageId(page_id));
        }
        Ok(TempPageGuard::new(
            self.checked_write_page(page_id, AccessType::Unknown)?,
        ))
    }

    /// Frees a temporary page, in memory and on disk. Fails with
    /// `PagePinned` if a guard holds the page, and with `InvalidPageId` for a
    /// durable page, which only an `Mtr` frees.
    pub fn delete_page(&self, page_id: PageId) -> Result<()> {
        if page_id < TEMP_PAGE_BASE {
            return Err(StorageError::InvalidPageId(page_id));
        }
        self.discard_page(page_id)
    }

    /// Removes a page from the buffer pool and frees it on disk. Fails with
    /// `PagePinned` if a guard holds the page. A page that is not in memory is
    /// still freed on disk, and one freed already is ignored.
    pub(crate) fn discard_page(&self, page_id: PageId) -> Result<()> {
        // A page nobody holds any more holds no garbage either.
        self.sweep.unflag(page_id);
        let freed = {
            let mut shard = self.shard(page_id).write();
            if let Some(&frame_id) = shard.get(&page_id) {
                let frame = self.frame(frame_id);
                if frame.page_id() == Some(page_id) {
                    if frame.pin_count() > 0 {
                        return Err(StorageError::PagePinned(page_id));
                    }
                    shard.remove(&page_id);
                    frame.pin();
                    frame.set_page_id(None);
                    Some(frame_id)
                } else {
                    shard.remove(&page_id);
                    None
                }
            } else {
                None
            }
        };
        if let Some(frame_id) = freed {
            self.frame(frame_id).reset();
            self.free_frames.lock().push_back(frame_id);
        }
        if !self.disk_manager.has_page(page_id) {
            return Ok(());
        }
        self.disk_scheduler.deallocate_page(page_id).wait()
    }

    /// Returns a shared guard on the page, bringing it into memory if needed.
    /// Fails with `NoFreeFrame` if every frame is pinned, or `InvalidPageId`
    /// if the page id was never allocated.
    pub fn checked_read_page(
        &self,
        page_id: PageId,
        access_type: AccessType,
    ) -> Result<ReadPageGuard> {
        loop {
            let frame = self.pin_page(page_id, access_type, Load::Read)?;
            let guard = ReadPageGuard::new(page_id, Arc::clone(&frame));
            // The load we waited on failed and left the frame empty; dropping
            // the guard unpins it, and the next try reads the page itself.
            if frame.page_id() == Some(page_id) {
                return Ok(guard);
            }
        }
    }

    /// Returns an exclusive guard on the page, bringing it into memory if
    /// needed. Fails with `NoFreeFrame` if every frame is pinned, or
    /// `InvalidPageId` if the page id was never allocated.
    pub(crate) fn checked_write_page(
        &self,
        page_id: PageId,
        access_type: AccessType,
    ) -> Result<WritePageGuard> {
        loop {
            let frame = self.pin_page(page_id, access_type, Load::Read)?;
            let guard = WritePageGuard::new(page_id, Arc::clone(&frame));
            // See `checked_read_page`.
            if frame.page_id() == Some(page_id) {
                return Ok(guard);
            }
        }
    }

    /// Makes `redo`, the change the record at `lsn` made to the page. A
    /// change that replaces the page never reads its copy on disk, which may
    /// be torn, missing or stale. Ops are made on the page as redo's earlier
    /// records of it left it, which may have been written meanwhile.
    pub(crate) fn redo(&self, page_id: PageId, redo: PageRedo<'_>, lsn: Lsn) -> Result<()> {
        let load = if redo.replaces_page() {
            Load::Zeroed
        } else {
            Load::Read
        };
        let frame = self.pin_page(page_id, AccessType::Unknown, load)?;
        let mut guard = WritePageGuard::new(page_id, Arc::clone(&frame));
        let data = guard.data_mut_for_mtr();
        match redo {
            PageRedo::Image(image) => data.copy_from_slice(image),
            PageRedo::Ops(ops) => ops.apply(data).map_err(|e| {
                StorageError::CorruptLog(format!(
                    "cannot redo the record at {lsn} on page {page_id}: {e}"
                ))
            })?,
        }
        set_page_lsn(data, lsn);
        // Exactly what the page holds after this record, so a flag the last
        // checkpoint saved for a page a reclaim has since cleaned up comes
        // off again, and one it never saved goes on.
        match crate::wal::mtr::holds_a_deleted_tuple(data) {
            true => self.sweep.flag(page_id),
            false => self.sweep.unflag(page_id),
        }
        guard.frame().set_rec_lsn_if_clean(lsn);
        Ok(())
    }

    /// Like `checked_read_page`, for callers that know the page can be loaded.
    ///
    /// # Panics
    /// If no frame is available, the page id is invalid, or the read fails.
    pub fn read_page(&self, page_id: PageId, access_type: AccessType) -> ReadPageGuard {
        self.checked_read_page(page_id, access_type)
            .unwrap_or_else(|e| panic!("cannot fetch page {page_id}: {e}"))
    }

    /// Writes the page to disk if it is in memory and dirty, then marks it
    /// clean. Takes the page's latch in shared mode, so it waits for any
    /// writer to finish. Returns `false` if the page is not in memory.
    pub fn flush_page(&self, page_id: PageId) -> Result<bool> {
        Ok(self.flush_in_memory(page_id)?.is_some())
    }

    /// `flush_page`, but returns whether the page was dirty, and so written,
    /// or `None` if it is not in memory.
    fn flush_in_memory(&self, page_id: PageId) -> Result<Option<bool>> {
        let Some(frame) = self.pin_for_flush(page_id) else {
            return Ok(None);
        };
        let guard = ReadPageGuard::new(page_id, Arc::clone(&frame));
        // The page was still loading and its read failed.
        if frame.page_id() != Some(page_id) {
            return Ok(None);
        }
        guard.flush(&self.disk_scheduler, &self.log).map(Some)
    }

    /// Flushes every page currently in memory and returns how many it wrote.
    /// Pages evicted while this runs were already written back by the
    /// eviction.
    pub fn flush_all_pages(&self) -> Result<usize> {
        let mut page_ids = Vec::new();
        for shard in self.page_table.iter() {
            page_ids.extend(shard.0.read().keys().copied());
        }
        self.flush_pages(&page_ids)
    }

    /// Flushes every page whose first change since it was last written is
    /// older than the record at `lsn`, and returns how many it wrote.
    pub(crate) fn flush_older_than(&self, lsn: Lsn) -> Result<usize> {
        let page_ids: Vec<PageId> = self
            .dirty_pages()
            .into_iter()
            .filter(|&(_, rec_lsn)| rec_lsn < lsn)
            .map(|(page_id, _)| page_id)
            .collect();
        self.flush_pages(&page_ids)
    }

    /// The durable pages in memory with changes not yet written, each with
    /// its `rec_lsn`. Read without latches, so it can race a page being
    /// written or evicted, but never misses a page whose change is older
    /// than the call and whose write had not finished by then.
    pub(crate) fn dirty_pages(&self) -> Vec<(PageId, Lsn)> {
        self.frames
            .iter()
            .filter_map(|frame| {
                let page_id = frame.page_id()?;
                let rec_lsn = frame.rec_lsn();
                (rec_lsn != INVALID_LSN).then_some((page_id, rec_lsn))
            })
            .collect()
    }

    /// Writes the dirty pages among `page_ids` in batches, with every write
    /// in a batch queued before waiting on any, so the disk scheduler's
    /// workers run them in parallel. Returns how many it wrote.
    fn flush_pages(&self, page_ids: &[PageId]) -> Result<usize> {
        // Each batch keeps its pages pinned, so a small pool flushes fewer at
        // once to leave frames free for other threads.
        let batch_size = (self.num_frames / 8).clamp(1, 64);
        let mut written = 0;
        let mut busy = Vec::new();
        for batch in page_ids.chunks(batch_size) {
            let (batch_written, batch_busy) = self.flush_batch(batch)?;
            written += batch_written;
            busy.extend(batch_busy);
        }
        for page_id in busy {
            written += usize::from(self.flush_in_memory(page_id)? == Some(true));
        }
        Ok(written)
    }

    /// Writes the dirty pages among `page_ids` at once. Each page's read latch
    /// is held until its write is done, so only latches that are free are
    /// taken: waiting for one while holding others could deadlock. Returns how
    /// many it wrote, and the pages whose latch a writer held, for the caller
    /// to flush one at a time.
    fn flush_batch(&self, page_ids: &[PageId]) -> Result<(usize, Vec<PageId>)> {
        let frames: Vec<_> = page_ids
            .iter()
            .filter_map(|&page_id| Some((page_id, self.pin_for_flush(page_id)?)))
            .collect();
        let mut busy = Vec::new();
        let mut writes = Vec::new();
        let mut queued = Ok(());
        for (page_id, frame) in frames {
            let Some(guard) = ReadPageGuard::try_new(page_id, Arc::clone(&frame)) else {
                busy.push(page_id);
                continue;
            };
            // Skips a page whose load failed (see `checked_read_page`).
            if frame.page_id() == Some(page_id) && queued.is_ok() {
                match guard.start_flush(&self.disk_scheduler, &self.log) {
                    Ok(write) => writes.extend(write),
                    Err(e) => queued = Err(e),
                }
            }
        }
        let written = writes.len();
        // Waits on every write, even after one fails.
        writes
            .into_iter()
            .map(PendingFlush::wait)
            .fold(queued, Result::and)?;
        Ok((written, busy))
    }

    /// Pins the page's frame for a flush, or returns `None` if the page is not
    /// in memory. Does not touch `usage_count`, so flushing does not count as
    /// a use for CLOCK-sweep.
    fn pin_for_flush(&self, page_id: PageId) -> Option<Arc<FrameHeader>> {
        let shard = self.shard(page_id).read();
        let &frame_id = shard.get(&page_id)?;
        let frame = self.frame(frame_id);
        if frame.page_id() != Some(page_id) {
            return None;
        }
        frame.pin();
        Some(Arc::clone(frame))
    }

    /// Pin count of the page, or `None` if it is not in memory.
    pub fn get_pin_count(&self, page_id: PageId) -> Option<usize> {
        let shard = self.shard(page_id).read();
        let &frame_id = shard.get(&page_id)?;
        Some(self.frame(frame_id).pin_count())
    }

    fn shard(&self, page_id: PageId) -> &RwLock<HashMap<PageId, FrameId, IntKeys>> {
        let idx = ((page_id as u32).wrapping_mul(0x9E37_79B1) >> 24) as usize;
        &self.page_table[idx].0
    }

    fn frame(&self, frame_id: FrameId) -> &Arc<FrameHeader> {
        &self.frames[frame_id as usize]
    }

    /// Finds or loads the page into a frame and pins it. The caller then
    /// takes the frame latch, which waits for a load in progress to finish.
    fn pin_page(
        &self,
        page_id: PageId,
        access_type: AccessType,
        load: Load,
    ) -> Result<Arc<FrameHeader>> {
        let next_page_id = if page_id < TEMP_PAGE_BASE {
            &self.next_page_id
        } else {
            &self.next_temp_page_id
        };
        if page_id < 0 || page_id >= next_page_id.load(Ordering::Acquire) {
            return Err(StorageError::InvalidPageId(page_id));
        }
        loop {
            if let Some(frame) = self.try_pin_resident(page_id, access_type) {
                return Ok(frame);
            }
            match self.claim_frame()? {
                ClaimedFrame::Clean(frame_id) => {
                    return self.load_page(page_id, frame_id, access_type, load);
                }
                ClaimedFrame::Dirty(frame_id, victim_pid) => {
                    if let Some(frame_id) = self.write_back_victim(frame_id, victim_pid)? {
                        return self.load_page(page_id, frame_id, access_type, load);
                    }
                }
            }
        }
    }

    fn try_pin_resident(
        &self,
        page_id: PageId,
        access_type: AccessType,
    ) -> Option<Arc<FrameHeader>> {
        {
            let shard = self.shard(page_id).read();
            let &frame_id = shard.get(&page_id)?;
            let frame = self.frame(frame_id);
            if frame.page_id() == Some(page_id) {
                frame.pin();
                let frame = Arc::clone(frame);
                drop(shard);
                frame.touch(access_type);
                return Some(frame);
            }
        }
        // A load that failed; its loader has not removed it yet.
        let mut shard = self.shard(page_id).write();
        if let Some(&frame_id) = shard.get(&page_id) {
            let frame = self.frame(frame_id);
            if frame.page_id() == Some(page_id) {
                frame.pin();
                let frame = Arc::clone(frame);
                drop(shard);
                frame.touch(access_type);
                return Some(frame);
            }
            shard.remove(&page_id);
        }
        None
    }

    fn claim_frame(&self) -> Result<ClaimedFrame> {
        if let Some(frame_id) = self.free_frames.lock().pop_front() {
            self.frame(frame_id).pin();
            return Ok(ClaimedFrame::Clean(frame_id));
        }
        let mut hand = self.evict_lock.lock();
        if let Some(frame_id) = self.free_frames.lock().pop_front() {
            self.frame(frame_id).pin();
            return Ok(ClaimedFrame::Clean(frame_id));
        }
        let max_steps = (MAX_USAGE as usize + 2) * self.num_frames;
        for _ in 0..max_steps {
            let frame_id = *hand as FrameId;
            *hand = (*hand + 1) % self.num_frames;
            let frame = self.frame(frame_id);
            if frame.pin_count() > 0 {
                continue;
            }
            if frame.orphaned.load(Ordering::Acquire) {
                frame.orphaned.store(false, Ordering::Release);
                frame.usage_count.store(0, Ordering::Release);
                frame.pin();
                return Ok(ClaimedFrame::Clean(frame_id));
            }
            let usage = frame.usage_count.load(Ordering::Relaxed);
            if usage > 0 {
                frame.usage_count.store(usage - 1, Ordering::Relaxed);
                continue;
            }
            let Some(old_pid) = frame.page_id() else {
                continue;
            };
            let mut old_shard = self.shard(old_pid).write();
            if frame.page_id() != Some(old_pid)
                || frame.pin_count() > 0
                || old_shard.get(&old_pid) != Some(&frame_id)
            {
                continue;
            }
            if frame.is_dirty() {
                frame.pin();
                return Ok(ClaimedFrame::Dirty(frame_id, old_pid));
            }
            old_shard.remove(&old_pid);
            frame.pin();
            frame.set_page_id(None);
            frame.usage_count.store(0, Ordering::Release);
            return Ok(ClaimedFrame::Clean(frame_id));
        }
        Err(StorageError::NoFreeFrame)
    }

    /// Writes an evicted dirty frame to disk with only its frame latch held.
    /// The page stays in the page table meanwhile, so nobody can read the
    /// stale copy from disk, and other threads may keep using it. If none
    /// did, returns the now-clean, exclusively-owned frame; otherwise leaves
    /// the page resident.
    fn write_back_victim(&self, frame_id: FrameId, page_id: PageId) -> Result<Option<FrameId>> {
        let frame = self.frame(frame_id);

        // Only try the latch: our caller may hold other page latches, and
        // waiting here could deadlock with a thread that holds this one and
        // wants them. A page in use is a poor victim anyway.
        let written = match frame.try_get_data() {
            Some(data) => {
                flush_page(page_id, frame, &data, &self.disk_scheduler, &self.log).map(drop)
            }
            None => Ok(()),
        };

        let mut shard = self.shard(page_id).write();
        if written.is_ok()
            && frame.pin_count() == 1
            && !frame.is_dirty()
            && frame.page_id() == Some(page_id)
            && shard.get(&page_id) == Some(&frame_id)
        {
            shard.remove(&page_id);
            frame.set_page_id(None);
            drop(shard);
            frame.usage_count.store(0, Ordering::Release);
            return Ok(Some(frame_id));
        }
        frame.unpin();
        drop(shard);
        written.map(|()| None)
    }

    /// Puts `page_id` in an exclusively-owned, clean, pinned frame (`pin_count
    /// == 1`, `page_id == None`) and reads it from disk.
    ///
    /// The page goes into the page table before the read, with the frame's
    /// write latch held, and the shard lock is released. Threads that want
    /// this page pin it and wait on the frame latch; if the read fails, they
    /// find the frame empty and try again.
    fn load_page(
        &self,
        page_id: PageId,
        frame_id: FrameId,
        access_type: AccessType,
        load: Load,
    ) -> Result<Arc<FrameHeader>> {
        let frame = Arc::clone(self.frame(frame_id));
        let mut data = {
            let mut shard = self.shard(page_id).write();
            if let Some(&existing_id) = shard.get(&page_id) {
                let existing = self.frame(existing_id);
                if existing.page_id() == Some(page_id) {
                    existing.pin();
                    let existing = Arc::clone(existing);
                    drop(shard);
                    frame.unpin();
                    self.free_frames.lock().push_front(frame_id);
                    existing.touch(access_type);
                    return Ok(existing);
                }
                shard.remove(&page_id);
            }
            frame.set_page_id(Some(page_id));
            shard.insert(page_id, frame_id);
            // Exclusively owned until `shard` is dropped, so the latch is free.
            frame.get_data_mut()
        };

        if load == Load::Zeroed || !self.disk_manager.has_page(page_id) {
            data.fill(0);
            drop(data);
            frame.touch(access_type);
            return Ok(frame);
        }
        let read = self
            .disk_scheduler
            .read_page(page_id)
            .wait()
            .and_then(|bytes| verify_checksum(page_id, &bytes).map(|()| bytes));
        let err = match read {
            Ok(bytes) => {
                data.0 = *bytes;
                drop(data);
                frame.touch(access_type);
                return Ok(frame);
            }
            Err(e) => e,
        };

        data.fill(0);
        frame.set_page_id(None);
        drop(data);
        {
            let mut shard = self.shard(page_id).write();
            if shard.get(&page_id) == Some(&frame_id) {
                shard.remove(&page_id);
            }
        }
        {
            let _evict = self.evict_lock.lock();
            if frame.unpin() == Some(0) {
                frame.usage_count.store(0, Ordering::Release);
                self.free_frames.lock().push_back(frame_id);
            } else {
                frame.orphaned.store(true, Ordering::Release);
            }
        }
        Err(err)
    }
}

enum ClaimedFrame {
    Clean(FrameId),
    Dirty(FrameId, PageId),
}

/// How `pin_page` fills a frame for a page not in memory.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Load {
    Read,
    /// With zeros, for a caller about to overwrite the whole page.
    Zeroed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::disk_scheduler::DEFAULT_NUM_WORKERS;
    use crate::disk::fs::OsFs;
    use crate::page::PAGE_SIZE;
    use crate::page::page_header::PageHeader;
    use crate::test_util::{stall_io, within_timeout};
    use crate::wal::SEGMENT_SIZE;
    use std::thread;
    use tempfile::TempDir;

    /// Where tests put their bytes: past the page header, whose LSN an mtr
    /// sets.
    const AT: usize = PageHeader::SIZE;

    fn setup(num_frames: usize) -> (TempDir, Arc<DiskManager>, Arc<BufferPoolManager>) {
        let dir = TempDir::new().unwrap();
        let bpm = open(&dir, num_frames);
        (dir, Arc::clone(bpm.disk_manager()), bpm)
    }

    fn open(dir: &TempDir, num_frames: usize) -> Arc<BufferPoolManager> {
        let path = dir.path().join("test.db");
        crate::open_with(Arc::new(OsFs), path, num_frames, None, SEGMENT_SIZE)
            .unwrap()
            .bpm
    }

    /// Writes `bytes` to the page through an mtr and returns its record's LSN.
    fn write_bytes(bpm: &BufferPoolManager, page_id: PageId, bytes: &[u8]) -> Lsn {
        let mtr = bpm.mtr(Logged::System);
        let mut page = mtr.write_page(page_id).unwrap();
        page.raw_mut()[AT..][..bytes.len()].copy_from_slice(bytes);
        drop(page);
        mtr.commit().unwrap()
    }

    fn read_bytes(bpm: &BufferPoolManager, page_id: PageId, len: usize) -> Vec<u8> {
        bpm.read_page(page_id, AccessType::Unknown).get_data()[AT..][..len].to_vec()
    }

    fn counter(data: &[u8; PAGE_SIZE]) -> u64 {
        u64::from_le_bytes(data[AT..AT + 8].try_into().unwrap())
    }

    fn add_one(bpm: &BufferPoolManager, page_id: PageId) {
        let mtr = bpm.mtr(Logged::System);
        let mut page = mtr.write_page(page_id).unwrap();
        let next = counter(page.data()) + 1;
        page.raw_mut()[AT..AT + 8].copy_from_slice(&next.to_le_bytes());
    }

    /// Spins until the page has `pins` pins, i.e. a thread got that far.
    fn wait_for_pins(bpm: &BufferPoolManager, page_id: PageId, pins: usize) {
        while bpm.get_pin_count(page_id) != Some(pins) {
            thread::yield_now();
        }
    }

    /// Writes `bytes` to a new page on disk and reopens the database, so
    /// nothing is cached.
    fn page_on_disk(
        dir: &TempDir,
        bpm: Arc<BufferPoolManager>,
        bytes: &[u8],
    ) -> (PageId, Arc<DiskManager>, Arc<BufferPoolManager>) {
        let pid = bpm.new_page();
        write_bytes(&bpm, pid, bytes);
        bpm.checkpoint().unwrap();
        let frames = bpm.size();
        drop(bpm);
        let bpm = open(dir, frames);
        (pid, Arc::clone(bpm.disk_manager()), bpm)
    }

    #[test]
    fn new_page_allocates_increasing_ids() {
        let (_dir, _dm, bpm) = setup(2);
        assert_eq!(bpm.size(), 2);
        assert_eq!(bpm.new_page(), 0);
        assert_eq!(bpm.new_page(), 1);
        assert_eq!(bpm.new_page(), 2);
    }

    #[test]
    fn new_page_ids_continue_after_reopen() {
        let (dir, dm, bpm) = setup(2);
        for _ in 0..3 {
            let pid = bpm.new_page();
            write_bytes(&bpm, pid, b"x");
        }
        bpm.checkpoint().unwrap();
        drop((bpm, dm));

        let bpm = open(&dir, 2);
        assert_eq!(bpm.new_page(), 3);
        assert_eq!(read_bytes(&bpm, 2, 1), b"x");
    }

    #[test]
    fn write_then_read() {
        let (_dir, _dm, bpm) = setup(2);
        let pid = bpm.new_page();
        write_bytes(&bpm, pid, b"hello");
        assert_eq!(read_bytes(&bpm, pid, 5), b"hello");
    }

    #[test]
    fn rejects_unallocated_page_ids() {
        let (_dir, _dm, bpm) = setup(2);
        assert!(matches!(
            bpm.checked_read_page(0, AccessType::Unknown),
            Err(StorageError::InvalidPageId(0))
        ));
        assert!(matches!(
            bpm.checked_read_page(-1, AccessType::Unknown),
            Err(StorageError::InvalidPageId(-1))
        ));
    }

    #[test]
    fn evicted_dirty_pages_are_written_back() {
        let (_dir, dm, bpm) = setup(2);
        let pids: Vec<_> = (0..5).map(|_| bpm.new_page()).collect();
        for &pid in &pids {
            write_bytes(&bpm, pid, &[pid as u8; 8]);
        }
        // Only 2 frames, so at least 3 pages were evicted and written.
        assert!(dm.num_writes() >= 3);
        for &pid in &pids {
            assert_eq!(read_bytes(&bpm, pid, 8), [pid as u8; 8]);
        }
    }

    #[test]
    fn fails_when_all_frames_pinned() {
        let (_dir, _dm, bpm) = setup(2);
        let (a, b, c) = (bpm.new_page(), bpm.new_page(), bpm.new_page());
        let _ga = bpm.read_page(a, AccessType::Unknown);
        let gb = bpm.checked_write_page(b, AccessType::Unknown).unwrap();
        assert!(matches!(
            bpm.checked_read_page(c, AccessType::Unknown),
            Err(StorageError::NoFreeFrame)
        ));

        drop(gb);
        bpm.checked_read_page(c, AccessType::Unknown).unwrap();
    }

    #[test]
    fn pin_count_follows_guards() {
        let (_dir, _dm, bpm) = setup(2);
        let pid = bpm.new_page();
        assert_eq!(bpm.get_pin_count(pid), None);

        let g1 = bpm.read_page(pid, AccessType::Unknown);
        let g2 = bpm.read_page(pid, AccessType::Unknown);
        assert_eq!(bpm.get_pin_count(pid), Some(2));
        drop(g1);
        assert_eq!(bpm.get_pin_count(pid), Some(1));
        drop(g2);
        assert_eq!(bpm.get_pin_count(pid), Some(0));
    }

    #[test]
    fn delete_page() {
        let (_dir, dm, bpm) = setup(1);
        let pid = bpm.new_temp_page();
        let guard = bpm.read_page(pid, AccessType::Unknown);
        assert!(matches!(
            bpm.delete_page(pid),
            Err(StorageError::PagePinned(p)) if p == pid
        ));
        drop(guard);

        bpm.delete_page(pid).unwrap();
        assert_eq!(bpm.get_pin_count(pid), None);
        assert_eq!(dm.num_deletes(), 0); // never written, so it had no slot on disk

        // The freed frame can hold another page.
        let other = bpm.new_page();
        bpm.checked_read_page(other, AccessType::Unknown).unwrap();
    }

    #[test]
    fn a_durable_page_is_freed_only_through_an_mtr() {
        let (_dir, _dm, bpm) = setup(1);
        let pid = bpm.new_page();
        assert!(matches!(
            bpm.delete_page(pid),
            Err(StorageError::InvalidPageId(p)) if p == pid
        ));
    }

    #[test]
    fn flush_page_writes_and_cleans() {
        let (_dir, dm, bpm) = setup(2);
        let pid = bpm.new_page();
        assert!(!bpm.flush_page(pid).unwrap());

        write_bytes(&bpm, pid, b"data");
        assert!(bpm.flush_page(pid).unwrap());
        assert_eq!(dm.num_writes(), 1);
        assert_eq!(bpm.get_pin_count(pid), Some(0));

        // Clean now, so a second flush writes nothing.
        assert!(bpm.flush_page(pid).unwrap());
        assert_eq!(dm.num_writes(), 1);

        let mut buf = [0u8; PAGE_SIZE];
        dm.read_page(pid, &mut buf).unwrap();
        assert_eq!(&buf[AT..][..4], b"data");
    }

    #[test]
    fn a_page_is_written_only_once_its_record_is_durable() {
        let (_dir, dm, bpm) = setup(1);
        let (page, other) = (bpm.new_page(), bpm.new_page());
        let evicted = write_bytes(&bpm, page, b"evicted");
        assert!(bpm.log().durable_end() <= evicted);

        let log = Arc::clone(bpm.log());
        let writes = Arc::new(Mutex::new(Vec::new()));
        dm.set_before_io({
            let writes = Arc::clone(&writes);
            move |page_id| writes.lock().push((page_id, log.durable_end()))
        });
        // `other` was never written, so loading it reads nothing.
        drop(bpm.read_page(other, AccessType::Unknown));
        let flushed = write_bytes(&bpm, other, b"flushed");
        bpm.flush_all_pages().unwrap();

        let writes = writes.lock();
        let written: Vec<PageId> = writes.iter().map(|&(page_id, _)| page_id).collect();
        assert_eq!(written, [page, other]);
        assert!(
            writes[0].1 > evicted,
            "evicted before its record was durable"
        );
        assert!(
            writes[1].1 > flushed,
            "flushed before its record was durable"
        );
    }

    #[test]
    fn corrupted_page_fails_to_load() {
        let (_dir, dm, bpm) = setup(1);
        let pid = bpm.new_page();
        let other = bpm.new_page();
        write_bytes(&bpm, pid, b"data");
        bpm.flush_page(pid).unwrap();

        let mut buf = [0u8; PAGE_SIZE];
        dm.read_page(pid, &mut buf).unwrap();
        verify_checksum(pid, &buf).unwrap();
        buf[PAGE_SIZE - 1] ^= 1;
        dm.write_page(pid, &buf).unwrap();

        // Evict `pid` so the next access reads it from disk.
        drop(bpm.read_page(other, AccessType::Unknown));
        let err = bpm
            .checked_read_page(pid, AccessType::Unknown)
            .err()
            .expect("corruption should be detected");
        assert!(matches!(
            err,
            StorageError::ChecksumMismatch { page_id, .. } if page_id == pid
        ));
    }

    #[test]
    fn flush_all_pages() {
        let (_dir, dm, bpm) = setup(4);
        let pids: Vec<_> = (0..3).map(|_| bpm.new_page()).collect();
        for &pid in &pids {
            write_bytes(&bpm, pid, &[pid as u8 + 1; 4]);
        }
        assert_eq!(bpm.flush_all_pages().unwrap(), 3);
        assert_eq!(dm.num_writes(), 3);
        assert_eq!(bpm.flush_all_pages().unwrap(), 0, "every page is clean");

        let mut buf = [0u8; PAGE_SIZE];
        for &pid in &pids {
            dm.read_page(pid, &mut buf).unwrap();
            assert_eq!(&buf[AT..][..4], [pid as u8 + 1; 4]);
        }
    }

    #[test]
    fn flush_all_pages_writes_pages_in_parallel() {
        let (_dir, dm, bpm) = setup(64);
        let pids: Vec<_> = (0..8).map(|_| bpm.new_page()).collect();
        for &pid in &pids {
            write_bytes(&bpm, pid, &[pid as u8 + 1; 4]);
        }
        // Stall the page flushed first. Pages on other disk queues must still
        // be written.
        let first = bpm
            .page_table
            .iter()
            .find_map(|shard| shard.0.read().keys().next().copied())
            .unwrap();
        let queue = |pid: PageId| pid as usize % DEFAULT_NUM_WORKERS;
        let others = pids.iter().filter(|&&p| queue(p) != queue(first)).count();
        let stall = stall_io(&dm, first);
        let flusher = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || bpm.flush_all_pages().unwrap())
        };
        stall.wait_started();

        let disk = Arc::clone(&dm);
        within_timeout(move || {
            while disk.num_writes() < others {
                thread::yield_now();
            }
        });
        drop(stall);
        flusher.join().unwrap();

        assert_eq!(dm.num_writes(), pids.len());
        let mut buf = [0u8; PAGE_SIZE];
        for &pid in &pids {
            dm.read_page(pid, &mut buf).unwrap();
            assert_eq!(&buf[AT..][..4], [pid as u8 + 1; 4]);
            assert!(!bpm.read_page(pid, AccessType::Unknown).is_dirty());
        }
    }

    #[test]
    fn flush_all_pages_waits_for_a_page_being_written() {
        let (_dir, dm, bpm) = setup(64);
        let (busy, other) = (bpm.new_page(), bpm.new_page());
        write_bytes(&bpm, other, b"other");
        let mtr = bpm.mtr(Logged::System);
        let mut guard = mtr.write_page(busy).unwrap();
        guard.raw_mut()[AT..][..4].copy_from_slice(b"busy");

        let flusher = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || bpm.flush_all_pages().unwrap())
        };
        // The other page is written while the writer holds `busy`.
        let disk = Arc::clone(&dm);
        within_timeout(move || {
            while disk.num_writes() < 1 {
                thread::yield_now();
            }
        });
        assert!(!flusher.is_finished());
        drop(guard);
        drop(mtr);
        assert_eq!(flusher.join().unwrap(), 2);

        assert_eq!(dm.num_writes(), 2);
        let mut buf = [0u8; PAGE_SIZE];
        dm.read_page(busy, &mut buf).unwrap();
        assert_eq!(&buf[AT..][..4], b"busy");
        assert!(!bpm.read_page(busy, AccessType::Unknown).is_dirty());
    }

    #[test]
    fn concurrent_access_with_eviction() {
        let (_dir, _dm, bpm) = setup(4);
        let pids: Vec<_> = (0..16).map(|_| bpm.new_page()).collect();

        let handles: Vec<_> = (0..4)
            .map(|t| {
                let bpm = Arc::clone(&bpm);
                let pids = pids.clone();
                thread::spawn(move || {
                    for round in 0..50u8 {
                        add_one(&bpm, pids[(t * 4 + round as usize) % pids.len()]);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }

        let total: u64 = pids
            .iter()
            .map(|&pid| counter(bpm.read_page(pid, AccessType::Unknown).get_data()))
            .sum();
        assert_eq!(total, 4 * 50);
        for &pid in &pids {
            assert_eq!(bpm.get_pin_count(pid).unwrap_or(0), 0);
        }
    }

    #[test]
    fn miss_does_not_block_other_pages() {
        let (_dir, dm, bpm) = setup(2);
        let (cached, missing) = (bpm.new_page(), bpm.new_page());
        drop(bpm.read_page(cached, AccessType::Unknown));

        let io = dm.pause_io();
        let loader = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || drop(bpm.read_page(missing, AccessType::Unknown)))
        };
        let other = Arc::clone(&bpm);
        within_timeout(move || {
            wait_for_pins(&other, missing, 1); // the loader is in its read
            drop(other.read_page(cached, AccessType::Unknown));
        });
        drop(io);
        loader.join().unwrap();
    }

    #[test]
    fn threads_wanting_a_loading_page_share_its_read() {
        let (dir, dm, bpm) = setup(2);
        drop(dm);
        let (pid, dm, bpm) = page_on_disk(&dir, bpm, b"shared");
        let reads = dm.num_reads();

        let io = dm.pause_io();
        let readers: Vec<_> = (1..=2)
            .map(|pins| {
                let reader = Arc::clone(&bpm);
                let handle = thread::spawn(move || read_bytes(&reader, pid, 6));
                let bpm = Arc::clone(&bpm);
                within_timeout(move || wait_for_pins(&bpm, pid, pins));
                handle
            })
            .collect();
        drop(io);

        for reader in readers {
            assert_eq!(reader.join().unwrap(), b"shared");
        }
        assert_eq!(dm.num_reads(), reads + 1);
    }

    #[test]
    fn failed_load_lets_waiters_retry() {
        let (dir, dm, bpm) = setup(2);
        drop(dm);
        let (pid, dm, bpm) = page_on_disk(&dir, bpm, b"data");
        let mut buf = [0u8; PAGE_SIZE];
        dm.read_page(pid, &mut buf).unwrap();
        buf[PAGE_SIZE - 1] ^= 1;
        dm.write_page(pid, &buf).unwrap();

        let io = dm.pause_io();
        let readers: Vec<_> = (1..=2)
            .map(|pins| {
                let reader = Arc::clone(&bpm);
                let handle = thread::spawn(move || {
                    matches!(
                        reader.checked_read_page(pid, AccessType::Unknown),
                        Err(StorageError::ChecksumMismatch { .. })
                    )
                });
                let bpm = Arc::clone(&bpm);
                within_timeout(move || wait_for_pins(&bpm, pid, pins));
                handle
            })
            .collect();
        drop(io);

        for reader in readers {
            assert!(reader.join().unwrap(), "expected a checksum mismatch");
        }
        assert_eq!(bpm.get_pin_count(pid), None);
        // Both frames are usable again.
        let (a, b) = (bpm.new_page(), bpm.new_page());
        let _a = bpm.read_page(a, AccessType::Unknown);
        let _b = bpm.read_page(b, AccessType::Unknown);
    }

    #[test]
    fn dirty_victim_stays_readable_during_write_back() {
        let (_dir, dm, bpm) = setup(1);
        let (victim, wanted) = (bpm.new_page(), bpm.new_page());
        write_bytes(&bpm, victim, b"dirty");

        let io = dm.pause_io();
        let loader = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || read_bytes(&bpm, wanted, 1))
        };
        let other = Arc::clone(&bpm);
        within_timeout(move || {
            wait_for_pins(&other, victim, 1); // the loader is writing it back
            assert_eq!(read_bytes(&other, victim, 5), b"dirty");
        });
        drop(io);

        assert_eq!(loader.join().unwrap(), [0]);
        assert_eq!(dm.num_writes(), 1);
        // Evicts `wanted` and reads the victim back from disk.
        assert_eq!(read_bytes(&bpm, victim, 5), b"dirty");
    }

    #[test]
    fn a_victim_a_flush_holds_through_its_write_back_can_be_evicted_after() {
        let (_dir, dm, bpm) = setup(1);
        let (victim, wanted) = (bpm.new_page(), bpm.new_page());
        write_bytes(&bpm, victim, b"dirty");

        // The victim's first write waits for `first`, its second for `second`.
        let (first, first_rx) = std::sync::mpsc::channel::<()>();
        let (second, second_rx) = std::sync::mpsc::channel::<()>();
        let gates = Mutex::new(vec![second_rx, first_rx]);
        dm.set_before_io(move |page_id| {
            let gate = (page_id == victim).then(|| gates.lock().pop()).flatten();
            if let Some(gate) = gate {
                let _ = gate.recv();
            }
        });
        let loader = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || bpm.checked_read_page(wanted, AccessType::Unknown).map(drop))
        };
        let other = Arc::clone(&bpm);
        within_timeout(move || wait_for_pins(&other, victim, 1));
        let flusher = {
            let bpm = Arc::clone(&bpm);
            thread::spawn(move || bpm.flush_page(victim).unwrap())
        };
        let other = Arc::clone(&bpm);
        within_timeout(move || wait_for_pins(&other, victim, 2));

        // The loader's write-back ends while the flush still holds the page,
        // so the loader keeps it and finds no other frame.
        first.send(()).unwrap();
        assert!(matches!(
            loader.join().unwrap(),
            Err(StorageError::NoFreeFrame)
        ));
        second.send(()).unwrap();
        assert!(flusher.join().unwrap());

        assert!(
            bpm.checked_read_page(wanted, AccessType::Unknown).is_ok(),
            "the victim's frame was lost to the replacer"
        );
    }

    #[test]
    fn concurrent_misses_keep_every_write() {
        let (_dir, _dm, bpm) = setup(4);
        let pids: Vec<_> = (0..64).map(|_| bpm.new_page()).collect();
        let (bpm, pids) = (&bpm, &pids);

        thread::scope(|s| {
            for t in 0..4 {
                s.spawn(move || {
                    for round in 0..500 {
                        add_one(bpm, pids[(t * 17 + round * 7) % pids.len()]);
                        let other = pids[(t + round * 13) % pids.len()];
                        drop(bpm.read_page(other, AccessType::Unknown));
                    }
                });
            }
        });

        let total: u64 = pids
            .iter()
            .map(|&pid| counter(bpm.read_page(pid, AccessType::Unknown).get_data()))
            .sum();
        assert_eq!(total, 4 * 500);
    }

    #[test]
    fn clock_sweep_is_scan_resistant_and_protects_hot_pages() {
        let (_dir, dm, bpm) = setup(3);
        let hot = bpm.new_page();
        let cold1 = bpm.new_page();
        let cold2 = bpm.new_page();
        let scan = bpm.new_page();

        write_bytes(&bpm, hot, b"hot!");
        write_bytes(&bpm, cold1, b"cld1");
        write_bytes(&bpm, cold2, b"cld2");
        bpm.flush_all_pages().unwrap();

        // Warm `hot` up to MAX_USAGE while keeping `cold1`/`cold2` at low usage.
        for _ in 0..MAX_USAGE {
            drop(bpm.read_page(hot, AccessType::Lookup));
        }
        // Repeated scan touches on `cold1` must not raise its usage past 1.
        for _ in 0..MAX_USAGE {
            drop(bpm.read_page(cold1, AccessType::Scan));
        }

        let reads_before = dm.num_reads();
        drop(bpm.read_page(scan, AccessType::Scan));
        // `hot` must still be resident (no disk read required).
        assert_eq!(read_bytes(&bpm, hot, 4), b"hot!");
        assert_eq!(dm.num_reads(), reads_before);
    }

    #[test]
    fn concurrent_pin_unpin_evict_stress() {
        let (_dir, _dm, bpm) = setup(16);
        let pids: Vec<_> = (0..128).map(|_| bpm.new_page()).collect();
        for &pid in &pids {
            write_bytes(&bpm, pid, &(pid as u64).to_le_bytes());
        }
        let (bpm, pids) = (&bpm, &pids);

        thread::scope(|s| {
            for t in 0..8 {
                s.spawn(move || {
                    for round in 0..400usize {
                        let pid = pids[(t * 29 + round * 11) % pids.len()];
                        let access = if round % 4 == 0 {
                            AccessType::Scan
                        } else {
                            AccessType::Lookup
                        };
                        if round % 7 == 0 {
                            add_one(bpm, pid);
                        } else {
                            let guard = bpm.read_page(pid, access);
                            let _ = counter(guard.get_data());
                        }
                    }
                });
            }
        });

        let expected_adds: u64 = (0..8)
            .map(|_| (0..400usize).filter(|r| r % 7 == 0).count() as u64)
            .sum();
        let initial_sum: u64 = pids.iter().map(|&pid| pid as u64).sum();
        let actual_sum: u64 = pids
            .iter()
            .map(|&pid| counter(bpm.read_page(pid, AccessType::Unknown).get_data()))
            .sum();
        assert_eq!(actual_sum, initial_sum + expected_adds);
        for &pid in pids {
            assert_eq!(bpm.get_pin_count(pid).unwrap_or(0), 0);
        }
    }
}
