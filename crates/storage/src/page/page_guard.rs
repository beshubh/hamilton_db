use std::sync::Arc;

use common::{Lsn, PageId};
use parking_lot::Mutex;
use zerocopy::{FromBytes, Immutable, KnownLayout};

use crate::{
    buffer::{
        arc_replacer::ArcReplacer,
        buffer_pool_manager::{
            BpmLatch, BufferPoolManagerState, FrameHeader, FrameReadLatch, FrameWriteLatch,
        },
        lock_spinning,
    },
    disk::disk_scheduler::{DiskFuture, DiskScheduler},
    error::Result,
    page::{
        IoPage, PAGE_SIZE, PageBuf,
        page_header::{page_lsn, stamp_checksum},
    },
    wal::log::Log,
};

/// Shared, latched access to a page in the buffer pool.
///
/// Holds the frame's latch in shared mode for as long as it lives. Dropping it
/// releases the latch and unpins the frame; when the last pin goes away the
/// frame becomes evictable again.
///
/// The buffer pool must pin the frame before creating the guard. There is no
/// `is_valid` flag as in BusTub: a moved-from guard no longer exists in Rust,
/// so `Drop` runs exactly once per guard.
pub struct ReadPageGuard {
    page_id: PageId,
    frame: Arc<FrameHeader>,
    replacer: Arc<ArcReplacer>,
    bpm_latch: BpmLatch,
    /// `Some` until `drop`, which releases it before unpinning.
    latch: Option<FrameReadLatch>,
}

impl ReadPageGuard {
    /// Blocks until the frame's latch can be taken in shared mode.
    pub(crate) fn new(
        page_id: PageId,
        frame: Arc<FrameHeader>,
        replacer: Arc<ArcReplacer>,
        bpm_latch: BpmLatch,
    ) -> Self {
        debug_assert!(
            frame.pin_count() > 0,
            "frame must be pinned before guarding it"
        );
        let latch = Some(frame.get_data());
        Self {
            page_id,
            frame,
            replacer,
            bpm_latch,
            latch,
        }
    }

    /// Like `new`, but returns `None` instead of waiting if a writer holds
    /// the latch. The frame is unpinned then.
    pub(crate) fn try_new(
        page_id: PageId,
        frame: Arc<FrameHeader>,
        replacer: Arc<ArcReplacer>,
        bpm_latch: BpmLatch,
    ) -> Option<Self> {
        let Some(latch) = frame.try_get_data() else {
            unpin_frame(&frame, &replacer, &bpm_latch);
            return None;
        };
        Some(Self {
            page_id,
            frame,
            replacer,
            bpm_latch,
            latch: Some(latch),
        })
    }

    pub fn page_id(&self) -> PageId {
        self.page_id
    }

    pub fn get_data(&self) -> &[u8; PAGE_SIZE] {
        self.buf()
    }

    /// Views the start of the page as a `T`, without copying.
    ///
    /// # Panics
    /// If `T` is larger than a page or needs more than 8-byte alignment.
    pub fn as_ref<T: FromBytes + KnownLayout + Immutable>(&self) -> &T {
        view_as(self.buf())
    }

    pub fn is_dirty(&self) -> bool {
        self.frame.is_dirty()
    }

    /// The first record that changed the page since it was last written, or
    /// `INVALID_LSN` if none did.
    pub fn rec_lsn(&self) -> Lsn {
        self.frame.rec_lsn()
    }

    /// Writes the page to disk if it is dirty, then marks it clean.
    pub(crate) fn flush(&self, disk_scheduler: &DiskScheduler, log: &Log) -> Result<()> {
        flush_page(self.page_id, &self.frame, self.buf(), disk_scheduler, log)
    }

    /// Like `flush`, but only queues the write, so many pages can be written
    /// at once, in the background if `background` (see `DiskScheduler`).
    /// Returns `None` if the page is clean.
    pub(crate) fn start_flush(
        self,
        disk_scheduler: &DiskScheduler,
        log: &Log,
        background: bool,
    ) -> Result<Option<PendingFlush>> {
        let write = queue_write(
            self.page_id,
            &self.frame,
            self.buf(),
            disk_scheduler,
            log,
            background,
        )?;
        Ok(write.map(|write| PendingFlush { guard: self, write }))
    }

    fn buf(&self) -> &PageBuf {
        self.latch.as_ref().expect("latch is held until drop")
    }
}

/// A page write queued by `ReadPageGuard::start_flush`. Keeps the guard, and
/// so the page's read latch, until the write is done.
pub(crate) struct PendingFlush {
    guard: ReadPageGuard,
    write: DiskFuture<()>,
}

impl PendingFlush {
    /// Waits for the write, then marks the page clean.
    pub(crate) fn wait(self) -> Result<()> {
        self.write.wait()?;
        self.guard.frame.mark_clean();
        Ok(())
    }
}

impl Drop for ReadPageGuard {
    fn drop(&mut self) {
        drop(self.latch.take());
        unpin_frame(&self.frame, &self.replacer, &self.bpm_latch);
    }
}

/// Exclusive, latched access to a page in the buffer pool.
///
/// Same lifecycle as `ReadPageGuard`, but holds the frame's latch in exclusive
/// mode. It gives no mutable access: a durable page changes only through an
/// `Mtr`, and a temporary one through a `TempPageGuard`.
pub struct WritePageGuard {
    page_id: PageId,
    frame: Arc<FrameHeader>,
    replacer: Arc<ArcReplacer>,
    bpm_latch: BpmLatch,
    /// `Some` until `drop`, which releases it before unpinning.
    latch: Option<FrameWriteLatch>,
}

impl WritePageGuard {
    /// Blocks until the frame's latch can be taken in exclusive mode.
    pub(crate) fn new(
        page_id: PageId,
        frame: Arc<FrameHeader>,
        replacer: Arc<ArcReplacer>,
        bpm_latch: BpmLatch,
    ) -> Self {
        debug_assert!(
            frame.pin_count() > 0,
            "frame must be pinned before guarding it"
        );
        let latch = Some(frame.get_data_mut());
        Self {
            page_id,
            frame,
            replacer,
            bpm_latch,
            latch,
        }
    }

    pub fn page_id(&self) -> PageId {
        self.page_id
    }

    pub fn get_data(&self) -> &[u8; PAGE_SIZE] {
        self.buf()
    }

    /// Views the start of the page as a `T`, without copying.
    ///
    /// # Panics
    /// If `T` is larger than a page or needs more than 8-byte alignment.
    pub fn as_ref<T: FromBytes + KnownLayout + Immutable>(&self) -> &T {
        view_as(self.buf())
    }

    pub fn is_dirty(&self) -> bool {
        self.frame.is_dirty()
    }

    /// Mutable access to the page bytes, marking the page dirty. Only for
    /// `Mtr`, which logs what changes: any other change would go unlogged.
    pub(crate) fn data_mut_for_mtr(&mut self) -> &mut [u8; PAGE_SIZE] {
        self.buf_mut()
    }

    /// Runs `change` on the page bytes and marks the page dirty if it
    /// succeeds. Only for `Mtr`, as `data_mut_for_mtr` is.
    pub(crate) fn change_for_mtr(
        &mut self,
        change: impl FnOnce(&mut [u8; PAGE_SIZE]) -> Result<()>,
    ) -> Result<()> {
        change(self.latch.as_mut().expect("latch is held until drop"))?;
        self.frame.mark_dirty();
        Ok(())
    }

    pub(crate) fn frame(&self) -> &FrameHeader {
        &self.frame
    }

    fn buf(&self) -> &PageBuf {
        self.latch.as_ref().expect("latch is held until drop")
    }

    fn buf_mut(&mut self) -> &mut PageBuf {
        self.frame.mark_dirty();
        self.latch.as_mut().expect("latch is held until drop")
    }
}

impl Drop for WritePageGuard {
    fn drop(&mut self) {
        drop(self.latch.take());
        unpin_frame(&self.frame, &self.replacer, &self.bpm_latch);
    }
}

/// Exclusive, latched access to a temporary page (see `TEMP_PAGE_BASE`).
/// Its changes are never logged: nothing reads the page after a restart.
pub struct TempPageGuard(WritePageGuard);

impl TempPageGuard {
    pub(crate) fn new(guard: WritePageGuard) -> Self {
        Self(guard)
    }

    pub fn page_id(&self) -> PageId {
        self.0.page_id()
    }

    pub fn get_data(&self) -> &[u8; PAGE_SIZE] {
        self.0.get_data()
    }

    /// Mutable access to the page bytes. Marks the page dirty.
    pub fn get_data_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        self.0.buf_mut()
    }
}

fn view_as<T: FromBytes + KnownLayout + Immutable>(buf: &PageBuf) -> &T {
    match T::ref_from_prefix(&buf[..]) {
        Ok((value, _rest)) => value,
        Err(_) => panic!("{}", cast_error::<T>()),
    }
}

fn cast_error<T>() -> String {
    format!(
        "cannot view a page as {} (size {}, align {}): page is {} bytes, aligned to {}",
        std::any::type_name::<T>(),
        size_of::<T>(),
        align_of::<T>(),
        PAGE_SIZE,
        align_of::<PageBuf>(),
    )
}

/// Drops one pin. The last is dropped under the buffer pool latch so that
/// "pin count hit 0" and "mark evictable" happen together: otherwise another
/// thread could pin the frame in between and we would mark a pinned frame
/// evictable. Any other changes nothing but the count, and needs no latch.
///
/// Called after the frame latch is released, so this never holds the frame
/// latch while waiting for the buffer pool latch.
fn unpin_frame(
    frame: &FrameHeader,
    replacer: &ArcReplacer,
    bpm_latch: &Mutex<BufferPoolManagerState>,
) {
    if frame.unpin_unless_last() {
        return;
    }
    let _bpm = lock_spinning(bpm_latch);
    if frame.unpin() == Some(0) {
        replacer.set_evictable(frame.frame_id(), true);
    }
}

/// Writes the page to disk if it is dirty, then marks it clean. `data` must
/// be the frame's data seen through its latch, held until this returns, so no
/// writer can change the page between the copy and marking it clean.
pub(crate) fn flush_page(
    page_id: PageId,
    frame: &FrameHeader,
    data: &PageBuf,
    disk_scheduler: &DiskScheduler,
    log: &Log,
) -> Result<()> {
    if let Some(write) = queue_write(page_id, frame, data, disk_scheduler, log, false)? {
        write.wait()?;
        frame.mark_clean();
    }
    Ok(())
}

/// Queues a write of the page if it is dirty, once the log is durable up to
/// the page's LSN. The caller marks it clean once the write is done, holding
/// the latch until then (see `flush_page`). A `background` write can be
/// overtaken by any request for the page, which the latch rules out but for
/// another write of these bytes.
fn queue_write(
    page_id: PageId,
    frame: &FrameHeader,
    data: &PageBuf,
    disk_scheduler: &DiskScheduler,
    log: &Log,
    background: bool,
) -> Result<Option<DiskFuture<()>>> {
    if !frame.is_dirty() {
        return Ok(None);
    }
    log.flush_to(page_lsn(data))?;
    let mut data = Box::new(IoPage(data.0));
    stamp_checksum(page_id, &mut data);
    Ok(Some(if background {
        disk_scheduler.write_page_in_background(page_id, data)
    } else {
        disk_scheduler.write_page(page_id, data)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::arc_replacer::AccessType;
    use crate::disk::disk_manager::DiskManager;
    use crate::disk::fs::OsFs;
    use crate::page::page_header::PageHeader;
    use crate::wal::SEGMENT_SIZE;
    use tempfile::TempDir;
    use zerocopy::{Immutable, IntoBytes, KnownLayout};

    #[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Debug, PartialEq)]
    #[repr(C)]
    struct Header {
        page_type: u32,
        size: u32,
        next_page_id: i64,
    }

    #[derive(FromBytes, KnownLayout, Immutable)]
    #[repr(C)]
    struct TooBig([u8; PAGE_SIZE + 1]);

    struct Fixture {
        _dir: TempDir,
        frame: Arc<FrameHeader>,
        replacer: Arc<ArcReplacer>,
        bpm_latch: BpmLatch,
        disk_scheduler: Arc<DiskScheduler>,
        log: Log,
    }

    const PAGE: PageId = 7;

    impl Fixture {
        fn new() -> Self {
            let dir = TempDir::new().unwrap();
            let dm = Arc::new(DiskManager::new(dir.path().join("test.db")).unwrap());
            let log_path = dir.path().join("test.log");
            let log = Log::open(Arc::new(OsFs), log_path, SEGMENT_SIZE).unwrap();
            let frame = Arc::new(FrameHeader::new(0));
            frame.set_page_id(Some(PAGE));
            let replacer = Arc::new(ArcReplacer::new(4));
            replacer.record_access(0, PAGE, AccessType::Unknown);
            Self {
                _dir: dir,
                frame,
                replacer,
                bpm_latch: Arc::new(Mutex::new(BufferPoolManagerState::default())),
                disk_scheduler: Arc::new(DiskScheduler::new(dm)),
                log,
            }
        }

        /// Pins the frame and guards it, as the buffer pool would.
        fn read(&self) -> ReadPageGuard {
            self.frame.pin();
            ReadPageGuard::new(
                PAGE,
                Arc::clone(&self.frame),
                Arc::clone(&self.replacer),
                Arc::clone(&self.bpm_latch),
            )
        }

        fn write(&self) -> WritePageGuard {
            self.frame.pin();
            WritePageGuard::new(
                PAGE,
                Arc::clone(&self.frame),
                Arc::clone(&self.replacer),
                Arc::clone(&self.bpm_latch),
            )
        }
    }

    /// The `Header` just past the page header, which holds the page's LSN.
    fn header_mut(guard: &mut WritePageGuard) -> &mut Header {
        Header::mut_from_prefix(&mut guard.data_mut_for_mtr()[PageHeader::SIZE..])
            .unwrap()
            .0
    }

    #[test]
    fn write_struct_then_read_it_back() {
        let f = Fixture::new();
        {
            let mut guard = f.write();
            let header = header_mut(&mut guard);
            header.page_type = 1;
            header.size = 42;
            header.next_page_id = -1;
        }
        let guard = f.read();
        assert_eq!(guard.page_id(), PAGE);
        assert_eq!(
            Header::ref_from_prefix(&guard.get_data()[PageHeader::SIZE..])
                .unwrap()
                .0,
            &Header {
                page_type: 1,
                size: 42,
                next_page_id: -1
            }
        );
        assert_eq!(guard.as_ref::<PageHeader>().lsn(), 0);
    }

    #[test]
    fn mutable_access_marks_dirty() {
        let f = Fixture::new();
        let mut guard = f.write();
        let _ = guard.as_ref::<Header>();
        assert!(!guard.is_dirty());
        guard.data_mut_for_mtr()[PageHeader::SIZE] = 1;
        assert!(guard.is_dirty());
    }

    #[test]
    fn readers_share_and_writer_excludes() {
        let f = Fixture::new();
        let r1 = f.read();
        let r2 = f.read();
        assert_eq!(f.frame.pin_count(), 2);
        assert!(f.frame.try_get_data_mut().is_none());
        drop(r1);
        drop(r2);

        let w = f.write();
        assert!(f.frame.try_get_data().is_none());
        drop(w);
        assert!(f.frame.try_get_data().is_some());
    }

    #[test]
    fn drop_unpins_and_last_guard_makes_evictable() {
        let f = Fixture::new();
        let r1 = f.read();
        let r2 = f.read();
        drop(r1);
        assert_eq!(f.frame.pin_count(), 1);
        assert_eq!(f.replacer.size(), 0);

        drop(r2);
        assert_eq!(f.frame.pin_count(), 0);
        assert_eq!(f.replacer.size(), 1);
        assert_eq!(f.replacer.evict(), Some(0));
    }

    #[test]
    fn flush_writes_dirty_page_to_disk() {
        let f = Fixture::new();
        f.write().data_mut_for_mtr()[PageHeader::SIZE..][..5].copy_from_slice(b"hello");
        let guard = f.read();
        guard.flush(&f.disk_scheduler, &f.log).unwrap();
        assert!(!guard.is_dirty());
        drop(guard);

        let on_disk = f.disk_scheduler.read_page(PAGE).wait().unwrap();
        assert_eq!(&on_disk[PageHeader::SIZE..][..5], b"hello");
    }

    #[test]
    fn flush_skips_clean_page() {
        let f = Fixture::new();
        let guard = f.read();
        guard.flush(&f.disk_scheduler, &f.log).unwrap();
        // Nothing was written, so the page still reads as zeroes.
        let on_disk = f.disk_scheduler.read_page(PAGE).wait().unwrap();
        assert!(on_disk.iter().all(|&b| b == 0));
    }

    #[test]
    #[should_panic(expected = "cannot view a page as")]
    fn oversized_type_panics() {
        let f = Fixture::new();
        let guard = f.read();
        let _ = guard.as_ref::<TooBig>();
    }

    #[test]
    fn guard_can_move_across_threads() {
        let f = Fixture::new();
        let mut guard = f.write();
        let handle = std::thread::spawn(move || {
            header_mut(&mut guard).size = 9;
        });
        handle.join().unwrap();
        let guard = f.read();
        let header = Header::ref_from_prefix(&guard.get_data()[PageHeader::SIZE..])
            .unwrap()
            .0;
        assert_eq!(header.size, 9);
        drop(guard);
        assert_eq!(f.frame.pin_count(), 0);
    }
}
