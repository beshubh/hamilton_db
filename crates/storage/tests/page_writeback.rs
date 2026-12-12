//! Pages written back by the background flusher and through direct I/O.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::PageId;
use storage::Storage;
use storage::buffer::arc_replacer::AccessType;
use storage::buffer::buffer_pool_manager::BufferPoolManager;
use storage::disk::fs::{DirectOsFs, Fs, OsFs};
use storage::page::page_header::PageHeader;
use storage::wal::{Logged, SEGMENT_SIZE};
use tempfile::TempDir;

const AT: usize = PageHeader::SIZE;

fn open(fs: Arc<dyn Fs>, path: &Path, frames: usize) -> Storage {
    storage::open_with(fs, path, frames, None, SEGMENT_SIZE).unwrap()
}

fn bytes(page_id: PageId) -> [u8; 8] {
    (page_id as u64 * 7919).to_le_bytes()
}

fn write(bpm: &BufferPoolManager, page_id: PageId) {
    let mtr = bpm.mtr(Logged::System);
    mtr.write_page(page_id).unwrap().raw_mut()[AT..][..8].copy_from_slice(&bytes(page_id));
    mtr.commit().unwrap();
}

fn assert_holds(bpm: &BufferPoolManager, page_id: PageId) {
    let page = bpm.read_page(page_id, AccessType::Unknown);
    assert_eq!(page.get_data()[AT..][..8], bytes(page_id), "page {page_id}");
}

/// Waits up to 5 seconds for `done`.
fn eventually(mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(5), "timed out");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn the_flusher_cleans_the_cold_end_so_misses_write_nothing() {
    const FRAMES: usize = 16;
    let dir = TempDir::new().unwrap();
    let mut storage = open(Arc::new(OsFs), &dir.path().join("test.db"), FRAMES);
    storage.start_flusher();
    let bpm = Arc::clone(&storage.bpm);
    let pages: Vec<PageId> = (0..2 * FRAMES).map(|_| bpm.new_page()).collect();
    for &page_id in &pages[..FRAMES] {
        write(&bpm, page_id);
    }

    // The first miss finds every frame dirty, writes its victim and wakes
    // the flusher, which writes the rest.
    drop(bpm.read_page(pages[FRAMES], AccessType::Unknown));
    assert_eq!(bpm.stats().victim_writes, 1);
    eventually(|| bpm.stats().flusher_writes == FRAMES as u64 - 1);

    for &page_id in &pages[FRAMES + 1..] {
        drop(bpm.read_page(page_id, AccessType::Unknown));
    }
    assert_eq!(bpm.stats().victim_writes, 1);
    for &page_id in &pages[..FRAMES] {
        assert_holds(&bpm, page_id);
    }
}

#[test]
fn the_flusher_keeps_pages_apart_under_churn() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let mut storage = open(Arc::new(OsFs), &path, 8);
    storage.start_flusher();
    let bpm = Arc::clone(&storage.bpm);
    let pages: Vec<PageId> = (0..200).map(|_| bpm.new_page()).collect();
    for round in 0..3 {
        for &page_id in pages.iter().skip(round).step_by(2) {
            write(&bpm, page_id);
        }
    }
    for &page_id in &pages {
        assert_holds(&bpm, page_id);
    }
    drop(bpm);
    storage.close().unwrap();

    let storage = open(Arc::new(OsFs), &path, 8);
    for &page_id in &pages {
        assert_holds(&storage.bpm, page_id);
    }
}

#[test]
fn direct_io_reads_back_what_evictions_and_checkpoints_wrote() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.db");
    let storage = open(Arc::new(DirectOsFs), &path, 8);
    let bpm = Arc::clone(&storage.bpm);
    let pages: Vec<PageId> = (0..100).map(|_| bpm.new_page()).collect();
    for &page_id in &pages {
        write(&bpm, page_id);
    }
    assert!(bpm.stats().victim_writes > 0);
    for &page_id in &pages {
        assert_holds(&bpm, page_id);
    }
    drop(bpm);
    storage.close().unwrap();

    let storage = open(Arc::new(DirectOsFs), &path, 8);
    for &page_id in &pages {
        assert_holds(&storage.bpm, page_id);
    }
}
