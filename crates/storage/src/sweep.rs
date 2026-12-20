//! What the startup sweep must look at, kept while the database runs and
//! saved with each checkpoint.
//!
//! Garbage collection queues its work in memory, so a crash loses the
//! queue, and the open that follows has to find the garbage by itself
//! (`Catalog::sweep`). Reading every page and every index entry to do that
//! costs the whole database. This state is what makes the search small:
//!
//! - **Pages.** A table page is flagged while it may hold a tuple
//!   [`TableHeap::reclaim`](crate::table::table_heap::TableHeap::reclaim)
//!   would take: one whose newest version is deleted and not yet dead. The
//!   flag goes on inside the mini-transaction that deletes the tuple
//!   ([`MtrPage::apply`](crate::wal::MtrPage::apply)) and comes off, under
//!   a page latch, only once a logged reclaim has left no such tuple on the
//!   page. So an extra flag costs one page read and a missing flag cannot
//!   happen while the page is latched.
//! - **Entries.** An index entry is a candidate while it is retired and
//!   still in its tree: `Transaction::retire_entry` adds it, the removal
//!   from the tree takes it away, and garbage collection *keeping* an entry
//!   does not, because what keeps it is an older version that the next
//!   crash loses. Entries are recorded when the writer retires them, not
//!   when its transaction ends, so a transaction still running at a
//!   checkpoint has its retirements saved too.
//!
//! Only checkpoints save this state, which is what makes a flag that was
//! cleared in memory read as set again after a crash: the clearing is only
//! durable once the reclaim or removal that caused it is.
//!
//! A checkpoint is too rare to be the only thing that saves a retirement,
//! though: a crash after one loses every entry retired since, and no page
//! holds the key of a version an update overwrote. So the writer logs the
//! entries it retires as it retires them, in a `Retired` record, which the
//! commit it precedes makes durable; recovery reads them back
//! ([`crate::wal::recovery`]). A retirement is therefore in the saved state,
//! or in the log after the checkpoint that saved it, or in both.
//!
//! Each part has a cap. Past it a checkpoint saves the whole-sweep flag
//! instead, and the next open sweeps everything. Nothing here may be lost
//! quietly.

use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use common::{PageId, Rid, SlotId, Tuple};
use parking_lot::Mutex;

use crate::error::{Result, StorageError};
use crate::index::RowLocator;

/// Pages this state holds at most: 4 MB of page ids, and a sweep that
/// reads them all costs what a million page reads cost. Past it the next
/// open sweeps whole, which is cheaper than reading most of the database
/// twice.
const MAX_PAGES: usize = 1 << 20;

/// Bytes of candidate entries this state holds at most.
const MAX_ENTRY_BYTES: usize = 32 << 20;

/// A saved state holding nothing, for a database that has never been
/// checkpointed: it has no page of ours either, so a sweep of it would find
/// nothing. See `Checkpoint::decode`.
pub(crate) const NOTHING_SAVED: &[u8] = &[0];

/// An index entry that may be garbage: the key and locator it holds, in the
/// tree whose header page is `header`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Candidate {
    pub header: PageId,
    pub key: Vec<u8>,
    pub locator: Locator,
}

/// A [`RowLocator`] as this state stores it: owned, hashable and saveable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Locator {
    Rid(PageId, SlotId),
    PrimaryKey(Vec<u8>),
}

impl Locator {
    fn of(locator: &RowLocator) -> Self {
        match locator {
            RowLocator::Rid(rid) => Self::Rid(rid.page_id, rid.slot),
            RowLocator::PrimaryKey(key) => Self::PrimaryKey(key.data().to_vec()),
        }
    }

    pub fn as_row_locator(&self) -> RowLocator {
        match self {
            Self::Rid(page_id, slot) => RowLocator::Rid(Rid::new(*page_id, *slot)),
            Self::PrimaryKey(key) => RowLocator::PrimaryKey(Tuple::from_bytes(key.clone())),
        }
    }
}

/// How much the sweep has to look at, for a caller that only reports it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SweepScope {
    pub full: bool,
    pub pages: usize,
    pub entries: usize,
}

/// What the sweep has to look at. `full` means look at everything.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SweepWork {
    pub full: bool,
    pub pages: Vec<PageId>,
    pub entries: Vec<Candidate>,
}

/// The flagged pages and candidate entries of an open database. The buffer
/// pool holds it; see the module's documentation.
#[derive(Default)]
pub struct SweepState {
    pages: Mutex<BTreeSet<PageId>>,
    entries: Mutex<Measured<HashSet<Candidate>>>,
    /// Set while what is in memory is known to be short of the garbage on
    /// disk, so only a whole sweep finds it all.
    full: AtomicBool,
}

/// A collection kept with the bytes it would be saved as, so that it can be
/// given up on before it grows without bound.
#[derive(Default)]
struct Measured<T> {
    held: T,
    bytes: usize,
}

impl SweepState {
    /// Flags `page_id` as a table page that may hold a tuple to reclaim.
    /// Called inside the mtr that leaves the tuple deleted, under the
    /// page's write latch.
    pub(crate) fn flag(&self, page_id: PageId) {
        if self.needs_full() {
            return;
        }
        let mut pages = self.pages.lock();
        if self.needs_full() {
            return;
        }
        if pages.len() >= MAX_PAGES && !pages.contains(&page_id) {
            self.full.store(true, Ordering::Release);
            pages.clear();
            *self.entries.lock() = Measured::default();
            return;
        }
        pages.insert(page_id);
    }

    /// Takes the flag off `page_id`. Only for a caller holding the page's
    /// write latch that has just seen the page hold no deleted tuple, or
    /// for a page that is freed.
    pub(crate) fn unflag(&self, page_id: PageId) {
        self.pages.lock().remove(&page_id);
    }

    /// Records that `key` for `locator`, in the tree whose header page is
    /// `header`, is retired: garbage once no version a reader may see needs
    /// it.
    pub(crate) fn retired(&self, header: PageId, key: &[u8], locator: &RowLocator) {
        if self.needs_full() {
            return;
        }
        self.note(Candidate::new(header, key, locator));
    }

    /// Records `candidate`: an entry that is retired and still in its tree,
    /// as the writer retired it or as a `Retired` record in the log named
    /// it.
    pub(crate) fn note(&self, candidate: Candidate) {
        if self.needs_full() {
            return;
        }
        let mut entries = self.entries.lock();
        if self.needs_full() {
            return;
        }
        if entries.bytes >= MAX_ENTRY_BYTES && !entries.held.contains(&candidate) {
            self.full.store(true, Ordering::Release);
            *entries = Measured::default();
            drop(entries);
            let mut pages = self.pages.lock();
            if self.needs_full() {
                pages.clear();
            }
            return;
        }
        let len = candidate.saved_len();
        if entries.held.insert(candidate) {
            entries.bytes += len;
        }
    }

    /// Records that the entry has left its tree, so nothing needs to check
    /// it again.
    pub(crate) fn removed(&self, header: PageId, key: &[u8], locator: &RowLocator) {
        let mut entries = self.entries.lock();
        if entries.held.is_empty() {
            return;
        }
        let gone = entries.held.take(&Candidate {
            header,
            key: key.to_vec(),
            locator: Locator::of(locator),
        });
        if let Some(gone) = gone {
            entries.bytes -= gone.saved_len();
        }
    }

    /// Drops every candidate belonging to a tree whose header page is in
    /// `headers`, once that tree's free has been logged.
    pub(crate) fn drop_headers(&self, headers: &[PageId]) {
        let mut entries = self.entries.lock();
        if entries.held.is_empty() {
            return;
        }
        let mut removed = 0;
        entries.held.retain(|entry| {
            if headers.contains(&entry.header) {
                removed += entry.saved_len();
                false
            } else {
                true
            }
        });
        entries.bytes -= removed;
    }

    /// Whether only a sweep of every page and entry finds all the garbage.
    pub fn needs_full(&self) -> bool {
        self.full.load(Ordering::Acquire)
    }

    /// Says that only a whole sweep finds all the garbage: for an open
    /// whose saved state is missing or too large to have been saved.
    pub fn require_full(&self) {
        let (mut pages, mut entries) = (self.pages.lock(), self.entries.lock());
        self.full.store(true, Ordering::Release);
        pages.clear();
        *entries = Measured::default();
    }

    /// How much the sweep must look at now.
    pub fn scope(&self) -> SweepScope {
        let (pages, entries) = (self.pages.lock(), self.entries.lock());
        SweepScope {
            full: self.needs_full(),
            pages: pages.len(),
            entries: entries.held.len(),
        }
    }

    /// What the sweep must look at now.
    pub fn work(&self) -> SweepWork {
        let (pages, entries) = (self.pages.lock(), self.entries.lock());
        if self.needs_full() {
            return SweepWork {
                full: true,
                pages: Vec::new(),
                entries: Vec::new(),
            };
        }
        SweepWork {
            full: false,
            pages: pages.iter().copied().collect(),
            entries: entries.held.iter().cloned().collect(),
        }
    }

    /// Forgets everything, for a shutdown that has collected all the
    /// garbage itself and left the marker that says so (`Storage::close`).
    /// What is left is needed by a live row, which a restart keeps.
    pub(crate) fn collected(&self) {
        let (mut pages, mut entries) = (self.pages.lock(), self.entries.lock());
        pages.clear();
        *entries = Measured::default();
        self.full.store(false, Ordering::Release);
    }

    /// For a startup sweep that has just finished with no transactions
    /// running: every dead tuple and entry has been logged as removed, and
    /// anything kept belongs to a live committed row that a later write will
    /// record again if it retires it.
    pub fn swept(&self, _work: &SweepWork) {
        self.collected();
    }

    /// The state as a checkpoint saves it, or as the whole-sweep flag alone
    /// if it is too large for one.
    pub(crate) fn save(&self) -> Vec<u8> {
        let (pages, entries) = (self.pages.lock(), self.entries.lock());
        let full = self.needs_full();
        let mut bytes = Vec::with_capacity(match full {
            true => 1,
            false => 9 + pages.len() * 4 + entries.bytes,
        });
        bytes.push(u8::from(full));
        // The state in memory is short of the truth, so saving it would
        // make the next open trust a part of it.
        if full {
            return bytes;
        }
        put_len(&mut bytes, pages.len());
        pages
            .iter()
            .for_each(|page_id| bytes.extend_from_slice(&page_id.to_le_bytes()));
        put_len(&mut bytes, entries.held.len());
        entries.held.iter().for_each(|entry| entry.save(&mut bytes));
        bytes
    }

    /// Takes over the state `bytes` holds, as `save` wrote it. Replaces
    /// whatever is in memory, so it is for an open, before anything writes.
    pub(crate) fn restore(&self, bytes: &[u8]) -> Result<()> {
        let mut r = Reader(bytes);
        let full = r.u8()? != 0;
        self.full.store(full, Ordering::Release);
        let mut pages = BTreeSet::new();
        let mut entries = HashSet::new();
        if !r.0.is_empty() {
            for _ in 0..r.len()? {
                pages.insert(r.i32()?);
            }
            for _ in 0..r.len()? {
                entries.insert(Candidate::load(&mut r)?);
            }
        }
        if !r.0.is_empty() {
            return Err(corrupt("trailing bytes in the saved sweep state"));
        }
        *self.pages.lock() = pages;
        *self.entries.lock() = Measured {
            bytes: entries.iter().map(Candidate::saved_len).sum(),
            held: entries,
        };
        Ok(())
    }
}

impl Candidate {
    pub(crate) fn new(header: PageId, key: &[u8], locator: &RowLocator) -> Self {
        Self {
            header,
            key: key.to_vec(),
            locator: Locator::of(locator),
        }
    }

    pub(crate) fn saved_len(&self) -> usize {
        8 + self.key.len()
            + match &self.locator {
                Locator::Rid(..) => 7,
                Locator::PrimaryKey(key) => 5 + key.len(),
            }
    }

    pub(crate) fn save(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&self.header.to_le_bytes());
        put_bytes(bytes, &self.key);
        match &self.locator {
            Locator::Rid(page_id, slot) => {
                bytes.push(0);
                bytes.extend_from_slice(&page_id.to_le_bytes());
                bytes.extend_from_slice(&slot.to_le_bytes());
            }
            Locator::PrimaryKey(key) => {
                bytes.push(1);
                put_bytes(bytes, key);
            }
        }
    }

    fn load(r: &mut Reader<'_>) -> Result<Self> {
        let header = r.i32()?;
        let key = r.bytes()?.to_vec();
        let locator = match r.u8()? {
            0 => Locator::Rid(r.i32()?, r.u16()?),
            1 => Locator::PrimaryKey(r.bytes()?.to_vec()),
            tag => return Err(corrupt(&format!("unknown locator {tag}"))),
        };
        Ok(Self {
            header,
            key,
            locator,
        })
    }
}

/// Encodes a retired entry in the same layout as `Candidate::save`, without
/// allocating an intermediate `Candidate`.
pub(crate) fn encode_candidate(
    bytes: &mut Vec<u8>,
    header: PageId,
    key: &[u8],
    locator: &RowLocator,
) {
    bytes.extend_from_slice(&header.to_le_bytes());
    put_bytes(bytes, key);
    match locator {
        RowLocator::Rid(rid) => {
            bytes.push(0);
            bytes.extend_from_slice(&rid.page_id.to_le_bytes());
            bytes.extend_from_slice(&rid.slot.to_le_bytes());
        }
        RowLocator::PrimaryKey(pk) => {
            bytes.push(1);
            put_bytes(bytes, pk.data());
        }
    }
}

/// The candidates a `Retired` record's body holds, as `Candidate::save`
/// wrote them one after another.
pub(crate) fn logged(body: &[u8]) -> Result<Vec<Candidate>> {
    let mut r = Reader(body);
    let mut candidates = Vec::new();
    while !r.0.is_empty() {
        let candidate = Candidate::load(&mut r).map_err(|e| match e {
            StorageError::CorruptMetadata(msg) => StorageError::CorruptLog(msg),
            other => other,
        })?;
        candidates.push(candidate);
    }
    Ok(candidates)
}

fn put_len(bytes: &mut Vec<u8>, len: usize) {
    let len = u32::try_from(len).expect("more than 4 billion of anything on a page");
    bytes.extend_from_slice(&len.to_le_bytes());
}

fn put_bytes(bytes: &mut Vec<u8>, of: &[u8]) {
    put_len(bytes, of.len());
    bytes.extend_from_slice(of);
}

fn corrupt(why: &str) -> StorageError {
    StorageError::CorruptMetadata(why.to_owned())
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (head, rest) = (self.0)
            .split_at_checked(n)
            .ok_or_else(|| corrupt("the saved sweep state is truncated"))?;
        self.0 = rest;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn i32(&mut self) -> Result<PageId> {
        Ok(PageId::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn len(&mut self) -> Result<usize> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.len()?;
        self.take(len)
    }
}
