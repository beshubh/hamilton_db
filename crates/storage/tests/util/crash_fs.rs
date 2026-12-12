//! An in-memory `Fs` that records every write, size change, sync, replace,
//! removal, rename and directory sync, so a test can build the files a crash
//! after any of them would leave behind: what was synced, plus some, all or
//! none of what was not.
#![allow(dead_code)]

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use storage::disk::fs::{Fs, FsFile};

#[derive(Clone, Debug)]
enum Event {
    Write {
        path: PathBuf,
        offset: u64,
        bytes: Vec<u8>,
    },
    SetSize {
        path: PathBuf,
        size: u64,
    },
    Sync {
        path: PathBuf,
    },
    Replace {
        path: PathBuf,
        bytes: Vec<u8>,
    },
    Remove {
        path: PathBuf,
    },
    Rename {
        from: PathBuf,
        to: PathBuf,
    },
    SyncDir {
        dir: PathBuf,
    },
}

/// What a crash does with each write, and each rename, not synced yet.
#[derive(Clone, Copy, Debug)]
pub enum Lost {
    /// Every write reached the disk, as when only the process dies.
    Nothing,
    /// No write reached the disk.
    Everything,
    /// Each write reached the disk whole, in part, or not at all.
    Some(u64),
}

/// The files as one moment left them: synced contents and the writes since.
#[derive(Clone, Default)]
struct Files {
    files: BTreeMap<PathBuf, File>,
    /// Every file removed since the first fs, as it was then. Crashes keep
    /// them, for `with_removed`.
    removed: BTreeMap<PathBuf, Vec<u8>>,
    /// Renames, from and to, that no directory sync has made durable yet,
    /// oldest first. A crash keeps the oldest few, as a journal would.
    renamed: Vec<(PathBuf, PathBuf)>,
}

#[derive(Clone, Default)]
struct File {
    /// What reads see.
    current: Vec<u8>,
    /// What the last sync made durable.
    durable: Vec<u8>,
    /// Writes since the last sync, oldest first.
    unsynced: Vec<(u64, Vec<u8>)>,
}

impl Files {
    fn apply(&mut self, event: &Event) {
        match event {
            Event::Write {
                path,
                offset,
                bytes,
            } => {
                let file = self.files.entry(path.clone()).or_default();
                write_at(&mut file.current, *offset, bytes);
                file.unsynced.push((*offset, bytes.clone()));
            }
            Event::SetSize { path, size } => {
                let file = self.files.entry(path.clone()).or_default();
                file.current.resize(*size as usize, 0);
            }
            Event::Sync { path } => {
                let file = self.files.entry(path.clone()).or_default();
                file.durable = file.current.clone();
                file.unsynced.clear();
            }
            // Like `OsFs`, both sync the directory.
            Event::Replace { path, bytes } => {
                let file = self.files.entry(path.clone()).or_default();
                file.current = bytes.clone();
                file.durable = bytes.clone();
                file.unsynced.clear();
                self.sync_dir(path.parent());
            }
            Event::Remove { path } => {
                if let Some(file) = self.files.remove(path) {
                    self.removed.insert(path.clone(), file.current);
                }
                self.sync_dir(path.parent());
            }
            // Unsynced writes travel with the file and can still be lost.
            Event::Rename { from, to } => {
                let file = self.files.remove(from).expect("renamed a file");
                self.files.insert(to.clone(), file);
                self.renamed.push((from.clone(), to.clone()));
            }
            Event::SyncDir { dir } => self.sync_dir(Some(dir)),
        }
    }

    fn sync_dir(&mut self, dir: Option<&Path>) {
        self.renamed.retain(|(_, to)| to.parent() != dir);
    }

    /// The files a crash would leave: each one's durable contents with the
    /// writes since applied as `lost` says, as are the renames since. A size
    /// change not synced is lost, but a write that lands past the end makes
    /// the file longer.
    fn crash(&self, lost: Lost) -> Self {
        let mut rng = match lost {
            Lost::Some(seed) => seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
            _ => 1,
        };
        let mut files: BTreeMap<_, _> = self
            .files
            .iter()
            .map(|(path, file)| {
                let mut bytes = file.durable.clone();
                for (offset, write) in &file.unsynced {
                    let kept = match lost {
                        Lost::Nothing => write.len(),
                        Lost::Everything => 0,
                        Lost::Some(_) => match next(&mut rng) % 3 {
                            0 => write.len(),
                            1 => 0,
                            _ => next(&mut rng) as usize % write.len().max(1),
                        },
                    };
                    write_at(&mut bytes, *offset, &write[..kept]);
                }
                let file = File {
                    current: bytes.clone(),
                    durable: bytes,
                    unsynced: Vec::new(),
                };
                (path.clone(), file)
            })
            .collect();
        let kept = match lost {
            Lost::Nothing => self.renamed.len(),
            Lost::Everything => 0,
            Lost::Some(_) => next(&mut rng) as usize % (self.renamed.len() + 1),
        };
        for (from, to) in self.renamed[kept..].iter().rev() {
            let file = files.remove(to).expect("a renamed file stays");
            files.insert(from.clone(), file);
        }
        Self {
            files,
            removed: self.removed.clone(),
            renamed: Vec::new(),
        }
    }
}

/// The files as they were after some event, for `for_each_moment`, and
/// whether the fs recycles.
pub struct Moment<'a>(&'a Files, bool);

impl Moment<'_> {
    /// A new fs holding the files a crash at this moment would leave.
    pub fn crash(&self, lost: Lost) -> CrashFs {
        CrashFs::from(self.0.crash(lost), self.1)
    }
}

/// An `Fs` whose files live in memory and record what happens to them.
#[derive(Clone)]
pub struct CrashFs(Arc<Shared>);

struct Shared {
    state: Mutex<State>,
    /// How long each sync takes before what it covers is durable.
    sync_delay: Mutex<Duration>,
    /// What `Fs::recycles` says. Fs copies made from this one keep it.
    recycles: bool,
}

struct State {
    /// The files when this fs was made.
    start: Files,
    now: Files,
    /// Everything since `start`, in order.
    events: Vec<Event>,
    locked: HashSet<PathBuf>,
}

impl CrashFs {
    pub fn new() -> Self {
        Self::from(Files::default(), false)
    }

    /// A new fs on which the log keeps segments it is done with as spares.
    pub fn recycling() -> Self {
        Self::from(Files::default(), true)
    }

    fn from(files: Files, recycles: bool) -> Self {
        Self(Arc::new(Shared {
            state: Mutex::new(State {
                start: files.clone(),
                now: files,
                events: Vec::new(),
                locked: HashSet::new(),
            }),
            sync_delay: Mutex::new(Duration::ZERO),
            recycles,
        }))
    }

    /// Makes each sync take `delay` before what it covers is durable, as a
    /// disk's flush takes time.
    pub fn slow_syncs(&self, delay: Duration) {
        *self.0.sync_delay.lock() = delay;
    }

    /// Writes, size changes, syncs, replaces, removals, renames and
    /// directory syncs so far.
    pub fn num_events(&self) -> usize {
        self.0.state.lock().events.len()
    }

    /// A new fs holding the files a crash right after the first `n` events
    /// would leave, recording from there.
    pub fn crash_after(&self, n: usize, lost: Lost) -> CrashFs {
        Self::from(self.files_after(n).crash(lost), self.0.recycles)
    }

    fn files_after(&self, n: usize) -> Files {
        let state = self.0.state.lock();
        let mut files = state.start.clone();
        for event in &state.events[..n] {
            files.apply(event);
        }
        files
    }

    /// Calls `f` with each moment since this fs was made, in order: before
    /// the first event, then after each.
    pub fn for_each_moment(&self, mut f: impl FnMut(usize, Moment<'_>)) {
        let (mut files, events) = {
            let state = self.0.state.lock();
            (state.start.clone(), state.events.clone())
        };
        let recycles = self.0.recycles;
        f(0, Moment(&files, recycles));
        for (n, event) in events.iter().enumerate() {
            files.apply(event);
            f(n + 1, Moment(&files, recycles));
        }
    }

    /// A new fs holding the files as they are now, as a crash that loses
    /// nothing would leave them.
    pub fn crash_now(&self) -> CrashFs {
        self.crash_after(self.num_events(), Lost::Nothing)
    }

    /// A new fs holding the files as they are now, and every file removed
    /// since the first fs this one was crashed from, as it was then.
    pub fn with_removed(&self) -> CrashFs {
        let mut files = self.files_after(self.num_events()).crash(Lost::Nothing);
        for (path, bytes) in std::mem::take(&mut files.removed) {
            files.files.entry(path).or_insert_with(|| File {
                current: bytes.clone(),
                durable: bytes,
                unsynced: Vec::new(),
            });
        }
        Self::from(files, self.0.recycles)
    }

    /// The paths of the files in `dir` now, in order.
    pub fn files_in(&self, dir: &Path) -> Vec<PathBuf> {
        let state = self.0.state.lock();
        let in_dir = state
            .now
            .files
            .keys()
            .filter(|path| path.parent() == Some(dir));
        in_dir.cloned().collect()
    }

    /// The contents of `path` now.
    pub fn contents(&self, path: &Path) -> Vec<u8> {
        let state = self.0.state.lock();
        state
            .now
            .files
            .get(path)
            .map_or_else(Vec::new, |file| file.current.clone())
    }

    /// A copy of this fs where `path` holds `bytes`, synced.
    pub fn with_contents(&self, path: &Path, bytes: &[u8]) -> CrashFs {
        let fs = self.crash_now();
        fs.record(Event::Replace {
            path: path.to_owned(),
            bytes: bytes.to_vec(),
        });
        fs.crash_now()
    }

    /// A copy of this fs without the file at `path`.
    pub fn without(&self, path: &Path) -> CrashFs {
        let fs = self.crash_now();
        let mut state = fs.0.state.lock();
        state.now.files.remove(path);
        state.start = state.now.clone();
        drop(state);
        fs
    }

    fn record(&self, event: Event) {
        let mut state = self.0.state.lock();
        state.now.apply(&event);
        state.events.push(event);
    }
}

impl Fs for CrashFs {
    fn open(&self, path: &Path) -> io::Result<Box<dyn FsFile>> {
        self.0
            .state
            .lock()
            .now
            .files
            .entry(path.to_owned())
            .or_default();
        Ok(Box::new(Handle {
            fs: self.clone(),
            path: path.to_owned(),
            locked: Mutex::new(false),
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        let state = self.0.state.lock();
        Ok(state.now.files.get(path).map(|file| file.current.clone()))
    }

    fn replace(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        self.record(Event::Replace {
            path: path.to_owned(),
            bytes: bytes.to_vec(),
        });
        Ok(())
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.record(Event::Remove {
            path: path.to_owned(),
        });
        Ok(())
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<OsString>> {
        let names = self
            .files_in(dir)
            .into_iter()
            .map(|path| path.file_name().expect("a file has a name").to_os_string());
        Ok(names.collect())
    }

    fn recycles(&self) -> bool {
        self.0.recycles
    }

    /// Two events, as `RecyclingFs` takes two steps: the rename, which a
    /// crash may undo, then the directory sync that makes it durable.
    /// Renaming over a file is refused, as a crash could not bring it back.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let exists = |path: &Path| self.0.state.lock().now.files.contains_key(path);
        if !exists(from) || exists(to) {
            return Err(io::Error::other(format!(
                "cannot rename {} to {}",
                from.display(),
                to.display()
            )));
        }
        self.record(Event::Rename {
            from: from.to_owned(),
            to: to.to_owned(),
        });
        let dir = to.parent().unwrap_or(Path::new(""));
        self.record(Event::SyncDir {
            dir: dir.to_owned(),
        });
        Ok(())
    }
}

struct Handle {
    fs: CrashFs,
    path: PathBuf,
    locked: Mutex<bool>,
}

impl Handle {
    /// Runs `f` on what reads see of the file now. Fails once the file is
    /// removed or renamed, where a real handle would go on, so that a test
    /// sees code touch a file it moved away.
    fn with_current<T>(&self, f: impl FnOnce(&[u8]) -> T) -> io::Result<T> {
        let state = self.fs.0.state.lock();
        match state.now.files.get(&self.path) {
            Some(file) => Ok(f(&file.current)),
            None => Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{} was removed", self.path.display()),
            )),
        }
    }

    fn record(&self, event: Event) -> io::Result<()> {
        self.with_current(|_| ())?;
        self.fs.record(event);
        Ok(())
    }
}

impl FsFile for Handle {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.with_current(|data| {
            let start = (offset as usize).min(data.len());
            let n = buf.len().min(data.len() - start);
            buf[..n].copy_from_slice(&data[start..start + n]);
            n
        })
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.record(Event::Write {
            path: self.path.clone(),
            offset,
            bytes: buf.to_vec(),
        })
    }

    fn size(&self) -> io::Result<u64> {
        self.with_current(|data| data.len() as u64)
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.record(Event::SetSize {
            path: self.path.clone(),
            size,
        })
    }

    fn sync(&self) -> io::Result<()> {
        std::thread::sleep(*self.fs.0.sync_delay.lock());
        self.record(Event::Sync {
            path: self.path.clone(),
        })
    }

    fn try_lock(&self) -> io::Result<bool> {
        let mut locked = self.locked.lock();
        if !*locked {
            *locked = self.fs.0.state.lock().locked.insert(self.path.clone());
        }
        Ok(*locked)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        if *self.locked.get_mut() {
            self.fs.0.state.lock().locked.remove(&self.path);
        }
    }
}

fn write_at(data: &mut Vec<u8>, offset: u64, bytes: &[u8]) {
    let end = offset as usize + bytes.len();
    if data.len() < end {
        data.resize(end, 0);
    }
    data[offset as usize..end].copy_from_slice(bytes);
}

/// xorshift64: deterministic and dependency-free.
pub fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}
