//! Every change a store makes to its files goes through here: creating, writing,
//! truncating, syncing, renaming and removing files and directories. Reads do not (they
//! use `read_exact_at` on handles from `block::handle`).
//!
//! Two test hooks, both off unless a test turns them on, cost one relaxed atomic load per
//! change otherwise:
//!
//! - **Tracing** ([`trace_start`] / [`trace_take`]): every change is recorded in the order
//!   it happened, with its bytes, so the power-loss simulator (`powerloss`) can work out
//!   what a disk could hold if the power went at any point. Syncs are recorded and not done
//!   while tracing: what is durable is the simulator's to decide. [`mark`] adds a note
//!   (an acknowledgement, a delete) at its place among the changes.
//! - **Faults** ([`fail`]): from the Nth change on, changes fail with an I/O error or "disk
//!   full" instead of happening; see [`FaultPlan`]. Syncs are not done while faults are
//!   on either (no power is cut: only the answers matter).
//!
//! While either is on, changes run one at a time under one lock, so the trace's order is
//! the order they happened in.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// One change, as the trace records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Mkdir(PathBuf),
    /// Created, or cut to nothing if it existed.
    Create(PathBuf),
    Write { path: PathBuf, off: u64, data: Vec<u8> },
    SetLen { path: PathBuf, len: u64 },
    /// The file's data made durable (not its name: that takes [`Op::SyncDir`]).
    Sync(PathBuf),
    /// The directory's entries made durable.
    SyncDir(PathBuf),
    /// A file sync that failed by plan with [`FaultPlan::lose`] while tracing: what was
    /// written since the file's last good sync never reaches the disk, though the file still
    /// reads it (as on Linux, which marks the pages clean after a writeback error).
    SyncLost(PathBuf),
    Rename(PathBuf, PathBuf),
    Remove(PathBuf),
    RemoveDir(PathBuf),
    Mark(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    /// `EIO`.
    Io,
    /// `ENOSPC`.
    Full,
}

/// Changes from number `at` on (counting from 0 at [`fail`]) fail with `kind`: only that
/// one when `sticky` is false, every later one too when true (a disk that stays full).
/// With `only` set, just changes of that kind count and fail (`"write"`, `"sync"`,
/// `"syncdir"`, `"rename"`, `"remove"`, `"create"`, `"setlen"`, `"mkdir"`). With `lose`,
/// a file sync that fails also loses what it was to make durable: the bytes written since
/// the file's last good sync turn to zeros, as Linux may do after a writeback error (it
/// marks the pages clean, and a later sync that succeeds does not bring them back). While
/// tracing, the loss is hidden as on Linux: the file still reads what was written, and the
/// trace notes [`Op::SyncLost`] for the power-loss model, whose disk never gets those bytes.
#[derive(Debug, Clone)]
pub struct FaultPlan {
    pub at: u64,
    pub kind: FaultKind,
    pub sticky: bool,
    pub only: Option<&'static str>,
    pub lose: bool,
}

struct State {
    trace: Option<Vec<Op>>,
    fault: Option<FaultPlan>,
    /// Changes counted since the fault plan was set.
    count: u64,
    /// Faults returned so far, by kind of change.
    failed: Vec<&'static str>,
}

static ON: AtomicBool = AtomicBool::new(false);
static STATE: Mutex<State> = Mutex::new(State { trace: None, fault: None, count: 0, failed: Vec::new() });

thread_local! {
    /// Set when this thread's last change failed by plan.
    static INJECTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn refresh(s: &State) {
    ON.store(s.trace.is_some() || s.fault.is_some(), Ordering::SeqCst);
}

/// Start recording every change (dropping anything recorded before).
pub fn trace_start() {
    let mut s = STATE.lock().unwrap();
    s.trace = Some(Vec::new());
    refresh(&s);
}

/// Stop recording and return what was recorded.
pub fn trace_take() -> Vec<Op> {
    let mut s = STATE.lock().unwrap();
    let t = s.trace.take().unwrap_or_default();
    refresh(&s);
    t
}

pub fn tracing() -> bool {
    ON.load(Ordering::Relaxed) && STATE.lock().unwrap().trace.is_some()
}

/// Record `op` if tracing; whether it was.
fn note(op: Op) -> bool {
    let mut s = STATE.lock().unwrap();
    match &mut s.trace {
        Some(t) => {
            t.push(op);
            true
        }
        None => false,
    }
}

/// Add a note to the trace at this point (nothing when not tracing).
pub fn mark(note: impl FnOnce() -> String) {
    if !ON.load(Ordering::Relaxed) {
        return;
    }
    let mut s = STATE.lock().unwrap();
    if let Some(t) = &mut s.trace {
        t.push(Op::Mark(note()));
    }
}

/// Fail changes as `plan` says, until [`fail_clear`].
pub fn fail(plan: FaultPlan) {
    let mut s = STATE.lock().unwrap();
    s.fault = Some(plan);
    s.count = 0;
    s.failed.clear();
    refresh(&s);
}

/// Stop failing; returns how many changes were counted and how many failed.
pub fn fail_clear() -> (u64, u64) {
    let mut s = STATE.lock().unwrap();
    s.fault = None;
    let r = (s.count, s.failed.len() as u64);
    refresh(&s);
    r
}

/// The kinds of the changes failed so far by the current plan, in order.
pub fn failed_kinds() -> Vec<&'static str> {
    STATE.lock().unwrap().failed.clone()
}

/// Run change `act` of kind `kind`: counted and maybe failed, then recorded as `rec` gives
/// it from its result.
fn run<T>(kind: &'static str, act: impl FnOnce(bool) -> io::Result<T>, rec: impl FnOnce(&T) -> Option<Op>) -> io::Result<T> {
    if !ON.load(Ordering::Relaxed) {
        return act(false);
    }
    let mut s = STATE.lock().unwrap();
    if let Some(p) = s.fault.clone()
        && p.only.is_none_or(|o| o == kind)
    {
        let n = s.count;
        s.count += 1;
        if n == p.at || (p.sticky && n > p.at) {
            s.failed.push(kind);
            INJECTED.set(p.lose);
            return Err(match p.kind {
                FaultKind::Io => io::Error::from_raw_os_error(libc::EIO),
                FaultKind::Full => io::Error::from_raw_os_error(libc::ENOSPC),
            });
        }
    }
    let skip_sync = s.trace.is_some() || s.fault.is_some();
    let r = act(skip_sync)?;
    if let Some(t) = &mut s.trace
        && let Some(op) = rec(&r)
    {
        t.push(op);
    }
    Ok(r)
}

/// A file the store writes. Writes go to the file as they come: wrap it in a `BufWriter`
/// to gather small ones.
#[derive(Debug)]
pub struct WFile {
    f: File,
    path: PathBuf,
    /// Where the next write lands: files are written front to back or appended to.
    pos: u64,
    /// `pos` at the last sync that worked (for [`FaultPlan::lose`]).
    synced: std::sync::atomic::AtomicU64,
}

impl WFile {
    /// The file, for reading.
    pub fn file(&self) -> &File {
        &self.f
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> io::Result<u64> {
        Ok(self.f.metadata()?.len())
    }

    pub fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Cut or extend the file to `len`; later writes go at the new end if they went past it.
    pub fn set_len(&mut self, len: u64) -> io::Result<()> {
        let (f, path) = (&self.f, &self.path);
        run("setlen", |_| f.set_len(len), |_| Some(Op::SetLen { path: path.clone(), len }))?;
        self.pos = self.pos.min(len);
        self.synced.fetch_min(len, Ordering::Relaxed);
        Ok(())
    }

    /// Make the file's data durable: `fsync`, or `F_FULLFSYNC` on macOS with
    /// [`crate::SyncMode::Full`]. Nothing with [`crate::SyncMode::Os`].
    pub fn sync(&self, mode: crate::SyncMode) -> io::Result<()> {
        if mode == crate::SyncMode::Os {
            return Ok(());
        }
        let (f, path) = (&self.f, &self.path);
        INJECTED.set(false);
        match run("sync", |skip| if skip { Ok(()) } else { sync_handle(f, mode) }, |_| Some(Op::Sync(path.clone()))) {
            Ok(()) => {
                self.synced.store(self.pos, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                let synced = self.synced.load(Ordering::Relaxed);
                if INJECTED.take() && self.pos > synced && !note(Op::SyncLost(self.path.clone())) {
                    use std::os::unix::fs::FileExt;
                    let lost = vec![0u8; (self.pos - synced) as usize];
                    OpenOptions::new().write(true).open(&self.path)?.write_all_at(&lost, synced)?;
                }
                Err(e)
            }
        }
    }
}

impl Write for WFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let (pos, f, path) = (self.pos, &mut self.f, &self.path);
        let n = run("write", |_| f.write(buf), |&n| Some(Op::Write { path: path.clone(), off: pos, data: buf[..n].to_vec() }))?;
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn sync_handle(f: &File, mode: crate::SyncMode) -> io::Result<()> {
    match mode {
        crate::SyncMode::Full => f.sync_all(),
        crate::SyncMode::Fsync => {
            use std::os::fd::AsRawFd;
            if unsafe { libc::fsync(f.as_raw_fd()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        crate::SyncMode::Os => Ok(()),
    }
}

/// Create `path` for writing, cutting it to nothing if it exists.
pub fn create(path: &Path) -> io::Result<WFile> {
    let f = run("create", |_| OpenOptions::new().write(true).create(true).truncate(true).open(path), |_| Some(Op::Create(path.to_path_buf())))?;
    Ok(WFile { f, path: path.to_path_buf(), pos: 0, synced: Default::default() })
}

/// Create `path` for writing; an error if it exists.
pub fn create_new(path: &Path) -> io::Result<WFile> {
    let f = run("create", |_| OpenOptions::new().write(true).create_new(true).open(path), |_| Some(Op::Create(path.to_path_buf())))?;
    Ok(WFile { f, path: path.to_path_buf(), pos: 0, synced: Default::default() })
}

/// Open `path` for writing, creating it empty if it is not there (it is never cut back).
pub fn open_or_create(path: &Path) -> io::Result<File> {
    match run("create", |_| OpenOptions::new().write(true).create_new(true).open(path), |_| Some(Op::Create(path.to_path_buf()))) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => OpenOptions::new().write(true).open(path),
        r => r,
    }
}

/// Open an existing file to append to it.
pub fn open_append(path: &Path) -> io::Result<WFile> {
    let f = OpenOptions::new().append(true).open(path)?;
    let pos = f.metadata()?.len();
    Ok(WFile { f, path: path.to_path_buf(), pos, synced: pos.into() })
}

/// Open an existing file to read it and change its length.
pub fn open_rw(path: &Path) -> io::Result<WFile> {
    let f = OpenOptions::new().read(true).write(true).open(path)?;
    let pos = f.metadata()?.len();
    Ok(WFile { f, path: path.to_path_buf(), pos, synced: pos.into() })
}

/// Make the entries of directory `dir` durable (files created, renamed or removed in it).
pub fn sync_dir(dir: &Path, mode: crate::SyncMode) -> io::Result<()> {
    if mode == crate::SyncMode::Os {
        return Ok(());
    }
    run("syncdir", |skip| if skip { Ok(()) } else { sync_handle(&File::open(dir)?, mode) }, |_| Some(Op::SyncDir(dir.to_path_buf())))
}

/// Rename `from` to `to`, replacing `to` if it exists (atomically: both in one directory).
pub fn rename(from: &Path, to: &Path) -> io::Result<()> {
    run("rename", |_| fs::rename(from, to), |_| Some(Op::Rename(from.to_path_buf(), to.to_path_buf())))
}

pub fn remove_file(path: &Path) -> io::Result<()> {
    run("remove", |_| fs::remove_file(path), |_| Some(Op::Remove(path.to_path_buf())))
}

/// Remove `path` if it is there; a missing file is not an error.
pub fn remove_if_there(path: &Path) -> io::Result<()> {
    match remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
}

/// Create `path` and any missing parents; returns whether `path` was created (so the
/// caller knows to make its parent's entry durable).
pub fn create_dir_all(path: &Path) -> io::Result<bool> {
    if path.is_dir() {
        return Ok(false);
    }
    if let Some(p) = path.parent()
        && !p.as_os_str().is_empty()
    {
        create_dir_all(p)?;
    }
    match run("mkdir", |_| fs::create_dir(path), |_| Some(Op::Mkdir(path.to_path_buf()))) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => Ok(false),
        Err(e) => Err(e),
    }
}

/// Create directory `path` and any missing parents, making each new entry durable in its
/// parent: syncing the files inside a new directory does not make the directory itself
/// survive a power cut.
pub fn create_dir_durable(path: &Path, mode: crate::SyncMode) -> io::Result<()> {
    if path.is_dir() {
        return Ok(());
    }
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(p) = parent {
        create_dir_durable(p, mode)?;
    }
    match run("mkdir", |_| fs::create_dir(path), |_| Some(Op::Mkdir(path.to_path_buf()))) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => return Ok(()),
        r => r?,
    }
    sync_dir(parent.unwrap_or(Path::new(".")), mode)
}

/// Remove directory `path` and everything in it, deepest first.
pub fn remove_dir_all(path: &Path) -> io::Result<()> {
    for e in fs::read_dir(path)? {
        let e = e?;
        let p = e.path();
        if e.file_type()?.is_dir() {
            remove_dir_all(&p)?;
        } else {
            remove_file(&p)?;
        }
    }
    run("remove", |_| fs::remove_dir(path), |_| Some(Op::RemoveDir(path.to_path_buf())))
}
