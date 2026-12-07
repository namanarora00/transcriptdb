//! The power-loss simulator: what a disk could hold if the power went at any point of a
//! run, and a check that a store opened on any such disk lost nothing it acknowledged.
//!
//! A run's file changes are traced ([`crate::fsio`]). [`Disk`] replays them, keeping for
//! every file what is durable (as of its last sync) and what is not yet, and for every
//! directory which entries are durable. [`Disk::crash`] then builds one disk the power cut
//! could leave behind, chosen by a seed:
//!
//! - **File bytes** are durable as of the file's last sync. Each 512-byte sector written
//!   since holds the file's content as of some moment between that sync and the cut, chosen
//!   per sector: later sectors can land while earlier ones do not, and a write can be torn
//!   at any sector boundary. The file's length is its length at some moment in that span,
//!   chosen on its own; where the length runs past what landed, the file reads zeros.
//! - **Directory entries** are durable as of the directory's last sync. Of the creates,
//!   renames and removes since, a prefix landed (file systems journal them in order), each
//!   directory on its own; a rename is all or nothing. A file or directory that no durable
//!   entry reaches is gone, whatever its bytes.
//!
//! Each choice is one of: nothing since the sync landed, everything landed (what a killed
//! process leaves), or a mix.
//!
//! [`run`] drives it: a seeded workload on a store (puts, commits, deletes, rules,
//! compactions, reopenings) is traced; the store is then opened on disks cut at every
//! point of the trace, several disks per point, and each is checked: it opens; every
//! request acknowledged before the cut is there and rebuilds to its bytes (request and
//! response); every session whose delete returned before the cut stays deleted; every
//! request it holds is one that was put, with the right bytes; rules defined before the
//! cut are still defined; and some disks take new writes and are opened once more.

use crate::db::sha256;
use crate::fsio::{self, Op};
use crate::split::{self, Keep};
use crate::server::{self, ServerConfig};
use crate::synth::{self, Rng, SynthRequest};
use crate::{Db, Options, Put, StoreOptions, SyncMode};
use std::cell::Cell;
use std::time::Duration;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};

const SECTOR: u64 = 512;

#[derive(Clone)]
enum DataOp {
    Write(u64, Vec<u8>),
    SetLen(u64),
}

#[derive(Clone, Default)]
struct FileN {
    durable: Vec<u8>,
    vol: Vec<u8>,
    /// Changes since the last sync, in order.
    pending: Vec<DataOp>,
}

#[derive(Clone)]
enum DirOp {
    Link(String, usize),
    Unlink(String),
    Rename(String, String),
}

#[derive(Clone, Default)]
struct DirN {
    durable: BTreeMap<String, usize>,
    vol: BTreeMap<String, usize>,
    pending: Vec<DirOp>,
}

#[derive(Clone)]
enum Node {
    File(FileN),
    Dir(DirN),
}

/// A disk under `root` replaying traced changes; `root` itself is there and durable.
#[derive(Clone)]
pub struct Disk {
    root: PathBuf,
    nodes: Vec<Node>,
}

fn apply_dir(map: &mut BTreeMap<String, usize>, op: &DirOp) {
    match op {
        DirOp::Link(n, id) => {
            map.insert(n.clone(), *id);
        }
        DirOp::Unlink(n) => {
            map.remove(n);
        }
        DirOp::Rename(a, b) => {
            if let Some(id) = map.remove(a) {
                map.insert(b.clone(), id);
            }
        }
    }
}

fn apply_data(buf: &mut Vec<u8>, op: &DataOp) {
    match op {
        DataOp::Write(off, d) => {
            let end = *off as usize + d.len();
            if buf.len() < end {
                buf.resize(end, 0);
            }
            buf[*off as usize..end].copy_from_slice(d);
        }
        DataOp::SetLen(l) => buf.resize(*l as usize, 0),
    }
}

/// One of `0..=n`: none, all, or any, a third of the time each.
fn pick(r: &mut Rng, n: usize) -> usize {
    match r.below(3) {
        0 => 0,
        1 => n,
        _ => r.below(n as u64 + 1) as usize,
    }
}

impl Disk {
    pub fn new(root: &Path) -> Disk {
        Disk { root: root.to_path_buf(), nodes: vec![Node::Dir(DirN::default())] }
    }

    fn rel<'a>(&self, p: &'a Path) -> Option<&'a Path> {
        p.strip_prefix(&self.root).ok().filter(|r| !r.as_os_str().is_empty())
    }

    fn dir_mut(&mut self, id: usize) -> &mut DirN {
        match &mut self.nodes[id] {
            Node::Dir(d) => d,
            Node::File(_) => panic!("node {id} is a file"),
        }
    }

    /// The directory holding `rel` and the last name, as things stand now.
    fn parent(&self, rel: &Path) -> Result<(usize, String), String> {
        let mut at = 0usize;
        let comps: Vec<String> = rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
        let (last, dirs) = comps.split_last().ok_or("empty path")?;
        for c in dirs {
            let Node::Dir(d) = &self.nodes[at] else { return Err(format!("{c}: not a directory")) };
            at = *d.vol.get(c).ok_or_else(|| format!("{}: no directory {c}", rel.display()))?;
        }
        Ok((at, last.clone()))
    }

    fn lookup(&self, rel: &Path) -> Result<usize, String> {
        let (d, name) = self.parent(rel)?;
        let Node::Dir(dir) = &self.nodes[d] else { return Err("parent is a file".into()) };
        dir.vol.get(&name).copied().ok_or_else(|| format!("{}: no such file", rel.display()))
    }

    fn file_mut(&mut self, rel: &Path) -> Result<&mut FileN, String> {
        let id = self.lookup(rel)?;
        match &mut self.nodes[id] {
            Node::File(f) => Ok(f),
            Node::Dir(_) => Err(format!("{}: a directory", rel.display())),
        }
    }

    /// Replay one traced change. Changes outside `root` and marks are skipped.
    pub fn apply(&mut self, op: &Op) -> Result<(), String> {
        let path = match op {
            Op::Mark(_) => return Ok(()),
            Op::Mkdir(p) | Op::Create(p) | Op::Sync(p) | Op::SyncLost(p) | Op::SyncDir(p) | Op::Remove(p) | Op::RemoveDir(p) | Op::Rename(p, _) => p,
            Op::Write { path, .. } | Op::SetLen { path, .. } => path,
        };
        if op == &Op::SyncDir(self.root.clone()) {
            let d = self.dir_mut(0);
            d.durable = d.vol.clone();
            d.pending.clear();
            return Ok(());
        }
        let Some(rel) = self.rel(path) else { return Ok(()) };
        let rel = rel.to_path_buf();
        match op {
            Op::Mkdir(_) => {
                let (d, name) = self.parent(&rel)?;
                let id = self.nodes.len();
                self.nodes.push(Node::Dir(DirN::default()));
                let dir = self.dir_mut(d);
                dir.vol.insert(name.clone(), id);
                dir.pending.push(DirOp::Link(name, id));
            }
            Op::Create(_) => {
                let (d, name) = self.parent(&rel)?;
                let existing = match &self.nodes[d] {
                    Node::Dir(dir) => dir.vol.get(&name).copied(),
                    Node::File(_) => return Err("parent is a file".into()),
                };
                match existing {
                    Some(id) => {
                        let Node::File(f) = &mut self.nodes[id] else { return Err(format!("{}: a directory", rel.display())) };
                        f.vol.clear();
                        f.pending.push(DataOp::SetLen(0));
                    }
                    None => {
                        let id = self.nodes.len();
                        self.nodes.push(Node::File(FileN::default()));
                        let dir = self.dir_mut(d);
                        dir.vol.insert(name.clone(), id);
                        dir.pending.push(DirOp::Link(name, id));
                    }
                }
            }
            Op::Write { off, data, .. } => {
                let f = self.file_mut(&rel)?;
                let w = DataOp::Write(*off, data.clone());
                apply_data(&mut f.vol, &w);
                f.pending.push(w);
            }
            Op::SetLen { len, .. } => {
                let f = self.file_mut(&rel)?;
                let w = DataOp::SetLen(*len);
                apply_data(&mut f.vol, &w);
                f.pending.push(w);
            }
            Op::Sync(_) => {
                let f = self.file_mut(&rel)?;
                f.durable = landed(f);
                f.pending.clear();
            }
            Op::SyncLost(_) => {
                // never written: zeros where the writes went (the file keeps its length)
                let f = self.file_mut(&rel)?;
                for op in std::mem::take(&mut f.pending) {
                    let op = match op {
                        DataOp::Write(off, d) => DataOp::Write(off, vec![0; d.len()]),
                        x => x,
                    };
                    apply_data(&mut f.durable, &op);
                }
            }
            Op::SyncDir(_) => {
                let id = self.lookup(&rel)?;
                let Node::Dir(d) = &mut self.nodes[id] else { return Err(format!("{}: not a directory", rel.display())) };
                d.durable = d.vol.clone();
                d.pending.clear();
            }
            Op::Rename(_, to) => {
                let (d, a) = self.parent(&rel)?;
                let to_rel = self.rel(to).ok_or("rename out of the disk")?.to_path_buf();
                let (d2, b) = self.parent(&to_rel)?;
                if d != d2 {
                    return Err("rename across directories".into());
                }
                let dir = self.dir_mut(d);
                let id = dir.vol.remove(&a).ok_or_else(|| format!("{}: no such file to rename", rel.display()))?;
                dir.vol.insert(b.clone(), id);
                dir.pending.push(DirOp::Rename(a, b));
            }
            Op::Remove(_) | Op::RemoveDir(_) => {
                let (d, name) = self.parent(&rel)?;
                let dir = self.dir_mut(d);
                dir.vol.remove(&name).ok_or_else(|| format!("{}: no such file to remove", rel.display()))?;
                dir.pending.push(DirOp::Unlink(name));
            }
            Op::Mark(_) => {}
        }
        Ok(())
    }

    /// Changes made since the last sync, over every file and directory: zero means a power
    /// cut now can only leave one disk.
    pub fn pending(&self) -> usize {
        self.nodes.iter().map(|n| match n { Node::File(f) => f.pending.len(), Node::Dir(d) => d.pending.len() }).sum()
    }

    /// One disk a power cut now could leave: (path under the root, its bytes, or `None`
    /// for a directory), parents before children.
    pub fn crash(&self, seed: u64) -> Vec<(PathBuf, Option<Vec<u8>>)> {
        let mut r = Rng::new(seed ^ 0x9e37_79b9_7f4a_7c15);
        let mut out = Vec::new();
        self.crash_dir(0, PathBuf::new(), &mut r, &mut out);
        out
    }

    fn crash_dir(&self, id: usize, at: PathBuf, r: &mut Rng, out: &mut Vec<(PathBuf, Option<Vec<u8>>)>) {
        let Node::Dir(d) = &self.nodes[id] else { return };
        let mut entries = d.durable.clone();
        for op in &d.pending[..pick(r, d.pending.len())] {
            apply_dir(&mut entries, op);
        }
        for (name, child) in entries {
            let p = at.join(&name);
            match &self.nodes[child] {
                Node::Dir(_) => {
                    out.push((p.clone(), None));
                    self.crash_dir(child, p, r, out);
                }
                Node::File(f) => out.push((p, Some(crash_file(f, r)))),
            }
        }
    }
}

/// What is durable once every change since the last sync lands: what the file reads, but
/// for bytes a failed sync lost.
fn landed(f: &FileN) -> Vec<u8> {
    let mut b = f.durable.clone();
    for op in &f.pending {
        apply_data(&mut b, op);
    }
    b
}

/// A file's bytes after a power cut (see the module notes).
fn crash_file(f: &FileN, r: &mut Rng) -> Vec<u8> {
    let n = f.pending.len();
    if n == 0 {
        return f.durable.clone();
    }
    match r.below(3) {
        0 => return f.durable.clone(),
        1 => return landed(f),
        _ => {}
    }
    // the length after each prefix of the changes
    let mut lens = Vec::with_capacity(n + 1);
    let mut l = f.durable.len() as u64;
    lens.push(l);
    for op in &f.pending {
        l = match op {
            DataOp::Write(off, d) => l.max(off + d.len() as u64),
            DataOp::SetLen(x) => *x,
        };
        lens.push(l);
    }
    let len = lens[pick(r, n)];
    let mut out = vec![0u8; len as usize];
    for s in 0..len.div_ceil(SECTOR) {
        let (lo, hi) = (s * SECTOR, ((s + 1) * SECTOR).min(len));
        let v = pick(r, n);
        // the sector as of version v
        let mut sec = vec![0u8; (hi - lo) as usize];
        if (lo as usize) < f.durable.len() {
            let e = (hi as usize).min(f.durable.len());
            sec[..e - lo as usize].copy_from_slice(&f.durable[lo as usize..e]);
        }
        for op in &f.pending[..v] {
            match op {
                DataOp::Write(off, d) => {
                    let (a, b) = (*off, off + d.len() as u64);
                    if b <= lo || a >= hi {
                        continue;
                    }
                    let (x, y) = (a.max(lo), b.min(hi));
                    sec[(x - lo) as usize..(y - lo) as usize].copy_from_slice(&d[(x - a) as usize..(y - a) as usize]);
                }
                DataOp::SetLen(x) => {
                    if *x < hi {
                        let from = x.saturating_sub(lo) as usize;
                        sec[from..].fill(0);
                    }
                }
            }
        }
        out[lo as usize..hi as usize].copy_from_slice(&sec);
    }
    out
}

/// Write a disk from [`Disk::crash`] under `dir` (which must not exist).
pub fn write_out(files: &[(PathBuf, Option<Vec<u8>>)], dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for (p, b) in files {
        match b {
            None => std::fs::create_dir(dir.join(p))?,
            Some(b) => std::fs::write(dir.join(p), b)?,
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------- the check

pub struct Config {
    pub runs: u64,
    pub seed: u64,
    /// Disks per cut point.
    pub variants: u64,
    pub threads: usize,
    /// Where the runs' stores and the disks being checked go (emptied first).
    pub scratch: PathBuf,
    /// Requests per synthetic session, and sessions per run.
    pub per_session: usize,
    pub sessions: u64,
    /// Stop collecting failure lines after this many.
    pub max_failures: usize,
    /// Which workload the runs trace.
    pub mode: Mode,
    /// In server runs, one file sync fails at a seeded point and loses what it was to make
    /// durable, hidden as on Linux (see [`fsio::Op::SyncLost`]): the project stops, the
    /// server opens it again, the clients carry on, and every project must take writes
    /// again by the end of the run. The disks then never hold the lost bytes.
    pub sync_faults: bool,
}

/// The workload a run traces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// One store, written from one thread: every change replays exactly.
    Db,
    /// The real server on loopback: clients putting into three projects at once, with
    /// project deletes and vacuums among the puts. Thread timing changes the trace, so a run
    /// does not replay; failed disks are kept instead.
    Server,
    /// Even runs one store, odd runs the server.
    Both,
}

impl Default for Config {
    fn default() -> Config {
        Config { runs: 10, seed: 1, variants: 3, threads: 4, scratch: std::env::temp_dir().join("tdb-power"), per_session: 24, sessions: 6, max_failures: 40, mode: Mode::Both, sync_faults: false }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Report {
    pub runs: u64,
    pub ops: u64,
    pub states: u64,
    pub acked_checked: u64,
    pub open_failed: u64,
    pub lost: u64,
    pub wrong: u64,
    pub resurrected: u64,
    pub rules_lost: u64,
    pub after_failed: u64,
    /// What the traced runs did, to show the cuts reach every kind of change: files created
    /// by kind, renames, removes, and the workload's deletes, vacuums, rules, compactions
    /// and reopenings.
    pub coverage: BTreeMap<String, u64>,
    /// The first failures, each with the run, cut and disk seed that replay it.
    pub failures: Vec<String>,
}

impl Report {
    pub fn bad(&self) -> u64 {
        self.open_failed + self.lost + self.wrong + self.resurrected + self.rules_lost + self.after_failed
    }
}

/// What a run did, from its marks: (trace position, ...).
#[derive(Default)]
struct Plan {
    acks: Vec<(usize, String)>,
    /// (position the delete started, position it returned, session number)
    drops: Vec<(usize, usize, u64)>,
    rules: Vec<(usize, String)>,
}

/// Small files and background modes by `run`: flushes, merges and cold runs come often.
pub fn workload_opts(run: u64) -> Options {
    // as the kill test's child: small flushes, merges into small segments, sessions going
    // cold after one idle flush, tiny caches; flushes and merges on their own threads or
    // on the spot by run
    Options {
        sync: SyncMode::Full,
        flush_bytes: 96 << 10,
        merge_at: 3,
        seg_bytes: 32 << 10,
        idle_flushes: 1,
        cache_bytes: 4 << 20,
        blob_bytes: 32 << 10,
        run_bytes: 64 << 10,
        merge_level: 3,
        threads: 2,
        cold_after_ms: 1,
        cold_run: 256 << 10,
        background_merges: run % 2 == 1,
        background_flush: run % 3 != 2,
        ..Options::default()
    }
}

pub fn response_of(id: &str) -> Vec<u8> {
    format!(r#"{{"id":"resp_{id}","content":[{{"type":"text","text":"reply to {id}"}}]}}"#).into_bytes()
}

/// The traced workload of run `run`; returns the trace and the expected bytes of every
/// request it may have put, by id: (session number, request hash, response hash).
fn workload(cfg: &Config, run: u64, root: &Path) -> Result<(Vec<Op>, HashMap<String, (u64, [u8; 32], [u8; 32])>), String> {
    let seed = cfg.seed;
    let mut r = Rng::new(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ run);
    let store = root.join("store");
    let base = run * 100;
    let mut want = HashMap::new();
    let mut queues: Vec<(u64, Vec<synth::SynthRequest>)> = (base..base + cfg.sessions)
        .map(|no| {
            let qs = synth::session(seed, no, cfg.per_session);
            for q in &qs {
                let body = split::blank_dropped(&q.body, &Keep::default()).unwrap_or_else(|_| q.body.clone());
                want.insert(q.id.clone(), (no, sha256(&body), sha256(&response_of(&q.id))));
            }
            (no, qs)
        })
        .collect();
    let opts = workload_opts(run);
    let e = |e: crate::codec::Error| e.to_string();
    fsio::trace_start();
    let result = (|| -> Result<(), String> {
        let mut db = Db::open(&store, opts.clone()).map_err(e)?;
        let mut rules = 0;
        loop {
            let live: Vec<usize> = (0..queues.len()).filter(|&i| !queues[i].1.is_empty()).collect();
            if live.is_empty() {
                break;
            }
            let mut ids = Vec::new();
            for _ in 0..1 + r.below(5) {
                let i = *r.pick(&live);
                if queues[i].1.is_empty() {
                    continue;
                }
                let q = queues[i].1.remove(0);
                let resp = response_of(&q.id);
                db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: &resp }).map_err(e)?;
                ids.push(q.id);
            }
            db.commit().map_err(e)?;
            if !ids.is_empty() {
                fsio::mark(|| format!("ACK {}", ids.join(" ")));
            }
            let x = r.below(1000);
            if x < 25 {
                // delete a session that has requests stored; it takes no more
                let have: Vec<usize> = (0..queues.len()).filter(|&i| queues[i].1.len() < cfg.per_session).collect();
                if !have.is_empty() {
                    let i = *r.pick(&have);
                    let no = queues[i].0;
                    let q = synth::session(seed, no, 1).remove(0);
                    fsio::mark(|| format!("DROP+ {no}"));
                    db.drop_session_key(&q.session, &q.agent).map_err(e)?;
                    fsio::mark(|| format!("DROP- {no}"));
                    queues[i].1.clear();
                }
            } else if x < 40 {
                db.vacuum().map_err(e)?;
                fsio::mark(|| "VACUUM".into());
            } else if x < 50 && rules < 2 {
                let name = format!("prog{rules}");
                db.define_rule(&format!(r#"{name} on tool == "Bash" = extract(command, @"^\s*(\S+)")"#)).map_err(e)?;
                fsio::mark(|| format!("RULE {name}"));
                rules += 1;
            } else if x < 70 && db.segment_count() >= 3 {
                db.compact().map_err(e)?;
                fsio::mark(|| "COMPACT".into());
            } else if x < 85 {
                // close and open again: recovery's own writes are traced too
                drop(db);
                crate::block::wait_removed();
                db = Db::open(&store, workload_opts(run + x)).map_err(e)?;
                fsio::mark(|| "REOPEN".into());
            }
        }
        drop(db);
        crate::block::wait_removed();
        Ok(())
    })();
    let ops = fsio::trace_take();
    result?;
    Ok((ops, want))
}

fn plan_of(ops: &[Op]) -> Plan {
    let mut p = Plan::default();
    let mut started: HashMap<u64, usize> = HashMap::new();
    for (i, op) in ops.iter().enumerate() {
        let Op::Mark(m) = op else { continue };
        if let Some(rest) = m.strip_prefix("ACK ") {
            p.acks.extend(rest.split(' ').map(|id| (i, id.to_string())));
        } else if let Some(no) = m.strip_prefix("DROP+ ") {
            started.insert(no.parse().unwrap(), i);
        } else if let Some(no) = m.strip_prefix("DROP- ") {
            let no: u64 = no.parse().unwrap();
            p.drops.push((started[&no], i, no));
        } else if let Some(name) = m.strip_prefix("RULE ") {
            p.rules.push((i, name.to_string()));
        }
    }
    p
}

struct Job {
    run: u64,
    cut: usize,
    seed: u64,
    files: Vec<(PathBuf, Option<Vec<u8>>)>,
    after: bool,
}

struct Shared {
    plan: Plan,
    /// For a server run: what the server saved and deleted.
    server: Option<SPlan>,
    /// For a server run: the project each request was sent to.
    sent: HashMap<String, usize>,
    want: HashMap<String, (u64, [u8; 32], [u8; 32])>,
    cfg_seed: u64,
}

type Fail<'a> = &'a dyn Fn(&str, String);

/// A request's (body hash, response hash), if the store has it.
pub(crate) fn read_req(db: &Db, id: &str) -> Result<Option<([u8; 32], [u8; 32])>, String> {
    let Some(ri) = db.find_request(id).map_err(|e| e.to_string())? else { return Ok(None) };
    let b = db.rebuild(ri).map_err(|e| e.to_string())?;
    let resp = db.response(ri).map_err(|e| e.to_string())?.unwrap_or_default();
    Ok(Some((sha256(&b), sha256(&resp))))
}

/// Check the store on one disk; failures are added to `rep`. True if any.
fn check(sh: &Shared, job: &Job, dir: &Path, rep: &Mutex<Report>) -> bool {
    let failed = Cell::new(false);
    let fail = |kind: &str, what: String| {
        failed.set(true);
        let mut g = rep.lock().unwrap();
        match kind {
            "open" => g.open_failed += 1,
            "lost" => g.lost += 1,
            "wrong" => g.wrong += 1,
            "resurrected" => g.resurrected += 1,
            "rule" => g.rules_lost += 1,
            _ => g.after_failed += 1,
        }
        if g.failures.len() < 40 {
            g.failures.push(format!("{kind}: {what} (run {}, cut {}, disk {})", job.run, job.cut, job.seed));
        }
    };
    if let Err(e) = write_out(&job.files, dir) {
        fail("open", format!("writing the disk: {e}"));
        return true;
    }
    match &sh.server {
        Some(sp) => check_server(sh, sp, job, dir, rep, &fail),
        None => check_db(sh, job, dir, rep, &fail),
    }
    failed.get()
}

fn check_db(sh: &Shared, job: &Job, dir: &Path, rep: &Mutex<Report>, fail: Fail) {
    let store = dir.join("store");
    let opts = Options { sync: SyncMode::Os, cache_bytes: 2 << 20, ..Options::default() };
    let db = match Db::open(&store, opts.clone()) {
        Ok(db) => db,
        Err(e) => return fail("open", e.to_string()),
    };
    let cut = job.cut;
    let dropped: HashSet<u64> = sh.plan.drops.iter().filter(|d| d.1 < cut).map(|d| d.2).collect();
    let in_flight: HashSet<u64> = sh.plan.drops.iter().filter(|d| d.0 < cut && d.1 >= cut).map(|d| d.2).collect();
    let mut checked = 0u64;
    let read = read_req;
    for (at, id) in &sh.plan.acks {
        if *at >= cut {
            break;
        }
        let (no, h, rh) = sh.want[id];
        if in_flight.contains(&no) {
            continue;
        }
        checked += 1;
        match read(&db, id) {
            Ok(None) if dropped.contains(&no) => {}
            Ok(None) => fail("lost", format!("acknowledged request {id}")),
            Ok(Some(_)) if dropped.contains(&no) => fail("resurrected", format!("request {id} of deleted session {no}")),
            Ok(Some((a, b))) if a == h && b == rh => {}
            Ok(Some(_)) => fail("wrong", format!("bytes of request {id}")),
            Err(e) => fail("wrong", format!("reading request {id}: {e}")),
        }
    }
    // everything the store holds was put, with the right bytes
    match db.all_requests() {
        Ok(all) => {
            for ri in all {
                let id = match db.request(ri) {
                    Ok(q) => q.id.to_string(),
                    Err(e) => {
                        fail("wrong", format!("listing a request: {e}"));
                        continue;
                    }
                };
                let Some(&(no, h, rh)) = sh.want.get(&id) else {
                    fail("wrong", format!("a request never put: {id}"));
                    continue;
                };
                if dropped.contains(&no) {
                    fail("resurrected", format!("request {id} of deleted session {no} is listed"));
                    continue;
                }
                match read(&db, &id) {
                    Ok(Some((a, b))) if a == h && b == rh => {}
                    _ => fail("wrong", format!("bytes of stored request {id}")),
                }
            }
        }
        Err(e) => fail("wrong", format!("listing requests: {e}")),
    }
    for (at, name) in &sh.plan.rules {
        if *at < cut && !db.rules().rules.iter().any(|x| &x.name == name) {
            fail("rule", format!("rule {name}"));
        }
    }
    rep.lock().unwrap().acked_checked += checked;
    if !job.after {
        return;
    }
    // new writes on the recovered store, then open it once more
    drop(db);
    let fresh = synth::session(sh.cfg_seed, 1_000_000 + job.run, 4);
    let r = (|| -> crate::codec::Result<()> {
        let mut db = Db::open(&store, Options { sync: SyncMode::Full, ..opts.clone() })?;
        for q in &fresh {
            db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" })?;
        }
        db.commit()?;
        db.flush()?;
        Ok(())
    })();
    if let Err(e) = r {
        return fail("after", format!("writing after recovery: {e}"));
    }
    match Db::open(&store, opts) {
        Err(e) => fail("after", format!("reopening after new writes: {e}")),
        Ok(db) => {
            for q in &fresh {
                if db.request_index(&q.id).is_none() {
                    fail("after", format!("request {} written after recovery", q.id));
                }
            }
            for (at, id) in sh.plan.acks.iter().take_while(|a| a.0 < cut).step_by(7) {
                let _ = at;
                let (no, ..) = sh.want[id];
                if !dropped.contains(&no) && !in_flight.contains(&no) && db.request_index(id).is_none() {
                    fail("after", format!("acknowledged request {id} gone after new writes"));
                }
            }
        }
    }
}

// ---------------------------------------------------------------------- the server workload

/// Projects the server workload writes to, `p0`..
const PROJECTS: usize = 3;
/// Client threads in the server workload, each with sessions of its own.
const CLIENTS: u64 = 3;

/// One keep-alive HTTP connection (for tests driving the server).
pub struct Http {
    w: std::net::TcpStream,
    r: std::io::BufReader<std::net::TcpStream>,
}

impl Http {
    pub fn new(addr: std::net::SocketAddr) -> std::io::Result<Http> {
        let s = std::net::TcpStream::connect(addr)?;
        s.set_read_timeout(Some(Duration::from_secs(60)))?;
        Ok(Http { r: std::io::BufReader::new(s.try_clone()?), w: s })
    }

    pub fn call(&mut self, method: &str, path: &str, body: &[u8]) -> Result<(u16, Vec<u8>), String> {
        use std::io::{BufRead, Read, Write};
        let e = |e: std::io::Error| format!("{method} {path}: {e}");
        let head = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
        self.w.write_all(head.as_bytes()).map_err(e)?;
        self.w.write_all(body).map_err(e)?;
        let mut line = String::new();
        self.r.read_line(&mut line).map_err(e)?;
        let status = line.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| format!("{method} {path}: status line {line:?}"))?;
        let mut len = 0usize;
        loop {
            let mut h = String::new();
            self.r.read_line(&mut h).map_err(e)?;
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some((k, v)) = h.split_once(':')
                && k.eq_ignore_ascii_case("content-length")
            {
                len = v.trim().parse().map_err(|_| format!("{method} {path}: length {v:?}"))?;
            }
        }
        let mut b = vec![0; len];
        self.r.read_exact(&mut b).map_err(e)?;
        Ok((status, b))
    }
}

fn server_config(root: &Path, store: Options) -> ServerConfig {
    ServerConfig {
        root: root.to_path_buf(),
        bind: "127.0.0.1:0".parse().unwrap(),
        cache_bytes: 8 << 20,
        query_threads: 1,
        store,
        pipeline: StoreOptions { tick: Duration::from_millis(5), prepare_threads: 1, ..StoreOptions::default() },
        ..ServerConfig::default()
    }
}

fn put_json(qs: &[SynthRequest]) -> Vec<u8> {
    let one = |q: &SynthRequest| {
        format!(
            r#"{{"id":{},"session":{},"agent":{},"time":{},"body":{},"response":{}}}"#,
            server::q(&q.id),
            server::q(&q.session),
            server::q(&q.agent),
            server::q(&q.time),
            String::from_utf8_lossy(&q.body),
            String::from_utf8_lossy(&response_of(&q.id))
        )
    };
    format!("[{}]", qs.iter().map(one).collect::<Vec<_>>().join(",")).into_bytes()
}

type Traced = (Vec<Op>, HashMap<String, (u64, [u8; 32], [u8; 32])>, HashMap<String, usize>);

/// The traced server workload of run `run`: the trace, the expected bytes of each request,
/// and the project each was sent to.
fn workload_server(cfg: &Config, run: u64, root: &Path) -> Result<Traced, String> {
    let seed = cfg.seed;
    let base = run * 100;
    let mut want = HashMap::new();
    let mut clients: Vec<Vec<Vec<SynthRequest>>> = vec![Vec::new(); CLIENTS as usize];
    for no in base..base + cfg.sessions {
        let qs = synth::session(seed, no, cfg.per_session);
        for q in &qs {
            // the server keeps a body sent as JSON without the space around it
            let body = split::blank_dropped(&q.body, &Keep::default()).unwrap_or_else(|_| q.body.clone());
            want.insert(q.id.clone(), (no, sha256(body.trim_ascii()), sha256(&response_of(&q.id))));
        }
        clients[(no % CLIENTS) as usize].push(qs);
    }
    let sent: Mutex<HashMap<String, usize>> = Mutex::new(HashMap::new());
    let srv_root = root.join("srv");
    let faults = cfg.sync_faults;
    fsio::trace_start();
    if faults {
        // a run makes over a hundred file syncs: nearly every run sees its fault
        let at = Rng::new(seed ^ run.wrapping_mul(0x51_7cc1_b727_220a) ^ 0xfa17).below(100);
        fsio::fail(fsio::FaultPlan { at, kind: fsio::FaultKind::Io, sticky: false, only: Some("sync"), lose: true });
    }
    let want_ref = &mut want;
    let result = (|| -> Result<(), String> {
        let srv = server::start(server_config(&srv_root, workload_opts(run))).map_err(|e| e.to_string())?;
        let addr = srv.addr;
        let sent = &sent;
        let r = std::thread::scope(|sc| {
            let hs: Vec<_> = clients
                .into_iter()
                .enumerate()
                .map(|(c, mut sessions)| {
                    sc.spawn(move || -> Result<(), String> {
                        let mut r = Rng::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (run << 8) ^ c as u64);
                        let mut h = Http::new(addr).map_err(|e| e.to_string())?;
                        loop {
                            let live: Vec<usize> = (0..sessions.len()).filter(|&i| !sessions[i].is_empty()).collect();
                            if live.is_empty() {
                                return Ok(());
                            }
                            let p = r.below(PROJECTS as u64) as usize;
                            let x = r.below(100);
                            // a request racing a delete may find the project closed under it;
                            // with a sync failing, a project stops and is opened again
                            let raced = |st: u16, b: &[u8]| st == 409 || (st == 500 && String::from_utf8_lossy(b).contains("closed")) || (faults && st == 503);
                            if c == 0 && x < 4 {
                                let (st, b) = h.call("DELETE", &format!("/v1/p/p{p}"), b"")?;
                                if !(matches!(st, 200 | 404) || raced(st, &b)) {
                                    return Err(format!("deleting p{p}: {st} {}", String::from_utf8_lossy(&b)));
                                }
                            } else if x < 7 {
                                let (st, b) = h.call("POST", &format!("/v1/p/p{p}/vacuum"), b"")?;
                                if !(matches!(st, 200 | 404) || raced(st, &b)) {
                                    return Err(format!("vacuuming p{p}: {st} {}", String::from_utf8_lossy(&b)));
                                }
                            } else {
                                let mut batch = Vec::new();
                                for _ in 0..1 + r.below(4) {
                                    let i = *r.pick(&live);
                                    if !sessions[i].is_empty() {
                                        batch.push(sessions[i].remove(0));
                                    }
                                }
                                sent.lock().unwrap().extend(batch.iter().map(|q| (q.id.clone(), p)));
                                let (st, b) = h.call("POST", &format!("/v1/p/p{p}/put"), &put_json(&batch))?;
                                if !(st == 200 || raced(st, &b)) {
                                    return Err(format!("putting into p{p}: {st} {}", String::from_utf8_lossy(&b)));
                                }
                            }
                        }
                    })
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect::<Result<Vec<()>, String>>()
        });
        // after a failed sync every project must take writes again: it was opened again
        let r = r.and_then(|_| {
            if !faults {
                return Ok(());
            }
            let mut h = Http::new(addr).map_err(|e| e.to_string())?;
            for p in 0..PROJECTS {
                let qs = synth::session(seed, base + 90 + p as u64, 2);
                for q in &qs {
                    let body = split::blank_dropped(&q.body, &Keep::default()).unwrap_or_else(|_| q.body.clone());
                    want_ref.insert(q.id.clone(), (base + 90 + p as u64, sha256(body.trim_ascii()), sha256(&response_of(&q.id))));
                }
                sent.lock().unwrap().extend(qs.iter().map(|q| (q.id.clone(), p)));
                let t = std::time::Instant::now();
                loop {
                    let (st, b) = h.call("POST", &format!("/v1/p/p{p}/put"), &put_json(&qs))?;
                    let ok = b.windows(9).filter(|w| w == br#"{"stored""# || w == br#"{"duplic"#).count();
                    if st == 200 && ok == qs.len() {
                        break;
                    }
                    if t.elapsed() > Duration::from_secs(40) {
                        return Err(format!("p{p} takes no writes after a failed sync: {st} {}", String::from_utf8_lossy(&b)));
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
            Ok(())
        });
        srv.stop(Duration::from_secs(10));
        crate::block::wait_removed();
        r.map(|_| ())
    })();
    if faults {
        fsio::fail_clear();
    }
    let ops = fsio::trace_take();
    result?;
    Ok((ops, want, sent.into_inner().unwrap()))
}

enum SEv {
    Saved(String),
    DeleteStarted,
    Deleted,
}

/// What the server did, from its notes: (trace position, project, what).
#[derive(Default)]
struct SPlan {
    events: Vec<(usize, usize, SEv)>,
}

fn splan_of(ops: &[Op]) -> SPlan {
    let mut sp = SPlan::default();
    for (i, op) in ops.iter().enumerate() {
        let Op::Mark(m) = op else { continue };
        let mut w = m.split(' ');
        let (Some(kind), Some(p)) = (w.next(), w.next().and_then(|p| p.strip_prefix('p')).and_then(|n| n.parse::<usize>().ok())) else { continue };
        match kind {
            "SAVED" => sp.events.extend(w.map(|id| (i, p, SEv::Saved(id.to_string())))),
            "PDEL+" => sp.events.push((i, p, SEv::DeleteStarted)),
            "PDEL-" => sp.events.push((i, p, SEv::Deleted)),
            _ => {}
        }
    }
    sp
}

fn check_server(sh: &Shared, sp: &SPlan, job: &Job, dir: &Path, rep: &Mutex<Report>, fail: Fail) {
    let srv = dir.join("srv");
    let cut = job.cut;
    let opts = Options { sync: SyncMode::Os, cache_bytes: 2 << 20, ..Options::default() };
    // per project: saved since its last finished delete, saved before it, and whether a
    // delete was under way at the cut
    let mut live: Vec<Vec<&str>> = vec![Vec::new(); PROJECTS];
    let mut gone: Vec<HashSet<&str>> = vec![HashSet::new(); PROJECTS];
    let mut deleting = vec![false; PROJECTS];
    for (at, p, ev) in &sp.events {
        if *at >= cut {
            break;
        }
        match ev {
            SEv::Saved(id) => live[*p].push(id),
            SEv::DeleteStarted => deleting[*p] = true,
            SEv::Deleted => {
                let l = std::mem::take(&mut live[*p]);
                gone[*p].extend(l);
                deleting[*p] = false;
            }
        }
    }
    let mut checked = 0u64;
    let mut there = vec![false; PROJECTS];
    for p in 0..PROJECTS {
        let pdir = srv.join(format!("p{p}"));
        there[p] = pdir.join("MANIFEST").exists();
        if !there[p] {
            // a delete under way may have taken the project, all of it
            if !live[p].is_empty() && !deleting[p] {
                fail("lost", format!("project p{p}, with {} acknowledged requests", live[p].len()));
            }
            continue;
        }
        let db = match Db::open(&pdir, opts.clone()) {
            Ok(db) => db,
            Err(e) => {
                fail("open", format!("project p{p}: {e}"));
                continue;
            }
        };
        // a project still there is all there, delete under way or not
        for id in &live[p] {
            checked += 1;
            let (_, h, rh) = sh.want[*id];
            match read_req(&db, id) {
                Ok(None) => fail("lost", format!("acknowledged request {id} in p{p}")),
                Ok(Some((a, b))) if a == h && b == rh => {}
                Ok(Some(_)) => fail("wrong", format!("bytes of request {id} in p{p}")),
                Err(e) => fail("wrong", format!("reading request {id} in p{p}: {e}")),
            }
        }
        // everything it holds was sent to it after its last delete, with the right bytes
        match db.all_requests() {
            Ok(all) => {
                for ri in all {
                    let id = match db.request(ri) {
                        Ok(q) => q.id.to_string(),
                        Err(e) => {
                            fail("wrong", format!("listing a request of p{p}: {e}"));
                            continue;
                        }
                    };
                    let Some(&(_, h, rh)) = sh.want.get(&id) else {
                        fail("wrong", format!("a request never put: {id} in p{p}"));
                        continue;
                    };
                    if sh.sent.get(&id) != Some(&p) {
                        fail("wrong", format!("request {id} is in p{p}, sent to {:?}", sh.sent.get(&id)));
                    } else if gone[p].contains(id.as_str()) {
                        fail("resurrected", format!("request {id} of p{p}, deleted with the project"));
                    } else if !matches!(read_req(&db, &id), Ok(Some((a, b))) if a == h && b == rh) {
                        fail("wrong", format!("bytes of stored request {id} in p{p}"));
                    }
                }
            }
            Err(e) => fail("wrong", format!("listing the requests of p{p}: {e}")),
        }
    }
    rep.lock().unwrap().acked_checked += checked;
    if !job.after {
        return;
    }
    // the server on the recovered disk: new writes, a delete, then a look at what it left
    let fresh = synth::session(sh.cfg_seed, 1_000_000 + job.run, 4);
    let r = (|| -> Result<(), String> {
        let s = server::start(server_config(&srv, Options { sync: SyncMode::Os, ..workload_opts(job.run) })).map_err(|e| e.to_string())?;
        let mut h = Http::new(s.addr).map_err(|e| e.to_string())?;
        let (st, b) = h.call("POST", "/v1/p/p0/put", &put_json(&fresh))?;
        let stored = b.windows(9).filter(|w| w == br#"{"stored""#).count();
        if st != 200 || stored != fresh.len() {
            return Err(format!("putting after recovery: {st} {}", String::from_utf8_lossy(&b)));
        }
        let (st, b) = h.call("DELETE", "/v1/p/p1", b"")?;
        if !matches!(st, 200 | 404) {
            return Err(format!("deleting after recovery: {st} {}", String::from_utf8_lossy(&b)));
        }
        s.stop(Duration::from_secs(10));
        Ok(())
    })();
    if let Err(e) = r {
        return fail("after", e);
    }
    match Db::open(srv.join("p0"), opts) {
        Err(e) => fail("after", format!("opening p0 after new writes: {e}")),
        Ok(db) => {
            // (a delete under way at the cut may have taken p0: the put made it afresh)
            let kept: &[&str] = if there[0] { &live[0] } else { &[] };
            for id in fresh.iter().map(|q| q.id.as_str()).chain(kept.iter().copied()) {
                if db.request_index(id).is_none() {
                    fail("after", format!("request {id} gone from p0 after new writes"));
                }
            }
        }
    }
    if srv.join("p1").exists() {
        fail("after", "p1 is there after its delete".into());
    }
}

/// Run the simulator as `cfg` says; `progress` is called after each run.
pub fn run(cfg: &Config, progress: &mut dyn FnMut(&Report)) -> Report {
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    std::fs::create_dir_all(&cfg.scratch).expect("scratch directory");
    let kept_dir = failed_dir(cfg);
    let _ = std::fs::remove_dir_all(&kept_dir);
    let rep = Arc::new(Mutex::new(Report::default()));
    let counter = AtomicU64::new(0);
    let kept = AtomicU64::new(0);
    for run in 0..cfg.runs {
        let root = cfg.scratch.join(format!("run-{run}"));
        std::fs::create_dir_all(&root).expect("run directory");
        let server = is_server_run(cfg, run);
        let traced = if server { workload_server(cfg, run, &root) } else { workload(cfg, run, &root).map(|(o, w)| (o, w, HashMap::new())) };
        let (ops, want, sent) = match traced {
            Ok(x) => x,
            Err(e) => {
                let mut g = rep.lock().unwrap();
                g.after_failed += 1;
                g.failures.push(format!("workload of run {run} failed: {e}"));
                continue;
            }
        };
        let _ = std::fs::remove_dir_all(&root);
        let sh = Arc::new(Shared { plan: plan_of(&ops), server: server.then(|| splan_of(&ops)), sent, want, cfg_seed: cfg.seed });
        let (tx, rx) = mpsc::sync_channel::<Job>(cfg.threads * 2);
        let rx = Arc::new(Mutex::new(rx));
        std::thread::scope(|sc| {
            for _ in 0..cfg.threads.max(1) {
                let (rx, sh, rep, counter, kept, kept_dir) = (rx.clone(), sh.clone(), rep.clone(), &counter, &kept, &kept_dir);
                let scratch = cfg.scratch.clone();
                sc.spawn(move || loop {
                    let job = match rx.lock().unwrap().recv() {
                        Ok(j) => j,
                        Err(_) => break,
                    };
                    // a fresh path for every disk: file handles are cached by path
                    let dir = scratch.join(format!("disk-{}", counter.fetch_add(1, Ordering::Relaxed)));
                    let failed = check(&sh, &job, &dir, &rep);
                    // the first few failed disks are kept to look at
                    if failed && kept.fetch_add(1, Ordering::Relaxed) < 5 {
                        let to = kept_dir.join(format!("run{}-cut{}-disk{}", job.run, job.cut, job.seed));
                        let _ = std::fs::create_dir_all(kept_dir);
                        if std::fs::rename(&dir, &to).is_ok() {
                            rep.lock().unwrap().failures.push(format!("kept a failed disk at {}", to.display()));
                        }
                    }
                    let _ = std::fs::remove_dir_all(&dir);
                    rep.lock().unwrap().states += 1;
                });
            }
            let mut disk = Disk::new(&root);
            let mut bad = None;
            let mut last_pending_zero = false;
            for cut in 0..=ops.len() {
                if cut > 0
                    && let Err(e) = disk.apply(&ops[cut - 1])
                {
                    bad = Some(format!("replaying change {}: {e}", cut - 1));
                    break;
                }
                // with nothing unsynced only one disk is possible, and it is the same as
                // the last such cut's when only a mark came between
                let pending = disk.pending();
                if pending == 0 && last_pending_zero && matches!(ops.get(cut.wrapping_sub(1)), Some(Op::Mark(_))) {
                    continue;
                }
                last_pending_zero = pending == 0;
                let variants = if pending == 0 { 1 } else { cfg.variants };
                for v in 0..variants {
                    let seed = cfg.seed ^ (run << 40) ^ ((cut as u64) << 8) ^ v;
                    let files = disk.crash(seed);
                    let after = (cut as u64 + v) % 10 == 0;
                    if tx.send(Job { run, cut, seed, files, after }).is_err() {
                        break;
                    }
                }
            }
            drop(tx);
            if let Some(b) = bad {
                let mut g = rep.lock().unwrap();
                g.after_failed += 1;
                g.failures.push(format!("run {run}: {b}"));
            }
        });
        {
            let mut g = rep.lock().unwrap();
            g.runs += 1;
            g.ops += ops.len() as u64;
            for op in &ops {
                let name = |p: &Path| p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                let kind = |n: &str| n.split(['-', '.']).next().unwrap_or("").to_string();
                let k = match op {
                    Op::Create(p) => format!("create {}", kind(&name(p))),
                    Op::Remove(p) => format!("remove {}", kind(&name(p))),
                    Op::Rename(_, to) if name(to).starts_with(".deleted-") => "rename project to a tombstone".into(),
                    Op::Rename(_, to) => format!("rename to {}", name(to)),
                    Op::Mark(m) => format!("mark {}", m.split(' ').next().unwrap_or("")),
                    Op::Sync(_) => "sync".into(),
                    Op::SyncLost(_) => "failed sync, its bytes lost".into(),
                    Op::SyncDir(_) => "sync dir".into(),
                    _ => continue,
                };
                *g.coverage.entry(k).or_default() += 1;
            }
            // what the server acknowledged once a sync had failed and lost its bytes
            if let Some(i) = ops.iter().position(|o| matches!(o, Op::SyncLost(_))) {
                let n: usize = ops[i..].iter().map(|o| match o { Op::Mark(m) if m.starts_with("SAVED ") => m.split(' ').count() - 2, _ => 0 }).sum();
                *g.coverage.entry("acknowledged after a lost sync".into()).or_default() += n as u64;
            }
        }
        progress(&rep.lock().unwrap());
        if rep.lock().unwrap().failures.len() >= cfg.max_failures {
            break;
        }
    }
    let r = rep.lock().unwrap().clone();
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    r
}

fn is_server_run(cfg: &Config, run: u64) -> bool {
    match cfg.mode {
        Mode::Db => false,
        Mode::Server => true,
        Mode::Both => run % 2 == 1,
    }
}

/// Where failed disks are kept: beside the scratch directory, which is emptied.
fn failed_dir(cfg: &Config) -> PathBuf {
    let name = cfg.scratch.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    cfg.scratch.with_file_name(format!("{name}-failed"))
}

/// Replay one disk of a run (as a failure line names it) into `out`, to look at.
pub fn replay(cfg: &Config, run: u64, cut: usize, seed: u64, out: &Path) -> Result<(), String> {
    if is_server_run(cfg, run) {
        return Err(format!("run {run} traced the server, whose changes depend on thread timing: look at the disks kept in {}", failed_dir(cfg).display()));
    }
    let root = cfg.scratch.join(format!("replay-{run}"));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).map_err(|e| e.to_string())?;
    let (ops, _) = workload(cfg, run, &root)?;
    let _ = std::fs::remove_dir_all(&root);
    let mut disk = Disk::new(&root);
    for op in &ops[..cut] {
        disk.apply(op)?;
    }
    for (i, op) in ops.iter().enumerate().take(cut).skip(cut.saturating_sub(12)) {
        let s = match op {
            Op::Write { path, off, data } => format!("write {} at {off}, {} bytes", path.display(), data.len()),
            o => format!("{o:?}"),
        };
        eprintln!("  change {i}: {s}");
    }
    write_out(&disk.crash(seed), out).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(root: &Path, s: &str) -> PathBuf {
        root.join(s)
    }

    #[test]
    fn unsynced_names_and_bytes_can_vanish() {
        let root = PathBuf::from("/r");
        let mut d = Disk::new(&root);
        let ops = [
            Op::Create(p(&root, "a")),
            Op::Write { path: p(&root, "a"), off: 0, data: vec![1; 1000] },
            Op::Sync(p(&root, "a")),
            Op::Create(p(&root, "b")),
            Op::Write { path: p(&root, "b"), off: 0, data: vec![2; 10] },
        ];
        for o in &ops {
            d.apply(o).unwrap();
        }
        let mut seen_none = false;
        let mut seen_a_full = false;
        for seed in 0..200 {
            let files = d.crash(seed);
            let a = files.iter().find(|f| f.0 == Path::new("a"));
            match a {
                None => seen_none = true,
                Some((_, Some(b))) => {
                    assert_eq!(b, &vec![1; 1000], "a's bytes were synced");
                    seen_a_full = true;
                }
                _ => panic!("a is a file"),
            }
        }
        // "a" was never made durable in the directory, so it may vanish whole
        assert!(seen_none && seen_a_full);
        d.apply(&Op::SyncDir(root.clone())).unwrap();
        for seed in 0..200 {
            let files = d.crash(seed);
            assert_eq!(files.iter().find(|f| f.0 == Path::new("a")).unwrap().1.as_ref().unwrap(), &vec![1; 1000]);
            let b = &files.iter().find(|f| f.0 == Path::new("b")).unwrap().1.as_ref().unwrap();
            // b's name is durable, its bytes are not: any length up to 10, bytes 2 or 0
            assert!(b.len() <= 10 && b.iter().all(|&x| x == 2 || x == 0));
        }
    }

    #[test]
    fn renames_are_all_or_nothing() {
        let root = PathBuf::from("/r");
        let mut d = Disk::new(&root);
        for o in [
            Op::Create(p(&root, "M")),
            Op::Write { path: p(&root, "M"), off: 0, data: b"old".to_vec() },
            Op::Sync(p(&root, "M")),
            Op::SyncDir(root.clone()),
            Op::Create(p(&root, "M.tmp")),
            Op::Write { path: p(&root, "M.tmp"), off: 0, data: b"new".to_vec() },
            Op::Sync(p(&root, "M.tmp")),
            Op::Rename(p(&root, "M.tmp"), p(&root, "M")),
        ] {
            d.apply(&o).unwrap();
        }
        let mut both = (false, false);
        for seed in 0..300 {
            let files = d.crash(seed);
            let m = files.iter().find(|f| f.0 == Path::new("M")).unwrap().1.clone().unwrap();
            match m.as_slice() {
                b"old" => both.0 = true,
                b"new" => both.1 = true,
                x => panic!("MANIFEST holds {x:?}"),
            }
        }
        assert!(both.0 && both.1);
    }

    #[test]
    fn bytes_a_failed_sync_lost_never_come_back() {
        let root = PathBuf::from("/r");
        let mut d = Disk::new(&root);
        for o in [
            Op::Create(p(&root, "w")),
            Op::SyncDir(root.clone()),
            Op::Write { path: p(&root, "w"), off: 0, data: vec![1; 1000] },
            Op::Sync(p(&root, "w")),
            Op::Write { path: p(&root, "w"), off: 1000, data: vec![2; 600] },
            Op::SyncLost(p(&root, "w")),
            Op::Write { path: p(&root, "w"), off: 1600, data: vec![3; 10] },
            Op::Sync(p(&root, "w")),
        ] {
            d.apply(&o).unwrap();
        }
        // a later sync that worked does not bring them back: the file still reads them, the
        // disk never had them
        let want: Vec<u8> = [vec![1u8; 1000], vec![0; 600], vec![3; 10]].concat();
        for seed in 0..100 {
            let files = d.crash(seed);
            assert_eq!(files.iter().find(|f| f.0 == Path::new("w")).unwrap().1.as_ref().unwrap(), &want);
        }
    }
}
