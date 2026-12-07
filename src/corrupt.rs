//! Corrupted files: a store built once, then for each case a copy with one file damaged
//! (bits flipped, a range zeroed or overwritten, cut short, grown, or gone), opened and
//! read in full.
//!
//! Opening may fail and reads may fail or find nothing: damage is allowed to cost data.
//! What is never allowed: a request read back with bytes other than it was stored with, a
//! request listed that was never stored, a panic, or a case that does not finish.

use crate::powerloss::{read_req, response_of, workload_opts};
use crate::synth::{self, Rng};
use crate::{Db, Options, Put, SyncMode};
use std::collections::{BTreeMap, HashMap};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Config {
    pub cases: u64,
    pub seed: u64,
    pub threads: usize,
    /// Where the store and the damaged copies go (emptied first).
    pub scratch: PathBuf,
    pub sessions: u64,
    pub per_session: usize,
    pub max_failures: usize,
}

impl Default for Config {
    fn default() -> Config {
        Config { cases: 10_000, seed: 1, threads: 4, scratch: std::env::temp_dir().join("tdb-corrupt"), sessions: 10, per_session: 24, max_failures: 40 }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Report {
    pub cases: u64,
    /// Cases whose store opened anyway.
    pub opened: u64,
    pub reads_right: u64,
    /// Reads that found nothing, or failed: damage noticed (or data lost to it).
    pub reads_missing: u64,
    pub reads_failed: u64,
    pub queries: u64,
    pub wrong: u64,
    pub panics: u64,
    pub hangs: u64,
    /// Cases by file kind and by kind of damage.
    pub files: BTreeMap<String, u64>,
    pub damage: BTreeMap<String, u64>,
    /// Reads that found nothing in a store that opened, by "file kind, damage".
    pub missing_by: BTreeMap<String, u64>,
    pub failures: Vec<String>,
}

impl Report {
    pub fn bad(&self) -> u64 {
        self.wrong + self.panics + self.hangs
    }
}

const QUERIES: &[&str] = &[
    "summarize n = count() by session | order by session asc",
    "summarize n = count(), f = countif(failed), a = avg(out_bytes), lo = min(time), hi = max(time) by tool, failed",
    r#"where tool == "Bash" | summarize n = count() by prog0"#,
    r#"match a: failed then c: tool == "Bash" and not failed | summarize n = count() by a.tool"#,
    r#"match r: tool == "Read"{2,} next e: tool == "Edit""#,
    "summarize d = dcount(tool), e = dcount(file_path), x = max(out_bytes) by session, agent",
];

/// The store every case starts from: flushes, merges, vacuums, a dropped session, rules,
/// and requests still only in the log. Returns what each stored request reads back as.
fn build(cfg: &Config, store: &Path) -> HashMap<String, ([u8; 32], [u8; 32])> {
    let mut r = Rng::new(cfg.seed ^ 0xc0_77);
    let opts = Options { sync: SyncMode::Os, ..workload_opts(1) };
    let mut db = Db::open(store, opts.clone()).expect("create the store");
    db.define_rule(r#"prog0 on tool == "Bash" = extract(command, @"^\s*(\S+)")"#).expect("rule");
    db.define_rule("outlen = strlen(output)").expect("rule");
    let mut queues: Vec<Vec<synth::SynthRequest>> = (0..cfg.sessions).map(|no| synth::session_with(cfg.seed, no, cfg.per_session, true)).collect();
    let mut n = 0;
    loop {
        let live: Vec<usize> = (0..queues.len()).filter(|&i| !queues[i].is_empty()).collect();
        if live.is_empty() {
            break;
        }
        for _ in 0..1 + r.below(5) {
            let i = *r.pick(&live);
            if let Some(q) = (!queues[i].is_empty()).then(|| queues[i].remove(0)) {
                let resp = response_of(&q.id);
                db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: &resp }).expect("put");
            }
        }
        db.commit().expect("commit");
        n += 1;
        if n == 40 {
            let q = synth::session(cfg.seed, 1, 1).remove(0);
            db.drop_session_key(&q.session, &q.agent).expect("drop");
            queues[1].clear();
        }
        if n % 50 == 0 {
            db.vacuum().expect("vacuum");
        }
    }
    // read before closing, not after opening again: an open puts what the log holds in
    // files of its own, and the cases must find requests still only in the log
    for q in QUERIES {
        crate::query::run(&db, q, 1).unwrap_or_else(|e| panic!("{q}: {e}"));
    }
    let mut want = HashMap::new();
    for ri in db.all_requests().expect("list") {
        let id = db.request(ri).expect("request").id.to_string();
        let got = read_req(&db, &id).expect("read").expect("there");
        want.insert(id, got);
    }
    drop(db);
    crate::block::wait_removed();
    want
}

fn kind_of(name: &str) -> String {
    name.split(['-', '.']).next().unwrap_or("").to_string()
}

/// Damage one file of `dir`; returns (file kind, damage kind).
fn damage(dir: &Path, r: &mut Rng) -> (String, String) {
    let mut by_kind: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    for e in std::fs::read_dir(dir).expect("case directory").flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if name != "LOCK" {
            by_kind.entry(kind_of(&name)).or_default().push(e.path());
        }
    }
    let kinds: Vec<&String> = by_kind.keys().collect();
    let kind = (*r.pick(&kinds)).clone();
    let path = r.pick(&by_kind[&kind]).clone();
    let mut b = std::fs::read(&path).expect("read file");
    let len = b.len().max(1);
    let at = |r: &mut Rng, tail: bool| if tail && len > 4096 { len - 1 - r.below(4096) as usize } else { r.below(len as u64) as usize };
    let what = match r.below(9) {
        0 | 1 => {
            // a few flipped bits, anywhere or in the last 4 KB (catalogs and footers)
            let tail = r.chance(0.5);
            for _ in 0..1 + r.below(8) {
                let i = at(r, tail).min(b.len().saturating_sub(1));
                if !b.is_empty() {
                    b[i] ^= 1 << r.below(8);
                }
            }
            if tail { "bits flipped near the end" } else { "bits flipped" }
        }
        2 => {
            let i = at(r, false).min(b.len());
            let n = (1 + r.below(4096) as usize).min(b.len() - i);
            b[i..i + n].fill(0);
            "range zeroed"
        }
        3 => {
            // a sector of zeros at a sector boundary, as a lost write leaves
            let i = (at(r, false) / 512 * 512).min(b.len());
            let n = 512.min(b.len() - i);
            b[i..i + n].fill(0);
            "sector zeroed"
        }
        4 => {
            let tail = r.chance(0.5);
            let i = at(r, tail).min(b.len());
            let n = (1 + r.below(512) as usize).min(b.len() - i);
            for x in &mut b[i..i + n] {
                *x = r.below(256) as u8;
            }
            "range overwritten"
        }
        5 => {
            b.truncate(r.below(b.len() as u64 + 1) as usize);
            "cut short"
        }
        6 => {
            let n = 1 + r.below(4096) as usize;
            let zeros = r.chance(0.5);
            b.extend((0..n).map(|_| if zeros { 0 } else { r.below(256) as u8 }));
            "grown"
        }
        7 => {
            // a whole sector from elsewhere in the file (a misdirected write)
            if b.len() >= 1024 {
                let (from, to) = (at(r, false) / 512 * 512, at(r, false) / 512 * 512);
                let n = 512.min(b.len() - from).min(b.len() - to);
                let s = b[from..from + n].to_vec();
                b[to..to + n].copy_from_slice(&s);
            }
            "sector copied over another"
        }
        _ => {
            std::fs::remove_file(&path).expect("remove");
            return (kind, "gone".into());
        }
    };
    std::fs::write(&path, &b).expect("write file");
    (kind, what.into())
}

static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// One case; failures go to `rep`.
fn case(cfg: &Config, base: &Path, dir: &Path, n: u64, want: &HashMap<String, ([u8; 32], [u8; 32])>, rep: &Mutex<Report>) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).expect("case directory");
    for e in std::fs::read_dir(base).expect("base store").flatten() {
        std::fs::copy(e.path(), dir.join(e.file_name())).expect("copy");
    }
    let mut r = Rng::new(cfg.seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ n);
    let (file, what) = damage(dir, &mut r);
    let label = format!("case {n}: {file}, {what}");
    let (mut right, mut missing, mut failed, mut queries, mut opened) = (0u64, 0u64, 0u64, 0u64, false);
    let mut bad: Vec<String> = Vec::new();
    let body = catch_unwind(AssertUnwindSafe(|| {
        let Ok(db) = Db::open(dir, Options { sync: SyncMode::Os, cache_bytes: 2 << 20, ..Options::default() }) else { return };
        opened = true;
        for (id, w) in want {
            match read_req(&db, id) {
                Ok(Some(got)) if &got == w => right += 1,
                Ok(Some(_)) => bad.push(format!("wrong bytes for {id}")),
                Ok(None) => missing += 1,
                Err(_) => failed += 1,
            }
        }
        if let Ok(all) = db.all_requests() {
            for ri in all {
                if let Ok(q) = db.request(ri)
                    && !want.contains_key(&*q.id)
                {
                    bad.push(format!("a request never stored is listed: {:?}", q.id));
                }
            }
        }
        for q in QUERIES {
            let _ = crate::query::run(&db, q, 1);
            queries += 1;
        }
    }));
    let panics: Vec<String> = std::mem::take(&mut *PANICS.lock().unwrap());
    let mut g = rep.lock().unwrap();
    g.cases += 1;
    g.opened += opened as u64;
    g.reads_right += right;
    g.reads_missing += missing;
    g.reads_failed += failed;
    g.queries += queries;
    if missing > 0 {
        *g.missing_by.entry(format!("{file}, {what}")).or_default() += missing;
    }
    *g.files.entry(file).or_default() += 1;
    *g.damage.entry(what).or_default() += 1;
    if body.is_err() || !panics.is_empty() {
        g.panics += 1;
        if g.failures.len() < cfg.max_failures {
            g.failures.push(format!("panic: {} ({label})", panics.join("; ")));
        }
    }
    for b in bad {
        g.wrong += 1;
        if g.failures.len() < cfg.max_failures {
            g.failures.push(format!("{b} ({label})"));
        }
    }
}

/// Run the cases; `progress` is called every 500.
pub fn run(cfg: &Config, progress: &mut (dyn FnMut(&Report) + Send)) -> Report {
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    std::fs::create_dir_all(&cfg.scratch).expect("scratch directory");
    let base = cfg.scratch.join("base");
    let want = build(cfg, &base);
    let hook = std::panic::take_hook();
    // panics on worker threads are kept per process; a case runs on one thread, so the
    // messages are taken with the case's other results
    std::panic::set_hook(Box::new(|info| {
        let at = info.location().map(|l| format!(" at {}:{}", l.file(), l.line())).unwrap_or_default();
        let msg = info.payload().downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| info.payload().downcast_ref::<String>().cloned()).unwrap_or_else(|| "panic".into());
        PANICS.lock().unwrap().push(format!("{msg}{at}"));
    }));
    let rep = Arc::new(Mutex::new(Report::default()));
    let next = AtomicU64::new(0);
    // when each worker's case started (ms since `t0`, 0: idle), to notice a case that hangs
    let started: Vec<AtomicU64> = (0..cfg.threads.max(1)).map(|_| AtomicU64::new(0)).collect();
    let t0 = Instant::now();
    let progress = Mutex::new(progress);
    std::thread::scope(|sc| {
        for (w, st) in started.iter().enumerate() {
            let (rep, next, base, want, progress) = (&rep, &next, &base, &want, &progress);
            sc.spawn(move || loop {
                let n = next.fetch_add(1, Ordering::Relaxed);
                if n >= cfg.cases || rep.lock().unwrap().failures.len() >= cfg.max_failures {
                    break;
                }
                st.store(t0.elapsed().as_millis() as u64 + 1, Ordering::Relaxed);
                let dir = cfg.scratch.join(format!("case-{w}-{n}"));
                case(cfg, base, &dir, n, want, rep);
                let _ = std::fs::remove_dir_all(&dir);
                st.store(0, Ordering::Relaxed);
                if (n + 1) % 500 == 0 {
                    (progress.lock().unwrap())(&rep.lock().unwrap());
                }
            });
        }
        // the watchdog: a case over a minute is a hang
        sc.spawn(|| loop {
            std::thread::sleep(Duration::from_millis(500));
            let now = t0.elapsed().as_millis() as u64;
            if started.iter().any(|s| {
                let v = s.load(Ordering::Relaxed);
                v > 0 && now.saturating_sub(v) > 60_000
            }) {
                let mut g = rep.lock().unwrap();
                g.hangs += 1;
                g.failures.push("a case ran over a minute".into());
                eprintln!("a case ran over a minute: stopping");
                std::process::exit(1);
            }
            if next.load(Ordering::Relaxed) >= cfg.cases && started.iter().all(|s| s.load(Ordering::Relaxed) == 0) {
                break;
            }
            if rep.lock().unwrap().failures.len() >= cfg.max_failures && started.iter().all(|s| s.load(Ordering::Relaxed) == 0) {
                break;
            }
        });
    });
    std::panic::set_hook(hook);
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    let r = rep.lock().unwrap().clone();
    r
}
