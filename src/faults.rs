//! Fault injection: a seeded workload with an I/O error or a full disk at each change it
//! makes, then a look at what the store holds when opened again.
//!
//! For each change of a run (the Nth file change after it starts: a write, sync, create,
//! rename, remove, ...) the workload runs again on a fresh directory with that change
//! failing three ways: once with `EIO`; with `EIO` from there on; and with `ENOSPC` from
//! there on (a disk that stays full). A file sync that fails also loses what it was to make
//! durable, as Linux may after a writeback error (see [`fsio::FaultPlan::lose`]).
//!
//! The workload carries on through errors as a careless caller would: more puts, commits,
//! deletes, rules, vacuums, compactions and reopenings. Then faults stop, the store is
//! opened again, and:
//!
//! - it opens, and nothing panicked on the way
//! - every request whose commit returned Ok is there with the right bytes
//! - every stored request was put, with the right bytes, and no session whose delete
//!   returned Ok is back
//! - every rule whose definition returned Ok is still defined
//! - new writes work, and are there after one more reopening

use crate::db::sha256;
use crate::fsio::{self, FaultKind, FaultPlan};
use crate::powerloss::{read_req, response_of, workload_opts};
use crate::split::{self, Keep};
use crate::synth::{self, Rng};
use crate::{Db, Options, Put, SyncMode};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub struct Config {
    pub runs: u64,
    pub seed: u64,
    /// Where each case's store goes (emptied first).
    pub scratch: PathBuf,
    pub sessions: u64,
    pub per_session: usize,
    /// Fail every `stride`th change of a run (1: every change).
    pub stride: u64,
    pub max_failures: usize,
}

impl Default for Config {
    fn default() -> Config {
        Config { runs: 5, seed: 1, scratch: std::env::temp_dir().join("tdb-faults"), sessions: 6, per_session: 24, stride: 1, max_failures: 40 }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Report {
    pub runs: u64,
    /// Changes a run makes with no faults, summed over runs.
    pub points: u64,
    pub cases: u64,
    /// Faults returned, by kind of change.
    pub failed: BTreeMap<String, u64>,
    /// Errors the workload saw (store calls that returned one).
    pub errors: u64,
    pub acked_checked: u64,
    pub panics: u64,
    pub open_failed: u64,
    pub lost: u64,
    pub wrong: u64,
    pub resurrected: u64,
    pub rules_lost: u64,
    pub after_failed: u64,
    pub failures: Vec<String>,
}

impl Report {
    pub fn bad(&self) -> u64 {
        self.panics + self.open_failed + self.lost + self.wrong + self.resurrected + self.rules_lost + self.after_failed
    }
}

/// What the workload was told.
#[derive(Default)]
struct Seen {
    acked: Vec<String>,
    /// Sessions whose delete returned Ok.
    dropped: HashSet<u64>,
    /// Sessions whose delete failed: either way is right.
    unsure: HashSet<u64>,
    rules: Vec<String>,
    errors: u64,
}

type Want = HashMap<String, (u64, [u8; 32], [u8; 32])>;

fn want_of(cfg: &Config, run: u64) -> (Want, Vec<(u64, Vec<synth::SynthRequest>)>) {
    let mut want = HashMap::new();
    let queues = (run * 100..run * 100 + cfg.sessions)
        .map(|no| {
            let qs = synth::session(cfg.seed, no, cfg.per_session);
            for q in &qs {
                let body = split::blank_dropped(&q.body, &Keep::default()).unwrap_or_else(|_| q.body.clone());
                want.insert(q.id.clone(), (no, sha256(&body), sha256(&response_of(&q.id))));
            }
            (no, qs)
        })
        .collect();
    (want, queues)
}

/// The workload of run `run` in `store`, carrying on through errors.
fn workload(cfg: &Config, run: u64, store: &Path, mut queues: Vec<(u64, Vec<synth::SynthRequest>)>) -> Seen {
    let mut r = Rng::new(cfg.seed.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ run);
    let opts = |x: u64| Options { sync: SyncMode::Fsync, ..workload_opts(run + x) };
    let mut seen = Seen::default();
    let mut db: Option<Db> = None;
    let mut rules = 0;
    let mut since: Vec<String> = Vec::new();
    loop {
        let live: Vec<usize> = (0..queues.len()).filter(|&i| !queues[i].1.is_empty()).collect();
        if live.is_empty() {
            break;
        }
        let mut batch = Vec::new();
        for _ in 0..1 + r.below(5) {
            let i = *r.pick(&live);
            if !queues[i].1.is_empty() {
                batch.push(queues[i].1.remove(0));
            }
        }
        if db.is_none() {
            match Db::open(store, opts(0)) {
                Ok(d) => db = Some(d),
                Err(_) => {
                    // these requests are never put
                    seen.errors += 1;
                    continue;
                }
            }
        }
        let d = db.as_mut().unwrap();
        for q in &batch {
            let resp = response_of(&q.id);
            match d.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: &resp }) {
                Ok(_) => since.push(q.id.clone()),
                Err(_) => seen.errors += 1,
            }
        }
        // a commit that returns Ok saves what was put since the last commit
        match d.commit() {
            Ok(()) => seen.acked.append(&mut since),
            Err(_) => {
                seen.errors += 1;
                since.clear();
            }
        }
        let x = r.below(1000);
        let ok = if x < 25 {
            let have: Vec<usize> = (0..queues.len()).filter(|&i| queues[i].1.len() < cfg.per_session).collect();
            if have.is_empty() {
                true
            } else {
                let i = *r.pick(&have);
                let no = queues[i].0;
                let q = synth::session(cfg.seed, no, 1).remove(0);
                queues[i].1.clear();
                let ok = d.drop_session_key(&q.session, &q.agent).is_ok();
                if ok { seen.dropped.insert(no) } else { seen.unsure.insert(no) };
                ok
            }
        } else if x < 40 {
            d.vacuum().is_ok()
        } else if x < 50 && rules < 2 {
            let name = format!("prog{rules}");
            rules += 1;
            let ok = d.define_rule(&format!(r#"{name} on tool == "Bash" = extract(command, @"^\s*(\S+)")"#)).is_ok();
            if ok {
                seen.rules.push(name);
            }
            ok
        } else if x < 70 && d.segment_count() >= 3 {
            d.compact().is_ok()
        } else if x < 85 {
            db = None;
            crate::block::wait_removed();
            match Db::open(store, opts(x)) {
                Ok(d) => {
                    db = Some(d);
                    true
                }
                Err(_) => false,
            }
        } else {
            true
        };
        if !ok {
            seen.errors += 1;
        }
    }
    drop(db);
    crate::block::wait_removed();
    seen
}

static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// One case: the workload with `plan`, then the checks. Returns the changes counted.
fn case(cfg: &Config, run: u64, dir: &Path, plan: FaultPlan, rep: &mut Report) -> u64 {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).expect("case directory");
    let store = dir.join("store");
    let (want, queues) = want_of(cfg, run);
    PANICS.lock().unwrap().clear();
    fsio::fail(plan.clone());
    let seen = catch_unwind(AssertUnwindSafe(|| workload(cfg, run, &store, queues)));
    let failed = fsio::failed_kinds();
    let (count, _) = fsio::fail_clear();
    let what = format!("run {run}, change {} {:?}{}, failing {}", plan.at, plan.kind, if plan.sticky { " from there on" } else { "" }, failed.first().copied().unwrap_or("nothing"));
    let fail = |rep: &mut Report, kind: &str, msg: String| {
        match kind {
            "panic" => rep.panics += 1,
            "open" => rep.open_failed += 1,
            "lost" => rep.lost += 1,
            "wrong" => rep.wrong += 1,
            "resurrected" => rep.resurrected += 1,
            "rule" => rep.rules_lost += 1,
            _ => rep.after_failed += 1,
        }
        if rep.failures.len() < cfg.max_failures {
            rep.failures.push(format!("{kind}: {msg} ({what})"));
        }
    };

    crate::block::wait_removed();
    rep.cases += 1;
    for k in failed {
        *rep.failed.entry(k.to_string()).or_default() += 1;
    }
    for p in PANICS.lock().unwrap().drain(..) {
        fail(rep, "panic", p);
    }
    let Ok(seen) = seen else {
        return count;
    };
    rep.errors += seen.errors;
    let opts = Options { sync: SyncMode::Os, cache_bytes: 2 << 20, ..Options::default() };
    let db = match catch_unwind(AssertUnwindSafe(|| Db::open(&store, opts.clone()))) {
        Ok(Ok(db)) => db,
        Ok(Err(e)) => {
            fail(rep, "open", e.to_string());
            return count;
        }
        Err(_) => {
            fail(rep, "panic", "opening after the faults".into());
            return count;
        }
    };
    let skip = |no: u64| seen.dropped.contains(&no) || seen.unsure.contains(&no);
    for id in &seen.acked {
        let (no, h, rh) = want[id];
        if skip(no) {
            continue;
        }
        rep.acked_checked += 1;
        match read_req(&db, id) {
            Ok(None) => fail(rep, "lost", format!("acknowledged request {id}")),
            Ok(Some((a, b))) if a == h && b == rh => {}
            Ok(Some(_)) => fail(rep, "wrong", format!("bytes of request {id}")),
            Err(e) => fail(rep, "wrong", format!("reading request {id}: {e}")),
        }
    }
    match db.all_requests() {
        Ok(all) => {
            for ri in all {
                let id = match db.request(ri) {
                    Ok(q) => q.id.to_string(),
                    Err(e) => {
                        fail(rep, "wrong", format!("listing a request: {e}"));
                        continue;
                    }
                };
                let Some(&(no, h, rh)) = want.get(&id) else {
                    fail(rep, "wrong", format!("a request never put: {id}"));
                    continue;
                };
                if seen.dropped.contains(&no) {
                    fail(rep, "resurrected", format!("request {id} of deleted session {no}"));
                } else if !matches!(read_req(&db, &id), Ok(Some((a, b))) if a == h && b == rh) {
                    fail(rep, "wrong", format!("bytes of stored request {id}"));
                }
            }
        }
        Err(e) => fail(rep, "wrong", format!("listing requests: {e}")),
    }
    for name in &seen.rules {
        if !db.rules().rules.iter().any(|x| &x.name == name) {
            fail(rep, "rule", format!("rule {name}"));
        }
    }
    drop(db);
    // new writes on the store, then open it once more
    let fresh = synth::session(cfg.seed, 1_000_000 + run, 4);
    let r = (|| -> crate::codec::Result<()> {
        let mut db = Db::open(&store, Options { sync: SyncMode::Fsync, ..opts.clone() })?;
        for q in &fresh {
            db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" })?;
        }
        db.commit()?;
        db.flush()?;
        Ok(())
    })();
    if let Err(e) = r {
        fail(rep, "after", format!("writing after the faults: {e}"));
        return count;
    }
    match Db::open(&store, opts) {
        Err(e) => fail(rep, "after", format!("reopening after new writes: {e}")),
        Ok(db) => {
            for id in fresh.iter().map(|q| &q.id).chain(seen.acked.iter().filter(|id| !skip(want[*id].0))) {
                if db.request_index(id).is_none() {
                    fail(rep, "after", format!("request {id} gone after new writes"));
                }
            }
        }
    }
    count
}

/// Run every case `cfg` asks for; `progress` is called after each run.
pub fn run(cfg: &Config, progress: &mut dyn FnMut(&Report)) -> Report {
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    std::fs::create_dir_all(&cfg.scratch).expect("scratch directory");
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
        let at = info.location().map(|l| format!(" at {}:{}", l.file(), l.line())).unwrap_or_default();
        PANICS.lock().unwrap().push(format!("{}{at}", info.payload().downcast_ref::<&str>().copied().or(info.payload().downcast_ref::<String>().map(|s| s.as_str())).unwrap_or("panic")));
    }));
    let mut rep = Report::default();
    let mut n = 0u64;
    for run in 0..cfg.runs {
        let mut dir = || {
            n += 1;
            cfg.scratch.join(format!("case-{n}"))
        };
        // no faults: how many changes the run makes
        let d = dir();
        let points = case(cfg, run, &d, FaultPlan { at: u64::MAX, kind: FaultKind::Io, sticky: false, only: None, lose: false }, &mut rep);
        rep.points += points;
        let _ = std::fs::remove_dir_all(&d);
        for at in (0..points).step_by(cfg.stride.max(1) as usize) {
            for (kind, sticky) in [(FaultKind::Io, false), (FaultKind::Io, true), (FaultKind::Full, true)] {
                let d = dir();
                case(cfg, run, &d, FaultPlan { at, kind, sticky, only: None, lose: true }, &mut rep);
                let _ = std::fs::remove_dir_all(&d);
            }
            if rep.failures.len() >= cfg.max_failures {
                break;
            }
        }
        rep.runs += 1;
        progress(&rep);
        if rep.failures.len() >= cfg.max_failures {
            break;
        }
    }
    std::panic::set_hook(hook);
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    rep
}
