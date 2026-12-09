//! `tdb`: command-line tool for the TranscriptDB storage core.
//!
//!   tdb ingest-claude --store DIR [--logs DIR] [--max-files N] [--seed S] [--born-before SECS] [--threads N]
//!                     [--sync full|fsync|os] [--drop documents,other]
//!   tdb check-claude  --store DIR [--logs DIR] [--threads N] [--drop ...as at ingest]
//!   tdb stats         --store DIR
//!   tdb compact       --store DIR
//!   tdb bench         --store DIR [--n 300] [--seed S]
//!   tdb crash-test    --store DIR [--kills 1000] [--seed S] [--sync full|fsync|os] [--rules x]
//!   tdb power-test    [--runs 10] [--variants 3] [--threads 4] [--seed S] [--store SCRATCH]
//!                     [--mode both|db|server] [--replay RUN,CUT,DISK --out DIR]
//!   tdb kill-test     --root DIR [--kills 1000] [--seed S] [--sync fsync] [--clients 3]
//!   tdb corrupt-test  [--cases 10000] [--seed S] [--threads 4] [--store SCRATCH]
//!   tdb fuzz-test     [--http 20000] [--bodies 50000] [--queries 100000] [--seed S] [--store SCRATCH]
//!   tdb full-test     --root DIR (on a small volume) [--rounds 3] [--seed S] [--ballast-mb 8]
//!   tdb fault-test    [--runs 5] [--seed S] [--store SCRATCH] [--stride 1] [--sessions 6] [--per 24]
//!   tdb growth        --store DIR [--rounds 5] [--base 300] [--wake 0.1] [--cache-mb 256] [--flush-mb 64] [--seg-mb 256] [--max-parts 4]
//!   tdb ceiling       --store DIR [--out DIR]
//!   tdb screen        --store DIR [--repeat 5]
//!   tdb check-rules   --store DIR --work DIR [--rules 100] [--seed 7] [--batch 10] [--write-time x]
//!   tdb scale         --from STORE --store DIR [--copies 10] [--threads N] [--sync full|fsync|os] [--check 2000]
//!   tdb rules         --store DIR [--add 'NAME [on TEST] = EXPRESSION'] [--file RULES.txt] [--drop NAME] [--benchmark x]
//!   tdb check-search  --store DIR [--patterns 200] [--seed 7] [--fields 5] [--work DIR]
//!   tdb h2h           --store DIR [--pg ADDR] [--split x] [--sizes-only x]
//!
//! Writing commands take --merge-level 19 --dict-kb 1024 --dict-content-kb 8192 --zstd-threads N
//! --cold-days 7 --cold-mb 4 (or --cold-kb N) (full-size merges and compact: zstd level, trained dictionary
//! size, messages added to the dictionary, compression threads, how much older than the
//! newest request a session's last one must be for it to be cold, and its runs' size;
//! --cold-mb 0 keeps every session in 64 KB frames).
//!
//! Thinking (text, signatures, redacted thinking) and images are never stored: they are
//! replaced by empty strings at ingest. `--drop` blanks documents and other base64 too.
//!
//! Real logs are read from `--logs` (default `~/.claude/projects`) at run time only.
//! Output is counts, sizes and times; no log content is printed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use transcriptdb::claude::{self, LogFile, LogRequest, Problem};
use transcriptdb::db::sha256;
use transcriptdb::split::{self, Keep};
use transcriptdb::synth::{self, Rng};
use transcriptdb::{Db, Options, Put, PutOutcome, ReadStats, SyncMode};

struct Args {
    cmd: String,
    kv: HashMap<String, String>,
}

impl Args {
    fn parse() -> Args {
        let mut it = std::env::args().skip(1);
        let cmd = it.next().unwrap_or_default();
        let mut kv = HashMap::new();
        while let Some(k) = it.next() {
            let k = k.trim_start_matches("--").to_string();
            let v = it.next().unwrap_or_default();
            kv.insert(k, v);
        }
        Args { cmd, kv }
    }
    fn get(&self, k: &str) -> Option<&str> {
        self.kv.get(k).map(|s| s.as_str())
    }
    fn num(&self, k: &str, d: u64) -> u64 {
        self.get(k).map(|v| v.parse().expect("number")).unwrap_or(d)
    }
    fn store(&self) -> PathBuf {
        PathBuf::from(self.get("store").expect("--store DIR is required"))
    }
    fn logs(&self) -> PathBuf {
        match self.get("logs") {
            Some(p) => PathBuf::from(p),
            None => PathBuf::from(std::env::var("HOME").unwrap()).join(".claude/projects"),
        }
    }
    fn sync(&self) -> SyncMode {
        match self.get("sync").unwrap_or("full") {
            "full" => SyncMode::Full,
            "fsync" => SyncMode::Fsync,
            "os" => SyncMode::Os,
            o => panic!("unknown sync mode {o}"),
        }
    }
    fn threads(&self) -> usize {
        self.num("threads", std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4) as u64) as usize
    }
    /// `--drop documents,other`: opaque values not to keep besides thinking and images.
    fn keep(&self) -> Keep {
        match self.get("drop") {
            None => Keep::default(),
            Some(l) => Keep::dropping(l).unwrap_or_else(|e| panic!("--drop: {e}")),
        }
    }
    fn opts(&self) -> Options {
        // tests: small files so flushes and merges come often (background modes by the value)
        if let Some(k) = self.get("small-files") {
            return Options { sync: self.sync(), ..transcriptdb::powerloss::workload_opts(k.parse().unwrap_or(0)) };
        }
        Options {
            sync: self.sync(),
            flush_bytes: (self.num("flush-mb", 64) as usize) << 20,
            level: self.num("level", 3) as i32,
            merge_level: self.num("merge-level", Options::default().merge_level as u64) as i32,
            dict_bytes: (self.num("dict-kb", (Options::default().dict_bytes >> 10) as u64) as usize) << 10,
            dict_content: (self.num("dict-content-kb", (Options::default().dict_content >> 10) as u64) as usize) << 10,
            cold_after_ms: self.num("cold-days", (Options::default().cold_after_ms / 86_400_000) as u64) as i64 * 86_400_000,
            cold_run: match self.get("cold-kb") {
                Some(_) => (self.num("cold-kb", 0) as usize) << 10,
                None => (self.num("cold-mb", (Options::default().cold_run >> 20) as u64) as usize) << 20,
            },
            threads: self.num("zstd-threads", Options::default().threads as u64) as usize,
            frame_size: (self.num("frame-kb", 64) as usize) << 10,
            keep: self.keep(),
            cache_bytes: (self.num("cache-mb", 256) as usize) << 20,
            max_parts: self.num("max-parts", 4) as usize,
            seg_bytes: self.num("seg-mb", 256) << 20,
            ..Options::default()
        }
    }
}

fn mb(b: u64) -> String {
    format!("{:.1} MB", b as f64 / 1e6)
}

fn q(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

fn select_files(a: &Args) -> Vec<PathBuf> {
    let mut files = claude::log_files(&a.logs());
    // `--born-before SECS`: only log files created before then, so a sample stays the same
    // set of files when new sessions start (the shuffle below depends on how many there are)
    if let Some(t) = a.get("born-before") {
        let t = std::time::UNIX_EPOCH + Duration::from_secs(t.parse().expect("--born-before takes seconds since the epoch"));
        files.retain(|f| std::fs::metadata(f).and_then(|m| m.created()).is_ok_and(|c| c < t));
    }
    if let Some(n) = a.get("max-files") {
        let mut r = Rng::new(a.num("seed", 7));
        for i in (1..files.len()).rev() {
            let j = r.below(i as u64 + 1) as usize;
            files.swap(i, j);
        }
        files.truncate(n.parse().unwrap());
        files.sort();
    }
    files
}

enum Item {
    Req(LogRequest),
    File(claude::FileReport),
}

/// Read log files on worker threads, in file order per worker.
fn read_logs(files: Vec<PathBuf>, threads: usize) -> mpsc::Receiver<Item> {
    let (tx, rx) = mpsc::sync_channel::<Item>(64);
    let files = Arc::new(files);
    let next = Arc::new(AtomicUsize::new(0));
    for _ in 0..threads.max(1) {
        let (tx, files, next) = (tx.clone(), files.clone(), next.clone());
        std::thread::spawn(move || {
            loop {
                let i = next.fetch_add(1, Ordering::SeqCst);
                if i >= files.len() {
                    break;
                }
                let Ok(lf) = LogFile::read(&files[i]) else { continue };
                if !lf.has_requests() {
                    continue;
                }
                let rep = lf.requests(|r| {
                    let _ = tx.send(Item::Req(r));
                });
                let _ = tx.send(Item::File(rep));
            }
        });
    }
    rx
}

fn ingest_claude(a: &Args) {
    let t0 = Instant::now();
    let files = select_files(a);
    let store_unverified = a.get("store-unverified").is_some();
    let mut db = Db::open(a.store(), a.opts()).expect("open store");
    println!("store opened in {:.2}s: {} requests already stored ({:?})", t0.elapsed().as_secs_f64(), db.request_count(), db.recovery);
    let rx = read_logs(files.clone(), a.threads().saturating_sub(1).max(1));
    let (mut seen, mut verified, mut mismatch, mut stored, mut dup, mut since_commit) = (0usize, 0usize, 0usize, 0usize, 0usize, 0usize);
    let mut no_digest = 0usize;
    let mut problems: HashMap<Problem, usize> = HashMap::new();
    let mut body_bytes = 0u64;
    let mut files_with_requests = 0usize;
    let mut blob_bad = 0usize;
    let mut put_time = Duration::ZERO;
    for item in rx {
        match item {
            Item::File(rep) => {
                files_with_requests += 1;
                blob_bad += rep.blob_hash_mismatch;
            }
            Item::Req(r) => {
                seen += 1;
                let ok = r.verified();
                match (&r.body, r.digest) {
                    (Err(p), _) => *problems.entry(*p).or_default() += 1,
                    (Ok(_), None) => no_digest += 1,
                    (Ok(_), Some(_)) if ok => verified += 1,
                    (Ok(_), Some(_)) => mismatch += 1,
                }
                let Ok(body) = &r.body else { continue };
                if !ok && !store_unverified {
                    continue;
                }
                let t = Instant::now();
                let out = db
                    .put(&Put { session: &r.session, agent: &r.agent, id: &r.id, time: &r.time, meta: &r.meta, body, response: b"" })
                    .unwrap_or_else(|e| panic!("put {}: {e}", r.id));
                match out {
                    PutOutcome::Stored(_) => {
                        stored += 1;
                        body_bytes += body.len() as u64;
                        since_commit += 1;
                    }
                    PutOutcome::Duplicate(_) => dup += 1,
                }
                if since_commit >= 256 {
                    db.commit().expect("commit");
                    since_commit = 0;
                }
                put_time += t.elapsed();
            }
        }
    }
    let t = Instant::now();
    db.commit().expect("commit");
    // merges at work on their own thread finish before the numbers below are taken
    db.settle().expect("flush and finish merges");
    put_time += t.elapsed();
    let secs = t0.elapsed().as_secs_f64();
    println!("log files: {} found, {} with recorded requests", files.len(), files_with_requests);
    println!("recorded requests read: {seen}");
    println!("  rebuilt from the log and equal to Claude Code's requestDigest: {verified}");
    println!("  rebuilt but different from requestDigest: {mismatch}");
    println!("  no requestDigest in the log: {no_digest}");
    for (p, n) in &problems {
        println!("  not rebuildable from the log ({p:?}): {n}");
    }
    if blob_bad > 0 {
        println!("  blob lines whose hash did not match their message: {blob_bad}");
    }
    println!("stored now: {stored} new, {dup} already present; total in store {}", db.request_count());
    println!(
        "ingest: {:.1}s total, {:.1}s in the store's write path; {} of request bodies in, {:.0} MB/s and {:.0} requests/s through the write path",
        secs,
        put_time.as_secs_f64(),
        mb(body_bytes),
        body_bytes as f64 / 1e6 / put_time.as_secs_f64().max(1e-9),
        stored as f64 / put_time.as_secs_f64().max(1e-9)
    );
    let ms = &db.merge_stats;
    println!(
        "merges during ingest: {}, writing {} for {} written by flushes; sessions folded {}, segments rewritten to drop replaced parts {}",
        ms.merges,
        mb(ms.bytes_out),
        mb(ms.flushed),
        ms.folded,
        ms.reclaims
    );
}

fn check_claude(a: &Args) {
    let t0 = Instant::now();
    let files = claude::log_files(&a.logs());
    let mut list: Vec<(String, Option<[u8; 32]>, usize)> = Vec::new();
    for (fi, f) in files.iter().enumerate() {
        if let Ok(lf) = LogFile::read(f)
            && lf.has_requests() {
                list.extend(lf.request_digests().into_iter().map(|(i, d)| (i, d, fi)));
            }
    }
    // the same request can be logged in more than one file (resumed or forked sessions)
    let raw_lines = list.len();
    let mut seen_ids = HashSet::new();
    list.retain(|(id, _, _)| seen_ids.insert(id.clone()));
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let t_read = t0.elapsed().as_secs_f64();
    let ok = AtomicUsize::new(0);
    let errors = AtomicUsize::new(0);
    let bytes = AtomicUsize::new(0);
    let missing: Mutex<Vec<usize>> = Mutex::new(Vec::new());
    // rebuilds not equal to requestDigest: compared below with the log's body, blanked
    let differ: Mutex<Vec<usize>> = Mutex::new(Vec::new());
    let failures: Mutex<Vec<String>> = Mutex::new(Vec::new());
    let next = AtomicUsize::new(0);
    let t1 = Instant::now();
    std::thread::scope(|s| {
        for _ in 0..a.threads() {
            s.spawn(|| {
                let mut out = Vec::new();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= list.len() {
                        break;
                    }
                    let (id, d, _) = &list[i];
                    let Some(ri) = db.request_index(id) else {
                        missing.lock().unwrap().push(i);
                        continue;
                    };
                    out.clear();
                    if let Err(e) = db.rebuild_into(ri, &mut out, &mut ReadStats::default()) {
                        errors.fetch_add(1, Ordering::Relaxed);
                        failures.lock().unwrap().push(format!("{id}: {e}"));
                        continue;
                    }
                    bytes.fetch_add(out.len(), Ordering::Relaxed);
                    if d.is_some_and(|d| d == sha256(&out)) {
                        ok.fetch_add(1, Ordering::Relaxed);
                    } else {
                        differ.lock().unwrap().push(i);
                    }
                }
            });
        }
    });
    let secs = t1.elapsed().as_secs_f64();
    let missing = missing.into_inner().unwrap();
    let differ = differ.into_inner().unwrap();
    // build each such body from the log again, blank what the store never keeps (and what
    // `--drop` names), and compare with the rebuild
    let keep = a.keep();
    let exact_late = AtomicUsize::new(0);
    let blank_ok = AtomicUsize::new(0);
    let blank_bad = AtomicUsize::new(0);
    let t2 = Instant::now();
    if !differ.is_empty() {
        let want: HashMap<&str, usize> = differ.iter().map(|&i| (list[i].0.as_str(), i)).collect();
        let mut fset: Vec<usize> = differ.iter().map(|&i| list[i].2).collect();
        fset.sort_unstable();
        fset.dedup();
        let next = AtomicUsize::new(0);
        let done: Mutex<HashSet<usize>> = Mutex::new(HashSet::new());
        std::thread::scope(|s| {
            for _ in 0..a.threads() {
                s.spawn(|| {
                    loop {
                        let k = next.fetch_add(1, Ordering::Relaxed);
                        if k >= fset.len() {
                            break;
                        }
                        let Ok(lf) = LogFile::read(&files[fset[k]]) else { continue };
                        lf.requests(|r| {
                            let Some(&i) = want.get(r.id.as_str()) else { return };
                            let Ok(body) = &r.body else { return };
                            if !done.lock().unwrap().insert(i) {
                                return;
                            }
                            let ri = db.request_index(&list[i].0).unwrap();
                            match (split::blank_dropped(body, &keep), db.rebuild(ri)) {
                                // a log line without requestDigest: compared with its body
                                (_, Ok(got)) if list[i].1.is_none() && &got == body => _ = exact_late.fetch_add(1, Ordering::Relaxed),
                                (Ok(want), Ok(got)) if want == got && &want != body => _ = blank_ok.fetch_add(1, Ordering::Relaxed),
                                _ => {
                                    blank_bad.fetch_add(1, Ordering::Relaxed);
                                    failures.lock().unwrap().push(format!("{}: rebuild differs from the log's body, both as sent and with values not kept blanked", r.id));
                                }
                            }
                        });
                    }
                });
            }
        });
        let unseen = differ.len() - done.into_inner().unwrap().len();
        blank_bad.fetch_add(unseen, Ordering::Relaxed);
    }
    let stored_in_logs = list.len() - missing.len();
    println!("requests recorded in the logs now: {} distinct ids ({raw_lines} request lines; read in {t_read:.1}s)", list.len());
    println!("  in the store: {stored_in_logs}");
    println!("    rebuilt byte for byte (sha256 equal to Claude Code's requestDigest): {}", ok.load(Ordering::Relaxed) + exact_late.load(Ordering::Relaxed));
    println!(
        "    no longer equal to requestDigest because thinking or images (or --drop values) were blanked, and equal to the log's body with them blanked: {} ({:.1}s)",
        blank_ok.load(Ordering::Relaxed),
        t2.elapsed().as_secs_f64()
    );
    println!("    different from the log's body both as sent and blanked: {}", blank_bad.load(Ordering::Relaxed));
    println!("    read errors: {}", errors.load(Ordering::Relaxed));
    println!(
        "    {} rebuilt in {secs:.1}s on {} threads ({:.0} MB/s, {:.0} requests/s)",
        mb(bytes.load(Ordering::Relaxed) as u64),
        a.threads(),
        bytes.load(Ordering::Relaxed) as f64 / 1e6 / secs,
        stored_in_logs as f64 / secs
    );
    for f in failures.lock().unwrap().iter().take(20) {
        println!("    FAIL {f}");
    }
    let failed = errors.load(Ordering::Relaxed) + blank_bad.load(Ordering::Relaxed);
    println!("  not in the store: {}", missing.len());
    if !missing.is_empty() {
        // explain each one by building it from the log again
        let want: HashSet<&str> = missing.iter().map(|&i| list[i].0.as_str()).collect();
        let fset: HashSet<usize> = missing.iter().map(|&i| list[i].2).collect();
        let mut why: HashMap<String, usize> = HashMap::new();
        for fi in fset {
            if let Ok(lf) = LogFile::read(&files[fi]) {
                lf.requests(|r| {
                    if want.contains(r.id.as_str()) {
                        let k = match (&r.body, r.verified()) {
                            (Err(p), _) => format!("not rebuildable from the log ({p:?})"),
                            (Ok(_), false) => "rebuilt from the log but different from requestDigest, so not stored".into(),
                            (Ok(_), true) => "rebuildable and verified, but not ingested (outside the sample, or logged after the ingest ran)".into(),
                        };
                        *why.entry(k).or_default() += 1;
                    }
                });
            }
        }
        let mut w: Vec<_> = why.into_iter().collect();
        w.sort();
        for (k, n) in w {
            println!("    {k}: {n}");
        }
    }
    if failed > 0 {
        println!("FAILED: {failed} stored requests did not rebuild exactly");
        std::process::exit(1);
    }
}

fn stats(a: &Args) {
    let t = Instant::now();
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let t_open = t.elapsed().as_secs_f64();
    let st = db.stats();
    let mem_line = format!(
        "memory after open: catalogs {} for {} files, sessions taking writes {} ({}), unflushed {}",
        mb(st.catalog_bytes as u64),
        st.segments + st.runs + st.blobs,
        mb(st.active_bytes as u64),
        st.active_sessions,
        mb(st.mem_bytes as u64)
    );
    let mut runs: HashMap<u32, usize> = HashMap::new();
    let mut msgs = 0u64;
    let all = db.all_requests().expect("list requests");
    for &i in &all {
        *runs.entry(db.request_runs(i).unwrap()).or_default() += 1;
        msgs += db.request(i).unwrap().n_msgs as u64;
    }
    let n = all.len();
    let opaque_text: u64 = st.opaque_bytes * 4 / 3;
    let data = st.store_bytes();
    println!("sessions {}  requests {}  messages in requests {}  stored messages (tree nodes) {}", st.sessions, st.requests, msgs, st.nodes);
    println!("distinct message text: {} ({} message bytes + about {} of base64 opaque values)", mb(st.node_bytes + opaque_text), mb(st.node_bytes), mb(opaque_text));
    println!(
        "on disk: segments {} + index {} + blob files {} = {}; {} segment(s) ({} from flushes not merged yet), {} index run(s), {} blob file(s); log {}",
        mb(st.seg_file_bytes),
        mb(st.index_file_bytes),
        mb(st.blob_file_bytes),
        mb(data),
        st.segments,
        st.level0,
        st.runs,
        st.blobs,
        mb(st.wal_bytes)
    );
    println!("  message frames {}  ({:.2}x smaller than the {} they hold)", mb(st.frame_bytes), st.node_bytes as f64 / st.frame_bytes.max(1) as f64, mb(st.node_bytes));
    let (cold, cold_bytes) = db.cold_sessions().expect("cold sessions");
    println!("  sessions in cold runs: {cold} of {} ({} of messages)", st.sessions, mb(cold_bytes));
    println!("  opaque values {} raw ({} values)", mb(st.opaque_bytes), st.opaques);
    println!("  shared pieces {} compressed from {} ({} pieces: skeletons, system, tools, markers)", mb(st.piece_bytes), mb(st.piece_raw_bytes), st.pieces);
    println!("  segment blocks, directories and catalogs {} (of which step summaries {}); index runs {}", mb(st.index_bytes), mb(st.summary_bytes), mb(st.index_file_bytes));
    let mut sizes: Vec<u64> = db.segments().iter().map(|s| s.4).collect();
    sizes.sort_unstable();
    println!("  segments: {} from flushes, {} merged; sizes median {}, largest {}", st.level0, st.segments - st.level0, mb(sizes.get(sizes.len() / 2).copied().unwrap_or(0)), mb(sizes.last().copied().unwrap_or(0)));
    if st.dead_bytes > 0 {
        println!("  session parts that folds replaced, left in their segments until those are rewritten: {}", mb(st.dead_bytes));
    }
    let parts: Vec<usize> = (0..st.sessions as u32).map(|s| db.part_count(s).expect("session parts")).collect();
    println!("  sessions in more than one part: {} of {} (most parts {})", parts.iter().filter(|&&p| p > 1).count(), st.sessions, parts.iter().max().unwrap_or(&0));
    println!("  all data files: {} for {} of distinct text ({:.3} bytes per byte)", mb(data), mb(st.node_bytes + opaque_text), data as f64 / (st.node_bytes + opaque_text).max(1) as f64);
    if a.get("opaque").is_some() {
        let total = data.max(1) as f64;
        println!("  opaque values by kind (values, size, share of all data files):");
        for (kind, n, bytes) in db.opaque_kinds().expect("opaque kinds") {
            println!("    {:<20} {:>8}  {:>10}  {:>5.1}%", kind, n, mb(bytes), bytes as f64 * 100.0 / total);
        }
    }
    let mut rv: Vec<_> = runs.into_iter().collect();
    rv.sort();
    let tot = n.max(1) as f64;
    let line: Vec<String> = rv.iter().take(6).map(|(r, c)| format!("{r} run(s): {} ({:.1}%)", c, *c as f64 * 100.0 / tot)).collect();
    println!("storage runs per request: {}; max {}", line.join(", "), rv.last().map(|x| x.0).unwrap_or(0));
    println!("{mem_line}; opened in {t_open:.3}s");
    let st = db.stats();
    let c: Vec<String> = st.caches.iter().map(|(k, c)| format!("{k} {}", mb(c.bytes as u64))).collect();
    let (used, budget) = db.cache_use();
    println!("caches after reading every request ({} of a shared budget of {}): {}", mb(used as u64), mb(budget as u64), c.join(", "));
    // what is kept decoded outside the caches: every directory block, and every text head
    let heads: usize = db.segments().iter().map(|s| db.text_head(s.0).map(|h| h.bytes()).unwrap_or(0)).sum();
    println!("kept decoded outside the caches: directories {}, text index heads {}", mb(db.directory_bytes() as u64), mb(heads as u64));
}


fn compact(a: &Args) {
    let mut db = Db::open(a.store(), a.opts()).expect("open store");
    let t = Instant::now();
    db.compact().expect("compact");
    println!("merged into {} segment(s), each session whole and main line first, in {:.1}s", db.segment_count(), t.elapsed().as_secs_f64());
}

fn bench(a: &Args) {
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let n = a.num("n", 300) as usize;
    let mut r = Rng::new(a.num("seed", 5));
    let all = db.all_requests().expect("list requests");
    let total = all.len() as u64;
    let pick: Vec<u64> = (0..n).map(|_| all[r.below(total) as usize]).collect();
    let long: Vec<u64> = all.iter().copied().filter(|&i| db.request(i).unwrap().n_msgs >= 40).collect();
    let ranges: Vec<(u64, u32, usize)> = (0..n.min(long.len() * 4))
        .map(|_| {
            let ri = *r.pick(&long);
            let rec = db.request(ri).unwrap();
            let k = r.below(rec.n_msgs as u64 - 40 + 1) as usize;
            (ri, rec.session, k)
        })
        .collect();
    let sessions: Vec<u32> = (0..n.min(db.session_count())).map(|_| r.below(db.session_count() as u64) as u32).collect();
    // --cold x: the store's caches emptied before every read (the OS file cache stays warm)
    let cold = a.get("cold").is_some();
    let prep = || {
        if cold {
            db.clear_caches();
        }
    };
    for pass in 0..2 {
        let (mut t1, mut t2, mut t3) = (Vec::new(), Vec::new(), Vec::new());
        let (mut reads, mut bytes) = (Vec::new(), 0u64);
        let mut out = Vec::new();
        for &ri in &pick {
            out.clear();
            let mut st = ReadStats::default();
            prep();
            let t = Instant::now();
            db.rebuild_into(ri, &mut out, &mut st).unwrap();
            t1.push(t.elapsed().as_secs_f64() * 1e3);
            reads.push(st.reads as f64);
            bytes += out.len() as u64;
        }
        for &(ri, s, k) in &ranges {
            let path = db.request_path(ri).unwrap();
            prep();
            let t = Instant::now();
            db.read_messages(s, &path[k..k + 40], &mut ReadStats::default()).unwrap();
            t2.push(t.elapsed().as_secs_f64() * 1e3);
        }
        for &s in &sessions {
            prep();
            let t = Instant::now();
            db.replay(s, &mut ReadStats::default()).unwrap();
            t3.push(t.elapsed().as_secs_f64() * 1e3);
        }
        if pass == 1 {
            println!("reads with a warm OS cache{}, {} samples each (pass 2 of 2):", if cold { " and the store's caches emptied before each read" } else { "" }, n);
            println!(
                "  rebuild one request       median {:.3} ms  p95 {:.3}  p99 {:.3}   (mean request {:.0} KB; disk reads per rebuild median {:.0}, p99 {:.0})",
                q(&mut t1.clone(), 0.5),
                q(&mut t1.clone(), 0.95),
                q(&mut t1, 0.99),
                bytes as f64 / pick.len() as f64 / 1e3,
                q(&mut reads.clone(), 0.5),
                q(&mut reads, 0.99)
            );
            println!("  40 messages in a row      median {:.3} ms  p95 {:.3}  p99 {:.3}", q(&mut t2.clone(), 0.5), q(&mut t2.clone(), 0.95), q(&mut t2, 0.99));
            println!("  replay a whole session    median {:.3} ms  p95 {:.3}  p99 {:.3}", q(&mut t3.clone(), 0.5), q(&mut t3.clone(), 0.95), q(&mut t3, 0.99));
        }
    }
}

fn check_steps(a: &Args) {
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let t = Instant::now();
    let c = transcriptdb::check::check_steps(&db, a.threads()).expect("check steps");
    println!("sessions {}  engine steps {}  distinct (engine {} / reference {})", c.sessions, c.engine_steps, c.engine_keys, c.reference_keys);
    println!("  reference steps the engine lacks: {}", c.missing);
    println!("  engine steps the reference lacks: {}", c.extra);
    println!("  steps with a wrong prev: {}   wrong shape codes: {}", c.prev_wrong, c.shape_wrong);
    println!("  tool results with no call on their path: {}", db.stats().orphan_results);
    println!("  checked in {:.1}s", t.elapsed().as_secs_f64());
    if !c.ok() {
        println!("FAILED in {} session(s), first: {:?}", c.bad_sessions.len(), &c.bad_sessions[..c.bad_sessions.len().min(10)]);
        std::process::exit(1);
    }
}

/// Step counts per tool and outcome (tool names only; no inputs or outputs).
fn steps_summary(a: &Args) {
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let sd = db.step_dicts();
    let mut per_tool: HashMap<u32, (usize, usize)> = HashMap::new();
    let mut total = 0usize;
    let mut forked = 0usize;
    for s in 0..db.session_count() as u32 {
        let ss_arc = db.steps(s);
        let ss = &*ss_arc;
        total += ss.rows.len();
        for (i, r) in ss.rows.iter().enumerate() {
            let e = per_tool.entry(r.tool).or_default();
            e.0 += 1;
            e.1 += r.failed as usize;
            // a step whose prev is not simply an earlier turn's last step sits on a fork
            if i > 0 && r.prev != i as u32 - 1 && r.prev != ss.rows[i - 1].prev {
                forked += 1;
            }
        }
    }
    let shape_bytes: usize = (0..db.session_count() as u32).map(|s| db.steps(s).shape.len()).sum();
    println!("steps {total} in {} sessions; {} tools, {} input fields, {} short values (distinct per session)", db.session_count(), sd.tools.len(), sd.fields.len(), (0..db.session_count() as u32).map(|s| db.steps(s).vals.iter().map(|(_, d)| d.len()).sum::<usize>()).sum::<usize>());
    println!("shape strings: {} bytes in all; steps whose prev is not the step before (forks, parallel calls): {forked}", shape_bytes);
    let mut v: Vec<_> = per_tool.into_iter().collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.1 .0));
    for (t, (n, f)) in v.iter().take(a.num("top", 15) as usize) {
        println!("  {:<28} {:>7} steps  {:>6} failed", String::from_utf8_lossy(sd.tools.get(*t)), n, f);
    }
}

fn print_table(heads: &[String], cells: &[Vec<String>]) {
    let clip = |s: &str| -> String {
        let one = s.replace('\n', " ");
        if one.chars().count() > 60 { format!("{}…", one.chars().take(59).collect::<String>()) } else { one }
    };
    let cells: Vec<Vec<String>> = cells.iter().map(|r| r.iter().map(|c| clip(c)).collect()).collect();
    let mut w: Vec<usize> = heads.iter().map(|h| h.chars().count()).collect();
    for r in &cells {
        for (i, c) in r.iter().enumerate() {
            w[i] = w[i].max(c.chars().count());
        }
    }
    let line = |r: &[String]| r.iter().enumerate().map(|(i, c)| format!("{c:<width$}", width = w[i])).collect::<Vec<_>>().join("  ");
    println!("{}", line(heads));
    println!("{}", w.iter().map(|n| "-".repeat(*n)).collect::<Vec<_>>().join("  "));
    for r in &cells {
        println!("{}", line(r));
    }
}

/// The head-to-head against PostgreSQL on the same store.
fn head_to_head(a: &Args) {
    use transcriptdb::h2h;
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let addr = a.get("pg").unwrap_or("127.0.0.1:5455").to_string();
    let mut pg = transcriptdb::pg::Pg::connect(&addr, a.get("pg-user").unwrap_or("tdb"), a.get("pg-db").unwrap_or("h2h")).expect("connect to postgres");
    if a.get("no-load").is_none() {
        println!("{}", h2h::load(&db, &mut pg).expect("load"));
    }
    let st = db.stats();
    let engine_bytes = st.store_bytes();
    let sizes = h2h::pg_sizes(&mut pg).expect("sizes");
    let pg_total: u64 = sizes.iter().map(|x| x.1).sum();
    println!("\n== size on disk");
    println!("  TranscriptDB store: {} (segments {}, index {}, blob files {})", mb(engine_bytes), mb(st.seg_file_bytes), mb(st.index_file_bytes), mb(st.blob_file_bytes));
    println!("  PostgreSQL tables with indexes and TOAST: {} ({})", mb(pg_total), sizes.iter().map(|(n, b)| format!("{n} {}", mb(*b))).collect::<Vec<_>>().join(", "));
    println!("  PostgreSQL / TranscriptDB: {:.2}x", pg_total as f64 / engine_bytes as f64);
    if a.get("split").is_some() {
        println!("\n== where PostgreSQL's bytes are");
        for l in h2h::pg_split(&mut pg).expect("split") {
            println!("  {l}");
        }
    }
    if a.get("sizes-only").is_some() {
        return;
    }
    let reps = a.num("reps", 5) as usize;
    let out = h2h::run_queries(&db, &mut pg, reps).expect("queries");
    println!("\n== queries over {} steps in {} sessions (best of {reps}; TranscriptDB on 1 thread and on 8)", (0..db.session_count() as u32).map(|s| db.steps(s).rows.len()).sum::<usize>(), db.session_count());
    println!("  {:<48} {:>6} {:>12} {:>9} {:>12} {:>9}  answer", "query", "same", "TDB 1 thread", "TDB 8", "PostgreSQL", "speedup");
    let mut all_same = true;
    for o in &out {
        all_same &= o.same;
        let ratio = o.pg_ms / o.engine_ms.max(1e-6);
        let sp = if ratio >= 10.0 { format!("{ratio:.0}x") } else { format!("{ratio:.1}x") };
        let ms = |x: f64| if x < 1.0 { format!("{x:.3}") } else { format!("{x:.2}") };
        println!("  {:<48} {:>6} {:>9} ms {:>6} ms {:>9} ms {:>9}  {}", o.name, if o.same { "yes" } else { "NO" }, ms(o.engine_ms), ms(o.engine_ms_par), ms(o.pg_ms), sp, o.detail);
    }
    for (cold, title) in [(false, "reads"), (true, "cold reads (both sides' own caches emptied before each read; the OS file cache warm for both)")] {
        let reads = h2h::run_reads(&db, &mut pg, a.num("reads", 200) as usize, a.num("seed", 5), cold).expect("reads");
        println!("\n== {title} (median / p95 / p99 ms per item; PostgreSQL over loopback TCP)");
        for r in &reads {
            all_same &= r.same == r.total;
            let e = r.engine;
            match r.pg {
                Some(p) => println!("  {:<36} same {}/{}   TDB {:.3} / {:.3} / {:.3}   PostgreSQL {:.3} / {:.3} / {:.3}   {:.1}x at the median, {:.1}x at p99", r.name, r.same, r.total, e.0, e.1, e.2, p.0, p.1, p.2, p.0 / e.0.max(1e-9), p.2 / e.2.max(1e-9)),
                None => println!("  {:<36} same {}/{}   TDB {:.3} / {:.3} / {:.3}   PostgreSQL not measured (its buffers could not be emptied)", r.name, r.same, r.total, e.0, e.1, e.2),
            }
        }
    }
    if !all_same {
        println!("\nFAILED: some answers differ");
        std::process::exit(1);
    }
}

/// `tdb duck --store DIR --duck FILE [--reps 7] [--reads 300] [--duck-threads 12,1]
/// [--raw FILE [--raw-only x] [--app-zstd LEVEL]] [--no-keys x] [--compression zstd]` (built with `--features
/// duckdb`): the head-to-head of `h2h` against DuckDB
/// in this process (see `duck.rs`). `--raw` also loads every request body whole into a
/// DuckDB file of its own and reports its size.
#[cfg(feature = "duckdb")]
fn duck(a: &Args) {
    use transcriptdb::duck;
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let path = PathBuf::from(a.get("duck").expect("--duck FILE"));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("duckdb.wal"));
    let mut conn = duckdb::Connection::open(&path).expect("open duckdb");
    if let Some(c) = a.get("compression") {
        conn.execute_batch(&format!("SET force_compression = '{c}'")).expect("compression");
    }
    let ver = duck::rows(&conn, "SELECT version()").ok().and_then(|r| r.first()?.first()?.clone()).unwrap_or_default();
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    println!("DuckDB {ver} in this process; {cores} cores");
    let st = db.stats();
    let raw_only = a.get("raw-only").is_some();
    println!("\n== size on disk{}", a.get("compression").map(|c| format!(" (DuckDB compression forced: {c})")).unwrap_or_default());
    println!("  TranscriptDB store: {}", mb(st.store_bytes()));
    if !raw_only {
        let keys = a.get("no-keys").is_none();
        println!("  {} ({})", duck::load(&db, &conn, keys).expect("load"), if keys { "with primary keys" } else { "no primary keys or indexes" });
        let (dsize, dsize_nt) = duck::sizes(&conn, &path).expect("sizes");
        println!("  DuckDB, deduplicated tables: {} ({} without its copy of the text for search); DuckDB / TranscriptDB {:.2}x", mb(dsize), mb(dsize_nt), dsize as f64 / st.store_bytes() as f64);
    }
    if let Some(raw) = a.get("raw") {
        let ro = duck::raw_bodies(&db, Path::new(raw), a.get("compression"), a.get("app-zstd").map(|l| l.parse().expect("--app-zstd LEVEL")), a.num("reads", 300) as usize, a.num("seed", 5)).expect("raw bodies");
        let e = ro.reads.engine;
        let d = ro.reads.pg.unwrap();
        let how = a.get("app-zstd").map(|l| format!(", each compressed by the app with zstd {l}")).unwrap_or_default();
        println!("  DuckDB holding every request body whole{how} ({} of bodies): {} in {:.1}s; / TranscriptDB {:.1}x", mb(ro.bytes_in), mb(ro.size), ro.load_s, ro.size as f64 / st.store_bytes() as f64);
        println!("    a whole request by id: same {}/{}   TDB {:.3} / {:.3} / {:.3}   DuckDB {:.3} / {:.3} / {:.3} ms (median / p95 / p99)", ro.reads.same, ro.reads.total, e.0, e.1, e.2, d.0, d.1, d.2);
        let (e, d) = (ro.cold.engine, ro.cold.pg.unwrap());
        println!("    the same, cold:        same {}/{}   TDB {:.3} / {:.3} / {:.3}   DuckDB {:.3} / {:.3} / {:.3} ms", ro.cold.same, ro.cold.total, e.0, e.1, e.2, d.0, d.1, d.2);
        if raw_only {
            drop(conn);
            let _ = std::fs::remove_file(&path);
            return;
        }
    }
    let threads: Vec<usize> = a.get("duck-threads").map(|t| t.split(',').map(|x| x.parse().expect("--duck-threads 12,1")).collect()).unwrap_or(vec![cores, 1]);
    let reps = a.num("reps", 7) as usize;
    let out = duck::run_queries(&db, &conn, reps, &threads).expect("queries");
    println!("\n== queries over {} steps in {} sessions (best of {reps})", (0..db.session_count() as u32).map(|s| db.steps(s).rows.len()).sum::<usize>(), db.session_count());
    let heads: Vec<String> = threads.iter().map(|t| format!("DuckDB {t}t")).collect();
    println!("  {:<48} {:>5} {:>10} {:>10} {}  answer", "query", "same", "TDB 1t", "TDB 8t", heads.iter().map(|h| format!("{h:>12}")).collect::<String>());
    let mut all_same = true;
    let ms = |x: f64| if x < 1.0 { format!("{x:.3}") } else { format!("{x:.2}") };
    for (o, d) in &out {
        all_same &= o.same;
        println!("  {:<48} {:>5} {:>7} ms {:>7} ms {}  {}", o.name, if o.same { "yes" } else { "NO" }, ms(o.engine_ms), ms(o.engine_ms_par), d.iter().map(|x| format!("{:>9} ms", ms(*x))).collect::<String>(), o.detail);
    }
    conn.execute_batch(&format!("SET threads = {cores}")).expect("threads");
    for (cold, title) in [(false, "reads, warm"), (true, "reads, cold (each side's own memory emptied before every read: the store's caches; DuckDB closed and opened again; the OS file cache warm for both)")] {
        let reads = duck::run_reads(&db, &mut conn, &path, a.num("reads", 300) as usize, a.num("seed", 5), cold).expect("reads");
        println!("\n== {title} (median / p95 / p99 ms per item)");
        for r in &reads {
            all_same &= r.same == r.total;
            let (e, p) = (r.engine, r.pg.unwrap());
            println!("  {:<36} same {}/{}   TDB {:.3} / {:.3} / {:.3}   DuckDB {:.3} / {:.3} / {:.3}", r.name, r.same, r.total, e.0, e.1, e.2, p.0, p.1, p.2);
        }
    }
    if let Ok(all) = db.all_requests()
        && let Some(&ri) = all.get(all.len() / 2)
    {
        let id = db.request(ri).expect("request").id;
        let (before, after) = duck::reopen_check(&mut conn, &path, &id).expect("reopen check");
        println!("  (DuckDB buffer memory right after a reopen: {}; after reading one request: {})", mb(before), mb(after));
    }
    if !all_same {
        println!("\nFAILED: some answers differ");
        std::process::exit(1);
    }
}

/// Generated match queries: the engine against the slow reference, session by session.
/// Screen every session with a fixed set of filters, the way a first pass before a costly
/// review would: how long each filter takes on one thread and what share of sessions it
/// passes on.
/// Generated column rules give the same answers before and after a merge stores their
/// values (and, with `--write-time x`, on a store that had them from the start). Works on
/// a copy of the store under `--work`; prints counts only.
fn check_rules(a: &Args) {
    let work = a.get("work").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join(format!("transcriptdb-check-rules-{}", std::process::id())));
    let t = Instant::now();
    let rep = match transcriptdb::rule_check::run(&a.store(), &work, &a.opts(), a.num("rules", 100) as usize, a.num("seed", 7), a.num("batch", 10) as usize, a.get("write-time").is_some()) {
        Ok(r) => r,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&work);
            eprintln!("check-rules failed: {e}");
            std::process::exit(1);
        }
    };
    println!("{} generated rules: {} gave steps a value, {} read result text, {} read other rules; {} queries, {} rows compared; {:.1}s", rep.rules, rep.with_values, rep.read_output, rep.read_rules, rep.queries, rep.rows, t.elapsed().as_secs_f64());
    println!("worked out on read against stored by a merge: {} rules differ", rep.differ);
    if rep.write_time {
        println!("stored by a merge against written under the rules from the first request: {} rules differ", rep.differ_write_time);
    }
    println!("summaries: {} rules answered from them before a segment held their values; {} not answered from them after the merge", rep.summarized_early, rep.not_summarized);
    for (r, q, stage) in &rep.first {
        println!("  DIFF rule {r}, query {q}: {stage}");
    }
    if rep.differ + rep.differ_write_time + rep.summarized_early > 0 {
        std::process::exit(1);
    }
}

/// List a store's column rules, after adding (`--add RULE`, or `--file` with one rule per
/// line) or dropping (`--drop NAME`) any. A rule added again under the same name replaces it.
fn rules(a: &Args) {
    let mut db = Db::open(a.store(), a.opts()).expect("open store");
    let mut defs: Vec<String> = a.get("add").map(|d| vec![d.to_string()]).unwrap_or_default();
    // the rules the PostgreSQL comparison's rule queries read
    if a.get("benchmark").is_some() {
        defs.extend(transcriptdb::h2h::RULES.iter().map(|r| r.to_string()));
    }
    if let Some(p) = a.get("file") {
        let text = std::fs::read_to_string(p).expect("read the rules file");
        defs.extend(text.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with("//")).map(str::to_string));
    }
    for d in &defs {
        if let Err(e) = db.define_rule(d) {
            eprintln!("{e}\n  {d}");
            std::process::exit(2);
        }
    }
    if let Some(n) = a.get("drop")
        && let Err(e) = db.drop_rule(n)
    {
        eprintln!("{e}");
        std::process::exit(2);
    }
    let cover = db.rule_coverage();
    if db.rules().is_empty() {
        println!("no rules");
    }
    for (r, (have, of)) in db.rules().rules.iter().zip(cover) {
        println!("{:<20} version {:016x}  stored in {have} of {of} segments  {}", r.name, r.ver, r.def);
    }
}

fn screen(a: &Args) {
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let reps = a.num("repeat", 5) as usize;
    // (name, query, grouped): a grouped filter ends in `summarize ... by session | sort`,
    // which lets a test on one input field be answered from the step summaries
    let mut filters: Vec<(String, String, bool)> = transcriptdb::h2h::queries().into_iter().filter(|q| q.sessions).map(|q| (q.name.to_string(), q.engine, false)).collect();
    for (name, q, grouped) in [
        ("User says it still fails or does not work", r#"messages | where role == "user" and (text contains "still failing" or text contains "not working" or text contains "doesn't work")"#, false),
        ("User says revert or undo", r#"messages | where role == "user" and (text has "revert" or text has "undo")"#, false),
        ("User says wrong", r#"messages | where role == "user" and text has "wrong""#, false),
        ("Assistant says you're right or apologizes", r#"messages | where role == "assistant" and (text contains "you're right" or text contains "i apologize")"#, false),
        ("Assistant names a root cause", r#"messages | where role == "assistant" and text contains "root cause""#, false),
        ("Assistant tries a different approach", r#"messages | where role == "assistant" and text contains "different approach""#, false),
        ("Text with TODO", r#"messages | where text contains_cs "TODO""#, false),
        ("Text like N tests failed (regex)", r#"messages | where text matches regex "[0-9]+ tests? failed""#, false),
        ("Command forces a push", r#"where command contains "push --force" | summarize n = count() by session | sort by session asc"#, true),
        ("Command removes a tree", r#"where command contains "rm -rf" | summarize n = count() by session | sort by session asc"#, true),
    ] {
        filters.push((name.to_string(), q.to_string(), grouped));
    }
    let all: Vec<u32> = (0..db.session_count() as u32).collect();
    let ids = db.key_ids(&all).expect("read sessions");
    let by_text: std::collections::HashMap<String, u32> = all.iter().map(|&s| (db.session_key(s).0, ids[s as usize].0)).collect();
    let total: std::collections::HashSet<u32> = ids.iter().map(|x| x.0).collect();
    let mut flagged: std::collections::HashSet<u32> = Default::default();
    let mut sum_ms = 0.0;
    println!("{:<52} {:>10} {:>9} {:>7}", "filter (one thread)", "ms", "sessions", "share");
    for (name, q, grouped) in &filters {
        let mut best = f64::MAX;
        let mut hit: std::collections::HashSet<u32> = Default::default();
        for _ in 0..reps.max(1) {
            let t = Instant::now();
            let run = match transcriptdb::query::run(&db, q, 1) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("{name}: {}", e.show(q));
                    std::process::exit(1);
                }
            };
            best = best.min(t.elapsed().as_secs_f64() * 1e3);
            hit = if *grouped { run.table.rows.iter().filter_map(|r| by_text.get(&r.vals[0].to_string()).copied()).collect() } else { run.table.rows.iter().map(|r| ids[r.session as usize].0).collect() };
        }
        sum_ms += best;
        println!("{:<52} {:>10.3} {:>9} {:>6.1}%", name, best, hit.len(), 100.0 * hit.len() as f64 / total.len().max(1) as f64);
        flagged.extend(hit);
    }
    println!(
        "{} filters over {} sessions ({} requests): {:.1} ms in all on one thread; {:.1}% of sessions pass at least one filter",
        filters.len(),
        total.len(),
        db.request_count(),
        sum_ms,
        100.0 * flagged.len() as f64 / total.len().max(1) as f64
    );
}

/// Compare text search with `/usr/bin/grep` on patterns drawn from the store's own text.
fn check_search(a: &Args) {
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let work = a.get("work").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join(format!("transcriptdb-check-search-{}", std::process::id())));
    let t = Instant::now();
    let rep = match transcriptdb::search_check::run(&db, a.num("patterns", 200) as usize, a.num("seed", 7), &work, a.num("fields", 5) as usize) {
        Ok(r) => r,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&work);
            eprintln!("check-search failed: {e}");
            std::process::exit(1);
        }
    };
    for (name, lines, bytes) in &rep.files {
        println!("  {name}: {lines} units, {:.1} MB", *bytes as f64 / 1e6);
    }
    println!(
        "{} patterns ({} exact case, {} ignoring case), {} hits by grep; {} patterns differ; {:.1}s",
        rep.patterns,
        rep.exact,
        rep.patterns - rep.exact,
        rep.hits,
        rep.differ,
        t.elapsed().as_secs_f64()
    );
    for (k, file, eng, grep) in &rep.first {
        println!("  pattern {k} on {file}: engine {eng} units, grep {grep} lines");
    }
    println!("{} regular expressions, {} hits by grep -E; {} differ", rep.regexes, rep.regex_hits, rep.regex_differ);
    for (k, file, eng, grep) in &rep.regex_first {
        println!("  regular expression {k} on {file}: engine {eng} units, grep {grep} lines");
    }
    println!("{} filters over message text, with the word index and by reading every text: {} rows; {} filters differ", rep.index_filters, rep.index_rows, rep.index_differ);
    for (k, kind, with, by) in &rep.index_first {
        println!("  filter {k} (kind {kind}): {with} rows with the index, {by} by reading");
    }
    if rep.differ > 0 || rep.index_differ > 0 || rep.regex_differ > 0 {
        std::process::exit(1);
    }
}

fn check_queries(a: &Args) {
    use transcriptdb::query::reference;
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let n = a.num("n", 300);
    let max_steps = a.num("max-steps", 400) as usize;
    let mut r = Rng::new(a.num("seed", 3));
    let t = Instant::now();
    let (mut total, mut failed, mut with_matches) = (0usize, 0usize, 0usize);
    let checked_sessions = (0..db.session_count() as u32).filter(|&s| db.steps(s).rows.len() <= max_steps).count();
    let neq = a.num("eq", 150);
    for k in 0..n + neq {
        let q = if k < n { reference::random_query(&db, &mut r) } else { reference::random_eq_query(&db, &mut r) };
        match reference::compare(&db, &q, max_steps) {
            Ok((m, bad)) => {
                total += m;
                with_matches += (m > 0) as usize;
                if !bad.is_empty() {
                    failed += 1;
                    if failed <= 10 {
                        println!("DIFF in {} session(s) (first {:?}): {q}", bad.len(), &bad[..bad.len().min(5)]);
                    }
                }
            }
            Err(e) => {
                failed += 1;
                println!("ERROR {e}: {q}");
            }
        }
    }
    println!(
        "{n} generated patterns and {neq} with a compared field over {checked_sessions} sessions (of {}; sessions over {max_steps} steps left out): {failed} differ; {with_matches} queries had matches, {total} matches in all; {:.1}s",
        db.session_count(),
        t.elapsed().as_secs_f64()
    );
    // aggregations: from the summaries, by scanning steps, and by brute force from the messages
    let t = Instant::now();
    let na = a.num("agg", 300);
    let raw = reference::raw_store(&db).expect("read every step from its messages");
    let (mut used, mut agg_failed) = (0usize, 0usize);
    for _ in 0..na {
        let q = reference::random_summarize(&db, &mut r);
        match reference::compare_summarize(&db, &raw, &q) {
            Ok((u, same)) => {
                used += u as usize;
                if !same {
                    agg_failed += 1;
                    if agg_failed <= 10 {
                        println!("DIFF: {q}");
                    }
                }
            }
            Err(e) => {
                agg_failed += 1;
                println!("ERROR {e}: {q}");
            }
        }
    }
    println!("{na} generated aggregations over all {} sessions: {agg_failed} differ; {used} answered from step summaries; {:.1}s", db.session_count(), t.elapsed().as_secs_f64());
    if failed > 0 || agg_failed > 0 {
        std::process::exit(1);
    }
}

fn query(a: &Args) {
    let src = match (a.get("q"), a.get("file")) {
        (Some(q), _) => q.to_string(),
        (None, Some(f)) => std::fs::read_to_string(f).expect("read query file"),
        _ => {
            eprintln!("usage: tdb query --store DIR --q 'QUERY' [--limit 30] [--threads N] [--repeat N]");
            std::process::exit(2);
        }
    };
    let t0 = Instant::now();
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let open_s = t0.elapsed().as_secs_f64();
    let reps = a.num("repeat", 1).max(1);
    transcriptdb::query::exec::set_summaries(a.get("summaries") != Some("off"));
    let mut best = f64::MAX;
    let mut run = None;
    for _ in 0..reps {
        let t = Instant::now();
        match transcriptdb::query::run(&db, &src, a.threads()) {
            Ok(r) => {
                best = best.min(t.elapsed().as_secs_f64() * 1e3);
                run = Some(r);
            }
            Err(e) => {
                eprintln!("error: {}", e.show(&src));
                std::process::exit(1);
            }
        }
    }
    let r = run.unwrap();
    let limit = a.num("limit", 30) as usize;
    let (heads, cells) = transcriptdb::query::exec::render(&db, &r.table, limit).expect("render");
    print_table(&heads, &cells);
    let st = &r.stats;
    println!(
        "\n{} rows{}  |  {:.3} ms (best of {reps}): plan {:.3}, scan {:.3}, rest {:.3}  |  {} sessions, {} skipped, {} steps scanned, {} matches{}  |  store opened in {:.1}s",
        r.table.rows.len(),
        if r.table.rows.len() > limit { format!(" (showing {limit})") } else { String::new() },
        best,
        st.plan_ms,
        st.scan_ms,
        st.rest_ms,
        st.sessions,
        st.sessions_skipped,
        st.steps_scanned,
        st.matches,
        if st.summarized { format!(", step summaries of {} segment(s)", st.summary_segments) } else { String::new() },
        open_s
    );
}

/// A store of synthetic sessions (for trying things without real data).
fn synth_store(a: &Args) {
    let mut db = Db::open(a.store(), a.opts()).expect("open store");
    let seed = a.num("seed", 1);
    let mut n = 0;
    for s in 0..a.num("sessions", 20) {
        for q in synth::session_with(seed, s, a.num("per", 40) as usize, a.get("rich").is_some()) {
            db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" }).expect("put");
            n += 1;
        }
        db.commit().expect("commit");
    }
    if a.get("no-flush").is_none() {
        db.flush().expect("flush");
    }
    println!("{n} synthetic requests in {} sessions", db.session_count());
}

/// Local web pages: sessions, a session's timeline, one step. Listens on 127.0.0.1 only.
fn serve(a: &Args) {
    use std::io::Read;
    use std::net::TcpListener;
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let port = a.num("port", 8377);
    let l = TcpListener::bind(("127.0.0.1", port as u16)).expect("bind");
    println!("serving {} on http://127.0.0.1:{port}/", a.store().display());
    for conn in l.incoming() {
        let Ok(mut c) = conn else { continue };
        let mut buf = [0u8; 4096];
        let n = c.read(&mut buf).unwrap_or(0);
        let req = String::from_utf8_lossy(&buf[..n]);
        let path = req.split_whitespace().nth(1).unwrap_or("/").to_string();
        let parts: Vec<&str> = path.trim_matches('/').split('/').filter(|p| !p.is_empty()).collect();
        let nums: Vec<Option<u32>> = parts.iter().skip(1).map(|p| p.parse().ok()).collect();
        let (status, body) = match (parts.first().copied(), nums.as_slice()) {
            (None, _) => ("200 OK", transcriptdb::trace::index_page(&db)),
            (Some("s"), [Some(s)]) if (*s as usize) < db.session_count() => ("200 OK", transcriptdb::trace::session_page(&db, *s)),
            (Some("s"), [Some(s), Some(i)]) if (*s as usize) < db.session_count() && (*i as usize) < db.steps(*s).rows.len() => {
                match transcriptdb::trace::step_page(&db, *s, *i) {
                    Ok(p) => ("200 OK", p),
                    Err(e) => ("500 Internal Server Error", format!("error: {e}")),
                }
            }
            _ => ("404 Not Found", "not found".to_string()),
        };
        let head = format!("HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
        let _ = c.write_all(head.as_bytes());
        let _ = c.write_all(body.as_bytes());
    }
}

/// `tdb server --root DIR [--bind 127.0.0.1:8378] [--token T | env TDB_TOKEN]
/// [--max-connections 256] [--cache-mb 1024] [--query-threads N] [--sync full]`: the network
/// server (see `server.rs`), one store per project under `--root`.
fn server(a: &Args) {
    let d = transcriptdb::server::ServerConfig::default();
    let cfg = transcriptdb::server::ServerConfig {
        root: PathBuf::from(a.get("root").expect("--root DIR is required")),
        bind: a.get("bind").unwrap_or("127.0.0.1:8378").parse().expect("--bind HOST:PORT"),
        token: a.get("token").map(String::from).or_else(|| std::env::var("TDB_TOKEN").ok()).filter(|t| !t.is_empty()),
        max_connections: a.num("max-connections", d.max_connections as u64) as usize,
        cache_bytes: (a.num("cache-mb", (d.cache_bytes >> 20) as u64) as usize) << 20,
        query_threads: a.num("query-threads", d.query_threads as u64) as usize,
        max_body: (a.num("max-body-mb", (d.max_body >> 20) as u64) as usize) << 20,
        store: a.opts(),
        ..d
    };
    if let Err(e) = transcriptdb::server::serve(cfg) {
        eprintln!("server: {e}");
        std::process::exit(1);
    }
}

/// `tdb health [--url http://127.0.0.1:8378/health]`: exit 0 if the server answers 200
/// (for container health checks; the image has no curl).
fn health(a: &Args) {
    let url = a.get("url").unwrap_or("http://127.0.0.1:8378/health");
    let rest = url.strip_prefix("http://").unwrap_or(url);
    let (host, path) = rest.split_once('/').map_or((rest, "/".to_string()), |(h, p)| (h, format!("/{p}")));
    let ok = (|| -> std::io::Result<bool> {
        let addr = std::net::ToSocketAddrs::to_socket_addrs(host)?.next().ok_or_else(|| std::io::Error::other("no address"))?;
        let mut s = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
        s.set_read_timeout(Some(Duration::from_secs(2)))?;
        s.write_all(format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n").as_bytes())?;
        let mut line = String::new();
        BufReader::new(s).read_line(&mut line)?;
        Ok(line.split(' ').nth(1) == Some("200"))
    })();
    match ok {
        Ok(true) => {}
        Ok(false) => {
            eprintln!("unhealthy: {url}");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("unhealthy: {url}: {e}");
            std::process::exit(1);
        }
    }
}

/// `tdb load --store DIR [--via store|http] [--clients 1,2,4,8,16] [--readers 2]
/// [--max-mb 600] [--batch 1] [--sync full]`: real logs replayed by many clients at once.
/// Each client owns a share of the sessions and puts their requests in order (`--batch`
/// at a time); readers fetch requests already acknowledged meanwhile. A fresh store per
/// client count. Reports requests and body MB a second, put and read latency, and how many
/// requests shared each sync.
fn load(a: &Args) {
    use transcriptdb::store::{Request, Store, StoreOptions};
    let max = (a.num("max-mb", 600) as usize) << 20;
    let via = a.get("via").unwrap_or("store").to_string();
    let batch = a.num("batch", 1).max(1) as usize;
    let readers = a.num("readers", 2) as usize;
    let clients: Vec<usize> = a.get("clients").unwrap_or("1,2,4,8,16").split(',').map(|x| x.parse().expect("--clients 1,2,4")).collect();
    // real requests, by session, until max bytes
    let rx = read_logs(select_files(a), 4);
    let mut by_session: Vec<Vec<Request>> = Vec::new();
    let mut ix: HashMap<(String, String), usize> = HashMap::new();
    let mut bytes = 0usize;
    for item in rx {
        let Item::Req(r) = item else { continue };
        let Ok(body) = r.body else { continue };
        if bytes >= max {
            continue;
        }
        bytes += body.len();
        let k = *ix.entry((r.session.clone(), r.agent.clone())).or_insert_with(|| {
            by_session.push(Vec::new());
            by_session.len() - 1
        });
        by_session[k].push(Request { session: r.session, agent: r.agent, id: r.id, time: r.time, meta: r.meta, body, response: Vec::new() });
    }
    let n: usize = by_session.iter().map(|v| v.len()).sum();
    println!("{n} requests in {} sessions, {:.0} MB of bodies; via {via}, {batch} per put, {readers} readers, sync {:?}", by_session.len(), bytes as f64 / 1e6, a.sync());
    println!("{:>7} {:>9} {:>9} {:>9} {:>9} {:>9} {:>11} {:>9} {:>9}", "clients", "req/s", "MB/s", "put p50", "put p99", "put max", "reqs/sync", "read p50", "read p99");
    let by_session = Arc::new(by_session);
    for &c in &clients {
        let dir = a.store().join(format!("load-{c}"));
        let _ = std::fs::remove_dir_all(&dir);
        let opts = Options { sync: a.sync(), ..a.opts() };
        let g0 = transcriptdb::store::group_stats();
        // the store, in this process or behind a server
        let store = Arc::new(Store::open(&dir, opts.clone(), StoreOptions::default()).expect("open store"));
        let srv = (via == "http").then(|| {
            drop(store.clone());
            transcriptdb::server::start(transcriptdb::server::ServerConfig {
                root: a.store().join(format!("load-http-{c}")),
                bind: "127.0.0.1:0".parse().unwrap(),
                store: opts.clone(),
                max_connections: 1024,
                ..Default::default()
            })
            .expect("start server")
        });
        let addr = srv.as_ref().map(|s| s.addr);
        let acked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let left = Arc::new(AtomicUsize::new(c));
        let t0 = Instant::now();
        let mut hs = Vec::new();
        for k in 0..c {
            let (bs, store, acked, left) = (by_session.clone(), store.clone(), acked.clone(), left.clone());
            hs.push(std::thread::spawn(move || {
                let mut lat = Vec::new();
                let mut http = addr.map(LoadClient::new);
                for (si, reqs) in bs.iter().enumerate() {
                    if si % c != k {
                        continue;
                    }
                    for chunk in reqs.chunks(batch) {
                        let t = Instant::now();
                        match &mut http {
                            None => {
                                for r in store.put(chunk.to_vec()) {
                                    r.expect("put");
                                }
                            }
                            Some(h) => h.put(chunk),
                        }
                        lat.push(t.elapsed().as_secs_f64() * 1e3);
                        acked.lock().unwrap().extend(chunk.iter().map(|r| r.id.clone()));
                    }
                }
                left.fetch_sub(1, Ordering::SeqCst);
                lat
            }));
        }
        let mut rh = Vec::new();
        for _ in 0..readers {
            let (store, acked, left) = (store.clone(), acked.clone(), left.clone());
            rh.push(std::thread::spawn(move || {
                let mut lat = Vec::new();
                let mut http = addr.map(LoadClient::new);
                let mut r = Rng::new(lat.len() as u64 + 7);
                while left.load(Ordering::SeqCst) > 0 {
                    let id = {
                        let g = acked.lock().unwrap();
                        if g.is_empty() {
                            None
                        } else {
                            Some(g[r.below(g.len() as u64) as usize].clone())
                        }
                    };
                    let Some(id) = id else {
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    };
                    let t = Instant::now();
                    match &mut http {
                        None => {
                            let snap = store.snapshot().unwrap();
                            let ri = snap.request_index(&id).expect("acknowledged request missing");
                            snap.rebuild(ri).unwrap();
                        }
                        Some(h) => h.get(&id),
                    }
                    lat.push(t.elapsed().as_secs_f64() * 1e3);
                }
                lat
            }));
        }
        let mut put_lat: Vec<f64> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
        let secs = t0.elapsed().as_secs_f64();
        let mut read_lat: Vec<f64> = rh.into_iter().flat_map(|h| h.join().unwrap()).collect();
        let g1 = transcriptdb::store::group_stats();
        let pct = |v: &mut Vec<f64>, p: f64| {
            if v.is_empty() {
                return f64::NAN;
            }
            v.sort_by(|a, b| a.partial_cmp(b).unwrap());
            v[((v.len() - 1) as f64 * p).round() as usize]
        };
        let groups = (g1.groups - g0.groups).max(1);
        println!(
            "{c:>7} {:>9.0} {:>9.0} {:>8.2}ms {:>8.2}ms {:>8.1}ms {:>11.1} {:>8.2}ms {:>8.2}ms",
            n as f64 / secs,
            bytes as f64 / 1e6 / secs,
            pct(&mut put_lat, 0.5),
            pct(&mut put_lat, 0.99),
            pct(&mut put_lat, 1.0),
            (g1.requests - g0.requests) as f64 / groups as f64,
            pct(&mut read_lat, 0.5),
            pct(&mut read_lat, 0.99)
        );
        if let Some(s) = srv {
            s.stop(Duration::from_secs(30));
        }
        store.close();
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(a.store().join(format!("load-http-{c}")));
    }
}

/// A keep-alive HTTP connection for `tdb load`.
struct LoadClient {
    w: std::net::TcpStream,
    r: BufReader<std::net::TcpStream>,
}

impl LoadClient {
    fn new(addr: std::net::SocketAddr) -> LoadClient {
        let s = std::net::TcpStream::connect(addr).expect("connect");
        s.set_nodelay(true).unwrap();
        LoadClient { r: BufReader::new(s.try_clone().unwrap()), w: s }
    }

    fn call(&mut self, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
        let head = format!("{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n", body.len());
        self.w.write_all(head.as_bytes()).unwrap();
        self.w.write_all(body).unwrap();
        let mut line = String::new();
        self.r.read_line(&mut line).unwrap();
        let status: u16 = line.split(' ').nth(1).unwrap().parse().unwrap();
        let mut len = 0usize;
        loop {
            let mut h = String::new();
            self.r.read_line(&mut h).unwrap();
            let h = h.trim_end();
            if h.is_empty() {
                break;
            }
            if let Some(v) = h.strip_prefix("Content-Length: ") {
                len = v.parse().unwrap();
            }
        }
        let mut b = vec![0; len];
        std::io::Read::read_exact(&mut self.r, &mut b).unwrap();
        (status, b)
    }

    fn put(&mut self, reqs: &[transcriptdb::store::Request]) {
        let mut body = Vec::with_capacity(reqs.iter().map(|r| r.body.len() + 256).sum());
        body.push(b'[');
        for (i, r) in reqs.iter().enumerate() {
            if i > 0 {
                body.push(b',');
            }
            body.extend_from_slice(format!(r#"{{"id":{},"session":{},"agent":{},"time":{},"body":"#, transcriptdb::server::q(&r.id), transcriptdb::server::q(&r.session), transcriptdb::server::q(&r.agent), transcriptdb::server::q(&r.time)).as_bytes());
            body.extend_from_slice(&r.body);
            body.push(b'}');
        }
        body.push(b']');
        let (s, b) = self.call("POST", "/v1/p/load/put", &body);
        assert!(s == 200 && !b.windows(8).any(|w| w == b"\"error\":"), "put: {s} {}", String::from_utf8_lossy(&b[..b.len().min(300)]));
    }

    fn get(&mut self, id: &str) {
        let (s, _) = self.call("GET", &format!("/v1/p/load/requests/{}?response=0", pct_encode(id)), b"");
        assert_eq!(s, 200, "get {id}");
    }
}

fn pct_encode(s: &str) -> String {
    s.bytes().map(|b| if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") }).collect()
}

// ---------------------------------------------------------------------- power-loss test

/// `tdb fuzz-test`: random and mutated HTTP, request bodies and queries (see `fuzz.rs`).
fn fuzz_test(a: &Args) {
    use transcriptdb::fuzz;
    let cfg = fuzz::Config {
        http: a.num("http", 20_000),
        bodies: a.num("bodies", 50_000),
        queries: a.num("queries", 100_000),
        seed: a.num("seed", 1),
        scratch: a.get("store").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join("tdb-fuzz")),
        ..fuzz::Config::default()
    };
    let t = Instant::now();
    let rep = fuzz::run(&cfg, &mut |stage, r| {
        eprintln!("  {stage} done: {} HTTP, {} bodies ({} stored), {} queries ({} ran), {} bad, {:.0}s", r.http, r.bodies, r.stored, r.queries, r.queries_ok, r.bad(), t.elapsed().as_secs_f64());
    });
    println!(
        "fuzz: {} HTTP cases, {} bodies ({} stored, {} refused), {} queries ({} ran); panics {}, hangs {}, wrong bytes {}, server down {}; {:.0}s",
        rep.http,
        rep.bodies,
        rep.stored,
        rep.refused,
        rep.queries,
        rep.queries_ok,
        rep.panics,
        rep.hangs,
        rep.wrong,
        rep.server_down,
        t.elapsed().as_secs_f64()
    );
    println!("  HTTP statuses: {}", rep.http_statuses.iter().map(|(k, v)| format!("{k}: {v}")).collect::<Vec<_>>().join(", "));
    for e in &rep.errors_500 {
        println!("  500: {e:?}");
    }
    for f in &rep.failures {
        println!("  {f}");
    }
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

/// `tdb corrupt-test`: damage one file of a copy of a store per case and read it all
/// (see `corrupt.rs`).
fn corrupt_test(a: &Args) {
    use transcriptdb::corrupt;
    let cfg = corrupt::Config {
        cases: a.num("cases", 10_000),
        seed: a.num("seed", 1),
        threads: a.num("threads", 4) as usize,
        scratch: a.get("store").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join("tdb-corrupt")),
        ..corrupt::Config::default()
    };
    let t = Instant::now();
    let rep = corrupt::run(&cfg, &mut |r| {
        eprintln!("  {} cases, {} opened, reads right {} / missing {} / failed {}, {} bad, {:.0}s", r.cases, r.opened, r.reads_right, r.reads_missing, r.reads_failed, r.bad(), t.elapsed().as_secs_f64());
    });
    println!(
        "corrupt: {} cases ({} opened anyway); reads right {}, found nothing {}, failed {}; {} queries; wrong bytes {}, panics {}, hangs {}; {:.0}s",
        rep.cases,
        rep.opened,
        rep.reads_right,
        rep.reads_missing,
        rep.reads_failed,
        rep.queries,
        rep.wrong,
        rep.panics,
        rep.hangs,
        t.elapsed().as_secs_f64()
    );
    println!("  files: {}", rep.files.iter().map(|(k, v)| format!("{k} {v}")).collect::<Vec<_>>().join(", "));
    println!("  damage: {}", rep.damage.iter().map(|(k, v)| format!("{k} {v}")).collect::<Vec<_>>().join(", "));
    let mut by: Vec<(&String, &u64)> = rep.missing_by.iter().collect();
    by.sort_by(|a, b| b.1.cmp(a.1));
    println!("  reads that found nothing, by file and damage: {}", by.iter().map(|(k, v)| format!("{k} {v}")).collect::<Vec<_>>().join("; "));
    for f in &rep.failures {
        println!("  {f}");
    }
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

/// `tdb fault-test`: run seeded workloads with an I/O error or a full disk at each change
/// they make, and check the store opened afterwards (see `faults.rs`).
fn fault_test(a: &Args) {
    use transcriptdb::faults;
    let cfg = faults::Config {
        runs: a.num("runs", 5),
        seed: a.num("seed", 1),
        scratch: a.get("store").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join("tdb-faults")),
        sessions: a.num("sessions", 6),
        per_session: a.num("per", 24) as usize,
        stride: a.num("stride", 1),
        max_failures: 40,
    };
    let t = std::time::Instant::now();
    let rep = faults::run(&cfg, &mut |r| {
        eprintln!("  {} runs, {} changes, {} cases, {} faults returned, {} errors seen, {} acknowledged reads checked, {} bad, {:.0}s", r.runs, r.points, r.cases, r.failed.values().sum::<u64>(), r.errors, r.acked_checked, r.bad(), t.elapsed().as_secs_f64());
    });
    println!(
        "faults: {} cases over {} changes of {} runs; panics {}, failed to open {}, acknowledged lost {}, wrong bytes {}, deleted back {}, rules lost {}, writes after failed {}; {:.0}s",
        rep.cases,
        rep.points,
        rep.runs,
        rep.panics,
        rep.open_failed,
        rep.lost,
        rep.wrong,
        rep.resurrected,
        rep.rules_lost,
        rep.after_failed,
        t.elapsed().as_secs_f64()
    );
    println!("  failed: {}", rep.failed.iter().map(|(k, v)| format!("{k} {v}")).collect::<Vec<_>>().join(", "));
    for f in &rep.failures {
        println!("  {f}");
    }
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

/// `tdb power-test`: trace seeded workloads, cut the power at every point of each trace on
/// several simulated disks, and check the store on each (see `powerloss.rs`). `--mode`
/// picks the workload: one store, the real server with clients and project deletes, or both
/// (runs take turns). `--sync-faults 1` fails one file sync per server run, hiding the loss
/// as Linux does, so the server must open the project again. With `--replay RUN,CUT,DISK --out DIR`, write that one disk of a store
/// run to DIR to look at; failed disks of server runs are kept beside the scratch directory.
fn power_test(a: &Args) {
    use transcriptdb::powerloss;
    let cfg = powerloss::Config {
        runs: a.num("runs", 10),
        variants: a.num("variants", 3),
        threads: a.num("threads", 4) as usize,
        seed: a.num("seed", 1),
        scratch: a.get("store").map(PathBuf::from).unwrap_or_else(|| std::env::temp_dir().join("tdb-power")),
        sessions: a.num("sessions", 6),
        per_session: a.num("per", 24) as usize,
        max_failures: 40,
        sync_faults: a.num("sync-faults", 0) == 1,
        mode: match a.get("mode").unwrap_or("both") {
            "db" => powerloss::Mode::Db,
            "server" => powerloss::Mode::Server,
            "both" => powerloss::Mode::Both,
            m => {
                eprintln!("--mode is db, server or both, not {m}");
                std::process::exit(2);
            }
        },
    };
    if let Some(r) = a.get("replay") {
        let v: Vec<u64> = r.split(',').map(|x| x.trim().parse().expect("--replay RUN,CUT,DISK")).collect();
        let out = PathBuf::from(a.get("out").expect("--out DIR"));
        let _ = std::fs::remove_dir_all(&out);
        match powerloss::replay(&cfg, v[0], v[1] as usize, v[2], &out) {
            Ok(()) => println!("disk written to {}", out.display()),
            Err(e) => {
                eprintln!("replay: {e}");
                std::process::exit(1);
            }
        }
        return;
    }
    let t0 = Instant::now();
    let rep = powerloss::run(&cfg, &mut |r| {
        println!("  {} runs, {} changes traced, {} disks checked, {} acknowledged reads checked, {} bad, {:.0}s", r.runs, r.ops, r.states, r.acked_checked, r.bad(), t0.elapsed().as_secs_f64());
    });
    println!(
        "power loss: {} disks from {} runs ({} changes); failed to open {}, acknowledged lost {}, wrong bytes {}, deleted back {}, rules lost {}, writes after recovery failed {}; {:.0}s",
        rep.states, rep.runs, rep.ops, rep.open_failed, rep.lost, rep.wrong, rep.resurrected, rep.rules_lost, rep.after_failed, t0.elapsed().as_secs_f64()
    );
    println!("  covered: {}", rep.coverage.iter().map(|(k, v)| format!("{k} {v}")).collect::<Vec<_>>().join(", "));
    for f in &rep.failures {
        println!("  {f}");
    }
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

// ---------------------------------------------------------------------- crash test

const CRASH_SESSIONS: u64 = 6;
const CRASH_PER: usize = 30;

fn crash_child(a: &Args) {
    let seed = a.num("seed", 1);
    let run = a.num("run", 0);
    // small flushes, frequent merges into small segments, sessions leaving memory after one
    // idle flush and tiny caches: kills land in every part of the write path; merges of over
    // 1.6 MB of messages train a dictionary (at a low level, to keep kills frequent). Sizes are
    // small because requests store little once thinking and images are blanked: full-size
    // merges must happen for folds and rewrites to be killed too. Synthetic sessions span
    // minutes, so any session older than the newest request is cold, in runs of 4 frames.
    // runs alternate between merges and flushes on their own threads and on the spot, so kills
    // land in both (merges at low priority rarely finish before a kill)
    let opts = Options { sync: a.sync(), flush_bytes: 128 << 10, merge_at: 3, seg_bytes: 32 << 10, idle_flushes: 1, cache_bytes: 4 << 20, blob_bytes: 32 << 10, run_bytes: 64 << 10, merge_level: 3, threads: 2, cold_after_ms: 1, cold_run: 256 << 10, background_merges: run % 2 == 1, background_flush: run % 3 != 2, ..Options::default() };
    let mut db = Db::open(a.store(), opts).expect("open store");
    {
        let mut l = std::io::stdout().lock();
        writeln!(l, "READY").unwrap();
        l.flush().unwrap();
    }
    let mut r = Rng::new(seed ^ run.wrapping_mul(0x51_7cc1_b727_220a));
    // sessions overlap between runs, so a session keeps growing across crashes
    let base = run * 3;
    let mut queues: Vec<Vec<synth::SynthRequest>> = (base..base + CRASH_SESSIONS).map(|s| synth::session(seed, s, CRASH_PER)).collect();
    let out = std::io::stdout();
    loop {
        let live: Vec<usize> = (0..queues.len()).filter(|&i| !queues[i].is_empty()).collect();
        if live.is_empty() {
            break;
        }
        let mut batch = Vec::new();
        for _ in 0..1 + r.below(6) {
            let live: Vec<usize> = (0..queues.len()).filter(|&i| !queues[i].is_empty()).collect();
            if live.is_empty() {
                break;
            }
            let i = *r.pick(&live);
            let q = queues[i].remove(0);
            let o = db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" }).expect("put");
            if matches!(o, PutOutcome::Stored(_)) {
                batch.push(q.id);
            }
        }
        db.commit().expect("commit");
        let ms = &db.merge_stats;
        let mut l = out.lock();
        if !batch.is_empty() {
            writeln!(l, "ACK {}", batch.join(" ")).unwrap();
        }
        // folds and rewrites that finished in this process so far
        writeln!(l, "MERGES {} {}", ms.folded, ms.reclaims).unwrap();
        l.flush().unwrap();
        drop(l);
        if db.segment_count() >= 6 && r.chance(0.03) {
            db.compact().expect("compact");
        }
    }
}

/// A request body of copy `copy` (1 or more) of a store being scaled up: every tool call
/// id and every text block gets the copy's mark, so no message of one copy equals a
/// message of another, while the words queries look for stay. The marks go where the raw
/// JSON has `"toolu_` and `"text":"`, which inside a string value would be escaped.
fn scale_mark(body: &[u8], copy: u64) -> Vec<u8> {
    let (id_mark, text_mark) = (format!("c{copy}x"), format!("~c{copy} "));
    let mut out = Vec::with_capacity(body.len() + body.len() / 64);
    let mut at = 0;
    let (ids, texts) = (memchr::memmem::Finder::new(b"\"toolu_"), memchr::memmem::Finder::new(b"\"text\":\""));
    let (mut next_id, mut next_text) = (ids.find(body), texts.find(body));
    loop {
        let (pos, len, mark) = match (next_id, next_text) {
            (Some(i), Some(t)) if i < t => (i, 7, &id_mark),
            (Some(i), None) => (i, 7, &id_mark),
            (_, Some(t)) => (t, 8, &text_mark),
            (None, None) => break,
        };
        out.extend_from_slice(&body[at..pos + len]);
        out.extend_from_slice(mark.as_bytes());
        at = pos + len;
        if len == 7 {
            next_id = ids.find(&body[at..]).map(|k| at + k);
        } else {
            next_text = texts.find(&body[at..]).map(|k| at + k);
        }
    }
    out.extend_from_slice(&body[at..]);
    out
}

/// A request time moved on by `by_ms`, in the form it came in (seconds, or a date and time).
fn scale_time(time: &str, by_ms: i64) -> String {
    match time.parse::<i64>() {
        Ok(secs) => (secs + by_ms / 1000).to_string(),
        Err(_) => transcriptdb::query::value::fmt_time(transcriptdb::steps::parse_time_ms(time) + by_ms),
    }
}

fn percentile(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)] as f64 / 1e3
}

/// Fill a store with `--copies` copies of every request of the store at `--from`: copy 0
/// as it is, each later copy as sessions of its own (ids and times moved on, messages
/// marked so that none repeats an earlier copy's). Each request is written and made
/// durable on its own, and the time that takes is reported apart for requests that
/// arrived while a merge was at work.
fn scale(a: &Args) {
    let src = Db::open(a.get("from").expect("--from STORE"), a.opts()).expect("open the source store");
    let mut dst = Db::open(a.store(), a.opts()).expect("open store");
    let copies = a.num("copies", 10);
    let check_every = (src.request_count() as u64 * copies / a.num("check", 2000).max(1)).max(1);
    let ns = src.session_count() as u64;
    let (mut lo, mut hi) = (i64::MAX, 0i64);
    for s in 0..ns as u32 {
        for ri in src.session_requests(s) {
            let t = transcriptdb::steps::parse_time_ms(&src.request(ri).expect("request").time);
            if t > 0 {
                (lo, hi) = (lo.min(t), hi.max(t));
            }
        }
    }
    // each copy is the source's whole span later, in whole days
    let span = if hi > lo { ((hi - lo) / 86_400_000 + 1) * 86_400_000 } else { 86_400_000 };
    struct Item {
        session: String,
        agent: String,
        id: String,
        time: String,
        meta: Vec<u8>,
        body: Vec<u8>,
    }
    let (tx, rx) = mpsc::sync_channel::<Item>(64);
    let next = std::sync::atomic::AtomicU64::new(0);
    let t0 = Instant::now();
    // write times by what was at work on other threads when the write came: nothing, a merge,
    // a flush (or both)
    let mut times: [Vec<u32>; 3] = [Vec::new(), Vec::new(), Vec::new()];
    let mut bytes_in = 0u64;
    let mut kept: Vec<(String, [u8; 32])> = Vec::new();
    std::thread::scope(|sc| {
        for _ in 0..a.threads().saturating_sub(1).clamp(1, 6) {
            let (tx, src, next) = (tx.clone(), &src, &next);
            sc.spawn(move || loop {
                let k = next.fetch_add(1, Ordering::Relaxed);
                if k >= copies * ns {
                    break;
                }
                let (copy, s) = (k / ns, (k % ns) as u32);
                let (sid, agent) = src.session_key(s);
                for ri in src.session_requests(s) {
                    let r = src.request(ri).expect("request");
                    let mut body = Vec::new();
                    src.rebuild_into(ri, &mut body, &mut ReadStats::default()).expect("rebuild");
                    let it = if copy == 0 {
                        Item { session: sid.clone(), agent: agent.clone(), id: r.id.to_string(), time: r.time.to_string(), meta: r.meta.to_vec(), body }
                    } else {
                        Item { session: format!("{sid}~c{copy}"), agent: agent.clone(), id: format!("{}~c{copy}", r.id), time: scale_time(&r.time, copy as i64 * span), meta: r.meta.to_vec(), body: scale_mark(&body, copy) }
                    };
                    if tx.send(it).is_err() {
                        return;
                    }
                }
            });
        }
        drop(tx);
        for (k, it) in rx.into_iter().enumerate() {
            let kind = if dst.flushing() { 2 } else if dst.merging() { 1 } else { 0 };
            let t = Instant::now();
            dst.put(&Put { session: &it.session, agent: &it.agent, id: &it.id, time: &it.time, meta: &it.meta, body: &it.body, response: b"" }).expect("put");
            dst.commit().expect("commit");
            times[kind].push(t.elapsed().as_micros().min(u32::MAX as u128) as u32);
            bytes_in += it.body.len() as u64;
            if (k as u64).is_multiple_of(check_every) {
                kept.push((it.id, sha256(&it.body)));
            }
        }
    });
    let secs = t0.elapsed().as_secs_f64();
    let t = Instant::now();
    dst.settle().expect("flush and finish merges");
    let settle_s = t.elapsed().as_secs_f64();
    // a sample of the requests, rebuilt once every merge is in place
    let wrong = kept.iter().filter(|(id, want)| dst.request_index(id).map(|ri| sha256(&dst.rebuild(ri).expect("rebuild"))) != Some(*want)).count();
    for v in times.iter_mut() {
        v.sort_unstable();
    }
    let n: usize = times.iter().map(|v| v.len()).sum();
    println!("scale: {copies} copies of {ns} sessions: {n} requests, {} of request bodies in {secs:.0}s ({:.0} MB/s, {:.0} requests/s); merges done {settle_s:.0}s after the last write", mb(bytes_in), bytes_in as f64 / 1e6 / secs, n as f64 / secs);
    let mut all: Vec<u32> = times.iter().flatten().copied().collect();
    all.sort_unstable();
    for (name, v) in [("nothing else at work", &times[0]), ("a merge at work", &times[1]), ("a flush at work (a merge maybe too)", &times[2]), ("all writes", &all)] {
        let slow = v.iter().filter(|&&us| us > 10_000).count();
        let worst = v.last().copied().unwrap_or(0);
        println!("  write and commit, {name}: {} requests; median {:.2} ms, p99 {:.2} ms, p99.9 {:.2} ms, worst {:.1} ms; {slow} took over 10 ms", v.len(), percentile(v, 0.5), percentile(v, 0.99), percentile(v, 0.999), worst as f64 / 1e3);
    }
    let ms = &dst.merge_stats;
    println!("  merges put in place: {} (read {}, wrote {}); written by flushes {}", ms.merges, mb(ms.bytes_in), mb(ms.bytes_out), mb(ms.flushed));
    println!("  flushes on their own thread: {} (longest {} ms from start to in place); writes that waited for one: {} (longest {} ms, {} ms in all)", ms.bg_flushes, ms.flush_ms_max, ms.flush_waits, ms.flush_wait_ms_max, ms.flush_wait_ms_total);
    println!("  longest on the writing thread: putting a flush in place {} ms (of which merging index runs at most {} ms, putting a merge in place at most {} ms); copying a session for its first write after a flush started {} ms", ms.install_ms_max, ms.run_merge_ms_max, ms.merge_install_ms_max, ms.copy_ms_max);
    println!("  rebuilt and compared after the merges: {} requests, {wrong} different", kept.len());
    println!("  store: {} in {} segments", mb(dst.stats().store_bytes()), dst.segment_count());
    if wrong > 0 {
        std::process::exit(1);
    }
}

/// Column rules for `crash-test --rules x`, as (name, rest of the rule); `{p}` stands
/// before the names of rules a rule reads, so the same rules can be defined a second time
/// under other names.
const CRASH_RULES: &[(&str, &str)] = &[
    ("program", r#"on tool == "Bash" = extract(command, @"^\s*(\S+)")"#),
    ("outlen", "= strlen(output)"),
    ("big", "on not failed = out_bytes > 200"),
    ("plen", "= strlen({p}program) + {p}outlen"),
];

fn crash_test(a: &Args) {
    let dir = a.store();
    let kills = a.num("kills", 1000);
    let seed = a.num("seed", 1);
    let _ = std::fs::remove_dir_all(&dir);
    // with rules, every step written, replayed or merged between kills gets rule values
    let with_rules = a.get("rules").is_some();
    if with_rules {
        let mut db = Db::open(&dir, a.opts()).expect("create store");
        for (name, body) in CRASH_RULES {
            db.define_rule(&format!("{name} {}", body.replace("{p}", ""))).expect("define rule");
        }
    }
    let exe = std::env::current_exe().unwrap();
    let mut r = Rng::new(seed.wrapping_add(99));
    let mut acked: Vec<String> = Vec::new();
    let mut verified_upto = 0usize;
    let mut expected: HashMap<String, [u8; 32]> = HashMap::new();
    let mut have_session: HashSet<u64> = HashSet::new();
    let mut expect = |id: &str, expected: &mut HashMap<String, [u8; 32]>| -> [u8; 32] {
        let no: u64 = id.split('-').nth(1).unwrap().parse().unwrap();
        if have_session.insert(no) {
            for q in synth::session(seed, no, CRASH_PER) {
                expected.insert(q.id.clone(), sha256(&split::blank_dropped(&q.body, &Keep::default()).unwrap()));
            }
        }
        expected[id]
    };
    let (mut torn, mut replayed, mut orphans, mut lost, mut wrong, mut finished) = (0u64, 0usize, 0usize, 0usize, 0usize, 0u64);
    let (mut folded, mut reclaims) = (0u64, 0u64);
    let t0 = Instant::now();
    for k in 0..kills {
        let mut child = Command::new(&exe)
            .args(["crash-child", "--store", dir.to_str().unwrap(), "--seed", &seed.to_string(), "--run", &k.to_string(), "--sync", a.get("sync").unwrap_or("full")])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn child");
        let stdout = child.stdout.take().unwrap();
        let (ltx, lrx) = mpsc::channel::<String>();
        let reader = std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if ltx.send(line).is_err() {
                    break;
                }
            }
        });
        // one kill in ten lands any time after the start (during recovery too);
        // the rest land while the child is ingesting
        let mut lines = Vec::new();
        if r.chance(0.1) {
            std::thread::sleep(Duration::from_millis(r.below(40)));
        } else {
            while let Ok(l) = lrx.recv_timeout(Duration::from_secs(30)) {
                let ready = l == "READY";
                lines.push(l);
                if ready {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(r.below(150)));
        }
        let still_running = child.try_wait().unwrap().is_none();
        if still_running {
            child.kill().unwrap(); // SIGKILL
        } else {
            finished += 1;
        }
        child.wait().unwrap();
        reader.join().unwrap();
        lines.extend(lrx.try_iter());
        let mut last_merges = (0, 0);
        for l in lines {
            if let Some(rest) = l.strip_prefix("ACK ") {
                acked.extend(rest.split(' ').map(|s| s.to_string()));
            } else if let Some(rest) = l.strip_prefix("MERGES ") {
                let v: Vec<u64> = rest.split(' ').map(|x| x.parse().unwrap()).collect();
                last_merges = (v[0], v[1]);
            }
        }
        folded += last_merges.0;
        reclaims += last_merges.1;

        // reopen (recovery) and check
        let db = Db::open(&dir, Options { sync: SyncMode::Os, ..Options::default() }).expect("recovery failed");
        torn += db.recovery.torn_bytes;
        replayed += db.recovery.replayed;
        orphans += db.recovery.orphans_removed;
        let mut check = |id: &str, expected: &mut HashMap<String, [u8; 32]>| {
            let want = expect(id, expected);
            match db.request_index(id) {
                None => {
                    lost += 1;
                    eprintln!("LOST acknowledged request {id} after kill {k}");
                }
                Some(ri) => match db.rebuild(ri) {
                    Ok(b) if sha256(&b) == want => {}
                    _ => {
                        wrong += 1;
                        eprintln!("WRONG bytes for {id} after kill {k}");
                    }
                },
            }
        };
        for id in acked[verified_upto..].iter() {
            check(id, &mut expected);
        }
        verified_upto = acked.len();
        for _ in 0..50.min(acked.len()) {
            let id = acked[r.below(acked.len() as u64) as usize].clone();
            check(&id, &mut expected);
        }
        if (k + 1) % 100 == 0 {
            println!("  {} kills, {} acknowledged so far, lost {lost}, wrong {wrong}, {:.0}s", k + 1, acked.len(), t0.elapsed().as_secs_f64());
        }
    }
    // final full check: every acknowledged request, and every stored request against the generator
    let db = Db::open(&dir, Options { sync: SyncMode::Os, ..Options::default() }).expect("recovery failed");
    let mut stored_wrong = 0;
    let all = db.all_requests().expect("list requests");
    if all.len() != db.request_count() {
        eprintln!("request count {} but {} requests listed", db.request_count(), all.len());
        stored_wrong += 1;
    }
    for i in all {
        let id = db.request(i).expect("read request").id.to_string();
        let want = expect(&id, &mut expected);
        if db.rebuild(i).map(|b| sha256(&b) != want).unwrap_or(true) {
            stored_wrong += 1;
        }
    }
    let sc = transcriptdb::check::check_steps(&db, 4).expect("step check");
    let ack_set: HashSet<&String> = acked.iter().collect();
    let missing_final = ack_set.iter().filter(|id| db.request_index(id).is_none()).count();
    println!(
        "crash test: {kills} runs ({} killed with SIGKILL, {finished} finished first), {} requests acknowledged, {} stored",
        kills - finished,
        ack_set.len(),
        db.request_count()
    );
    println!("  lost after any kill: {lost}; wrong bytes after any kill: {wrong}");
    println!("  final check: acknowledged but missing {missing_final}; stored requests that rebuild wrong {stored_wrong}");
    println!("  steps after all kills: {} engine steps; missing {}, extra {}, wrong prev {}, wrong shape {}", sc.engine_steps, sc.missing, sc.extra, sc.prev_wrong, sc.shape_wrong);
    println!("  recovery saw: {torn} torn log bytes cut, {replayed} log records replayed, {orphans} orphan files removed");
    println!("  merges seen to finish before a kill: at least {folded} sessions folded, {reclaims} segments rewritten to drop replaced parts; replaced parts left {}", mb(db.stats().dead_bytes));
    let (cold, cold_bytes) = db.cold_sessions().expect("cold sessions");
    println!("  sessions in cold runs at the end: {cold} of {} ({})", db.session_count(), mb(cold_bytes));
    // the values the kills left behind against the same rules defined afresh under other
    // names, which are worked out as the sessions are read
    let mut rules_differ = 0;
    if with_rules {
        drop(db);
        let mut db = Db::open(&dir, a.opts()).expect("open store");
        for (name, body) in CRASH_RULES {
            db.define_rule(&format!("x_{name} {}", body.replace("{p}", "x_"))).expect("define rule");
        }
        let mut values = 0;
        for (name, _) in CRASH_RULES {
            let ask = |col: &str| -> Vec<Vec<String>> {
                let q = format!("summarize n = count() by {col} | sort by {col} asc");
                transcriptdb::query::run(&db, &q, 1).expect("query").table.rows.iter().map(|r| r.vals.iter().map(|v| format!("{v:?}")).collect()).collect()
            };
            let (stored, fresh) = (ask(name), ask(&format!("x_{name}")));
            values += stored.len();
            rules_differ += (stored != fresh) as usize;
        }
        println!("  rule columns after all kills: {} rules, {values} distinct values; {rules_differ} differ from the same rules worked out afresh", CRASH_RULES.len());
    }
    println!("  {:.0}s", t0.elapsed().as_secs_f64());
    if lost + wrong + missing_final + stored_wrong + rules_differ > 0 || !sc.ok() {
        std::process::exit(1);
    }
}

// ---------------------------------------------------------------------- kill test (server)

/// Projects and requests per session in the server kill test.
const KP: usize = 3;
const KPER: usize = 16;

/// What the clients were told, kept across kills.
#[derive(Default)]
struct Ledger {
    /// Acknowledged: id -> (project, project era when put, session number).
    acked: HashMap<String, (usize, u64, u64)>,
    order: Vec<String>,
    checked: usize,
    /// Sent, with no answer before the kill.
    maybe: Vec<(String, usize, u64, u64)>,
    /// Each project's era: one more for every delete answered.
    era: [u64; KP],
    /// Sessions whose drop was answered.
    dropped: HashSet<u64>,
    unsure_drops: Vec<u64>,
    unsure_deletes: Vec<(usize, u64)>,
    /// The body each request must come back as.
    want: HashMap<String, [u8; 32]>,
}

#[derive(Default)]
struct KillReport {
    lost: u64,
    wrong: u64,
    resurrected: u64,
    server_errors: u64,
    checked: u64,
    failures: Vec<String>,
}

impl KillReport {
    fn fail(&mut self, kind: &str, msg: String) {
        match kind {
            "lost" => self.lost += 1,
            "wrong" => self.wrong += 1,
            "resurrected" => self.resurrected += 1,
            _ => self.server_errors += 1,
        }
        if self.failures.len() < 40 {
            eprintln!("{kind}: {msg}");
            self.failures.push(format!("{kind}: {msg}"));
        }
    }
    fn bad(&self) -> u64 {
        self.lost + self.wrong + self.resurrected + self.server_errors
    }
}

struct KSess {
    no: u64,
    reqs: Vec<synth::SynthRequest>,
    next: usize,
}

struct KClient {
    step: u64,
    next_no: u64,
    r: Rng,
    live: Vec<KSess>,
}

fn kill_body(q: &synth::SynthRequest) -> [u8; 32] {
    let b = split::blank_dropped(&q.body, &Keep::default()).unwrap_or_else(|_| q.body.clone());
    sha256(b.trim_ascii())
}

/// One client until its connection fails (the kill).
fn kill_client(cl: &mut KClient, seed: u64, addr: std::net::SocketAddr, led: &Mutex<Ledger>, locks: &[std::sync::RwLock<()>], rep: &Mutex<KillReport>) {
    use transcriptdb::powerloss::{response_of, Http};
    let Ok(mut h) = Http::new(addr) else { return };
    loop {
        while cl.live.len() < 3 {
            let no = cl.next_no;
            cl.next_no += cl.step;
            let reqs = synth::session(seed, no, KPER);
            led.lock().unwrap().want.extend(reqs.iter().map(|q| (q.id.clone(), kill_body(q))));
            cl.live.push(KSess { no, reqs, next: 0 });
        }
        let x = cl.r.below(10_000);
        if x < 4 {
            // delete a project: no put to it is at work meanwhile, so answers come in order
            let p = cl.r.below(KP as u64) as usize;
            let _w = locks[p].write().unwrap();
            let era = led.lock().unwrap().era[p];
            match h.call("DELETE", &format!("/v1/p/p{p}"), b"") {
                Ok((200, _)) => led.lock().unwrap().era[p] += 1,
                Ok((404, _)) => {}
                Ok((st, b)) => rep.lock().unwrap().fail("server", format!("deleting p{p}: {st} {}", String::from_utf8_lossy(&b))),
                Err(_) => {
                    led.lock().unwrap().unsure_deletes.push((p, era));
                    return;
                }
            }
        } else if x < 80 {
            // drop a session of this client's with something put; it takes no more
            let Some(i) = (0..cl.live.len()).find(|&i| cl.live[i].next > 0) else { continue };
            let s = cl.live.remove(i);
            let p = (s.no % KP as u64) as usize;
            let _r = locks[p].read().unwrap();
            let q = &s.reqs[0];
            let body = format!(r#"{{"sessions":[{{"session":{},"agent":{}}}]}}"#, transcriptdb::server::q(&q.session), transcriptdb::server::q(&q.agent));
            match h.call("POST", &format!("/v1/p/p{p}/drop"), body.as_bytes()) {
                // (404: no such project; its requests are gone either way)
                Ok((200 | 404, _)) => {
                    led.lock().unwrap().dropped.insert(s.no);
                }
                Ok((st, b)) => rep.lock().unwrap().fail("server", format!("dropping session {}: {st} {}", s.no, String::from_utf8_lossy(&b))),
                Err(_) => {
                    led.lock().unwrap().unsure_drops.push(s.no);
                    return;
                }
            }
        } else if x < 140 {
            let p = cl.r.below(KP as u64) as usize;
            let _r = locks[p].read().unwrap();
            match h.call("POST", &format!("/v1/p/p{p}/vacuum"), b"") {
                Ok((200 | 404, _)) => {}
                Ok((st, b)) => rep.lock().unwrap().fail("server", format!("vacuuming p{p}: {st} {}", String::from_utf8_lossy(&b))),
                Err(_) => return,
            }
        } else {
            let i = cl.r.below(cl.live.len() as u64) as usize;
            let n = (1 + cl.r.below(4) as usize).min(cl.live[i].reqs.len() - cl.live[i].next);
            let s = &mut cl.live[i];
            let p = (s.no % KP as u64) as usize;
            let batch: Vec<synth::SynthRequest> = s.reqs[s.next..s.next + n].to_vec();
            let parts: Vec<String> = batch
                .iter()
                .map(|q| {
                    let sq = transcriptdb::server::q;
                    format!(r#"{{"id":{},"session":{},"agent":{},"time":{},"body":{},"response":{}}}"#, sq(&q.id), sq(&q.session), sq(&q.agent), sq(&q.time), String::from_utf8_lossy(&q.body), String::from_utf8_lossy(&response_of(&q.id)))
                })
                .collect();
            let _r = locks[p].read().unwrap();
            let era = led.lock().unwrap().era[p];
            let res = h.call("POST", &format!("/v1/p/p{p}/put"), format!("[{}]", parts.join(",")).as_bytes());
            s.next += n;
            let (no, done) = (s.no, s.next == s.reqs.len());
            if done {
                cl.live.remove(i);
            }
            match res {
                Ok((200, b)) if b.windows(9).filter(|w| w == br#"{"stored""#).count() == n => {
                    let mut l = led.lock().unwrap();
                    for q in &batch {
                        l.acked.insert(q.id.clone(), (p, era, no));
                        l.order.push(q.id.clone());
                    }
                }
                Ok((st, b)) => rep.lock().unwrap().fail("server", format!("putting into p{p}: {st} {}", String::from_utf8_lossy(&b))),
                Err(_) => {
                    led.lock().unwrap().maybe.extend(batch.iter().map(|q| (q.id.clone(), p, era, no)));
                    return;
                }
            }
        }
    }
}

/// The server as a child; its address once it says where it listens (None if it died).
fn kill_spawn(exe: &Path, root: &Path, sync: &str, k: u64) -> (std::process::Child, mpsc::Receiver<String>) {
    let mut child = Command::new(exe)
        .args(["server", "--root", root.to_str().unwrap(), "--bind", "127.0.0.1:0", "--sync", sync, "--small-files", &k.to_string(), "--cache-mb", "16"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn the server");
    let err = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(err).lines() {
            let Ok(line) = line else { break };
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    (child, rx)
}

fn kill_addr(rx: &mpsc::Receiver<String>) -> Result<std::net::SocketAddr, String> {
    let mut seen = Vec::new();
    while let Ok(l) = rx.recv_timeout(Duration::from_secs(60)) {
        if let Some(a) = l.strip_prefix("tdb server listening on http://") {
            return a.parse().map_err(|_| format!("address {a:?}"));
        }
        seen.push(l);
    }
    Err(format!("the server did not start: {}", seen.join(" | ")))
}

/// After a restart: settle what the kill left in doubt, then check what was acknowledged.
fn kill_verify(addr: std::net::SocketAddr, led: &Mutex<Ledger>, r: &mut Rng, rep: &mut KillReport, all: bool) {
    use transcriptdb::powerloss::Http;
    let mut h = match Http::new(addr) {
        Ok(h) => h,
        Err(e) => return rep.fail("server", format!("connecting after the restart: {e}")),
    };
    let get = |h: &mut Http, p: usize, id: &str, rep: &mut KillReport| -> Option<Option<Vec<u8>>> {
        match h.call("GET", &format!("/v1/p/p{p}/requests/{id}?part=body"), b"") {
            Ok((200, b)) => Some(Some(b)),
            Ok((404, _)) => Some(None),
            Ok((st, b)) => {
                rep.fail("server", format!("reading {id} from p{p} after the restart: {st} {}", String::from_utf8_lossy(&b)));
                None
            }
            Err(e) => {
                rep.fail("server", format!("reading {id} after the restart: {e}"));
                None
            }
        }
    };
    let mut l = led.lock().unwrap();
    // a delete with no answer: did it happen? one request put before it says
    for (p, era) in std::mem::take(&mut l.unsure_deletes) {
        let probe = l.acked.iter().find(|(_, v)| v.0 == p && v.1 == era && !l.dropped.contains(&v.2)).map(|(id, _)| id.clone());
        if let Some(id) = probe
            && let Some(None) = get(&mut h, p, &id, rep)
        {
            l.era[p] = l.era[p].max(era + 1);
        }
    }
    for no in std::mem::take(&mut l.unsure_drops) {
        let probe = l.acked.iter().find(|(_, v)| v.2 == no && v.1 == l.era[v.0]).map(|(id, v)| (id.clone(), v.0));
        if let Some((id, p)) = probe
            && let Some(None) = get(&mut h, p, &id, rep)
        {
            l.dropped.insert(no);
        }
    }
    // a put with no answer: there with the right bytes, or not there
    for (id, p, era, no) in std::mem::take(&mut l.maybe) {
        let gone = era < l.era[p] || l.dropped.contains(&no);
        match get(&mut h, p, &id, rep) {
            Some(Some(_)) if gone => rep.fail("resurrected", format!("{id} (put with no answer) in p{p} after its delete")),
            Some(Some(b)) if sha256(&b) != l.want[&id] => rep.fail("wrong", format!("bytes of {id} (put with no answer)")),
            Some(Some(_)) => {
                // there after a restart: it counts as saved from now on
                l.acked.insert(id.clone(), (p, era, no));
                l.order.push(id);
            }
            _ => {}
        }
    }
    let mut ids: Vec<String> = if all { l.order.clone() } else { l.order[l.checked..].to_vec() };
    if !all {
        for _ in 0..40.min(l.order.len()) {
            ids.push(l.order[r.below(l.order.len() as u64) as usize].clone());
        }
    }
    l.checked = l.order.len();
    for id in ids {
        let (p, era, no) = l.acked[&id];
        let gone = era < l.era[p] || l.dropped.contains(&no);
        rep.checked += 1;
        match get(&mut h, p, &id, rep) {
            Some(Some(_)) if gone => rep.fail("resurrected", format!("{id} in p{p}, deleted")),
            Some(Some(b)) if sha256(&b) != l.want[&id] => rep.fail("wrong", format!("bytes of {id} in p{p}")),
            Some(None) if !gone => rep.fail("lost", format!("acknowledged {id} in p{p}")),
            _ => {}
        }
    }
}

/// Every stored request of every project, opened directly: acknowledged, right bytes, not
/// deleted.
fn kill_full_check(root: &Path, led: &Mutex<Ledger>, rep: &mut KillReport) -> u64 {
    let l = led.lock().unwrap();
    let mut stored = 0;
    for p in 0..KP {
        let dir = root.join(format!("p{p}"));
        if !dir.join("MANIFEST").exists() {
            continue;
        }
        let db = match Db::open(&dir, Options { sync: SyncMode::Os, ..Options::default() }) {
            Ok(db) => db,
            Err(e) => {
                rep.fail("server", format!("opening p{p} directly: {e}"));
                continue;
            }
        };
        for ri in db.all_requests().expect("list requests") {
            stored += 1;
            let id = db.request(ri).expect("read request").id.to_string();
            match l.acked.get(&id) {
                None => rep.fail("wrong", format!("{id} in p{p} was never acknowledged nor seen after a restart")),
                Some(&(q, era, no)) if q != p || era < l.era[p] || l.dropped.contains(&no) => rep.fail("resurrected", format!("{id} in p{p}, deleted or put elsewhere")),
                Some(_) if db.rebuild(ri).map(|b| sha256(&b) != l.want[&id]).unwrap_or(true) => rep.fail("wrong", format!("bytes of {id} in p{p}")),
                _ => {}
            }
        }
    }
    stored
}

/// `tdb kill-test`: the real server as a child process under clients putting, dropping
/// sessions, vacuuming and deleting projects, killed with SIGKILL `--kills` times (some
/// while it starts). After each restart every new acknowledgement and a sample of old ones
/// are read back through the API; requests and deletes the kill left unanswered are
/// settled (there or not, all or nothing); every 100 kills and at the end every stored
/// request is checked with the projects opened directly.
fn kill_test(a: &Args) {
    let root = PathBuf::from(a.get("root").expect("--root DIR"));
    let kills = a.num("kills", 1000);
    let seed = a.num("seed", 1);
    let sync = a.get("sync").unwrap_or("fsync").to_string();
    let nclients = a.num("clients", 3);
    let _ = std::fs::remove_dir_all(&root);
    let exe = std::env::current_exe().unwrap();
    let led = Mutex::new(Ledger::default());
    let locks: Vec<std::sync::RwLock<()>> = (0..KP).map(|_| std::sync::RwLock::new(())).collect();
    let mut clients: Vec<KClient> = (0..nclients).map(|c| KClient { step: nclients, next_no: c, r: Rng::new(seed.wrapping_mul(31) ^ c), live: Vec::new() }).collect();
    let mut r = Rng::new(seed ^ 0x6b69_6c6c);
    let mut rep = KillReport::default();
    let (mut early, mut full_checks, mut stored) = (0u64, 0u64, 0u64);
    let t0 = Instant::now();
    for k in 0..kills {
        let (mut child, lines) = kill_spawn(&exe, &root, &sync, k);
        if r.chance(0.1) {
            // a kill while the server starts
            std::thread::sleep(Duration::from_millis(r.below(30)));
            early += 1;
        } else {
            let addr = match kill_addr(&lines) {
                Ok(a) => a,
                Err(e) => {
                    rep.fail("server", format!("restart {k}: {e}"));
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
            };
            kill_verify(addr, &led, &mut r, &mut rep, false);
            if (k + 1) % 100 == 0 || k + 1 == kills {
                // the whole check: through the API, then every stored request directly
                kill_verify(addr, &led, &mut r, &mut rep, true);
                let _ = child.kill();
                let _ = child.wait();
                stored = kill_full_check(&root, &led, &mut rep);
                full_checks += 1;
                println!("  {} kills, {} acknowledged, {} stored, lost {}, wrong {}, deleted back {}, server errors {}, {:.0}s", k + 1, led.lock().unwrap().order.len(), stored, rep.lost, rep.wrong, rep.resurrected, rep.server_errors, t0.elapsed().as_secs_f64());
                continue;
            }
            let load = Duration::from_millis(30 + r.below(700));
            std::thread::scope(|sc| {
                for cl in clients.iter_mut() {
                    let (led, locks, rep) = (&led, &locks[..], Mutex::new(KillReport::default()));
                    sc.spawn(move || {
                        kill_client(cl, seed, addr, led, locks, &rep);
                        rep.into_inner().unwrap()
                    });
                }
                std::thread::sleep(load);
                let _ = child.kill();
            });
        }
        let _ = child.kill();
        let _ = child.wait();
        if rep.bad() > 0 && rep.failures.len() >= 40 {
            break;
        }
    }
    println!(
        "kill test: {kills} kills of the server ({early} while it started, {full_checks} full checks); {} acknowledged, {} stored at the last full check, {} reads checked; lost {}, wrong bytes {}, deleted back {}, server errors {}; {:.0}s",
        led.lock().unwrap().order.len(),
        stored,
        rep.checked,
        rep.lost,
        rep.wrong,
        rep.resurrected,
        rep.server_errors,
        t0.elapsed().as_secs_f64()
    );
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

/// A put of `batch` as the API takes it.
fn put_body(batch: &[synth::SynthRequest]) -> String {
    use transcriptdb::powerloss::response_of;
    let sq = transcriptdb::server::q;
    let parts: Vec<String> = batch.iter().map(|q| format!(r#"{{"id":{},"session":{},"agent":{},"time":{},"body":{},"response":{}}}"#, sq(&q.id), sq(&q.session), sq(&q.agent), sq(&q.time), String::from_utf8_lossy(&q.body), String::from_utf8_lossy(&response_of(&q.id)))).collect();
    format!("[{}]", parts.join(","))
}

/// Fill `path` with up to `max` bytes, or until the disk is full; made durable.
fn ballast(path: &Path, max: u64, r: &mut Rng) -> u64 {
    use std::io::Write;
    let mut f = std::fs::File::create(path).expect("create the ballast file");
    let mut chunk = vec![0u8; 1 << 20];
    let mut n = 0;
    while n < max {
        for b in chunk.iter_mut() {
            *b = r.below(256) as u8;
        }
        match f.write(&chunk) {
            Ok(0) | Err(_) => break,
            Ok(k) => n += k as u64,
        }
    }
    let _ = f.sync_all();
    n
}

/// For the full test: every acknowledged request reads back with its bytes, and each failed
/// put that is there has them (it counts as acknowledged from then on). False when the server
/// stops answering.
fn full_verify(h: &mut transcriptdb::powerloss::Http, want: &HashMap<String, [u8; 32]>, acked: &mut Vec<(usize, String)>, maybe: &mut Vec<(usize, String)>, rep: &mut KillReport, when: &str) -> bool {
    let get = |h: &mut transcriptdb::powerloss::Http, p: usize, id: &str, rep: &mut KillReport| match h.call("GET", &format!("/v1/p/p{p}/requests/{id}?part=body"), b"") {
        Ok((200, b)) => Some(Some(b)),
        Ok((404, _)) => Some(None),
        other => {
            rep.fail("server", format!("{when}: reading {id}: {other:?}"));
            None
        }
    };
    for (p, id) in acked.iter() {
        rep.checked += 1;
        match get(h, *p, id, rep) {
            Some(Some(b)) if sha256(&b) == want[id] => {}
            Some(Some(_)) => rep.fail("wrong", format!("{when}: bytes of {id}")),
            Some(None) => rep.fail("lost", format!("{when}: acknowledged {id}")),
            None => return false,
        }
    }
    for (p, id) in std::mem::take(maybe) {
        match get(h, p, &id, rep) {
            Some(Some(b)) if sha256(&b) == want[&id] => acked.push((p, id)),
            Some(Some(_)) => rep.fail("wrong", format!("{when}: bytes of {id} (a failed put)")),
            Some(None) => {}
            None => return false,
        }
    }
    true
}

/// `tdb full-test --root DIR [--rounds 3] [--seed 1] [--ballast-mb 8]`, DIR on a small
/// volume of its own: the real server fills the disk. Puts that fail must not be
/// acknowledged, reads go on, the server stays up. Then space is freed (a ballast file
/// written first is removed): the same server takes writes again on its own, opening each
/// project that stopped, and every acknowledged request reads back exactly; failed puts are
/// there whole or not at all. Then it is killed and started again, and all of that holds
/// still, and puts work. Later rounds start on a disk already full of the earlier rounds'
/// data.
fn full_test(a: &Args) {
    use transcriptdb::powerloss::Http;
    let root = PathBuf::from(a.get("root").expect("--root DIR"));
    let (seed, rounds) = (a.num("seed", 1), a.num("rounds", 3));
    let max_ballast = a.num("ballast-mb", 8) << 20;
    let ballast_path = root.with_extension("ballast");
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::remove_file(&ballast_path);
    std::fs::create_dir_all(&root).expect("create the root");
    let exe = std::env::current_exe().unwrap();
    let mut r = Rng::new(seed ^ 0x6675_6c6c);
    let mut want: HashMap<String, [u8; 32]> = HashMap::new();
    let mut acked: Vec<(usize, String)> = Vec::new();
    let mut maybe: Vec<(usize, String)> = Vec::new();
    let mut rep = KillReport::default();
    let mut statuses: BTreeMap<String, u64> = BTreeMap::new();
    let (mut no, mut failed_puts, mut full_reads) = (0u64, 0u64, 0u64);
    let t0 = Instant::now();
    'rounds: for round in 0..rounds {
        let freed = ballast(&ballast_path, max_ballast, &mut r);
        let (mut child, lines) = kill_spawn(&exe, &root, "fsync", 0);
        let addr = match kill_addr(&lines) {
            Ok(x) => x,
            Err(e) => {
                rep.fail("server", format!("round {round}: {e}"));
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
        };
        let mut h = Http::new(addr).expect("connect");
        let (mut in_a_row, mut puts) = (0, 0u64);
        let acked_before = acked.len();
        while in_a_row < 100 {
            puts += 1;
            if puts % 50 == 0 {
                // a vacuum rewrites files: on a full disk it may fail, never break anything
                let p = r.below(KP as u64);
                match h.call("POST", &format!("/v1/p/p{p}/vacuum"), b"") {
                    Ok((st, _)) => *statuses.entry(format!("vacuum {st}")).or_default() += 1,
                    Err(e) => {
                        rep.fail("server", format!("round {round}: vacuum: {e}"));
                        break;
                    }
                }
            }
            let p = r.below(KP as u64) as usize;
            let reqs = synth::session(seed, no, 4 + r.below(8) as usize);
            no += 1;
            want.extend(reqs.iter().map(|q| (q.id.clone(), kill_body(q))));
            match h.call("POST", &format!("/v1/p/p{p}/put"), put_body(&reqs).as_bytes()) {
                Ok((200, b)) if b.windows(9).filter(|w| w == br#"{"stored""#).count() == reqs.len() => {
                    acked.extend(reqs.iter().map(|q| (p, q.id.clone())));
                    in_a_row = 0;
                }
                Ok((st, b)) => {
                    *statuses.entry(format!("put {st}")).or_default() += 1;
                    failed_puts += 1;
                    in_a_row += 1;
                    maybe.extend(reqs.iter().map(|q| (p, q.id.clone())));
                    if st < 500 {
                        rep.fail("server", format!("round {round}: a put refused with {st}: {}", String::from_utf8_lossy(&b)));
                    }
                }
                Err(e) => {
                    rep.fail("server", format!("round {round}: put: {e}"));
                    break;
                }
            }
            // reads go on while the disk is full
            if in_a_row > 0 && !acked.is_empty() {
                let (p, id) = acked[r.below(acked.len() as u64) as usize].clone();
                match h.call("GET", &format!("/v1/p/p{p}/requests/{id}?part=body"), b"") {
                    Ok((200, b)) if sha256(&b) == want[&id] => full_reads += 1,
                    Ok((200, _)) => rep.fail("wrong", format!("round {round}: bytes of {id} read while the disk was full")),
                    // a store stopped by the error cannot show its latest writes until opened
                    // again: it must say so, never "no such request"
                    Ok((503, b)) => {
                        let why = String::from_utf8_lossy(&b).chars().skip(10).take(50).collect::<String>();
                        *statuses.entry(format!("read 503 ({why})")).or_default() += 1
                    }
                    Ok((st, b)) => rep.fail("server", format!("round {round}: reading {id} while the disk was full: {st} {}", String::from_utf8_lossy(&b))),
                    Err(e) => {
                        rep.fail("server", format!("round {round}: reading while full: {e}"));
                        break;
                    }
                }
            }
        }
        match h.call("GET", "/health", b"") {
            Ok((200, _)) => {}
            other => rep.fail("server", format!("round {round}: not answering with the disk full: {other:?}")),
        }
        // space comes back: the same server takes writes again on its own (each project that
        // stopped is opened again) and holds everything it acknowledged
        let _ = std::fs::remove_file(&ballast_path);
        let t = Instant::now();
        for p in 0..KP {
            let reqs = synth::session(seed, no, 2);
            no += 1;
            want.extend(reqs.iter().map(|q| (q.id.clone(), kill_body(q))));
            loop {
                match h.call("POST", &format!("/v1/p/p{p}/put"), put_body(&reqs).as_bytes()) {
                    Ok((200, b)) if b.windows(9).filter(|w| w == br#"{"stored""# || w == br#"{"duplic"#).count() == reqs.len() => {
                        acked.extend(reqs.iter().map(|q| (p, q.id.clone())));
                        break;
                    }
                    Ok((st, _)) if st >= 500 && t.elapsed() < Duration::from_secs(60) => {
                        *statuses.entry(format!("put {st} with space freed")).or_default() += 1;
                        std::thread::sleep(Duration::from_millis(200));
                    }
                    other => {
                        rep.fail("server", format!("round {round}: p{p} takes no writes with space freed, without a restart: {other:?}"));
                        maybe.extend(reqs.iter().map(|q| (p, q.id.clone())));
                        break;
                    }
                }
            }
        }
        let back_s = t.elapsed().as_secs_f64();
        if !full_verify(&mut h, &want, &mut acked, &mut maybe, &mut rep, &format!("round {round}, space freed, same server")) {
            break 'rounds;
        }
        let _ = child.kill();
        let _ = child.wait();
        let (mut child, lines) = kill_spawn(&exe, &root, "fsync", 0);
        let addr = match kill_addr(&lines) {
            Ok(x) => x,
            Err(e) => {
                rep.fail("server", format!("round {round}: starting with space freed: {e}"));
                let _ = child.kill();
                let _ = child.wait();
                break;
            }
        };
        let mut h = Http::new(addr).expect("connect");
        if !full_verify(&mut h, &want, &mut acked, &mut maybe, &mut rep, &format!("round {round}, after a restart")) {
            break 'rounds;
        }
        // and it takes writes again (into the space freed)
        for p in 0..KP {
            let reqs = synth::session(seed, no, 2);
            no += 1;
            want.extend(reqs.iter().map(|q| (q.id.clone(), kill_body(q))));
            match h.call("POST", &format!("/v1/p/p{p}/put"), put_body(&reqs).as_bytes()) {
                Ok((200, _)) => acked.extend(reqs.iter().map(|q| (p, q.id.clone()))),
                other => rep.fail("server", format!("round {round}: a put to p{p} after space was freed: {other:?}")),
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        println!("  round {round}: {} MB freed, {} requests acknowledged this round ({} in all), {failed_puts} failed puts so far, {full_reads} reads while full, writes back {back_s:.1}s after space was freed (no restart), lost {}, wrong {}, server errors {}, {:.0}s", freed >> 20, acked.len() - acked_before, acked.len(), rep.lost, rep.wrong, rep.server_errors, t0.elapsed().as_secs_f64());
    }
    let _ = std::fs::remove_file(&ballast_path);
    println!(
        "full test: {rounds} rounds of a full disk; {} requests acknowledged, {failed_puts} puts failed, {full_reads} reads while full, {} checked after restarts; lost {}, wrong bytes {}, server errors {}; {:.0}s",
        acked.len(),
        rep.checked,
        rep.lost,
        rep.wrong,
        rep.server_errors,
        t0.elapsed().as_secs_f64()
    );
    println!("  answers: {}", statuses.iter().map(|(k, v)| format!("{k}: {v}")).collect::<Vec<_>>().join(", "));
    for f in rep.failures.iter().take(20) {
        println!("  {f}");
    }
    if rep.bad() > 0 {
        std::process::exit(1);
    }
}

fn main() {
    let a = Args::parse();
    match a.cmd.as_str() {
        "ingest-claude" => ingest_claude(&a),
        "check-claude" => check_claude(&a),
        "stats" => stats(&a),
        "compact" => compact(&a),
        "check-steps" => check_steps(&a),
        "serve" => serve(&a),
        "server" => server(&a),
        "health" => health(&a),
        "load" => load(&a),
        "query" => query(&a),
        "check-queries" => check_queries(&a),
        "check-search" => check_search(&a),
        "screen" => screen(&a),
        "rules" => rules(&a),
        "scale" => scale(&a),
        "check-rules" => check_rules(&a),
        "h2h" => head_to_head(&a),
        #[cfg(feature = "duckdb")]
        "duck" => duck(&a),
        "synth" => synth_store(&a),
        "steps" => steps_summary(&a),
        "bench" => bench(&a),
        "crash-child" => crash_child(&a),
        "crash-test" => crash_test(&a),
        "power-test" => power_test(&a),
        "fault-test" => fault_test(&a),
        "kill-test" => kill_test(&a),
        "full-test" => full_test(&a),
        "corrupt-test" => corrupt_test(&a),
        "fuzz-test" => fuzz_test(&a),
        "growth" => growth(&a),
        "probe" => probe(&a),
        "ceiling" => ceiling(&a),
        _ => {
            eprintln!("usage: tdb <ingest-claude|check-claude|stats|compact|bench|crash-test|ceiling|h2h|...> --store DIR [options]");
            std::process::exit(2);
        }
    }
    let _ = Path::new(".");
}

/// Where a store's bytes are, and the store's distinct data written out as plain streams
/// (`--out DIR`) for an archiver to compress as hard as it can: messages once each across
/// all sessions (stored form, and with opaque values put back), opaque values raw by kind,
/// tree structure, request columns and shared pieces. Prints sizes only.
fn ceiling(a: &Args) {
    use transcriptdb::codec::Enc;
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let st = db.stats();
    let seg = db.segment_split().expect("segment split");
    println!("store {} = segments {} + index runs {} + blob files {}", mb(st.store_bytes()), mb(st.seg_file_bytes), mb(st.index_file_bytes), mb(st.blob_file_bytes));
    println!("  frames {} ({} of stored messages)", mb(seg[0]), mb(st.node_bytes));
    println!("  message/request blocks {} (raw {}), step blocks {} (raw {}), directory blocks {} (raw {}), catalogs and footers {}", mb(seg[1]), mb(seg[4]), mb(seg[2]), mb(seg[5]), mb(seg[3]), mb(seg[6]), mb(seg[7]));
    println!("  pieces {} (raw {}, {} pieces)", mb(st.piece_bytes), mb(st.piece_raw_bytes), st.pieces);
    for (k, n, b) in db.opaque_kinds().expect("opaque kinds") {
        println!("  opaque {k}: {n} values {} raw ({} as base64)", mb(b), mb(b.div_ceil(3) * 4));
    }
    println!("  blob file bytes other than pieces and opaque values {}", mb(st.blob_file_bytes - st.piece_bytes - st.opaque_bytes));
    let mut pk: std::collections::BTreeMap<u8, [u64; 4]> = Default::default();
    db.each_piece(|_, kind, raw, clen, base| {
        let e = pk.entry(kind).or_default();
        let w = if base == 0 { 0 } else { 2 };
        e[w] += 1;
        e[w + 1] += clen as u64;
        let _ = raw;
    })
    .expect("pieces");
    for (k, e) in pk {
        println!("  pieces of kind {k}: {} whole ({}), {} against an earlier piece ({})", e[0], mb(e[1]), e[2], mb(e[3]));
    }
    let Some(out) = a.get("out") else { return };
    let out = PathBuf::from(out);
    std::fs::create_dir_all(&out).expect("create --out");
    let create = |n: &str| std::io::BufWriter::new(std::fs::File::create(out.join(n)).expect("create stream file"));
    // opaque values raw, by kind
    let names = ["other", "signature", "image", "document", "redacted", "thinking"];
    let mut ofiles: Vec<_> = names.iter().map(|n| create(&format!("opq-{n}.bin"))).collect();
    let mut olens: Vec<Enc> = names.iter().map(|_| Enc::new()).collect();
    db.each_opaque(|_, kind, _, p| {
        let k = (kind as usize).min(names.len() - 1);
        ofiles[k].write_all(p).unwrap();
        olens[k].var(p.len() as u64);
    })
    .expect("opaque values");
    for (i, n) in names.iter().enumerate() {
        std::fs::write(out.join(format!("opq-{n}.len")), &olens[i].buf).unwrap();
    }
    let mut pieces = create("pieces.bin");
    let mut plens = Enc::new();
    db.each_piece(|_, kind, b, _, _| {
        pieces.write_all(b).unwrap();
        plens.u8(kind);
        plens.var(b.len() as u64);
    })
    .expect("pieces");
    std::fs::write(out.join("pieces.len"), &plens.buf).unwrap();
    // messages once each, in storage order, sessions in id order
    let (mut stored, mut full) = (create("msgs.bin"), create("full.bin"));
    let (mut tree, mut holes) = (Enc::new(), Enc::new());
    let (mut rid, mut rtime, mut rmeta, mut rrest, mut rlayout) = (Enc::new(), Enc::new(), Enc::new(), Enc::new(), Enc::new());
    let mut seen: HashMap<u128, u32> = HashMap::new();
    let (mut n_nodes, mut n_distinct, mut stored_bytes, mut full_bytes) = (0u64, 0u64, 0u64, 0u64);
    let mut last_opaque = 0u64;
    for s in 0..db.session_count() as u32 {
        let nodes = db.stored_nodes(s).expect("read session");
        let ids: Vec<u32> = nodes.iter().map(|n| n.0).collect();
        let msgs = db.read_messages(s, &ids, &mut ReadStats::default()).expect("read messages");
        let mut pos_of = vec![0u32; nodes.len()];
        for (p, n) in nodes.iter().enumerate() {
            pos_of[n.0 as usize] = p as u32;
        }
        tree.var(nodes.len() as u64);
        for (p, (n, m)) in nodes.iter().zip(&msgs).enumerate() {
            n_nodes += 1;
            tree.var(if n.1 == u32::MAX { 0 } else { (p as u32 - pos_of[n.1 as usize]) as u64 });
            let key = xxhash_rust::xxh3::xxh3_128(m);
            match seen.get(&key) {
                Some(&g) => tree.var(g as u64 + 1),
                None => {
                    seen.insert(key, n_distinct as u32);
                    n_distinct += 1;
                    tree.var(0);
                    tree.var(n.2.len() as u64);
                    stored.write_all(&n.2).unwrap();
                    full.write_all(m).unwrap();
                    stored_bytes += n.2.len() as u64;
                    full_bytes += m.len() as u64;
                    holes.var(n.3.len() as u64);
                    let mut prev = 0u32;
                    for &(o, id) in &n.3 {
                        holes.var((o - prev) as u64);
                        prev = o;
                        holes.var(id.wrapping_sub(last_opaque).wrapping_add(1) & 0xffff_ffff);
                        last_opaque = id;
                    }
                }
            }
        }
        for ri in db.session_requests(s) {
            let r = db.request(ri).expect("request");
            rid.bytes(r.id.as_bytes());
            rtime.bytes(r.time.as_bytes());
            rmeta.bytes(&r.meta);
            rrest.var(if r.tip == u32::MAX { 0 } else { pos_of[r.tip as usize] as u64 + 1 });
            rrest.var(r.n_msgs as u64);
            for v in [r.skeleton, r.system, r.tools] {
                rrest.var(v as u64);
            }
            rrest.var(r.notes.len() as u64);
            for n in r.notes.iter() {
                rrest.var(n.target as u64);
                rrest.var(n.offset as u64);
                rrest.var(n.text as u64);
            }
            match &r.layout {
                None => rlayout.u8(0),
                Some(g) => {
                    rlayout.u8(1);
                    rlayout.var(g.len() as u64);
                    for x in g.iter() {
                        rlayout.bytes(x);
                    }
                }
            }
        }
    }
    for (n, e) in [("tree.bin", tree), ("holes.bin", holes), ("req-id.bin", rid), ("req-time.bin", rtime), ("req-meta.bin", rmeta), ("req-rest.bin", rrest), ("req-layout.bin", rlayout)] {
        std::fs::write(out.join(n), &e.buf).unwrap();
    }
    println!("wrote {}: {} nodes, {} distinct messages ({} stored form, {} with opaque values as text)", out.display(), n_nodes, n_distinct, mb(stored_bytes), mb(full_bytes));
}

/// Highest resident memory of this process so far, in bytes.
fn peak_rss() -> u64 {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let v = u.ru_maxrss as u64;
    if cfg!(target_os = "macos") { v } else { v * 1024 }
}

/// Open a store and use it a little, for `growth`: one line of numbers.
fn probe(a: &Args) {
    let t = Instant::now();
    let db = Db::open(a.store(), a.opts()).expect("open store");
    let open_s = t.elapsed().as_secs_f64();
    let rss_open = peak_rss();
    let st = db.stats();
    let mut r = Rng::new(a.num("seed", 3));
    let mut lat = Vec::new();
    for _ in 0..a.num("n", 2000) {
        let s = r.below(db.session_count() as u64) as u32;
        let reqs = db.session_requests(s);
        let ri = reqs[r.below(reqs.len() as u64) as usize];
        let t = Instant::now();
        db.rebuild(ri).expect("rebuild");
        lat.push(t.elapsed().as_secs_f64() * 1e3);
    }
    let rss_reads = peak_rss();
    // the first 200 reads find cold caches in a fresh process; the last half, warm ones
    let mut cold = lat[..lat.len().min(200)].to_vec();
    let mut warm = lat[lat.len() / 2..].to_vec();
    let t = Instant::now();
    let res = transcriptdb::query::run(&db, r#"where tool == "Bash" and failed | summarize n = count()"#, 1).expect("query");
    let q_s = t.elapsed().as_secs_f64();
    let rss_query = peak_rss();
    let hits = transcriptdb::query::exec::render(&db, &res.table, 1).map(|(_, c)| c.first().and_then(|r| r.first()).cloned().unwrap_or_default()).unwrap_or_default();
    println!(
        "PROBE {open_s:.4} {} {rss_open} {:.3} {:.3} {rss_reads} {q_s:.3} {rss_query} {} {} {} {hits} {:.3} {:.3} {}",
        st.catalog_bytes,
        q(&mut cold.clone(), 0.5),
        q(&mut cold, 0.99),
        st.segments,
        st.level0,
        st.blobs,
        q(&mut warm.clone(), 0.5),
        q(&mut warm, 0.99),
        st.runs
    );
}

/// Grow a store from 1x to 2^(rounds-1)x synthetic sessions and measure, after each round
/// and in a fresh process, what opening and using it costs. A share of sessions pause and
/// take more requests a round later, after their data has been flushed and merged.
fn growth(a: &Args) {
    let dir = a.store();
    let _ = std::fs::remove_dir_all(&dir);
    let rounds = a.num("rounds", 5);
    let base = a.num("base", 300);
    let wake: f64 = a.get("wake").map(|v| v.parse().expect("number")).unwrap_or(0.1);
    let seed = a.num("seed", 17);
    let opts = Options { sync: SyncMode::Os, ..a.opts() };
    let mut db = Db::open(&dir, opts.clone()).expect("open store");
    let mut r = Rng::new(seed);
    let mut next_no = 0u64;
    // sessions to wake next round (their last requests); generated again when needed, since
    // every synthetic request carries its whole history and a round's bodies run to gigabytes
    let mut waiting: Vec<u64> = Vec::new();
    let (mut raw, mut woken) = (0u64, 0u64);
    let mut acc = transcriptdb::db::MergeStats::default();
    let exe = std::env::current_exe().expect("own path");
    println!("round  sessions  requests   raw in    store  | open s  catalogs  RSS open  RSS reads | cold med   p99 | warm med   p99 ms | query s  RSS query | segs (L0) runs blobs | split (max) | rewritten | ingest MB/s");
    for round in 0..rounds {
        let target = base << round;
        let t = Instant::now();
        // (session number, wake-up?) for this round
        let mut work: Vec<(u64, bool)> = std::mem::take(&mut waiting).into_iter().map(|n| (n, true)).collect();
        woken += work.len() as u64;
        while next_no < target {
            work.push((next_no, false));
            if r.chance(wake) {
                waiting.push(next_no);
            }
            next_no += 1;
        }
        let pausing: std::collections::HashSet<u64> = waiting.iter().copied().collect();
        let mut round_raw = 0u64;
        // like real traffic: 64 sessions at a time, their requests interleaved
        for chunk in work.chunks(64) {
            let mut queues: Vec<Vec<synth::SynthRequest>> = chunk
                .iter()
                .map(|&(no, wake_up)| {
                    let mut reqs = synth::session(seed, no, 45);
                    if wake_up {
                        reqs.drain(..30);
                    } else if pausing.contains(&no) {
                        reqs.truncate(30);
                    }
                    reqs.reverse();
                    reqs
                })
                .collect();
            loop {
                let mut any = false;
                for s in queues.iter_mut() {
                    if let Some(q) = s.pop() {
                        db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" }).expect("put");
                        round_raw += q.body.len() as u64;
                        any = true;
                    }
                }
                db.commit().expect("commit");
                if !any {
                    break;
                }
            }
        }
        db.flush().expect("flush");
        raw += round_raw;
        let ingest_s = t.elapsed().as_secs_f64();
        let st = db.stats();
        acc.merges += st.merges.merges;
        acc.flushed += st.merges.flushed;
        acc.bytes_out += st.merges.bytes_out;
        acc.folded += st.merges.folded;
        acc.reclaims += st.merges.reclaims;
        let parts: Vec<usize> = (0..st.sessions as u32).map(|s| db.part_count(s).expect("session parts")).collect();
        let split = parts.iter().filter(|&&p| p > 1).count();
        let most = parts.iter().max().copied().unwrap_or(0);
        // the probe opens the store in its own process; one process at a time
        drop(db);
        let out = Command::new(&exe).args(["probe", "--store", dir.to_str().unwrap(), "--cache-mb", &a.num("cache-mb", 256).to_string()]).output().expect("run probe");
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().find(|l| l.starts_with("PROBE ")).unwrap_or_else(|| panic!("probe failed: {}", String::from_utf8_lossy(&out.stderr)));
        let f: Vec<&str> = line.split_whitespace().skip(1).collect();
        db = Db::open(&dir, opts.clone()).expect("open store again");
        let store = st.store_bytes();
        let rewritten = (acc.flushed + acc.bytes_out) as f64 / store.max(1) as f64;
        let n = |i: usize| -> f64 { f[i].parse().unwrap_or(0.0) };
        println!(
            "{round:>5}  {:>8}  {:>8}  {:>8}  {:>7}  | {:>6.3}  {:>8}  {:>8}  {:>9} | {:>8.3} {:>5.3} | {:>8.3} {:>5.3}    | {:>7.3}  {:>9} | {:>4} ({}) {:>4} {:>5} | {:>5} ({:>2})  | {:>8.2}x | {:>6.0}",
            st.sessions,
            st.requests,
            mb(raw),
            mb(store),
            n(0),
            format!("{:.1} KB", n(1) / 1e3),
            mb(n(2) as u64),
            mb(n(5) as u64),
            n(3),
            n(4),
            n(12),
            n(13),
            n(6),
            mb(n(7) as u64),
            f[8],
            f[9],
            f[14],
            f[10],
            split,
            most,
            rewritten,
            round_raw as f64 / 1e6 / ingest_s
        );
    }
    let st = db.stats();
    println!(
        "sessions woken after their data was flushed and merged: {woken}; merges {}; bytes written by flushes {} and merges {} for a store of {}; sessions folded {}, segments rewritten to drop replaced parts {}, replaced parts left {}",
        acc.merges,
        mb(acc.flushed),
        mb(acc.bytes_out),
        mb(st.store_bytes()),
        acc.folded,
        acc.reclaims,
        mb(st.dead_bytes)
    );
}
