//! Fuzzing without extra tools: seeded random and mutated inputs at the three ways in from
//! outside, with every panic (on any thread) and every case that does not finish counted.
//!
//! - **HTTP**: raw bytes to the server over real sockets: valid requests mutated (bytes
//!   flipped, cut, repeated, spliced), lying `Content-Length`s, odd headers, zstd bodies
//!   that are garbage or bombs, lines with no end, bad percent-encoding. Each case writes,
//!   half-closes and must get its answer (or the close) within 10 s; the server must still
//!   answer `/health` after every batch.
//! - **Bodies**: request bodies of each API shape, mutated as bytes and as JSON (strings
//!   swapped for escapes and lone surrogates, numbers huge, types swapped, deep nesting),
//!   put into one store. Any request stored must read back as stored, before and after
//!   flushes, merges and reopening.
//! - **Queries**: queries generated from the language's words and valid ones mutated, deep
//!   nesting and huge repeats included, run on a store holding the fuzzed bodies.

use crate::powerloss::Http;
use crate::server::{self, ServerConfig};
use crate::split::{self, Keep};
use crate::synth::{self, Rng};
use crate::{Db, Options, Put, PutOutcome, SyncMode};
use std::io::{Read, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct Config {
    pub http: u64,
    pub bodies: u64,
    pub queries: u64,
    pub seed: u64,
    pub scratch: PathBuf,
    pub max_failures: usize,
}

impl Default for Config {
    fn default() -> Config {
        Config { http: 20_000, bodies: 50_000, queries: 100_000, seed: 1, scratch: std::env::temp_dir().join("tdb-fuzz"), max_failures: 40 }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Report {
    pub http: u64,
    pub http_statuses: std::collections::BTreeMap<u16, u64>,
    pub bodies: u64,
    pub stored: u64,
    pub refused: u64,
    pub queries: u64,
    pub queries_ok: u64,
    pub panics: u64,
    pub hangs: u64,
    pub wrong: u64,
    pub server_down: u64,
    /// The first few 500 answers, to look at (not failures by themselves).
    pub errors_500: Vec<String>,
    pub failures: Vec<String>,
}

impl Report {
    pub fn bad(&self) -> u64 {
        self.panics + self.hangs + self.wrong + self.server_down
    }
    fn fail(&mut self, max: usize, kind: &str, msg: String) {
        match kind {
            "panic" => self.panics += 1,
            "hang" => self.hangs += 1,
            "wrong" => self.wrong += 1,
            _ => self.server_down += 1,
        }
        if self.failures.len() < max {
            self.failures.push(format!("{kind}: {msg}"));
        }
    }
}

static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn take_panics(rep: &mut Report, max: usize, what: &dyn Fn() -> String) {
    for p in std::mem::take(&mut *PANICS.lock().unwrap()) {
        rep.fail(max, "panic", format!("{p} ({})", what()));
    }
}

/// Watches the case at work: one over `limit` is a hang, and the process stops (the case
/// cannot be taken back from its thread).
struct Watch {
    started: AtomicU64,
    what: Mutex<String>,
    t0: Instant,
}

impl Watch {
    fn begin(&self, what: impl FnOnce() -> String) {
        *self.what.lock().unwrap() = what();
        self.started.store(self.t0.elapsed().as_millis() as u64 + 1, Ordering::Relaxed);
    }
    fn end(&self) {
        self.started.store(0, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------- mutations

fn mutate_bytes(r: &mut Rng, b: &mut Vec<u8>) {
    for _ in 0..1 + r.below(4) {
        let n = b.len();
        match r.below(7) {
            0 if n > 0 => {
                let i = r.below(n as u64) as usize;
                b[i] ^= 1 << r.below(8);
            }
            1 if n > 0 => {
                let i = r.below(n as u64) as usize;
                b[i] = *r.pick(&[0u8, b'"', b'\\', b'{', b'}', b'[', b']', b',', b':', 0xff, 0x80, b'\n', b' ']);
            }
            2 => {
                let i = r.below(n as u64 + 1) as usize;
                let k = 1 + r.below(16) as usize;
                let ins: Vec<u8> = (0..k).map(|_| r.below(256) as u8).collect();
                b.splice(i..i, ins);
            }
            3 if n > 0 => {
                let i = r.below(n as u64) as usize;
                let k = (1 + r.below(64) as usize).min(n - i);
                b.drain(i..i + k);
            }
            4 if n > 0 => {
                let i = r.below(n as u64) as usize;
                let k = (1 + r.below(256) as usize).min(n - i);
                let d = b[i..i + k].to_vec();
                b.splice(i..i, d);
            }
            5 => b.truncate(r.below(n as u64 + 1) as usize),
            _ if n > 1 => {
                let (i, j) = (r.below(n as u64) as usize, r.below(n as u64) as usize);
                b.swap(i, j);
            }
            _ => {}
        }
    }
}

const ODD_STRINGS: &[&str] = &[
    r#""""#,
    r#""\ud800""#,
    r#""\udc00\ud800""#,
    r#""\u0000""#,
    r#""\\""#,
    r#""\"""#,
    r#""é😀\n\t""#,
    r#""😀""#,
    r#""<|end|>""#,
    "1e999999",
    "-0",
    "123456789012345678901234567890",
    "null",
    "true",
    "[]",
    "{}",
    r#"{"type":"tool_use","id":"x","name":"Bash","input":{}}"#,
    r#"[{"type":"text","text":"x"}]"#,
];

/// Swap a random JSON value-ish span (a string, number or literal) for an odd one.
fn mutate_json(r: &mut Rng, b: &mut Vec<u8>) {
    match r.below(6) {
        0..=2 => {
            // a string value
            let quotes: Vec<usize> = b.iter().enumerate().filter(|(i, c)| **c == b'"' && (*i == 0 || b[i - 1] != b'\\')).map(|(i, _)| i).collect();
            if quotes.len() >= 2 {
                let k = r.below(quotes.len() as u64 / 2) as usize * 2;
                let (s, e) = (quotes[k], quotes[k + 1]);
                b.splice(s..=e, r.pick(ODD_STRINGS).bytes());
            }
        }
        3 => {
            // deep nesting around the whole body
            let depth = *r.pick(&[10usize, 100, 1000, 10_000, 100_000]);
            let (open, close) = if r.chance(0.5) { (b"[".as_slice(), b"]".as_slice()) } else { (br#"{"a":"#.as_slice(), b"}".as_slice()) };
            let mut n = Vec::with_capacity(b.len() + depth * 6);
            for _ in 0..depth {
                n.extend_from_slice(open);
            }
            n.extend_from_slice(b);
            for _ in 0..depth {
                n.extend_from_slice(close);
            }
            *b = n;
        }
        4 => {
            // a value repeated as a key's value many times (duplicate keys)
            if let Some(i) = b.iter().position(|&c| c == b'{') {
                let dup = br#""role":"user","role":"assistant","#;
                for _ in 0..1 + r.below(50) {
                    b.splice(i + 1..i + 1, dup.iter().copied());
                }
            }
        }
        _ => mutate_bytes(r, b),
    }
}

// ---------------------------------------------------------------------- HTTP

fn http_corpus(r: &mut Rng) -> Vec<Vec<u8>> {
    let q = synth::session(7, r.below(1000), 2);
    let put = format!(
        r#"[{{"id":{},"session":{},"body":{},"response":{{"ok":1}}}},{{"id":"t-{}","body_text":"plain"}}]"#,
        server::q(&q[0].id),
        server::q(&q[0].session),
        String::from_utf8_lossy(&q[0].body),
        r.below(1_000_000)
    );
    let req = |m: &str, p: &str, b: &[u8], extra: &str| {
        let mut v = format!("{m} {p} HTTP/1.1\r\nHost: x\r\n{extra}Content-Length: {}\r\n\r\n", b.len()).into_bytes();
        v.extend_from_slice(b);
        v
    };
    let z = zstd::bulk::compress(put.as_bytes(), 3).unwrap();
    vec![
        req("GET", "/health", b"", ""),
        req("GET", "/v1/projects", b"", ""),
        req("POST", "/v1/p/fz/put", put.as_bytes(), ""),
        req("POST", "/v1/p/fz/put", &z, "Content-Encoding: zstd\r\n"),
        req("POST", "/v1/p/fz/put", put.as_bytes(), "Expect: 100-continue\r\n"),
        req("GET", &format!("/v1/p/fz/requests/{}?part=body", q[0].id), b"", ""),
        req("POST", "/v1/p/fz/requests/get", format!(r#"{{"ids":[{}],"response":false}}"#, server::q(&q[0].id)).as_bytes(), ""),
        req("GET", &format!("/v1/p/fz/sessions/{}?bodies=1", q[0].session), b"", ""),
        req("POST", "/v1/p/fz/query", br#"{"q":"summarize n = count() by tool"}"#, ""),
        req("POST", "/v1/p/fz/query", br#"summarize n = count() by session"#, ""),
        req("POST", "/v1/p/fz/drop", format!(r#"{{"sessions":[{}]}}"#, server::q(&q[0].session)).as_bytes(), ""),
        req("POST", "/v1/p/fz/drop", br#"{"before":"2001-01-01T00:00:00Z"}"#, ""),
        req("POST", "/v1/p/fz/rules", br#"plen = strlen(command)"#, ""),
        req("DELETE", "/v1/p/fz/rules/plen", b"", ""),
        req("GET", "/v1/p/fz/stats", b"", ""),
        req("POST", "/v1/p/fz/vacuum", b"", ""),
        req("GET", "/v1/p/%2e%2e/stats", b"", ""),
        req("GET", "/v1/p/fz/requests/%zz%ff%", b"", ""),
        req("POST", "/v1/p/fz/put", b"", "Transfer-Encoding: chunked\r\n"),
        req("DELETE", "/v1/p/fz2", b"", ""),
        // two requests on one connection
        [req("GET", "/health", b"", ""), req("POST", "/v1/p/fz/put", put.as_bytes(), "")].concat(),
    ]
}

/// One HTTP case: write, half-close, read to the end. Returns the status, if any, and what
/// came back.
fn http_case(addr: std::net::SocketAddr, bytes: &[u8]) -> Result<(Option<u16>, Vec<u8>), String> {
    let mut s = std::net::TcpStream::connect(addr).map_err(|e| format!("connect: {e}"))?;
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    let _ = s.write_all(bytes);
    let _ = s.shutdown(std::net::Shutdown::Write);
    let mut out = Vec::new();
    let t = Instant::now();
    let mut buf = [0u8; 65536];
    loop {
        match s.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => out.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || e.kind() == std::io::ErrorKind::TimedOut => {
                return Err(format!("no answer or close within {:.0}s", t.elapsed().as_secs_f64()));
            }
            Err(_) => break, // reset: the server closed on us
        }
    }
    let st = std::str::from_utf8(&out[..out.len().min(16)]).ok().and_then(|l| l.split(' ').nth(1)).and_then(|s| s.parse().ok());
    Ok((st, out))
}

fn tally(rep: &mut Report, sent: &[u8], got: (Option<u16>, Vec<u8>)) {
    let st = got.0.unwrap_or(0);
    *rep.http_statuses.entry(st).or_default() += 1;
    if st == 500 && rep.errors_500.len() < 10 {
        let tail = got.1.split(|&c| c == b'\n').next_back().unwrap_or_default().to_vec();
        rep.errors_500.push(format!("{} -> {}", String::from_utf8_lossy(&sent[..sent.len().min(160)]), String::from_utf8_lossy(&tail)));
    }
}

fn fuzz_http(cfg: &Config, rep: &mut Report, watch: &Watch) {
    let root = cfg.scratch.join("http");
    let srv = server::start(ServerConfig {
        root,
        bind: "127.0.0.1:0".parse().unwrap(),
        max_body: 1 << 20,
        cache_bytes: 16 << 20,
        query_threads: 2,
        idle_timeout: Duration::from_secs(5),
        store: Options { sync: SyncMode::Os, flush_bytes: 64 << 10, ..Options::default() },
        ..ServerConfig::default()
    })
    .expect("start the server");
    let addr = srv.addr;
    let mut r = Rng::new(cfg.seed ^ 0x4854_5450);
    // the ones aimed at limits first
    let mut special: Vec<(String, Vec<u8>)> = vec![
        ("a request line of 8 MB with no end".into(), vec![b'G'; 8 << 20]),
        ("a header line of 8 MB".into(), [b"GET /health HTTP/1.1\r\nX: ".as_slice(), &vec![b'a'; 8 << 20]].concat()),
        ("a Content-Length past the limit".into(), b"POST /v1/p/fz/put HTTP/1.1\r\nContent-Length: 99999999999\r\n\r\n".to_vec()),
        ("a Content-Length longer than the body".into(), b"POST /v1/p/fz/put HTTP/1.1\r\nContent-Length: 1000\r\n\r\n[]".to_vec()),
        ("a negative Content-Length".into(), b"POST /v1/p/fz/put HTTP/1.1\r\nContent-Length: -1\r\n\r\n".to_vec()),
        ("two Content-Lengths".into(), b"POST /v1/p/fz/put HTTP/1.1\r\nContent-Length: 2\r\nContent-Length: 0\r\n\r\n[]".to_vec()),
    ];
    // a zstd bomb: 1 GB of zeros in a few KB
    {
        let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
        let zeros = vec![0u8; 1 << 20];
        for _ in 0..1024 {
            enc.write_all(&zeros).unwrap();
        }
        let z = enc.finish().unwrap();
        let mut v = format!("POST /v1/p/fz/put HTTP/1.1\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\n\r\n", z.len()).into_bytes();
        v.extend_from_slice(&z);
        special.push((format!("a zstd body of {} KB that is 1 GB of zeros", z.len() >> 10), v));
    }
    for (what, bytes) in &special {
        watch.begin(|| format!("HTTP: {what}"));
        match http_case(addr, bytes) {
            Ok(got) => tally(rep, bytes, got),
            Err(e) => rep.fail(cfg.max_failures, "hang", format!("HTTP, {what}: {e}")),
        }
        watch.end();
        rep.http += 1;
        take_panics(rep, cfg.max_failures, &|| format!("HTTP, {what}"));
    }
    let mut corpus = http_corpus(&mut r);
    for n in 0..cfg.http {
        if n % 500 == 0 {
            corpus = http_corpus(&mut r);
        }
        let mut b = r.pick(&corpus).clone();
        if r.chance(0.2) {
            // splice two
            let o = r.pick(&corpus).clone();
            let cut = r.below(b.len() as u64 + 1) as usize;
            b.truncate(cut);
            b.extend_from_slice(&o[r.below(o.len() as u64) as usize..]);
        }
        mutate_bytes(&mut r, &mut b);
        watch.begin(|| format!("HTTP case {n}"));
        match http_case(addr, &b) {
            Ok(got) => tally(rep, &b, got),
            Err(e) => rep.fail(cfg.max_failures, "hang", format!("HTTP case {n}: {e}: {:?}", String::from_utf8_lossy(&b[..b.len().min(200)]))),
        }
        watch.end();
        rep.http += 1;
        take_panics(rep, cfg.max_failures, &|| format!("HTTP case {n}: {:?}", String::from_utf8_lossy(&b[..b.len().min(200)])));
        if n % 200 == 199 {
            let ok = Http::new(addr).ok().and_then(|mut h| h.call("GET", "/health", b"").ok()).is_some_and(|(st, _)| st == 200);
            if !ok {
                rep.fail(cfg.max_failures, "down", format!("the server stopped answering /health after HTTP case {n}"));
                break;
            }
        }
        if rep.failures.len() >= cfg.max_failures {
            break;
        }
    }
    srv.stop(Duration::from_secs(10));
}

// ---------------------------------------------------------------------- bodies

const SHAPES: &[&str] = &[
    r#"{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"Bash","arguments":"{\"command\":\"ls -la\"}"}}]},{"role":"tool","tool_call_id":"c1","content":"total 0"}]}"#,
    r#"{"contents":[{"role":"user","parts":[{"text":"hi"}]},{"role":"model","parts":[{"functionCall":{"name":"Bash","args":{"command":"ls"}}}]},{"role":"user","parts":[{"functionResponse":{"name":"Bash","response":{"output":"x"}}}]}]}"#,
    r#"{"model":"m","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]},{"type":"function_call","call_id":"c1","name":"Bash","arguments":"{\"command\":\"pwd\"}"},{"type":"function_call_output","call_id":"c1","output":"/"}]}"#,
    r#"{"input":[1,2,3],"model":"embed"}"#,
];

/// At most `n` bytes of `s`, cut on a character boundary.
fn cut(s: &str, n: usize) -> &str {
    let mut e = s.len().min(n);
    while !s.is_char_boundary(e) {
        e -= 1;
    }
    &s[..e]
}

/// Where two byte strings first differ, with some of each around it.
pub fn first_difference(got: &[u8], want: &[u8]) -> String {
    let d = got.iter().zip(want).position(|(a, b)| a != b).unwrap_or(got.len().min(want.len()));
    let around = |x: &[u8]| String::from_utf8_lossy(&x[d.saturating_sub(60).min(x.len())..(d + 60).min(x.len())]).into_owned();
    format!("{} bytes, wanted {}, first difference at {d}: got {:?} want {:?}", got.len(), want.len(), around(got), around(want))
}

fn want_of(body: &[u8]) -> Vec<u8> {
    split::blank_dropped(body, &Keep::default()).unwrap_or_else(|_| body.to_vec())
}

fn fuzz_bodies(cfg: &Config, rep: &mut Report, watch: &Watch) -> PathBuf {
    let dir = cfg.scratch.join("bodies");
    let opts = Options { sync: SyncMode::Os, flush_bytes: 128 << 10, merge_at: 3, seg_bytes: 256 << 10, ..Options::default() };
    let mut db = Db::open(&dir, opts.clone()).expect("open");
    let mut r = Rng::new(cfg.seed ^ 0x424f_4459);
    let mut kept: Vec<(String, Vec<u8>)> = Vec::new();
    let seeds: Vec<synth::SynthRequest> = (0..20).flat_map(|no| synth::session_with(cfg.seed, no, 12, no % 2 == 0)).collect();
    let check = |db: &Db, kept: &[(String, Vec<u8>)], rep: &mut Report, when: &str| {
        for (id, want) in kept {
            match db.find_request(id) {
                Ok(Some(ri)) => match db.rebuild(ri) {
                    Ok(b) if &b == want => {}
                    Ok(_) => rep.fail(cfg.max_failures, "wrong", format!("{id} reads back different {when}")),
                    Err(e) => rep.fail(cfg.max_failures, "wrong", format!("{id} does not read back {when}: {e}")),
                },
                other => rep.fail(cfg.max_failures, "wrong", format!("{id} not found {when}: {other:?}")),
            }
        }
    };
    for n in 0..cfg.bodies {
        let base: Vec<u8> = if r.chance(0.8) { r.pick(&seeds).body.clone() } else { r.pick(SHAPES).as_bytes().to_vec() };
        let mut b = base;
        if r.chance(0.6) {
            mutate_json(&mut r, &mut b);
        } else {
            mutate_bytes(&mut r, &mut b);
        }
        let id = format!("fz-{n}");
        let session = format!("s{}", r.below(40));
        let out = {
            watch.begin(|| format!("body case {n} ({} bytes)", b.len()));
            let o = catch_unwind(AssertUnwindSafe(|| db.put(&Put { session: &session, agent: "", id: &id, time: "2026-01-01T00:00:00Z", meta: b"", body: &b, response: b"" })));
            watch.end();
            o
        };
        take_panics(rep, cfg.max_failures, &|| format!("body case {n}: {:?}", String::from_utf8_lossy(&b[..b.len().min(300)])));
        rep.bodies += 1;
        match out {
            Ok(Ok(PutOutcome::Stored(_))) => {
                rep.stored += 1;
                let want = want_of(&b);
                match db.find_request(&id).ok().flatten().map(|ri| db.rebuild(ri)) {
                    // a body the store does not read as a request is kept as it came,
                    // thinking and images too
                    Some(Ok(got)) if got == want || got == b => {
                        // and from now on it must read back the same, through flushes,
                        // merges and reopening
                        if kept.len() < 4000 {
                            kept.push((id, got));
                        }
                    }
                    Some(Ok(got)) => rep.fail(cfg.max_failures, "wrong", format!("body case {n} reads back different: {}", first_difference(&got, &want))),
                    other => rep.fail(cfg.max_failures, "wrong", format!("body case {n} does not read back: {:?}", other.map(|r| r.map(|g| g.len())))),
                }
            }
            Ok(Ok(PutOutcome::Duplicate(_))) => {}
            Ok(Err(_)) => rep.refused += 1,
            Err(_) => {
                // a panic inside the store: it may be in any state now
                rep.fail(cfg.max_failures, "panic", format!("body case {n} panicked"));
                db = Db::open(&dir, opts.clone()).expect("reopen after a panic");
            }
        }
        if n % 64 == 63 {
            db.commit().expect("commit");
        }
        if n % 5000 == 4999 {
            db.commit().expect("commit");
            drop(db);
            crate::block::wait_removed();
            db = Db::open(&dir, opts.clone()).expect("reopen");
            check(&db, &kept, rep, "after reopening");
        }
        if rep.failures.len() >= cfg.max_failures {
            break;
        }
    }
    // merges that never settle would hang here
    watch.begin(|| "compacting the bodies' store".into());
    db.commit().expect("commit");
    db.compact().expect("compact");
    watch.end();
    check(&db, &kept, rep, "after compacting");
    drop(db);
    crate::block::wait_removed();
    dir
}

// ---------------------------------------------------------------------- queries

const WORDS: &[&str] = &[
    "match", "then", "next", "where", "summarize", "by", "extend", "order", "sort", "asc", "desc", "limit", "take", "top", "project", "within", "between", "no", "and", "or",
    "not", "in", "has", "contains", "startswith", "endswith", "matches", "regex", "true", "false", "null", "count()", "countif(failed)", "dcount(session)", "sum(out_bytes)",
    "avg(out_bytes)", "min(time)", "max(time)", "bin(time, 1h)", "strlen(command)", "extract(command, @\"^(\\S+)\")", "tool", "failed", "out_bytes", "time", "session", "agent",
    "file_path", "command", "output", "prog0", "messages", "turns", "steps", "a.tool", "c.time", "==", "!=", "<", ">", "<=", ">=", "+", "-", "*", "/", "|", ",", "(", ")", "{2,}",
    "{3}", ":", "=", "a:", "b:", "c:", "n", "\"Bash\"", "\"Read\"", "\"Edit\"", "0", "1", "3", "1.5", "-7", "99999999999999999999", "1h", "5m", "@\"(a|b)*c\"", "\"\"", "'x'",
];

const VALID: &[&str] = &[
    r#"match a: tool == "Bash" and failed then c: tool == "Bash" and not failed"#,
    r#"match a: failed then c: tool == "Bash" where no (tool == "Read") between a and c"#,
    r#"match r: tool == "Read"{2,} next e: tool == "Edit""#,
    r#"match a: failed then c: not failed | extend took = c.time - a.time | summarize n = count(), total = sum(took) by a.tool"#,
    r#"where tool == "Bash" | summarize n = count(), f = countif(failed) | extend rate = f * 1.0 / n"#,
    "summarize n = count() by tool | sort by n desc, tool asc",
    "where tool == \"Edit\" | summarize n = count(), d = dcount(session) by file_path, bin(time, 1h)",
    "summarize d = dcount(tool), e = dcount(file_path), x = max(out_bytes) by session, agent",
    r#"where command contains "git" | summarize n = count()"#,
    r#"messages | where text has "error" | take 5"#,
];

fn gen_query(r: &mut Rng) -> String {
    match r.below(10) {
        0..=3 => {
            let n = 1 + r.below(25) as usize;
            (0..n).map(|_| *r.pick(WORDS)).collect::<Vec<_>>().join(" ")
        }
        4..=7 => {
            let mut b = r.pick(VALID).as_bytes().to_vec();
            if r.chance(0.5) {
                // a word swapped or added
                let w = *r.pick(WORDS);
                let i = r.below(b.len() as u64 + 1) as usize;
                b.splice(i..i, format!(" {w} ").into_bytes());
            } else {
                mutate_bytes(r, &mut b);
            }
            String::from_utf8_lossy(&b).into_owned()
        }
        8 => {
            let d = *r.pick(&[10usize, 100, 1000, 10_000, 100_000]);
            match r.below(3) {
                0 => format!("where {}true{}", "(".repeat(d), ")".repeat(d)),
                1 => format!("where {}true", "not ".repeat(d)),
                _ => format!("where {}1", "1 + ".repeat(d)),
            }
        }
        _ => {
            let k = *r.pick(&["999999999", "100000", "4294967296", "0", "2,1", "0,0"]);
            format!(r#"match a: tool == "Read"{{{k}}} next b: tool == "Edit""#)
        }
    }
}

fn fuzz_queries(cfg: &Config, rep: &mut Report, watch: &Watch, store: &PathBuf) {
    let db = Db::open(store, Options { sync: SyncMode::Os, ..Options::default() }).expect("open");
    let mut r = Rng::new(cfg.seed ^ 0x5155_4552);
    for n in 0..cfg.queries {
        let q = gen_query(&mut r);
        watch.begin(|| format!("query {n}: {:?}", cut(&q, 300)));
        let out = catch_unwind(AssertUnwindSafe(|| crate::query::run(&db, &q, 2)));
        watch.end();
        take_panics(rep, cfg.max_failures, &|| format!("query {n}: {:?}", cut(&q, 300)));
        rep.queries += 1;
        match out {
            Ok(Ok(_)) => rep.queries_ok += 1,
            Ok(Err(_)) => {}
            Err(_) => {}
        }
        if rep.failures.len() >= cfg.max_failures {
            break;
        }
    }
}

/// Run all three; `progress` is called after each.
pub fn run(cfg: &Config, progress: &mut dyn FnMut(&str, &Report)) -> Report {
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    std::fs::create_dir_all(&cfg.scratch).expect("scratch directory");
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
        let at = info.location().map(|l| format!(" at {}:{}", l.file(), l.line())).unwrap_or_default();
        let msg = info.payload().downcast_ref::<&str>().map(|s| s.to_string()).or_else(|| info.payload().downcast_ref::<String>().cloned()).unwrap_or_else(|| "panic".into());
        PANICS.lock().unwrap().push(format!("{msg}{at}"));
    }));
    let watch = Watch { started: AtomicU64::new(0), what: Mutex::new(String::new()), t0: Instant::now() };
    let mut rep = Report::default();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|sc| {
        let (w, d) = (&watch, &done);
        sc.spawn(move || {
            while !d.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(250));
                let s = w.started.load(Ordering::Relaxed);
                if s > 0 && (w.t0.elapsed().as_millis() as u64).saturating_sub(s) > 30_000 {
                    eprintln!("hang: over 30 s in {}", w.what.lock().unwrap());
                    std::process::exit(3);
                }
            }
        });
        // a panic out here (not inside one case) is a failure too, and must still stop the
        // watcher, or the scope waits on it for ever
        let all = catch_unwind(AssertUnwindSafe(|| {
            if cfg.http > 0 {
                fuzz_http(cfg, &mut rep, &watch);
                progress("HTTP", &rep);
            }
            let store = fuzz_bodies(cfg, &mut rep, &watch);
            progress("bodies", &rep);
            if cfg.queries > 0 {
                fuzz_queries(cfg, &mut rep, &watch, &store);
                progress("queries", &rep);
            }
        }));
        done.store(true, Ordering::Relaxed);
        if all.is_err() {
            let why: Vec<String> = std::mem::take(&mut *PANICS.lock().unwrap());
            rep.fail(usize::MAX, "panic", format!("the fuzzer stopped on a panic: {}", why.join("; ")));
        }
    });
    std::panic::set_hook(hook);
    let _ = std::fs::remove_dir_all(&cfg.scratch);
    rep
}
