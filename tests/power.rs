//! The file layer's trace and faults, a small power-loss run, and a small fault run. These
//! turn on hooks that hold for the whole process, so they run one at a time, in a test
//! binary of their own.

use std::fs;
use std::io::Write;
use std::sync::Mutex;
use transcriptdb::fsio::{self, FaultKind, FaultPlan, Op};
use transcriptdb::synth::{self, SynthRequest};
use transcriptdb::powerloss::Http;
use transcriptdb::server::{self, ServerConfig};
use transcriptdb::{faults, powerloss, Db, Options, Put, Request, Store, StoreOptions, SyncMode};

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

#[test]
fn file_layer_traces_and_fails() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let dir = std::env::temp_dir().join(format!("tdb-fsio-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fsio::trace_start();
    assert!(fsio::create_dir_all(&dir).unwrap());
    let p = dir.join("a");
    let mut f = fsio::create(&p).unwrap();
    f.write_all(b"hello").unwrap();
    f.write_all(b" world").unwrap();
    f.sync(transcriptdb::SyncMode::Full).unwrap();
    fsio::mark(|| "ACK 1".into());
    f.set_len(5).unwrap();
    drop(f);
    fsio::rename(&p, &dir.join("b")).unwrap();
    fsio::sync_dir(&dir, transcriptdb::SyncMode::Full).unwrap();
    let t = fsio::trace_take();
    assert_eq!(
        t,
        vec![
            Op::Mkdir(dir.clone()),
            Op::Create(p.clone()),
            Op::Write { path: p.clone(), off: 0, data: b"hello".to_vec() },
            Op::Write { path: p.clone(), off: 5, data: b" world".to_vec() },
            Op::Sync(p.clone()),
            Op::Mark("ACK 1".into()),
            Op::SetLen { path: p.clone(), len: 5 },
            Op::Rename(p.clone(), dir.join("b")),
            Op::SyncDir(dir.clone()),
        ]
    );
    assert_eq!(fs::read(dir.join("b")).unwrap(), b"hello");

    // the second write fails with disk full, and every write after it
    fsio::fail(FaultPlan { at: 1, kind: FaultKind::Full, sticky: true, only: Some("write"), lose: false });
    let mut g = fsio::create(&dir.join("c")).unwrap();
    g.write_all(b"x").unwrap();
    let e = g.write_all(b"y").unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc_enospc()));
    assert!(g.write_all(b"z").is_err());
    assert_eq!(fsio::fail_clear(), (3, 2));
    g.write_all(b"w").unwrap();
    assert_eq!(fs::read(dir.join("c")).unwrap(), b"xw");
    fsio::remove_dir_all(&dir).unwrap();
    assert!(!dir.exists());
}

fn libc_enospc() -> i32 {
    28
}

#[test]
fn small_power_test_passes() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let cfg = powerloss::Config {
        runs: 2,
        variants: 2,
        threads: 4,
        scratch: std::env::temp_dir().join(format!("tdb-power-unit-{}", std::process::id())),
        sessions: 4,
        per_session: 16,
        ..powerloss::Config::default()
    };
    let rep = powerloss::run(&cfg, &mut |_| {});
    assert!(rep.states > 100, "{rep:?}");
    // the cuts must reach flushes, not only log appends
    assert!(rep.coverage.get("create seg").copied().unwrap_or(0) > 0, "{rep:?}");
    assert_eq!(rep.bad(), 0, "{:#?}", rep.failures);
}

fn put(db: &mut Db, q: &SynthRequest) -> transcriptdb::codec::Result<()> {
    db.put(&Put { session: &q.session, agent: &q.agent, id: &q.id, time: &q.time, meta: b"", body: &q.body, response: b"" }).map(|_| ())
}

fn first_sync_fails() {
    fsio::fail(FaultPlan { at: 0, kind: FaultKind::Io, sticky: false, only: Some("sync"), lose: true });
}

#[test]
fn a_failed_sync_stops_writes_until_the_store_is_opened_again() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let dir = std::env::temp_dir().join(format!("tdb-failed-sync-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let qs = synth::session(3, 1, 4);
    let opts = Options { sync: SyncMode::Fsync, ..Options::default() };
    let mut db = Db::open(&dir, opts.clone()).unwrap();
    put(&mut db, &qs[0]).unwrap();
    db.commit().unwrap();
    first_sync_fails();
    put(&mut db, &qs[1]).unwrap();
    assert!(db.commit().is_err());
    fsio::fail_clear();
    // the disk works again, but what the failed sync held may be gone: no more writes
    assert!(put(&mut db, &qs[2]).is_err());
    assert!(db.commit().is_err());
    assert!(db.broken().is_some());
    // reads go on
    assert!(db.request_index(&qs[0].id).is_some());
    drop(db);
    let mut db = Db::open(&dir, opts).unwrap();
    assert!(db.request_index(&qs[0].id).is_some());
    put(&mut db, &qs[3]).unwrap();
    db.commit().unwrap();
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_failed_sync_poisons_the_server_store() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let dir = std::env::temp_dir().join(format!("tdb-failed-sync-store-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    let req = |q: &SynthRequest| Request { session: q.session.clone(), agent: q.agent.clone(), id: q.id.clone(), time: q.time.clone(), meta: Vec::new(), body: q.body.clone(), response: Vec::new() };
    let qs = synth::session(4, 1, 3);
    let store = Store::open(&dir, Options { sync: SyncMode::Fsync, ..Options::default() }, StoreOptions::default()).unwrap();
    assert!(store.put(vec![req(&qs[0])])[0].is_ok());
    first_sync_fails();
    assert!(store.put(vec![req(&qs[1])])[0].is_err());
    fsio::fail_clear();
    assert!(store.put(vec![req(&qs[2])])[0].is_err());
    assert!(store.poisoned().is_some());
    // reads never say "no such request" for what was acknowledged: the latest writes, or an
    // error until the store is opened again
    match store.snapshot() {
        Ok(db) => assert!(db.find_request(&qs[0].id).unwrap().is_some(), "an acknowledged request missing from a snapshot of the stopped store"),
        Err(e) => assert!(e.to_string().contains("latest writes"), "{e}"),
    }
    store.close();
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_server_opens_a_stopped_project_again_on_its_own() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let root = std::env::temp_dir().join(format!("tdb-reopen-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let cfg = ServerConfig { root: root.clone(), bind: "127.0.0.1:0".parse().unwrap(), store: Options { sync: SyncMode::Fsync, ..Options::default() }, ..ServerConfig::default() };
    let srv = server::start(cfg).unwrap();
    let mut h = Http::new(srv.addr).unwrap();
    let qs = synth::session(5, 1, 3);
    let one = |q: &SynthRequest| format!(r#"[{{"id":"{}","session":"{}","body":{}}}]"#, q.id, q.session, String::from_utf8_lossy(&q.body)).into_bytes();
    let (st, b) = h.call("POST", "/v1/p/a/put", &one(&qs[0])).unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    first_sync_fails();
    let (st, b) = h.call("POST", "/v1/p/a/put", &one(&qs[1])).unwrap();
    fsio::fail_clear();
    assert_eq!(st, 503, "{}", String::from_utf8_lossy(&b));
    // the next request opens the project again from the disk: what was acknowledged is
    // there, and it takes writes
    let (st, b) = h.call("GET", &format!("/v1/p/a/requests/{}", qs[0].id), b"").unwrap();
    assert_eq!(st, 200, "{}", String::from_utf8_lossy(&b));
    let (st, b) = h.call("POST", "/v1/p/a/put", &one(&qs[2])).unwrap();
    assert!(st == 200 && b.windows(9).any(|w| w == br#"{"stored""#), "{st} {}", String::from_utf8_lossy(&b));
    let (st, _) = h.call("GET", &format!("/v1/p/a/requests/{}", qs[2].id), b"").unwrap();
    assert_eq!(st, 200);
    srv.stop(std::time::Duration::from_secs(5));
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn small_power_test_with_lost_syncs_passes() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let cfg = powerloss::Config {
        runs: 2,
        variants: 1,
        threads: 4,
        scratch: std::env::temp_dir().join(format!("tdb-power-lost-{}", std::process::id())),
        mode: powerloss::Mode::Server,
        sync_faults: true,
        ..powerloss::Config::default()
    };
    let rep = powerloss::run(&cfg, &mut |_| {});
    assert!(rep.coverage.get("failed sync, its bytes lost").copied().unwrap_or(0) > 0, "{rep:?}");
    assert!(rep.coverage.get("acknowledged after a lost sync").copied().unwrap_or(0) > 0, "{rep:?}");
    assert_eq!(rep.bad(), 0, "{:#?}", rep.failures);
}

#[test]
fn small_fault_test_passes() {
    let _g = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let cfg = faults::Config {
        runs: 1,
        stride: 4,
        sessions: 4,
        per_session: 16,
        scratch: std::env::temp_dir().join(format!("tdb-faults-unit-{}", std::process::id())),
        ..faults::Config::default()
    };
    let rep = faults::run(&cfg, &mut |_| {});
    assert!(rep.cases > 30, "{rep:?}");
    assert!(rep.failed.contains_key("sync") && rep.failed.contains_key("write"), "{rep:?}");
    assert_eq!(rep.bad(), 0, "{:#?}", rep.failures);
}
