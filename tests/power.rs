//! The file layer's trace and faults, and a small power-loss run. These turn on hooks that
//! hold for the whole process, so they run one at a time, in a test binary of their own.

use std::fs;
use std::io::Write;
use std::sync::Mutex;
use transcriptdb::fsio::{self, FaultKind, FaultPlan, Op};
use transcriptdb::powerloss;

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
    fsio::fail(FaultPlan { at: 1, kind: FaultKind::Full, sticky: true, only: Some("write") });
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
