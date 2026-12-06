//! The fuzzer at a small size, seeded. At this seed and size its bodies once made merges cut
//! segments short and merge them again for ever, and a flush lose a segment that sessions
//! taking writes still pointed at.

use transcriptdb::fuzz::{self, Config};

#[test]
fn small_fuzz_run_finds_nothing() {
    let scratch = std::env::temp_dir().join(format!("tdb-fuzz-test-{}", std::process::id()));
    let cfg = Config { http: 300, bodies: 2000, queries: 2000, seed: 1, scratch, max_failures: 10 };
    let rep = fuzz::run(&cfg, &mut |_, _| {});
    assert!(rep.failures.is_empty(), "{:#?}", rep.failures);
    assert_eq!(rep.bodies, 2000);
    assert!(rep.stored > 1500 && rep.queries_ok > 100, "{rep:?}");
}
