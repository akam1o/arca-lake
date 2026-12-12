//! The GC snapshot's counts (R-110 cohort accounting): the retired queue
//! and the pending-generation index in one read, each up to a cap.

use std::future::Future;

use arca_lake_metadata::mem::MemKv;
use arca_lake_metadata::ops::object::{CommitInfo, Precondition, abort_put, begin_put, commit_put};
use arca_lake_metadata::ops::{bucket, gc, object};
use arca_lake_metadata::records::Versioning;

fn run<T>(f: impl Future<Output = T>) -> T {
    futures::executor::block_on(f)
}

const LEASE: u64 = 10_000;

fn info() -> CommitInfo {
    CommitInfo {
        size: 0,
        etag: "e".into(),
        content_type: None,
        user_metadata: vec![],
        chunk_count: 0,
        checksum: None,
    }
}

#[test]
fn pending_and_retired_generations_are_counted_apart_and_capped() {
    let kv = MemKv::default();
    run(bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)).unwrap();
    assert_eq!(
        run(gc::queue_counts(&kv, 10)).unwrap(),
        gc::QueueCounts::default()
    );
    // Two pending writes, one aborted (retired), one committed then
    // displaced by an overwrite (retired), one left pending.
    let a = run(begin_put(&kv, "b", "a", 1_000, LEASE))
        .unwrap()
        .generation;
    let p = run(begin_put(&kv, "b", "p", 1_000, LEASE))
        .unwrap()
        .generation;
    let c1 = run(begin_put(&kv, "b", "c", 1_000, LEASE))
        .unwrap()
        .generation;
    let q = run(gc::queue_counts(&kv, 10)).unwrap();
    assert_eq!((q.retired, q.pending, q.truncated), (0, 3, false));
    run(abort_put(&kv, &a, 1_100)).unwrap();
    run(commit_put(
        &kv,
        &c1,
        &info(),
        &Precondition::default(),
        1_100,
    ))
    .unwrap();
    let c2 = run(begin_put(&kv, "b", "c", 1_200, LEASE))
        .unwrap()
        .generation;
    run(commit_put(
        &kv,
        &c2,
        &info(),
        &Precondition::default(),
        1_200,
    ))
    .unwrap();
    let q = run(gc::queue_counts(&kv, 10)).unwrap();
    assert_eq!((q.retired, q.pending, q.truncated), (2, 1, false));
    // Expiry moves the pending one to the retired queue.
    let expired = run(gc::expire_pending(&kv, 1_000 + LEASE, 10)).unwrap();
    assert_eq!(expired, vec![p]);
    let q = run(gc::queue_counts(&kv, 10)).unwrap();
    assert_eq!((q.retired, q.pending, q.truncated), (3, 0, false));
    // A delete retires the current generation too.
    run(object::delete_object(&kv, "b", "c", 2_000)).unwrap();
    let q = run(gc::queue_counts(&kv, 10)).unwrap();
    assert_eq!((q.retired, q.pending), (4, 0));
    // At the cap: the counts stop there and say so.
    let q = run(gc::queue_counts(&kv, 4)).unwrap();
    assert_eq!((q.retired, q.truncated), (4, false));
    let q = run(gc::queue_counts(&kv, 3)).unwrap();
    assert_eq!((q.retired, q.truncated), (3, true));
}
