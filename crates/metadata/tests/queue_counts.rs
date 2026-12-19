//! The GC snapshot's counts (R-110 cohort accounting): the retired queue
//! and the pending-generation index in one read, each up to a cap.

use std::future::Future;

use arca_lake_metadata::mem::MemKv;
use arca_lake_metadata::ops::object::{
    CommitInfo, Precondition, abort_put, append_chunks, begin_put, commit_put,
};
use arca_lake_metadata::ops::{bucket, gc, object};
use arca_lake_metadata::records::{ChunkRecord, DurablePlacement, Versioning};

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
fn stale_pending_head_does_not_starve_expired_writes_or_shorten_a_lease() {
    use arca_lake_metadata::{KvStore, Txn, keys};
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        let live = begin_put(&kv, "b", "live", 1, LEASE).await.unwrap();
        let due = begin_put(&kv, "b", "due", 1, 9).await.unwrap();
        let mut tx = kv.begin().await.unwrap();
        tx.clear(&keys::pending(live.lease_until_ms, &live.generation));
        tx.set(&keys::pending(2, &live.generation), &[]);
        tx.commit().await.unwrap();
        let none: [arca_lake_metadata::records::GenId; 0] = [];
        assert_eq!(gc::expire_pending(&kv, 10, 1).await.unwrap(), none);
        assert_eq!(
            gc::expire_pending(&kv, 10, 1).await.unwrap(),
            [due.generation]
        );
        assert_eq!(gc::expire_pending(&kv, LEASE, 1).await.unwrap(), none);
        assert_eq!(
            gc::expire_pending(&kv, LEASE + 1, 1).await.unwrap(),
            [live.generation]
        );
        assert_eq!(gc::queue_counts(&kv, 10, 1000).await.unwrap().pending, 0);
    });
}

#[test]
fn pending_and_retired_generations_are_counted_apart_and_capped() {
    let kv = MemKv::default();
    run(bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)).unwrap();
    assert_eq!(
        run(gc::queue_counts(&kv, 10, 1000)).unwrap(),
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
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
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
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
    assert_eq!((q.retired, q.pending, q.truncated), (2, 1, false));
    // Expiry moves the pending one to the retired queue.
    let expired = run(gc::expire_pending(&kv, 1_000 + LEASE, 10)).unwrap();
    assert_eq!(expired, vec![p]);
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
    assert_eq!((q.retired, q.pending, q.truncated), (3, 0, false));
    // A delete retires the current generation too.
    run(object::delete_object(&kv, "b", "c", 2_000)).unwrap();
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
    assert_eq!((q.retired, q.pending), (4, 0));
    // At the cap: the counts stop there and say so.
    let q = run(gc::queue_counts(&kv, 4, 1000)).unwrap();
    assert_eq!((q.retired, q.truncated), (4, false));
    let q = run(gc::queue_counts(&kv, 3, 1000)).unwrap();
    assert_eq!((q.retired, q.truncated), (3, true));
}

fn chunk(i: u8) -> (u32, ChunkRecord) {
    (
        0,
        ChunkRecord {
            chunk_id: [i; 16],
            offset: 0,
            len: 1024,
            scheme: "rs-gf8-v1".into(),
            data_shards: 2,
            parity_shards: 1,
            crc32c: 0,
            placement: DurablePlacement {
                group_id: 1,
                epoch: 1,
            },
        },
    )
}

/// The retired generations with no chunk record (a write refused before its
/// chunk was appended, then aborted) are told apart from those with one (a
/// write aborted after its append, a deleted object); only the first
/// `check` are checked, so the count is a lower bound.
#[test]
fn retired_generations_without_a_chunk_record_are_counted_apart() {
    let kv = MemKv::default();
    run(bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)).unwrap();
    // Two aborted with no chunk, one aborted after its append, one
    // committed with its chunk and deleted.
    for k in ["x", "y"] {
        let g = run(begin_put(&kv, "b", k, 1_000, LEASE))
            .unwrap()
            .generation;
        run(abort_put(&kv, &g, 1_100)).unwrap();
    }
    let g = run(begin_put(&kv, "b", "z", 1_000, LEASE))
        .unwrap()
        .generation;
    run(append_chunks(&kv, &g, &[chunk(1)], 1_050)).unwrap();
    run(abort_put(&kv, &g, 1_100)).unwrap();
    let g = run(begin_put(&kv, "b", "w", 1_000, LEASE))
        .unwrap()
        .generation;
    run(append_chunks(&kv, &g, &[chunk(2)], 1_050)).unwrap();
    let mut i = info();
    i.chunk_count = 1;
    i.size = 1024;
    run(commit_put(&kv, &g, &i, &Precondition::default(), 1_100)).unwrap();
    run(object::delete_object(&kv, "b", "w", 1_200)).unwrap();
    // A pending one with its chunk: pending, never shardless.
    let g = run(begin_put(&kv, "b", "v", 1_000, LEASE))
        .unwrap()
        .generation;
    run(append_chunks(&kv, &g, &[chunk(3)], 1_050)).unwrap();
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
    assert_eq!((q.retired, q.pending, q.retired_shardless), (4, 1, 2));
    // A retired generation takes no new chunk record.
    let r = run(begin_put(&kv, "b", "u", 1_000, LEASE))
        .unwrap()
        .generation;
    run(abort_put(&kv, &r, 1_100)).unwrap();
    assert!(run(append_chunks(&kv, &r, &[chunk(4)], 1_150)).is_err());
    let q = run(gc::queue_counts(&kv, 10, 1000)).unwrap();
    assert_eq!((q.retired, q.retired_shardless), (5, 3));
    // A retired multipart root is never shardless: tests/multipart.rs.
    // Only the first `check` entries are checked (a lower bound).
    for check in 0..=5 {
        let q = run(gc::queue_counts(&kv, 10, check)).unwrap();
        assert!(q.retired_shardless <= check.min(3), "{check}: {q:?}");
    }
    assert_eq!(
        run(gc::queue_counts(&kv, 10, 0)).unwrap().retired_shardless,
        0
    );
}
