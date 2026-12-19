//! Garbage collection never deletes what metadata still accounts for
//! (RFC-008): decisions are made on generation state and references, with
//! time only as an additional guard.

#![allow(clippy::too_many_lines)]

use arca_lake_controller::gc;
use arca_lake_gateway::cluster::FaultPoint;
use arca_lake_metadata::{KvStore, Txn, keys};
use arca_lake_testkit::s3::{self, PutOptions};
use arca_lake_testkit::{ClusterOptions, TestCluster, now_ms, random_bytes};
use bytes::Bytes;
use s3s::S3ErrorCode;

const MIB: u64 = 1 << 20;
const BUCKET: &str = "gc";

async fn cluster(groups: usize) -> TestCluster {
    let c = TestCluster::start(ClusterOptions {
        groups,
        ..ClusterOptions::rs(3, 2, 1, MIB, 64 << 10)
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    c
}

fn payload(len: usize, seed: u64) -> Bytes {
    Bytes::from(random_bytes(len, seed))
}

#[tokio::test]
async fn pending_generation_is_never_collected_before_its_lease_whatever_the_grace() {
    let c = cluster(2).await;
    let live = payload(300 << 10, 1);
    s3::put(
        &c.backend,
        BUCKET,
        "live",
        live.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let baseline = c.total_shards().await;

    // The gateway dies before the commit: shards and manifest entries exist,
    // the generation is pending with a live lease, nobody aborts it.
    c.backend.set_fault(Some(FaultPoint::DieBeforeCommit));
    let err = s3::put(
        &c.backend,
        BUCKET,
        "zombie",
        payload(usize::try_from(MIB + 1).unwrap(), 2),
        &PutOptions::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(*err.code(), S3ErrorCode::InternalError);
    assert_eq!(c.total_shards().await, baseline + 6);

    // A controller with a correct clock, a clock far behind, and zero grace:
    // nothing is touched while the lease is alive.
    for now in [now_ms(), now_ms() - 86_400_000] {
        let r = c.gc(now, 0).await;
        assert_eq!(
            (r.expired, r.collected, r.shards_deleted),
            (0, 0, 0),
            "{r:?}"
        );
        assert_eq!(r.skipped_referenced, 0);
    }
    assert_eq!(c.total_shards().await, baseline + 6);
    assert_eq!(
        c.reconcile(now_ms() + 3_600_000, 0).await,
        0,
        "pending generations keep their shards"
    );
    assert_eq!(s3::get(&c.backend, BUCKET, "live").await.unwrap().0, live);

    // Once the lease has passed, expiry retires the generation and the next
    // step collects it; the committed object is untouched.
    let r = c.gc(now_ms() + 61_000, 0).await;
    assert_eq!(
        (r.expired, r.collected, r.shards_deleted),
        (1, 1, 6),
        "{r:?}"
    );
    assert_eq!(c.total_shards().await, baseline);
    assert!(s3::head(&c.backend, BUCKET, "zombie").await.is_err());
    assert_eq!(s3::get(&c.backend, BUCKET, "live").await.unwrap().0, live);
    c.shutdown().await;
}

#[tokio::test]
async fn retired_chunk_cannot_redirect_gc_to_the_live_overwrite() {
    let c = cluster(1).await;
    let opts = PutOptions::default();
    s3::put(&c.backend, BUCKET, "obj", payload(2 << 20, 1), &opts)
        .await
        .unwrap();
    let old = c.manifest(BUCKET, "obj").await.pointer.generation;
    let data = payload(200 << 10, 2);
    s3::put(&c.backend, BUCKET, "obj", data.clone(), &opts)
        .await
        .unwrap();
    let live = c.manifest(BUCKET, "obj").await.pointer.generation;
    let baseline = c.total_shards().await;
    let last = keys::gen_chunk(&old, 1);
    let mut tx = c.meta.begin().await.unwrap();
    let saved = tx.get(&last).await.unwrap().unwrap();
    let foreign = tx.get(&keys::gen_chunk(&live, 0)).await.unwrap().unwrap();
    tx.set(&last, &foreign);
    tx.commit().await.unwrap();

    let due = now_ms() + 120_000;
    let report = gc::run_once(c.meta.as_ref(), &c.clients, due, 0, 10)
        .await
        .unwrap();
    assert_eq!(c.total_shards().await, baseline);
    assert_eq!((report.collected, report.skipped_referenced), (0, 1));
    assert_eq!(s3::get(&c.backend, BUCKET, "obj").await.unwrap().0, data);
    let mut tx = c.meta.begin().await.unwrap();
    assert_eq!(tx.get(&last).await.unwrap().unwrap(), foreign);
    let first = tx.get(&keys::gen_chunk(&old, 0)).await.unwrap().unwrap();
    tx.set(&last, &first);
    tx.commit().await.unwrap();
    let report = gc::run_once(c.meta.as_ref(), &c.clients, due, 0, 10)
        .await
        .unwrap();
    assert_eq!((report.collected, report.skipped_referenced), (0, 1));
    assert_eq!(c.total_shards().await, baseline);
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&last, &saved);
    let mut malformed = last.clone();
    malformed.push(0);
    tx.set(&malformed, &saved);
    tx.commit().await.unwrap();
    let report = gc::run_once(c.meta.as_ref(), &c.clients, due, 0, 10)
        .await
        .unwrap();
    assert_eq!((report.collected, report.skipped_referenced), (0, 1));
    assert_eq!(c.total_shards().await, baseline);
    let mut tx = c.meta.begin().await.unwrap();
    tx.clear(&malformed);
    tx.commit().await.unwrap();
    let report = c.gc(due, 0).await;
    assert_eq!(report.collected, 1);
    assert_eq!(report.shards_deleted, 6);
    assert_eq!(c.total_shards().await, 3);
    assert_eq!(s3::get(&c.backend, BUCKET, "obj").await.unwrap().0, data);
    c.shutdown().await;
}

#[tokio::test]
async fn a_misplaced_retired_chunk_does_not_stop_the_rest_of_the_batch() {
    let c = cluster(1).await;
    let opts = PutOptions::default();
    let mut old = Vec::new();
    for (i, key) in ["bad", "good"].into_iter().enumerate() {
        s3::put(&c.backend, BUCKET, key, payload(200 << 10, 1), &opts)
            .await
            .unwrap();
        old.push(c.manifest(BUCKET, key).await.pointer.generation);
        s3::put(
            &c.backend,
            BUCKET,
            key,
            payload(200 << 10, 2 + i as u64),
            &opts,
        )
        .await
        .unwrap();
    }
    let live = c.manifest(BUCKET, "bad").await.pointer.generation;
    let mut tx = c.meta.begin().await.unwrap();
    let foreign = tx.get(&keys::gen_chunk(&live, 0)).await.unwrap().unwrap();
    tx.set(&keys::gen_chunk(&old[0], 0), &foreign);
    tx.commit().await.unwrap();
    let baseline = c.total_shards().await;

    let due = now_ms() + 120_000;
    let report = gc::run_once(c.meta.as_ref(), &c.clients, due, 0, 10)
        .await
        .unwrap();
    assert_eq!((report.collected, report.skipped_referenced), (1, 1));
    assert_eq!(c.total_shards().await, baseline - report.shards_deleted);
    let mut tx = c.meta.begin().await.unwrap();
    assert!(tx.get(&keys::gen_header(&old[0])).await.unwrap().is_some());
    assert!(tx.get(&keys::gen_header(&old[1])).await.unwrap().is_none());
    drop(tx);
    assert_eq!(
        s3::get(&c.backend, BUCKET, "bad").await.unwrap().0,
        payload(200 << 10, 2)
    );
    c.shutdown().await;
}

#[tokio::test]
async fn retirement_between_gc_checks_still_gets_the_full_grace() {
    use arca_lake_metadata::{KvError, kv::Limits, mem::MemKv, ops::object};
    use std::sync::atomic::{AtomicBool, Ordering};
    struct RetireBeforeVerify<'a> {
        store: &'a MemKv,
        stats: &'a gc::GcStats,
        fired: AtomicBool,
        now: u64,
    }
    impl KvStore for RetireBeforeVerify<'_> {
        type Tx = <MemKv as KvStore>::Tx;
        fn limits(&self) -> Limits {
            self.store.limits()
        }
        async fn begin(&self) -> Result<Self::Tx, KvError> {
            if self.stats.txn_root_step.load(Ordering::Relaxed) > 0
                && !self.fired.swap(true, Ordering::Relaxed)
            {
                object::delete_object(self.store, BUCKET, "obj", self.now)
                    .await
                    .unwrap();
            }
            self.store.begin().await
        }
    }
    let c = cluster(1).await;
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        payload(200 << 10, 9),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let generation = c.manifest(BUCKET, "obj").await.pointer.generation;
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&keys::retired(1, &generation), &[]);
    tx.commit().await.unwrap();
    let now = now_ms();
    let grace = 600_000;
    let stats = gc::GcStats::default();
    let meta = RetireBeforeVerify {
        store: &c.meta,
        stats: &stats,
        fired: AtomicBool::new(false),
        now,
    };
    let report = gc::run_once_with(&meta, &c.clients, now, grace, 10, &stats)
        .await
        .unwrap();
    assert!(meta.fired.load(Ordering::Relaxed));
    assert_eq!(c.total_shards().await, 3, "{report:?}");
    assert_eq!((report.deferred, report.shards_deleted), (1, 0));
    let mut tx = c.meta.begin().await.unwrap();
    tx.clear(&keys::retired(1, &generation));
    tx.commit().await.unwrap();
    assert_eq!(c.gc(now + grace - 1, grace).await.shards_deleted, 0);
    assert_eq!(c.gc(now + grace, grace).await.shards_deleted, 3);
    c.shutdown().await;
}

#[tokio::test]
async fn a_stale_queue_entry_is_removed_once_and_not_counted_as_collected() {
    use arca_lake_metadata::ops::object;
    let c = cluster(1).await;
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        payload(200 << 10, 11),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let generation = c.manifest(BUCKET, "obj").await.pointer.generation;
    let now = now_ms();
    object::delete_object(c.meta.as_ref(), BUCKET, "obj", now)
        .await
        .unwrap();
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&keys::retired(1, &generation), &[]);
    tx.commit().await.unwrap();
    let grace = 600_000;
    let first = c.gc(now + grace, grace).await;
    assert_eq!(
        (first.collected, first.shards_deleted, first.stale_entries),
        (1, 3, 0),
        "{first:?}"
    );
    let second = c.gc(now + grace, grace).await;
    assert_eq!(
        (second.collected, second.stale_entries, second.deferred),
        (0, 1, 0),
        "{second:?}"
    );
    let third = c.gc(now + grace, grace).await;
    assert_eq!(third, arca_lake_controller::gc::GcReport::default());
    assert_eq!(
        arca_lake_metadata::ops::gc::backlog(c.meta.as_ref(), 10)
            .await
            .unwrap()
            .0,
        0
    );
    c.shutdown().await;
}

#[tokio::test]
async fn a_noncanonical_queue_key_is_removed_by_its_own_bytes_once() {
    use arca_lake_metadata::ops::{gc as meta_gc, object};
    let c = cluster(1).await;
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        payload(200 << 10, 12),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let generation = c.manifest(BUCKET, "obj").await.pointer.generation;
    let now = now_ms();
    object::delete_object(c.meta.as_ref(), BUCKET, "obj", now)
        .await
        .unwrap();
    // The integer 1 spelled with a redundant zero byte (0x16 0x00 0x01).
    let canonical = keys::retired(1, &generation);
    let at = canonical
        .windows(3)
        .position(|w| w == [0x15, 0x01, 0x01])
        .unwrap();
    let mut alias = canonical[..at].to_vec();
    alias.extend_from_slice(&[0x16, 0x00, 0x01]);
    alias.extend_from_slice(&canonical[at + 2..]);
    assert_eq!(keys::retired_since_from(&alias), Some(1));
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&alias, &[]);
    tx.commit().await.unwrap();
    // Other indexes share the tuple shape; the queue API must not touch them.
    for other in [
        keys::pending(1, &generation),
        keys::repair_task(1, &generation),
    ] {
        let mut tx = c.meta.begin().await.unwrap();
        tx.set(&other, &[]);
        tx.commit().await.unwrap();
        assert!(
            !meta_gc::clear_stale_entry(c.meta.as_ref(), &other, &generation)
                .await
                .unwrap()
        );
        let mut tx = c.meta.begin().await.unwrap();
        assert!(tx.get(&other).await.unwrap().is_some());
        tx.clear(&other);
        tx.commit().await.unwrap();
    }
    // While the generation retires at another time, the alias is stale but
    // removing it must not touch the canonical entry or the header.
    assert!(
        meta_gc::clear_stale_entry(c.meta.as_ref(), &alias, &generation)
            .await
            .unwrap()
    );
    assert!(
        !meta_gc::clear_stale_entry(c.meta.as_ref(), &alias, &generation)
            .await
            .unwrap()
    );
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&alias, &[]);
    tx.commit().await.unwrap();
    let grace = 600_000;
    let first = c.gc(now + grace, grace).await;
    assert_eq!((first.collected, first.shards_deleted), (1, 3), "{first:?}");
    let second = c.gc(now + grace, grace).await;
    assert_eq!(
        (second.collected, second.stale_entries),
        (0, 1),
        "{second:?}"
    );
    assert_eq!(
        c.gc(now + grace, grace).await,
        arca_lake_controller::gc::GcReport::default()
    );
    assert_eq!(meta_gc::backlog(c.meta.as_ref(), 10).await.unwrap().0, 0);
    c.shutdown().await;
}

#[tokio::test]
async fn gc_refuses_to_collect_a_referenced_generation_even_when_queued() {
    let c = cluster(2).await;
    let data = payload(200 << 10, 3);
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let generation = c.manifest(BUCKET, "obj").await.pointer.generation;
    let baseline = c.total_shards().await;

    // Forge a retired-queue entry for the committed, referenced generation
    // (an invariant violation that a bug elsewhere could produce).
    let mut tx = c.meta.begin().await.unwrap();
    tx.set(&keys::retired(1, &generation), &[]);
    tx.commit().await.unwrap();

    let r = c.gc(now_ms() + 120_000, 0).await;
    assert_eq!(r.collected, 0);
    assert_eq!(r.shards_deleted, 0);
    assert_eq!(
        r.skipped_referenced, 1,
        "the forged entry is skipped, not acted on"
    );
    assert_eq!(c.total_shards().await, baseline);
    assert_eq!(s3::get(&c.backend, BUCKET, "obj").await.unwrap().0, data);
    c.shutdown().await;
}

#[tokio::test]
async fn reconcile_keeps_shards_of_existing_generations_regardless_of_age() {
    let c = cluster(2).await;
    let data = payload(usize::try_from(MIB + 7).unwrap(), 4);
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let before = c.total_shards().await;
    // Ten years ahead, zero minimum age: still nothing to delete, because
    // the generation exists and its chunk records place the shards here.
    assert_eq!(c.reconcile(now_ms() + 315_360_000_000, 0).await, 0);
    assert_eq!(c.total_shards().await, before);
    assert_eq!(s3::get(&c.backend, BUCKET, "obj").await.unwrap().0, data);
    c.shutdown().await;
}

#[tokio::test]
async fn reconcile_reclaims_former_member_shards_only_after_repair_completes() {
    let mut c = cluster(1).await;
    let va = payload(usize::try_from(MIB + MIB / 2).unwrap(), 5);
    let vb = payload(300 << 10, 6);
    s3::put(&c.backend, BUCKET, "a", va.clone(), &PutOptions::default())
        .await
        .unwrap();
    s3::put(&c.backend, BUCKET, "b", vb.clone(), &PutOptions::default())
        .await
        .unwrap();
    let group = c.manifest(BUCKET, "a").await.chunks[0].1.placement.group_id;
    let record = c
        .groups()
        .await
        .into_iter()
        .find(|g| g.id == group)
        .unwrap();
    // Planned replacement of a healthy member: the old node keeps running.
    let former = c.node_index(&record.members[0]).unwrap();
    let former_shards = c.shard_count(former, group);
    assert_eq!(former_shards, 3);
    let new_node = c.add_node().await;

    // While the repair is in progress, the former member's copies are kept.
    let report = c
        .repair_with(group, 0, new_node, async |step| {
            if let arca_lake_controller::repair::RepairStep::Chunk { index: 0, .. } = step {
                let g = c
                    .groups()
                    .await
                    .into_iter()
                    .find(|g| g.id == group)
                    .unwrap();
                let r = gc::reconcile_node(
                    c.meta.as_ref(),
                    &c.clients,
                    c.nodes[former].id,
                    &c.nodes[former].addr.to_string(),
                    &g,
                    now_ms() + 3_600_000,
                    0,
                    0,
                )
                .await
                .unwrap();
                assert_eq!(r.deleted(), 0, "{r:?}");
                assert_eq!(r.kept_referenced, 3);
            }
            Ok(())
        })
        .await
        .unwrap();
    assert!(report.complete);
    assert_eq!(c.shard_count(former, group), 3, "repair deletes nothing");

    // After completion the node is no longer a member: its copies go.
    assert_eq!(c.reconcile(now_ms(), 0).await, 3);
    assert_eq!(c.shard_count(former, group), 0);
    // Data is intact through the new membership, even with another member down.
    let other = c.node_index(&record.members[1]).unwrap();
    c.stop_node(other).await;
    assert_eq!(s3::get(&c.backend, BUCKET, "a").await.unwrap().0, va);
    assert_eq!(s3::get(&c.backend, BUCKET, "b").await.unwrap().0, vb);
    c.shutdown().await;
}

#[tokio::test]
async fn concurrent_puts_and_deletes_then_gc_leave_exactly_the_visible_shards() {
    let c = cluster(2).await;
    let mut tasks = Vec::new();
    for i in 0..6u64 {
        let backend = c.backend.clone();
        tasks.push(tokio::spawn(async move {
            if i % 2 == 0 {
                s3::put(
                    &backend,
                    BUCKET,
                    "x",
                    payload(200 << 10, 100 + i),
                    &PutOptions::default(),
                )
                .await
                .map(|_| ())
            } else {
                s3::delete(&backend, BUCKET, "x").await
            }
        }));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    let r = c.gc(now_ms() + 120_000, 0).await;
    assert_eq!(r.skipped_referenced, 0);
    let expected = match s3::get(&c.backend, BUCKET, "x").await {
        Ok(_) => c.manifest(BUCKET, "x").await.chunks.len() * 3,
        Err(e) => {
            assert_eq!(*e.code(), S3ErrorCode::NoSuchKey);
            0
        }
    };
    assert_eq!(
        c.total_shards().await,
        expected,
        "only the visible version's shards remain"
    );
    c.shutdown().await;
}

#[tokio::test]
async fn stale_queue_times_cannot_bypass_grace_for_objects_or_multipart_parts() {
    let c = cluster(1).await;
    let part = payload(200 << 10, 9);
    s3::put(
        &c.backend,
        BUCKET,
        "obj",
        part.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    crate::gc_bench::multipart_upload(&c.backend, BUCKET, "mp", &part, 1).await;
    let object = c.manifest(BUCKET, "obj").await.pointer.generation;
    let root = c.manifest(BUCKET, "mp").await.pointer.generation;
    let shards = c.total_shards().await;
    s3::delete(&c.backend, BUCKET, "obj").await.unwrap();
    s3::delete(&c.backend, BUCKET, "mp").await.unwrap();
    let mut tx = c.meta.begin().await.unwrap();
    for g in [&object, &root] {
        tx.set(&keys::retired(1, g), &[]);
    }
    tx.commit().await.unwrap();
    let grace = 600_000;
    let now = now_ms();
    let report = gc::run_once(c.meta.as_ref(), &c.clients, now, grace, 10)
        .await
        .unwrap();
    assert_eq!(report.shards_deleted, 0);
    assert_eq!(report.collected, 0);
    assert_eq!(c.total_shards().await, shards);
    let mut tx = c.meta.begin().await.unwrap();
    assert_eq!(
        tx.get_range(&keys::part_refs_range(&root), 2, false)
            .await
            .unwrap()
            .len(),
        1
    );
    for g in [&object, &root] {
        tx.clear(&keys::retired(1, g));
    }
    tx.commit().await.unwrap();
    for _ in 0..2 {
        gc::run_once(c.meta.as_ref(), &c.clients, now + grace, grace, 10)
            .await
            .unwrap();
    }
    assert_eq!(c.total_shards().await, 0);
    c.shutdown().await;
}

/// R-64 (Phase 3.6): a deleted multipart object's parts are collected in
/// the pass that collects its root, once the root's grace has passed:
/// they are retired as of the root, not given a second grace.
#[tokio::test]
async fn multipart_parts_are_collected_with_their_root_after_one_grace() {
    let c = TestCluster::start(ClusterOptions {
        multipart_min_part_bytes: MIB,
        ..ClusterOptions::rs(3, 2, 1, MIB, 64 << 10)
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let before = c.total_shards().await;
    let part = payload(usize::try_from(MIB).unwrap(), 7);
    crate::gc_bench::multipart_upload(&c.backend, BUCKET, "mp", &part, 3).await;
    assert!(c.total_shards().await > before);
    s3::delete(&c.backend, BUCKET, "mp").await.unwrap();
    let grace = 600_000;
    let due = now_ms() + grace + 1;
    // Not before the root's grace.
    let r = gc::run_once(c.meta.as_ref(), &c.clients, now_ms(), grace, 1000)
        .await
        .unwrap();
    assert_eq!(r.collected, 0);
    // One controller pass at `due`: the root's batch retires the parts,
    // the next batch of the same pass collects them.
    let mut collected = 0;
    for _ in 0..2 {
        collected += gc::run_once(c.meta.as_ref(), &c.clients, due, grace, 1000)
            .await
            .unwrap()
            .collected;
    }
    assert_eq!(collected, 4, "the root and its three parts");
    assert_eq!(c.total_shards().await, before, "every part shard deleted");
    let (left, _) = arca_lake_metadata::ops::gc::backlog(c.meta.as_ref(), 10)
        .await
        .unwrap();
    assert_eq!(left, 0);
    c.shutdown().await;
}

/// Phase 3.10 audit: generations that cannot be collected yet (a member
/// of their group is down) stay at the head of the retired queue. GC
/// batches page through the queue past them, so the generations behind
/// them are collected; they are retried once the queue wraps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generations_deferred_at_the_head_of_the_queue_do_not_block_the_rest() {
    let mut c = TestCluster::start(ClusterOptions {
        groups: 2,
        ..ClusterOptions::rs(6, 2, 1, MIB, 64 << 10)
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let mut by_group = std::collections::BTreeMap::<u64, Vec<String>>::default();
    for i in 0..60 {
        let key = format!("o{i}");
        s3::put(
            &c.backend,
            BUCKET,
            &key,
            payload(256 << 10, i),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        let gid = c.manifest(BUCKET, &key).await.chunks[0]
            .1
            .placement
            .group_id;
        by_group.entry(gid).or_default().push(key);
    }
    let groups: Vec<u64> = by_group.keys().copied().collect();
    assert_eq!(groups.len(), 2, "{by_group:?}");
    let (blocked, free) = (groups[0], groups[1]);
    // The blocked group's objects retire first (the head of the queue).
    for k in by_group[&blocked].iter().take(8) {
        s3::delete(&c.backend, BUCKET, k).await.unwrap();
    }
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    for k in by_group[&free].iter().take(8) {
        s3::delete(&c.backend, BUCKET, k).await.unwrap();
    }
    let g = c
        .groups()
        .await
        .into_iter()
        .find(|g| g.id == blocked)
        .unwrap();
    let down = c.node_index(&g.members[0]).unwrap();
    c.stop_node(down).await;
    c.sync_delete_fence().await;
    let shards_free = |c: &TestCluster| -> usize {
        let g = free;
        (0..c.nodes.len())
            .filter(|&i| c.node_running(i))
            .map(|i| c.shard_count(i, g))
            .sum()
    };
    let before = shards_free(&c);
    let stats = gc::GcStats::default();
    for _ in 0..6 {
        gc::run_once_with(
            c.meta.as_ref(),
            &c.clients,
            now_ms() + 3_600_000,
            0,
            5,
            &stats,
        )
        .await
        .unwrap();
    }
    assert!(
        shards_free(&c) <= before - 8 * 3,
        "the free group's generations were not collected: {} of {before}",
        shards_free(&c)
    );
    c.shutdown().await;
}
