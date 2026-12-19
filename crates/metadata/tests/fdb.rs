//! The write protocol against a real FoundationDB cluster.
//!
//! Requires `--features fdb`, the FoundationDB client library, and a cluster
//! file in `ARCA_FDB_CLUSTER_FILE` (or the client default). Skips with a
//! message when the environment variable `ARCA_FDB_TESTS` is not set, so
//! that `cargo test --all-features` on a machine without a cluster does not
//! fail. See `deploy/dev/README.md` for a one-command setup.
//!
//! The goals are (1) to confirm that the recipes behave identically on the
//! in-memory emulation and on the real store, including conflict detection
//! and size limits, and (2) to collect first latency numbers for the commit
//! path. Latencies are printed, not asserted, and are "local, relative only".

#![allow(
    clippy::too_many_lines,
    clippy::cast_precision_loss,
    clippy::many_single_char_names
)]

use std::future::Future;
use std::time::Instant;

use arca_lake_metadata::fdb::FdbKv;
use arca_lake_metadata::kv::KeyRange;
use arca_lake_metadata::ops::multipart::{
    self, CompletePart, CompleteRequest, PartInfo, UploadInfo,
};
use arca_lake_metadata::ops::object::{
    CommitInfo, Precondition, append_chunks, begin_put, commit_put, delete_object, head_object,
    read_manifest,
};
use arca_lake_metadata::ops::{bucket, gc, list};
use arca_lake_metadata::records::{
    ChecksumAlgorithm, ChecksumType, ChunkRecord, DurablePlacement, GenState, Versioning,
    new_gen_id,
};
use arca_lake_metadata::{KvError, MetaError, Txn};
use futures::{StreamExt, stream};

#[path = "support/attribute.rs"]
mod attribute;

#[path = "support/cache_counter.rs"]
mod cache_counter;

#[test]
fn damaged_cache_usage_blocks_insertion_until_restored() {
    let Some(kv) = connect() else { return };
    run(async {
        let name = arca_lake_metadata::records::new_version_id();
        bucket::create_bucket(&kv, &name, Versioning::Enabled, 1)
            .await
            .unwrap();
        let g = begin_put(&kv, &name, "k", 2, LEASE)
            .await
            .unwrap()
            .generation;
        append_chunks(&kv, &g, &[chunk(0)], 2).await.unwrap();
        commit_put(&kv, &g, &info("one", 1), &Precondition::default(), 3)
            .await
            .unwrap();
        cache_counter::corrupt_then_restore(&kv, &g, &name).await;
    });
}

fn run<T>(f: impl Future<Output = T>) -> T {
    futures::executor::block_on(f)
}

const LEASE: u64 = 60_000;

fn connect() -> Option<FdbKv> {
    if std::env::var_os("ARCA_FDB_TESTS").is_none() {
        eprintln!("ARCA_FDB_TESTS not set; skipping FoundationDB tests");
        return None;
    }
    let path = std::env::var("ARCA_FDB_CLUSTER_FILE").ok();
    Some(FdbKv::open(path.as_deref()).expect("open FoundationDB"))
}

fn open() -> Option<FdbKv> {
    let kv = connect()?;
    // Each test starts from an empty arca-lake keyspace.
    run(kv.clear_range_blocking(&KeyRange::prefix(&foundationdb_tuple::pack(&("al",))))).unwrap();
    Some(kv)
}

#[test]
fn singleton_batch_conflicts_on_both_absence_and_replacement() {
    use arca_lake_metadata::KvStore;
    let Some(kv) = connect() else { return };
    run(async {
        let id = new_gen_id();
        let key = foundationdb_tuple::pack(&("test-singleton", id.as_slice(), "input"));
        let output = foundationdb_tuple::pack(&("test-singleton", id.as_slice(), "output"));
        for (expected, next) in [(None, 1), (Some(vec![1]), 2)] {
            let mut reader = kv.begin().await.unwrap();
            assert_eq!(
                reader.get_many(std::slice::from_ref(&key)).await.unwrap(),
                vec![expected]
            );
            let mut writer = kv.begin().await.unwrap();
            writer.set(&key, &[next]);
            writer.commit().await.unwrap();
            reader.set(&output, &[next]);
            assert!(matches!(reader.commit().await, Err(KvError::Conflict)));
        }
        let mut check = kv.begin().await.unwrap();
        assert_eq!(check.get(&output).await.unwrap(), None);
        check.clear(&key);
        check.commit().await.unwrap();
    });
}

#[test]
fn history_head_presence_conflicts_on_candidate_and_newer_insertions() {
    use arca_lake_metadata::KvStore;
    let Some(kv) = connect() else { return };
    run(async {
        let id = new_gen_id();
        let prefix = ("test-head", id.as_slice());
        let key = |ordinal: u64| foundationdb_tuple::pack(&(prefix, u64::MAX - ordinal));
        let mut range = KeyRange::new(key(u64::MAX), key(7));
        range.end.push(0);
        let output = key(0);
        for ordinal in [7, 8, 6] {
            let mut reader = kv.begin().await.unwrap();
            assert_eq!(
                reader.get_many_with_presence(&[], &range).await.unwrap(),
                (vec![], false)
            );
            let mut writer = kv.begin().await.unwrap();
            writer.set(&key(ordinal), &[1]);
            writer.commit().await.unwrap();
            reader.set(&output, &[2]);
            let result = reader.commit().await;
            if ordinal >= 7 {
                assert!(matches!(result, Err(KvError::Conflict)));
            } else {
                result.unwrap();
            }
            let mut check = kv.begin().await.unwrap();
            assert_eq!(check.get(&output).await.unwrap().is_some(), ordinal < 7);
            check.clear(&key(ordinal));
            check.clear(&output);
            check.commit().await.unwrap();
        }
    });
}

#[test]
fn paired_dataset_ranges_keep_independent_limits_and_sparse_order() {
    use arca_lake_metadata::{KvStore, keys};
    let Some(kv) = connect() else { return };
    run(async {
        // Read our own buffered rows; never commit the synthetic values.
        let mut tx = kv.begin().await.unwrap();
        let g = new_gen_id();
        let chunks = keys::gen_chunks_range(&g);
        let copies = keys::cache_placements_range(&g);
        let first = keys::gen_chunk(&g, 0);
        let point = std::slice::from_ref(&first);
        assert_eq!(
            tx.get_many_with_presence(point, &chunks).await.unwrap(),
            (vec![None], false)
        );
        for i in 0..130 {
            tx.set(&keys::gen_chunk(&g, i), &[1; 1024]);
            if i % 3 == 0 {
                tx.set(&keys::cache_placement(&g, i), &i.to_le_bytes());
            }
        }
        assert_eq!(
            tx.get_many_with_presence(point, &copies).await.unwrap(),
            (vec![Some(vec![1; 1024])], true)
        );
        let mut empty = copies.clone();
        empty.end.clone_from(&empty.begin);
        assert_eq!(
            tx.get_many_with_presence(point, &empty).await.unwrap(),
            (vec![Some(vec![1; 1024])], false)
        );
        let reverse = tx.get_range(&chunks, usize::MAX, true).await.unwrap();
        assert_eq!(reverse.len(), 130);
        for (i, (key, _)) in (0..130).rev().zip(reverse) {
            assert_eq!(key, keys::gen_chunk(&g, i));
        }
        for limit in [0, 1, 64, 130] {
            let [left, right] = tx.get_range_pair(&chunks, &copies, limit).await.unwrap();
            let points = [
                keys::cache_placement(&g, 129),
                keys::cache_placement(&g, 128),
                keys::gen_chunk(&g, 0),
                keys::cache_placement(&g, 129),
            ];
            let ([a, b], values) = tx
                .get_range_pair_with_values(&chunks, &copies, limit, &points)
                .await
                .unwrap();
            assert_eq!(a, left);
            assert_eq!(b, right);
            assert_eq!(
                values,
                vec![
                    Some(129u32.to_le_bytes().to_vec()),
                    None,
                    Some(vec![1; 1024]),
                    Some(129u32.to_le_bytes().to_vec())
                ]
            );
            assert_eq!(left.len(), limit);
            assert_eq!(right.len(), limit.min(44));
            assert_eq!(left, tx.get_range(&chunks, limit, false).await.unwrap());
            assert_eq!(right, tx.get_range(&copies, limit, false).await.unwrap());
        }
    });
}

#[test]
fn retained_dataset_crosses_history_and_sparse_cache_pages_on_foundationdb() {
    use arca_lake_metadata::ops::cache;
    use arca_lake_metadata::ops::dataset::{Lookup, resolve_many};
    use arca_lake_metadata::records::{CachePlacement, new_version_id};

    let Some(kv) = connect() else { return };
    run(async {
        let name = new_version_id();
        bucket::create_bucket(&kv, &name, Versioning::Enabled, 1)
            .await
            .unwrap();
        let pre = Precondition::default();
        let g = begin_put(&kv, &name, "k", 2, LEASE)
            .await
            .unwrap()
            .generation;
        let records: Vec<_> = (0..128)
            .map(|i| {
                let (_, mut record) = chunk(i);
                record.chunk_id = arca_lake_common::chunk_id(&g, i);
                (i, record)
            })
            .collect();
        append_chunks(&kv, &g, &records, 2).await.unwrap();
        let old = commit_put(&kv, &g, &info("old", 128), &pre, 3)
            .await
            .unwrap();
        let placement = CachePlacement {
            tier: name.clone(),
            group_id: 2,
            epoch: 1,
            bytes: 8192,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        };
        let cached = [0, 63, 64, 127];
        for index in cached {
            cache::insert(&kv, &g, index, &placement, 0).await.unwrap();
        }
        // Push the original onto the second history page, then resolve
        // both ends in request order, with a missing ID between them.
        let mut latest = String::new();
        for now in 5..69 {
            let p = begin_put(&kv, &name, "k", now, LEASE).await.unwrap();
            latest = commit_put(&kv, &p.generation, &info("empty", 0), &pre, now)
                .await
                .unwrap()
                .version_id;
        }
        let ids = [old.version_id.as_str(), &new_version_id(), &latest];
        let hits = resolve_many(&kv, &name, "k", &ids).await.unwrap();
        let [Lookup::Object(first), Lookup::Missing, Lookup::Object(last)] = hits.as_slice() else {
            panic!("unexpected retained version bindings");
        };
        let mut budget = 128;
        let rows = first
            .chunks_with_budget(&kv, &mut budget)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows.len(), 128);
        for (index, row) in (0..128).zip(rows) {
            assert_eq!((row.generation, row.index, row.len), (g, index, 4096));
            assert_eq!(
                row.placement.as_ref(),
                cached.contains(&index).then_some(&placement)
            );
        }
        assert_eq!(budget, 0);
        assert_eq!(
            last.chunks_with_budget(&kv, &mut budget)
                .await
                .unwrap()
                .unwrap()
                .len(),
            0
        );
        assert_eq!(cache::usage(&kv, &name).await.unwrap(), 4 * placement.bytes);
    });
}

fn chunk(i: u32) -> (u32, ChunkRecord) {
    (
        i,
        ChunkRecord {
            chunk_id: [u8::try_from(i % 256).unwrap(); 16],
            offset: u64::from(i) * 4096,
            len: 4096,
            scheme: "rs-gf8-v1".into(),
            data_shards: 8,
            parity_shards: 4,
            crc32c: i,
            placement: DurablePlacement {
                group_id: 1,
                epoch: 1,
            },
        },
    )
}

fn info(etag: &str, chunks: u32) -> CommitInfo {
    CommitInfo {
        size: u64::from(chunks) * 4096,
        etag: etag.into(),
        content_type: None,
        user_metadata: vec![],
        chunk_count: chunks,
        checksum: None,
    }
}

async fn put(
    kv: &FdbKv,
    bucket: &str,
    key: &str,
    etag: &str,
    chunks: u32,
    now: u64,
    pre: &Precondition,
) -> Result<arca_lake_metadata::ops::object::Committed, MetaError> {
    let p = begin_put(kv, bucket, key, now, LEASE).await?;
    let recs: Vec<_> = (0..chunks).map(chunk).collect();
    append_chunks(kv, &p.generation, &recs, now).await?;
    commit_put(kv, &p.generation, &info(etag, chunks), pre, now).await
}

#[test]
fn failed_restore_rolls_back_history_retirement_and_queue_on_foundationdb() {
    use arca_lake_metadata::ops::object::{current_identity, delete_version, get_generation};
    use arca_lake_metadata::records::{VersionRecord, decode, encode, new_version_id};
    use arca_lake_metadata::{KvStore, keys};

    let Some(kv) = connect() else { return };
    run(async {
        let name = new_version_id();
        let b = bucket::create_bucket(&kv, &name, Versioning::Enabled, 1)
            .await
            .unwrap();
        let pre = Precondition::default();
        let foreign = put(&kv, &name, "other", "same", 1, 2, &pre).await.unwrap();
        let old = put(&kv, &name, "k", "same", 1, 3, &pre).await.unwrap();
        let live = put(&kv, &name, "k", "latest", 1, 4, &pre).await.unwrap();
        let history = keys::version(b.id, "k", 0);
        let queued = keys::retired(5, &live.generation);
        let mut tx = kv.begin().await.unwrap();
        let original = tx.get(&history).await.unwrap().unwrap();
        let mut row: VersionRecord = decode(&original).unwrap();
        row.generation = foreign.generation;
        tx.set(&history, &encode(&row).unwrap());
        tx.commit().await.unwrap();

        // The delete has already staged a history clear, a header update
        // and a queue insertion when the previous root fails validation.
        let delete = || delete_version(&kv, &name, "k", &live.version_id, 5);
        assert!(matches!(delete().await, Err(MetaError::Codec(_))));
        let current = || current_identity(&kv, &name, "k");
        assert_eq!(
            current().await.unwrap().unwrap().generation,
            live.generation
        );
        assert_eq!(
            get_generation(&kv, &live.generation).await.unwrap().state,
            GenState::Committed
        );
        let mut tx = kv.begin().await.unwrap();
        assert!(tx.get(&queued).await.unwrap().is_none());
        tx.set(&history, &original);
        tx.commit().await.unwrap();

        assert_eq!(delete().await.unwrap().retired, Some(live.generation));
        assert_eq!(current().await.unwrap().unwrap().generation, old.generation);
        assert!(
            kv.begin()
                .await
                .unwrap()
                .get(&queued)
                .await
                .unwrap()
                .is_some()
        );
    });
}

#[test]
fn background_priority_transactions_read_write_and_conflict_on_foundationdb() {
    use arca_lake_metadata::KvStore;
    let Some(kv) = connect() else { return };
    run(async {
        let name = arca_lake_metadata::records::new_version_id();
        let key = foundationdb_tuple::pack(&("al", "bg-test", name.as_str()));
        kv.set_background_priority(true);
        let mut tx = kv.begin().await.unwrap();
        assert!(tx.get(&key).await.unwrap().is_none());
        tx.set(&key, b"1");
        tx.commit().await.unwrap();
        // A background reader still conflicts with a normal writer.
        let mut reader = kv.begin().await.unwrap();
        assert_eq!(reader.get(&key).await.unwrap().as_deref(), Some(&b"1"[..]));
        reader.set(&key, b"background");
        kv.set_background_priority(false);
        let mut writer = kv.begin().await.unwrap();
        writer.set(&key, b"normal");
        writer.commit().await.unwrap();
        assert!(matches!(reader.commit().await, Err(KvError::Conflict)));
        let mut tx = kv.begin().await.unwrap();
        assert_eq!(tx.get(&key).await.unwrap().as_deref(), Some(&b"normal"[..]));
        tx.clear(&key);
        tx.commit().await.unwrap();
    });
}

#[test]
fn migration_claim_checks_source_in_the_intent_transaction() {
    use arca_lake_metadata::ops::object::{
        MigrationIntent, MigrationStart, begin_migration_from, holds_migration,
    };
    let Some(kv) = open() else { return };
    run(async {
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        let generation = begin_put(&kv, "b", "k", 2, LEASE).await.unwrap().generation;
        let mut source = chunk(0).1;
        source.chunk_id = arca_lake_common::chunk_id(&generation, 0);
        append_chunks(&kv, &generation, &[(0, source.clone())], 2)
            .await
            .unwrap();
        let a = MigrationIntent {
            target_group: 2,
            attempt: new_gen_id(),
            since_ms: 3,
        };
        let b = MigrationIntent {
            attempt: new_gen_id(),
            ..a
        };
        let claim = |intent| begin_migration_from(&kv, &generation, 0, &source, intent);
        assert_eq!(claim(a).await.unwrap(), MigrationStart::Stale);
        commit_put(
            &kv,
            &generation,
            &info("source", 1),
            &Precondition::default(),
            3,
        )
        .await
        .unwrap();
        let mut different = source.clone();
        different.crc32c ^= 1;
        assert_eq!(
            begin_migration_from(&kv, &generation, 0, &different, a)
                .await
                .unwrap(),
            MigrationStart::Stale
        );
        assert!(
            !holds_migration(&kv, &source.chunk_id, &a.attempt)
                .await
                .unwrap()
        );
        let (left, right) = futures::join!(claim(a), claim(b));
        let winner = match (left.unwrap(), right.unwrap()) {
            (MigrationStart::Acquired, MigrationStart::InFlight) => a,
            (MigrationStart::InFlight, MigrationStart::Acquired) => b,
            other => panic!("expected a single owner: {other:?}"),
        };
        assert_eq!(claim(winner).await.unwrap(), MigrationStart::Acquired);
        delete_object(&kv, "b", "k", 4).await.unwrap();
        assert_eq!(claim(winner).await.unwrap(), MigrationStart::Stale);
        assert!(
            holds_migration(&kv, &source.chunk_id, &winner.attempt)
                .await
                .unwrap()
        );
    });
}

#[test]
fn protocol_on_foundationdb() {
    let Some(kv) = open() else { return };
    run(async {
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();

        // Put, read, overwrite, delete.
        let c1 = put(&kv, "b", "k", "e1", 3, 10, &Precondition::default())
            .await
            .unwrap();
        let m = read_manifest(&kv, "b", "k", None).await.unwrap().unwrap();
        assert_eq!(m.chunks.len(), 3);
        let c2 = put(&kv, "b", "k", "e2", 1, 20, &Precondition::default())
            .await
            .unwrap();
        assert_eq!(c2.retired, Some(c1.generation));
        assert_eq!(
            gc::collectable(&kv, 31, 10, 10).await.unwrap(),
            vec![c1.generation]
        );
        gc::finish(&kv, &c1.generation).await.unwrap();
        let d = delete_object(&kv, "b", "k", 40).await.unwrap();
        assert_eq!(d.retired, Some(c2.generation));
        assert!(head_object(&kv, "b", "k").await.unwrap().is_none());

        // Concurrent conditional creates: exactly one wins, on the real store.
        let pre = Precondition {
            if_none_match_any: true,
            ..Default::default()
        };
        for round in 0..10u64 {
            let key = format!("c{round}");
            let (a, b) = futures::join!(
                put(&kv, "b", &key, "A", 1, 10, &pre),
                put(&kv, "b", &key, "B", 1, 10, &pre),
            );
            assert_eq!(
                usize::from(a.is_ok()) + usize::from(b.is_ok()),
                1,
                "round {round}: {a:?} {b:?}"
            );
        }
        assert_eq!(
            gc::expire_pending(&kv, 10 + LEASE, 100)
                .await
                .unwrap()
                .len(),
            10
        );

        // Real size limits: a value over 100 KB is rejected by the server.
        let p = begin_put(&kv, "b", "huge", 1, LEASE).await.unwrap();
        let huge = CommitInfo {
            user_metadata: vec![("m".into(), "x".repeat(200_000))],
            ..info("e", 0)
        };
        let err = commit_put(&kv, &p.generation, &huge, &Precondition::default(), 2)
            .await
            .unwrap_err();
        assert!(
            matches!(err, MetaError::Kv(KvError::TooLarge { what: "value", .. })),
            "{err}"
        );

        // A manifest larger than one transaction is split and reads back.
        let p = begin_put(&kv, "b", "big", 1, LEASE).await.unwrap();
        let recs: Vec<_> = (0..120_000).map(chunk).collect();
        let t = Instant::now();
        append_chunks(&kv, &p.generation, &recs, 1).await.unwrap();
        let append_elapsed = t.elapsed();
        commit_put(
            &kv,
            &p.generation,
            &info("big", 120_000),
            &Precondition::default(),
            2,
        )
        .await
        .unwrap();
        let t = Instant::now();
        let m = read_manifest(&kv, "b", "big", None).await.unwrap().unwrap();
        let read_elapsed = t.elapsed();
        assert_eq!(m.chunks.len(), 120_000);
        assert!(matches!(m.header.state, GenState::Committed));
        eprintln!(
            "local, relative only: append 120000 chunk records {append_elapsed:?}; read full manifest {read_elapsed:?}"
        );

        // Listing with delimiter.
        for k in ["d/1", "d/2", "x"] {
            put(&kv, "b", k, "e", 1, 1, &Precondition::default())
                .await
                .unwrap();
        }
        let l = list::list_objects(
            &kv,
            "b",
            &list::ListRequest {
                delimiter: Some("/".into()),
                max_keys: 100,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let names: Vec<_> = l.objects.iter().map(|o| o.key.as_str()).collect();
        assert!(names.contains(&"x") && names.contains(&"big"));
        assert_eq!(l.common_prefixes, ["d/"]);
    });
}

#[test]
fn commit_latency_sample() {
    let Some(kv) = open() else { return };
    run(async {
        bucket::create_bucket(&kv, "lat", Versioning::Disabled, 1)
            .await
            .unwrap();
        let n = 200u32;
        let mut begin_us = Vec::with_capacity(n as usize);
        let mut commit_us = Vec::with_capacity(n as usize);
        for i in 0..n {
            let key = format!("k{i}");
            let t = Instant::now();
            let p = begin_put(&kv, "lat", &key, 1, LEASE).await.unwrap();
            begin_us.push(t.elapsed().as_micros());
            append_chunks(&kv, &p.generation, &[chunk(0)], 1)
                .await
                .unwrap();
            let t = Instant::now();
            commit_put(
                &kv,
                &p.generation,
                &info("e", 1),
                &Precondition::default(),
                2,
            )
            .await
            .unwrap();
            commit_us.push(t.elapsed().as_micros());
        }
        begin_us.sort_unstable();
        commit_us.sort_unstable();
        let pct = |v: &[u128], p: usize| v[(v.len() * p / 100).min(v.len() - 1)];
        eprintln!(
            "local, relative only: begin_put p50={}us p99={}us; commit_put p50={}us p99={}us (n={n})",
            pct(&begin_us, 50),
            pct(&begin_us, 99),
            pct(&commit_us, 50),
            pct(&commit_us, 99)
        );
    });
}

/// R-110 cohort accounting: the GC snapshot (`gc::queue_counts`) reads the
/// retired queue and the pending index, each up to its cap, in one
/// transaction; its counts on a full queue, and its time next to the
/// paged backlog read the GC pass already makes (printed, not asserted).
#[test]
fn gc_snapshot_counts_and_cost_on_foundationdb() {
    let Some(kv) = open() else { return };
    run(async {
        let n = 10_000usize;
        let real = 256usize;
        // The head of the queue: 256 real writes aborted (retired at 0..255),
        // every other one after its chunk was appended.
        bucket::create_bucket(&kv, "snap", Versioning::Disabled, 1)
            .await
            .unwrap();
        for i in 0..real {
            let at = u64::try_from(i).unwrap();
            let g = begin_put(&kv, "snap", &format!("k{i}"), at, LEASE)
                .await
                .unwrap()
                .generation;
            if i % 2 == 0 {
                append_chunks(&kv, &g, &[chunk(0)], at).await.unwrap();
            }
            arca_lake_metadata::ops::object::abort_put(&kv, &g, at)
                .await
                .unwrap();
        }
        // The rest: bare queue and pending entries, later in the queue.
        for batch in 0..(n / 1000) {
            arca_lake_metadata::transact(&kv, (batch, real), |tx, env| {
                Box::pin(async move {
                    let (batch, real) = *env;
                    for i in 0..1000 {
                        let at = u64::try_from(1_000_000 + batch * 1000 + i).unwrap();
                        if batch * 1000 + i >= real {
                            tx.set(
                                &arca_lake_metadata::keys::retired(at, &new_gen_id()),
                                &1024u64.to_le_bytes(),
                            );
                        }
                        tx.set(&arca_lake_metadata::keys::pending(at, &new_gen_id()), &[]);
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
        let q = gc::queue_counts(&kv, n, 256).await.unwrap();
        assert_eq!((q.retired, q.pending, q.truncated), (n, n, false));
        // Of the 256 checked, the half with no chunk record.
        assert_eq!(q.retired_shardless, 128);
        let q = gc::queue_counts(&kv, n - 1, 256).await.unwrap();
        assert_eq!((q.retired, q.pending, q.truncated), (n - 1, n - 1, true));
        let mut snap_us = Vec::new();
        let mut paged_us = Vec::new();
        for _ in 0..20 {
            let t = Instant::now();
            gc::queue_counts(&kv, n, 256).await.unwrap();
            snap_us.push(t.elapsed().as_micros());
            let t = Instant::now();
            gc::backlog_bytes(&kv, 200_000).await.unwrap();
            paged_us.push(t.elapsed().as_micros());
        }
        snap_us.sort_unstable();
        paged_us.sort_unstable();
        let pct = |v: &[u128], p: usize| v[(v.len() * p / 100).min(v.len() - 1)];
        eprintln!(
            "local, relative only: gc snapshot ({n} retired + {n} pending, 256 checked) p50={}us max={}us; \
             paged backlog read ({n} retired) p50={}us max={}us",
            pct(&snap_us, 50),
            snap_us[snap_us.len() - 1],
            pct(&paged_us, 50),
            paged_us[paged_us.len() - 1]
        );
    });
}

#[test]
fn sparse_cleanup_rolls_back_a_late_redirect_on_foundationdb() {
    use arca_lake_metadata::{KvStore, keys};
    let Some(kv) = open() else { return };
    run(async {
        let bucket = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let uid = multipart::create_upload(&kv, "b", "k", &UploadInfo::default(), 1)
            .await
            .unwrap()
            .upload_id;
        let upload = |n| {
            let kv = &kv;
            async move {
                let p = multipart::begin_part(kv, "b", "k", &uid, n, 2, LEASE)
                    .await
                    .unwrap();
                append_chunks(kv, &p.generation, &[chunk(0)], 2)
                    .await
                    .unwrap();
                let info = PartInfo {
                    size: 5 << 20,
                    etag: format!("{n:032x}"),
                    checksum: None,
                    chunk_count: 1,
                };
                multipart::seal_part(kv, &p.generation, &info, 2)
                    .await
                    .unwrap();
                CompletePart {
                    part_number: n,
                    etag: info.etag,
                    checksum: None,
                }
            }
        };
        let mut parts: Vec<_> = stream::iter(1..=512)
            .map(upload)
            .buffered(16)
            .collect()
            .await;
        parts.retain(|p| p.part_number % 2 == 0);
        let done = multipart::complete(
            &kv,
            "b",
            "k",
            &uid,
            &CompleteRequest {
                parts: &parts,
                root: new_gen_id(),
                pre: &Precondition::default(),
                min_part_size: 5 << 20,
                etag: "sparse",
                expected_checksum: None,
                derive_checksum: &|_, _, _| None,
            },
            3,
        )
        .await
        .unwrap();
        assert_eq!(done.unlisted.len(), 256);
        let before = read_manifest(&kv, "b", "k", None).await.unwrap().unwrap();
        let last = keys::part(&uid, 512);
        let mut tx = kv.begin().await.unwrap();
        let saved = tx.get(&last).await.unwrap().unwrap();
        let other = tx.get(&keys::part(&uid, 2)).await.unwrap().unwrap();
        tx.set(&last, &other);
        tx.commit().await.unwrap();
        let discard = || multipart::discard_parts(&kv, bucket.id, "k", &uid, 512, 4);
        assert!(matches!(discard().await, Err(MetaError::Codec(_))));
        let mut tx = kv.begin().await.unwrap();
        assert_eq!(
            tx.get_range(&keys::parts_range(&uid), 513, false)
                .await
                .unwrap()
                .len(),
            512
        );
        tx.set(&last, &saved);
        tx.commit().await.unwrap();
        let started = Instant::now();
        assert_eq!(discard().await.unwrap(), 512);
        eprintln!("sparse cleanup 256/512: {:?}", started.elapsed());
        assert_eq!(discard().await.unwrap(), 0);
        let after = read_manifest(&kv, "b", "k", None).await.unwrap().unwrap();
        assert_eq!(after.parts, before.parts);
        check_history_between_root_steps(&kv, bucket.id, &done).await;
    });
}

async fn check_history_between_root_steps(kv: &FdbKv, bucket_id: u64, done: &multipart::Completed) {
    use arca_lake_metadata::{KvStore, keys, ops::object};
    let mut tx = kv.begin().await.unwrap();
    let mut rows = tx
        .get_range(&keys::versions_range(bucket_id, "k"), 2, false)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let (key, value) = rows.pop().unwrap();
    drop(tx);
    // Put the original behind four full 64-row history pages. Keep
    // actual committed versions and a live, unrelated current pointer.
    for now in 4..260 {
        let pending = begin_put(kv, "b", "k", now, LEASE).await.unwrap();
        commit_put(
            kv,
            &pending.generation,
            &info("empty", 0),
            &Precondition::default(),
            now,
        )
        .await
        .unwrap();
    }
    object::delete_version(kv, "b", "k", &done.version_id, 260)
        .await
        .unwrap();
    let history = keys::versions_range(bucket_id, "k");
    let current = keys::object_current(bucket_id, "k");
    let mut tx = kv.begin().await.unwrap();
    let versions = tx.get_range(&history, 257, false).await.unwrap();
    assert_eq!(versions.len(), 256);
    assert!(versions.last().unwrap().0 < key);
    let pointer = tx.get(&current).await.unwrap().unwrap();
    drop(tx);
    let step = |cutoff| multipart::finish_root_step_due(kv, &done.root, 128, cutoff);
    assert_eq!(step(259).await.unwrap(), None);
    let started = Instant::now();
    assert_eq!(step(260).await.unwrap(), Some((true, 128)));
    eprintln!("first 128 with 256 newer versions: {:?}", started.elapsed());
    let mut tx = kv.begin().await.unwrap();
    let range = keys::part_refs_range(&done.root);
    let remaining = tx.get_range(&range, 257, false).await.unwrap();
    assert_eq!(remaining.len(), 128);
    tx.set(&key, &value);
    tx.commit().await.unwrap();
    assert!(matches!(
        step(260).await,
        Err(MetaError::WrongGenerationState(..))
    ));
    let mut tx = kv.begin().await.unwrap();
    assert_eq!(tx.get_range(&range, 257, false).await.unwrap(), remaining);
    tx.clear(&key);
    tx.commit().await.unwrap();
    let started = Instant::now();
    assert_eq!(step(260).await.unwrap(), Some((true, 128)));
    eprintln!("last 128 with 256 newer versions: {:?}", started.elapsed());
    assert_eq!(step(260).await.unwrap(), Some((false, 0)));
    gc::finish(kv, &done.root).await.unwrap();
    assert_eq!(gc::collectable(kv, 260, 0, 513).await.unwrap().len(), 512);
    let mut tx = kv.begin().await.unwrap();
    assert_eq!(tx.get_range(&history, 257, false).await.unwrap(), versions);
    assert_eq!(tx.get(&current).await.unwrap().unwrap(), pointer);
}

/// RFC-007 §5.3: a 10 000-part upload completes in exactly one
/// FoundationDB transaction (the transaction size is bounded by the number
/// of parts, not by chunks or bytes), and finishing the retired root
/// retires every part in bounded steps (I-MP2).
#[test]
fn ten_thousand_part_complete_is_one_transaction_on_foundationdb() {
    use arca_lake_metadata::{KvStore, keys};
    let Some(kv) = open() else { return };
    run(async {
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        let key = "k".repeat(1024);
        let info = UploadInfo {
            checksum_algorithm: Some(ChecksumAlgorithm::Crc32c),
            checksum_type: Some(ChecksumType::Composite),
            ..Default::default()
        };
        let uid = multipart::create_upload(&kv, "b", &key, &info, 1)
            .await
            .unwrap()
            .upload_id;
        let started = Instant::now();
        // Parts are uploaded 32 at a time, as clients do; each part still
        // runs begin, append, seal in order. The recipes write only
        // per-generation and per-part keys, so the parts do not conflict.
        let upload = |n: u32| {
            let (kv, key, uid) = (&kv, &key, &uid);
            async move {
                let etag = format!("{n:032x}");
                let p = multipart::begin_part(kv, "b", key, uid, n, 2, LEASE)
                    .await
                    .unwrap();
                append_chunks(kv, &p.generation, &[chunk(0)], 2)
                    .await
                    .unwrap();
                multipart::seal_part(
                    kv,
                    &p.generation,
                    &PartInfo {
                        size: 5 << 20,
                        etag: etag.clone(),
                        checksum: Some(arca_lake_metadata::records::Checksum {
                            algorithm: ChecksumAlgorithm::Crc32c,
                            kind: ChecksumType::FullObject,
                            value: n.to_be_bytes().to_vec(),
                            parts: None,
                        }),
                        chunk_count: 1,
                    },
                    2,
                )
                .await
                .unwrap();
                CompletePart {
                    part_number: n,
                    etag,
                    checksum: None,
                }
            }
        };
        let mut parts: Vec<CompletePart> = stream::iter(1..=10_000u32)
            .map(upload)
            .buffer_unordered(32)
            .collect()
            .await;
        parts.sort_by_key(|p| p.part_number);
        eprintln!(
            "uploaded 10 000 parts (32 concurrent) in {:?}",
            started.elapsed()
        );
        let before = arca_lake_metadata::kv::transact_stats();
        let root = new_gen_id();
        let t = Instant::now();
        let done = multipart::complete(
            &kv,
            "b",
            &key,
            &uid,
            &CompleteRequest {
                parts: &parts,
                root,
                pre: &Precondition::default(),
                min_part_size: 5 << 20,
                etag: "composite-10000",
                expected_checksum: None,
                derive_checksum: &|_, kind, inputs| {
                    (kind == ChecksumType::Composite)
                        .then(|| inputs.iter().flat_map(|(_, v)| v.clone()).collect())
                },
            },
            3,
        )
        .await
        .unwrap();
        let after = arca_lake_metadata::kv::transact_stats();
        eprintln!("complete of 10 000 parts: {:?}", t.elapsed());
        assert_eq!(after.attempts - before.attempts, 1, "one transaction");
        assert_eq!(done.size, (5 << 20) * 10_000);
        let m = read_manifest(&kv, "b", &key, None).await.unwrap().unwrap();
        assert_eq!(m.parts.len(), 10_000);
        // Losing the last reference in a cleanup batch must roll back
        // earlier clears, even when the manifest spans multiple FDB pages.
        let reference = keys::part_ref(&root, 512);
        let mut tx = kv.begin().await.unwrap();
        let saved = tx.get(&reference).await.unwrap().unwrap();
        tx.clear(&reference);
        tx.commit().await.unwrap();
        assert!(matches!(
            multipart::discard_parts(&kv, 1, &key, &uid, 512, 4).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        for number in [1, 511, 512] {
            assert!(tx.get(&keys::part(&uid, number)).await.unwrap().is_some());
        }
        tx.set(&reference, &saved);
        tx.commit().await.unwrap();
        assert_eq!(
            read_manifest(&kv, "b", &key, None)
                .await
                .unwrap()
                .unwrap()
                .parts,
            m.parts
        );
        let mut discarded = 0;
        loop {
            let n = multipart::discard_parts(&kv, 1, &key, &uid, 512, 4)
                .await
                .unwrap();
            discarded += n;
            if n < 512 {
                break;
            }
        }
        assert_eq!(discarded, 10_000);
        delete_object(&kv, "b", &key, 5).await.unwrap();
        let t = Instant::now();
        let mut steps = 0;
        while multipart::finish_root_step(&kv, &root, 256, 6)
            .await
            .unwrap()
        {
            steps += 1;
        }
        gc::finish(&kv, &root).await.unwrap();
        eprintln!("root finish: {steps} steps in {:?}", t.elapsed());
        assert!(steps >= 39);
        assert_eq!(
            gc::collectable(&kv, 1_000, 0, 20_000).await.unwrap().len(),
            10_000
        );
    });
}

/// Phase 4.1 (ADR-0033): the batched shard attribution, whose reads the
/// FoundationDB backend issues at once (`get_many`, `get_first_many`),
/// answers as `attribute_shard` alone on random metadata, prefixes with
/// zero bytes included; the cases of `attribute_batch.rs`, from fixed
/// seeds.
#[test]
fn batched_attribution_agrees_with_one_shard_at_a_time_on_foundationdb() {
    use proptest::strategy::{Strategy, ValueTree};
    use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
    let Some(kv) = open() else { return };
    run(attribute::check_misplaced(&kv));
    let strategy = (
        proptest::collection::vec(attribute::generation(), 0..8),
        proptest::collection::vec((0..7u8, 0..4u32, 0..3u64), 0..4),
        proptest::collection::vec((0..7u8, 0..4u32, 1..3u64), 1..24),
    );
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &[41; 32]),
    );
    for case in 0..64 {
        let (gens, intents, queries) = strategy.new_tree(&mut runner).unwrap().current();
        run(kv.clear_range_blocking(&KeyRange::prefix(&foundationdb_tuple::pack(&("al",)))))
            .unwrap();
        run(attribute::load(&kv, &gens, &intents));
        if let Some(diff) = run(attribute::compare(&kv, &queries)) {
            panic!("case {case}: {diff}");
        }
    }
    // One batch at the size reconciliation uses.
    let queries: Vec<(u8, u32, u64)> = (0..512u32)
        .map(|i| ((i % 7) as u8, i % 4, u64::from(i % 2) + 1))
        .collect();
    assert_eq!(run(attribute::compare(&kv, &queries)), None);
}
