//! Read-through cache cases (RFC-006 §5.3–5.7), generic over the metadata
//! backend. Instantiate with [`crate::cache_suite!`].

#![allow(clippy::too_many_lines, clippy::missing_panics_doc)]

use std::time::Duration;

use arca_lake_common::chunk_id;
use arca_lake_metadata::ops::cache as meta_cache;
use arca_lake_metadata::{KvStore, Txn, keys};
use arca_lake_protocol::client::ShardRef;
use arca_lake_tiering::cache::{CacheTierConfig, evict_tier};
use bytes::Bytes;

use crate::s3::{self, PutOptions};
use crate::suite::Starter;
use crate::{CACHE_TIER, ClusterOptions, TestCluster, now_ms, random_bytes};

const BUCKET: &str = "cache";
/// Chunk size: small so that objects have several chunks cheaply.
const CHUNK: u64 = 256 << 10;
const CHUNK_USIZE: usize = 256 << 10;

fn options() -> ClusterOptions {
    ClusterOptions {
        groups: 1,
        cache_nodes: 2,
        ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
    }
}

async fn cluster<S: KvStore + 'static>(start: &impl Starter<S>) -> TestCluster<S> {
    let c = start(options()).await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    c
}

fn payload(chunks: u64, seed: u64) -> Bytes {
    Bytes::from(random_bytes(
        usize::try_from(chunks * CHUNK - 7).unwrap(),
        seed,
    ))
}

/// Shards on all running cache nodes.
fn cache_copies<S: KvStore + 'static>(
    c: &TestCluster<S>,
    groups: &[arca_lake_metadata::records::GroupRecord],
) -> usize {
    c.cache_node_indexes()
        .into_iter()
        .filter(|&i| c.node_running(i))
        .map(|i| {
            groups
                .iter()
                .filter(|g| g.is_cache())
                .map(|g| c.shard_count(i, g.id))
                .sum::<usize>()
        })
        .sum()
}

/// Waits for `n` cache population failures; on timeout the message carries
/// the gateway's cache and population-queue counters, so that a CI failure
/// tells a slow failure from a population that never ran or was skipped.
async fn wait_for_population_failures<S: KvStore + 'static>(
    c: &TestCluster<S>,
    n: u64,
    timeout: Duration,
) {
    let start = std::time::Instant::now();
    while c.backend.cache_stats().population_failures < n {
        assert!(
            start.elapsed() < timeout,
            "timed out waiting for population failures after {:?}: cache {:?} queue {:?}",
            start.elapsed(),
            c.backend.cache_stats(),
            c.backend.population_queue_stats()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let start = std::time::Instant::now();
    while !cond().await {
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// E2E case `miss_then_hit_serves_from_cache`.
pub async fn miss_then_hit_serves_from_cache<S: KvStore + 'static>(start: impl Starter<S>) {
    let c = cluster(&start).await;
    let data = payload(3, 1);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let durable_before = c.total_shards().await;

    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    let s = c.backend.cache_stats();
    assert_eq!((s.hits, s.misses), (0, 3), "{s:?}");
    c.wait_cached(BUCKET, "o", 3, Duration::from_secs(10)).await;
    let groups = c.groups().await;
    assert_eq!(
        cache_copies(&c, &groups),
        3,
        "one copy per chunk on the cache tier"
    );
    assert_eq!(
        c.total_shards().await,
        durable_before,
        "durable placement untouched"
    );
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        data.len() as u64
    );

    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    let s = c.backend.cache_stats();
    assert_eq!((s.hits, s.misses, s.fallbacks), (3, 3, 0), "{s:?}");
    for (_, p) in c.cache_placements(BUCKET, "o").await {
        assert_eq!(p.tier, CACHE_TIER);
        assert!(!p.pinned);
    }
    c.shutdown().await;
}

/// E2E case `partial_hits_and_range_gets`.
pub async fn partial_hits_and_range_gets<S: KvStore + 'static>(start: impl Starter<S>) {
    let c = cluster(&start).await;
    let data = payload(3, 2);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    // A range inside chunk 1 populates only chunk 1.
    let r = s3::get_range(&c.backend, BUCKET, "o", CHUNK + 10, CHUNK + 100)
        .await
        .unwrap();
    assert_eq!(&r[..], &data[(CHUNK_USIZE + 10)..=(CHUNK_USIZE + 100)]);
    let cold = c.backend.cache_stats();
    assert_eq!(cold.get_durable_bytes, CHUNK);
    assert_eq!(cold.get_streamed_bytes, 91);
    c.wait_cached(BUCKET, "o", 1, Duration::from_secs(10)).await;
    assert_eq!(c.cache_placements(BUCKET, "o").await[0].0, 1);

    // A full read: chunk 1 hits, chunks 0 and 2 miss and get populated.
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    let s = c.backend.cache_stats();
    assert_eq!((s.hits, s.misses), (1, 3), "{s:?}");
    assert_eq!(s.get_cache_bytes, CHUNK);
    assert_eq!(s.get_durable_bytes, data.len() as u64);
    c.wait_cached(BUCKET, "o", 3, Duration::from_secs(10)).await;

    // A range across chunks 1 and 2: two hits, byte-exact.
    let r = s3::get_range(&c.backend, BUCKET, "o", 2 * CHUNK - 5, 2 * CHUNK + 5)
        .await
        .unwrap();
    assert_eq!(&r[..], &data[(2 * CHUNK_USIZE - 5)..=(2 * CHUNK_USIZE + 5)]);
    let s = c.backend.cache_stats();
    assert_eq!(s.hits, 3, "{s:?}");
    assert_eq!(s.get_cache_bytes, data.len() as u64);
    assert_eq!(s.get_streamed_bytes, 91 + data.len() as u64 + 11);
    c.shutdown().await;
}

/// E2E case `concurrent_gets_populate_each_chunk_once`.
pub async fn concurrent_gets_populate_each_chunk_once<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let c = cluster(&start).await;
    let data = payload(2, 3);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let mut tasks = Vec::new();
    for _ in 0..12 {
        let backend = c.backend.clone();
        tasks.push(tokio::spawn(async move {
            s3::get(&backend, BUCKET, "o").await.unwrap().0
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), data);
    }
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    // Give in-flight populations time to finish, then check that every
    // chunk has exactly one copy and was recorded once.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let groups = c.groups().await;
    assert_eq!(cache_copies(&c, &groups), 2);
    let s = c.backend.cache_stats();
    assert_eq!(
        s.populated, 2,
        "stampede: each chunk populated once ({s:?})"
    );
    assert_eq!(c.cache_placements(BUCKET, "o").await.len(), 2);
    c.shutdown().await;
}

/// E2E case `population_failure_never_fails_the_get`.
pub async fn population_failure_never_fails_the_get<S: KvStore + 'static>(start: impl Starter<S>) {
    let mut c = cluster(&start).await;
    let data = payload(2, 4);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    for i in c.cache_node_indexes() {
        c.stop_node(i).await;
    }
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data, "served from durable placement");
    wait_for_population_failures(&c, 2, Duration::from_secs(10)).await;
    assert!(
        c.cache_placements(BUCKET, "o").await.is_empty(),
        "no record for a failed copy"
    );
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    c.shutdown().await;
}

/// E2E case `cache_node_failure_falls_back_and_invalidates`.
pub async fn cache_node_failure_falls_back_and_invalidates<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let mut c = cluster(&start).await;
    let data = payload(2, 5);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    for i in c.cache_node_indexes() {
        c.stop_node(i).await;
    }
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data, "records exist, copies unreachable: fallback");
    let s = c.backend.cache_stats();
    assert_eq!(s.fallbacks, 2, "{s:?}");
    wait_until("invalidation", Duration::from_secs(10), async || {
        c.cache_placements(BUCKET, "o").await.is_empty()
    })
    .await;
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        0
    );
    c.shutdown().await;
}

/// E2E case `overwrite_never_serves_a_stale_generation`.
pub async fn overwrite_never_serves_a_stale_generation<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let c = cluster(&start).await;
    let v1 = payload(2, 6);
    s3::put(&c.backend, BUCKET, "o", v1.clone(), &PutOptions::default())
        .await
        .unwrap();
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    let old_gen = c.manifest(BUCKET, "o").await.pointer.generation;

    let v2 = payload(2, 7);
    s3::put(&c.backend, BUCKET, "o", v2.clone(), &PutOptions::default())
        .await
        .unwrap();
    // Readers after the overwrite: v2 only, from durable (new generation
    // has no cache), then from cache once populated.
    for _ in 0..3 {
        let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
        assert_eq!(got, v2, "never the stale cached generation");
    }
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, v2);
    assert_eq!(
        meta_cache::placements_of(c.meta.as_ref(), &old_gen)
            .await
            .unwrap()
            .len(),
        2,
        "the old generation's cache records live until GC"
    );

    // GC of the displaced generation deletes its cache copies and usage.
    let r = c.gc(now_ms() + 120_000, 0).await;
    assert_eq!(r.collected, 1);
    assert_eq!(
        meta_cache::placements_of(c.meta.as_ref(), &old_gen)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        v2.len() as u64
    );
    let groups = c.groups().await;
    assert_eq!(cache_copies(&c, &groups), 2, "only v2's copies remain");
    c.shutdown().await;
}

/// E2E case `corrupt_cache_copy_falls_back_and_is_invalidated`.
pub async fn corrupt_cache_copy_falls_back_and_is_invalidated<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let c = cluster(&start).await;
    let data = payload(2, 8);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    let manifest = c.manifest(BUCKET, "o").await;
    let generation = manifest.pointer.generation;
    let (index, p) = &manifest.cache[0];
    let failed = u64::from(manifest.chunks[*index as usize].1.len);
    let node = c
        .groups()
        .await
        .into_iter()
        .find(|g| g.id == p.group_id)
        .and_then(|g| c.node_index(&g.members[0]))
        .unwrap();
    assert_eq!(
        c.corrupt_chunk_on_node(node, p.group_id, chunk_id(&generation, *index)),
        1
    );

    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data, "corrupt copy never served");
    let s = c.backend.cache_stats();
    assert_eq!(s.get_cache_bytes, data.len() as u64 - failed);
    assert_eq!(s.get_durable_bytes, data.len() as u64 + failed);
    assert_eq!((s.hits, s.fallbacks), (1, 1), "{s:?}");
    wait_until("invalidation", Duration::from_secs(10), async || {
        c.cache_placements(BUCKET, "o").await.len() == 1
    })
    .await;
    // The next read repopulates it.
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    c.shutdown().await;
}

/// E2E case `eviction_respects_watermarks_lru_and_pins`.
pub async fn eviction_respects_watermarks_lru_and_pins<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let c = cluster(&start).await;
    let mut objects = Vec::new();
    for i in 0..4u64 {
        let key = format!("o{i}");
        let data = payload(2, 10 + i);
        s3::put(
            &c.backend,
            BUCKET,
            &key,
            data.clone(),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        objects.push((key, data));
    }
    // Populate in order o0..o3 with distinct recency.
    for (key, _) in &objects {
        s3::get(&c.backend, BUCKET, key).await.unwrap();
        c.wait_cached(BUCKET, key, 2, Duration::from_secs(10)).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let total = objects.iter().map(|(_, d)| d.len() as u64).sum::<u64>();
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        total
    );
    c.backend.pin(BUCKET, "o0").await.unwrap();

    // Evict down to half: LRU order would drop o0, o1 first; o0 is pinned,
    // so o1 and o2 go.
    let cfg = CacheTierConfig {
        capacity_bytes: total,
        high_watermark: 0.6,
        low_watermark: 0.5,
        ..ClusterOptions::default_cache()
    };
    let map = c.backend.map();
    let addr_of = |node_id: u64| map.node_addr(node_id).map(str::to_string);
    let r = evict_tier(c.meta.as_ref(), &c.clients, &cfg, &map.groups, &addr_of)
        .await
        .unwrap();
    assert_eq!(r.evicted, 4, "{r:?}");
    assert!(r.skipped_pinned >= 2, "{r:?}");
    assert!(!r.over_watermark);
    assert!(r.usage_after <= cfg.low_bytes());
    assert_eq!(
        c.cache_placements(BUCKET, "o0").await.len(),
        2,
        "pinned stays"
    );
    assert_eq!(c.cache_placements(BUCKET, "o1").await.len(), 0);
    assert_eq!(c.cache_placements(BUCKET, "o2").await.len(), 0);
    assert_eq!(
        c.cache_placements(BUCKET, "o3").await.len(),
        2,
        "most recent stays"
    );
    let groups = c.groups().await;
    assert_eq!(cache_copies(&c, &groups), 4, "evicted copies deleted");
    for (key, data) in &objects {
        assert_eq!(&s3::get(&c.backend, BUCKET, key).await.unwrap().0, data);
    }
    // Those reads repopulated o1 and o2 through the read-through path.
    c.wait_cached(BUCKET, "o1", 2, Duration::from_secs(10))
        .await;
    c.wait_cached(BUCKET, "o2", 2, Duration::from_secs(10))
        .await;

    // Everything pinned: eviction cannot reach the target and says so.
    for key in ["o1", "o2", "o3"] {
        c.backend.pin(BUCKET, key).await.unwrap();
    }
    let r = evict_tier(
        c.meta.as_ref(),
        &c.clients,
        &CacheTierConfig {
            high_watermark: 0.1,
            low_watermark: 0.0,
            ..cfg.clone()
        },
        &map.groups,
        &addr_of,
    )
    .await
    .unwrap();
    assert_eq!(r.evicted, 0);
    assert!(r.over_watermark, "{r:?}");
    for key in ["o0", "o1", "o2", "o3"] {
        c.backend.unpin(BUCKET, key).await.unwrap();
    }
    let r = evict_tier(
        c.meta.as_ref(),
        &c.clients,
        &CacheTierConfig {
            high_watermark: 0.1,
            low_watermark: 0.0,
            ..cfg
        },
        &map.groups,
        &addr_of,
    )
    .await
    .unwrap();
    assert_eq!(r.usage_after, 0);
    assert!(!r.over_watermark);
    c.shutdown().await;
}

/// E2E case `admission_rejects_over_capacity_and_large_chunks`.
pub async fn admission_rejects_over_capacity_and_large_chunks<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let c = start(ClusterOptions {
        // One population at a time: the capacity check is a snapshot read
        // (RFC-006 §5.4), so up to `max_populations_in_flight` copies may
        // be admitted past the limit; serializing them makes the refusal
        // deterministic here.
        cache: Some(CacheTierConfig {
            capacity_bytes: 3 * CHUNK,
            high_watermark: 1.0,
            low_watermark: 0.5,
            max_cacheable_bytes: 0,
            admit_after_misses: 2,
            max_populations_in_flight: 1,
            ..ClusterOptions::default_cache()
        }),
        ..options()
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let data = payload(2, 20);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    // First miss is not admitted (threshold 2), second is.
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(c.cache_placements(BUCKET, "o").await.len(), 0);
    // With one population in flight a GET populates at most one chunk
    // (the other miss is skipped), so read until both are cached.
    wait_until("o cached", Duration::from_secs(10), async || {
        s3::get(&c.backend, BUCKET, "o").await.unwrap();
        c.cache_placements(BUCKET, "o").await.len() >= 2
    })
    .await;

    // A second object would exceed the capacity: rejected, GET still fine.
    let big = payload(2, 21);
    s3::put(
        &c.backend,
        BUCKET,
        "big",
        big.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    wait_until("rejections", Duration::from_secs(10), async || {
        assert_eq!(s3::get(&c.backend, BUCKET, "big").await.unwrap().0, big);
        c.backend.cache_stats().admissions_rejected >= 1
    })
    .await;
    assert!(
        c.cache_placements(BUCKET, "big").await.len() < 2,
        "not fully admitted"
    );
    assert!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap()
            <= 3 * CHUNK
    );
    c.shutdown().await;
}

/// Retained prefetch verifies the old bytes, never the replacement key.
pub async fn prefetch_retained_version<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };
    use s3s::{S3, dto::GetObjectInput};

    let mut c = cluster(&start).await;
    bucket::set_versioning(c.meta.as_ref(), BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let key = "train";
    let old = payload(2, 131);
    s3::put(&c.backend, BUCKET, key, old.clone(), &PutOptions::default())
        .await
        .unwrap();
    let pointer = c.manifest(BUCKET, key).await.pointer;
    let version = pointer.version_id;
    let size = old.len() as u64;
    let dataset::Lookup::Object(plan) = dataset::resolve(c.meta.as_ref(), BUCKET, key, &version)
        .await
        .unwrap()
    else {
        panic!("expected a retained version");
    };
    s3::put(
        &c.backend,
        BUCKET,
        key,
        payload(1, 132),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    for invalid in ["null", "00000000000000000000000000000000"] {
        assert!(
            c.backend
                .prefetch_version(BUCKET, key, invalid, 2, size)
                .await
                .is_err()
        );
    }
    for (chunks, bytes) in [(1, size), (2, size - 1)] {
        assert!(
            c.backend
                .prefetch_version(BUCKET, key, &version, chunks, bytes)
                .await
                .is_err()
        );
        assert_eq!(
            meta_cache::placements_of(c.meta.as_ref(), &pointer.generation)
                .await
                .unwrap()
                .len(),
            0
        );
    }
    // Submit the plan made before the overwrite, then repeat by version ID.
    assert_eq!(
        c.backend.prefetch_retained(&plan, 2, size).await.unwrap(),
        2
    );
    assert_eq!(
        c.backend
            .prefetch_version(BUCKET, key, &version, 2, size)
            .await
            .unwrap(),
        2
    );
    assert_eq!(c.cache_placements(BUCKET, key).await.len(), 0);
    let out = c
        .backend
        .get_object(s3::request(GetObjectInput {
            bucket: BUCKET.into(),
            key: key.into(),
            version_id: Some(version.clone()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output;
    assert_eq!(s3::collect(out.body).await.unwrap(), old);
    assert_eq!(c.backend.cache_stats().hits, 2);
    // Recorded placements alone cannot establish readiness. A regular
    // GET could fall back to durable storage, but verification must fail.
    for i in c.cache_node_indexes() {
        c.stop_node(i).await;
    }
    assert!(
        c.backend
            .prefetch_version(BUCKET, key, &version, 2, size)
            .await
            .is_err()
    );
    c.shutdown().await;
}

/// A lost binding cannot redirect old staging work to the new current version.
pub async fn prefetch_deleted_plan<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };
    use s3s::{S3, dto::DeleteObjectInput};

    let c = cluster(&start).await;
    bucket::set_versioning(c.meta.as_ref(), BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let key = "expired";
    s3::put(
        &c.backend,
        BUCKET,
        key,
        payload(1, 52),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let version = c.manifest(BUCKET, key).await.pointer.version_id;
    let dataset::Lookup::Object(plan) = dataset::resolve(c.meta.as_ref(), BUCKET, key, &version)
        .await
        .unwrap()
    else {
        panic!("expected a retained version");
    };
    s3::put(
        &c.backend,
        BUCKET,
        key,
        payload(1, 53),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    c.backend
        .delete_object(s3::request(DeleteObjectInput {
            bucket: BUCKET.into(),
            key: key.into(),
            version_id: Some(version.clone()),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert!(c.backend.prefetch_retained(&plan, 1, CHUNK).await.is_err());
    assert!(
        c.backend
            .prefetch_version(BUCKET, key, &version, 1, CHUNK)
            .await
            .is_err()
    );
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        0
    );
    assert_eq!(c.backend.prefetch(BUCKET, key).await.unwrap(), 1);
    c.shutdown().await;
}

/// A staging cursor earns progress only on complete, verified inputs.
pub async fn staging_recheck_and_retry<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingBatch, StagingMode};
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };

    let c = cluster(&start).await;
    let store = c.meta.as_ref();
    bucket::set_versioning(store, BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let mut bindings = Vec::new();
    for (key, count) in [("first", 1), ("second", 2)] {
        s3::put(
            &c.backend,
            BUCKET,
            key,
            payload(count, count),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        let version = c.manifest(BUCKET, key).await.pointer.version_id;
        let dataset::Lookup::Object(binding) = dataset::resolve(store, BUCKET, key, &version)
            .await
            .unwrap()
        else {
            panic!("missing retained input");
        };
        bindings.push(binding);
    }
    let inputs = [bindings[0].as_ref(), bindings[1].as_ref()];
    let size = 3 * CHUNK - 14;
    for (chunks, bytes) in [(2, size), (3, size - 1)] {
        assert!(
            StagingBatch::new(&c.backend, &inputs, chunks, bytes, StagingMode::Fill)
                .await
                .is_err()
        );
    }
    assert!(
        StagingBatch::new(&c.backend, &[inputs[0]; 2], 3, size, StagingMode::Fill)
            .await
            .is_err()
    );
    assert_eq!(meta_cache::usage(store, CACHE_TIER).await.unwrap(), 0);
    c.backend.pin(BUCKET, "first").await.unwrap();
    let mut batch = StagingBatch::new(&c.backend, &inputs, 3, size, StagingMode::Fill)
        .await
        .unwrap();
    assert!(batch.advance().await.unwrap());
    assert_eq!(batch.progress().checked, 1);
    assert_eq!(batch.progress().bytes, CHUNK - 7);
    assert!(batch.advance().await.unwrap());
    let completed = batch.progress();
    assert_eq!(
        (completed.checked, completed.chunks, completed.bytes),
        (2, 3, size)
    );
    assert!(completed.last_checked_ms.is_some());
    assert_eq!(completed.inserted_bytes, 2 * CHUNK - 7);
    assert!(!batch.advance().await.unwrap());
    assert_eq!(batch.progress(), completed);

    let owner = inputs[1].version().generation;
    let (placement, tokens) = meta_cache::remove_with_tokens(store, &owner, 1)
        .await
        .unwrap()
        .unwrap();
    batch.restart(StagingMode::Verify).await.unwrap();
    assert_eq!(batch.progress().last_checked_ms, None);
    assert!(batch.advance().await.unwrap());
    let prefix = batch.progress();
    assert!(batch.advance().await.is_err());
    assert_eq!(batch.progress(), prefix);
    assert!(meta_cache::get(store, &owner, 1).await.unwrap().is_none());
    // Restore only the hidden placement. Verification itself must not refill.
    meta_cache::insert_with_tokens(store, &owner, 1, &placement, &tokens, u64::MAX)
        .await
        .unwrap();
    assert!(batch.advance().await.unwrap());
    assert_eq!(batch.progress().bytes, size);
    assert!(!batch.advance().await.unwrap());
    drop(batch);
    assert!(
        meta_cache::get(store, &inputs[0].version().generation, 0)
            .await
            .unwrap()
            .unwrap()
            .pinned
    );
    assert!(
        !meta_cache::get(store, &owner, 1)
            .await
            .unwrap()
            .unwrap()
            .pinned
    );
    c.shutdown().await;
}

async fn retained_inputs<S: KvStore + 'static>(
    c: &TestCluster<S>,
) -> Vec<arca_lake_metadata::ops::dataset::Retained> {
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };

    let store = c.meta.as_ref();
    bucket::set_versioning(store, BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let mut versions = Vec::new();
    // Same key, three generations: only an exact version match may share.
    for seed in 1..=3 {
        s3::put(
            &c.backend,
            BUCKET,
            "input",
            payload(1, seed),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        let version = c.manifest(BUCKET, "input").await.pointer.version_id;
        let dataset::Lookup::Object(binding) = dataset::resolve(store, BUCKET, "input", &version)
            .await
            .unwrap()
        else {
            panic!("missing retained input");
        };
        versions.push(*binding);
    }
    versions
}

/// A full physical cache must not truncate an admitted logical scan.
pub async fn staging_reader_capacity_fallback<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    use s3s::{S3, dto::GetObjectInput};

    let bytes = CHUNK - 7;
    let c = start(ClusterOptions {
        cache: Some(CacheTierConfig {
            capacity_bytes: 2 * bytes,
            ..ClusterOptions::default_cache()
        }),
        ..options()
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let versions = retained_inputs(&c).await;
    let inputs: Vec<_> = versions.iter().collect();
    let pool = StagingPool::new(&c.backend, 1, 3, 3 * bytes);
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(0, 2, 2 * bytes);
    // Version 2 is the last read, but has original batch index 1.
    assert!(reader.reshuffle(1, &[0, 2, 1]).unwrap());
    let get = async |index: usize| {
        let response = c
            .backend
            .get_object(s3::request(GetObjectInput {
                bucket: BUCKET.into(),
                key: "input".into(),
                version_id: Some(inputs[index].version().version_id.clone()),
                ..Default::default()
            }))
            .await
            .unwrap()
            .output;
        assert_eq!(
            s3::collect(response.body).await.unwrap(),
            payload(1, index as u64 + 1)
        );
    };
    let (tx, rx) = tokio::sync::watch::channel(0);
    let foreground = async {
        get(0).await;
        wait_until("first read-through", Duration::from_secs(10), async || {
            c.backend.cache_stats().populated == 1
        })
        .await;
        tx.send(1).unwrap();
        // Force a deterministic interleaving: fill one slot and reject the next.
        tokio::time::timeout(Duration::from_secs(10), tx.closed())
            .await
            .unwrap();
        assert_eq!(pool.usage(), StagingUsage::default());
        assert_eq!(
            meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
                .await
                .unwrap(),
            2 * bytes
        );
        let before = c.backend.cache_stats();
        get(2).await;
        assert!(tx.send(2).is_err());
        get(1).await;
        let after = c.backend.cache_stats();
        assert_eq!(after.hits - before.hits, 1);
        assert_eq!(after.misses - before.misses, 1);
    };
    let ((), report) = tokio::join!(foreground, reader.follow_after_first_report(rx, 3));
    assert_eq!(
        report.error.unwrap().message(),
        Some("cache admission rejected: over capacity")
    );
    assert_eq!(report.failed_index, Some(1));
    assert_eq!(report.consumed, 1);
    assert_eq!(report.stats.abandoned_bytes, u128::from(bytes));
    assert_eq!(report.stats.pending_bytes, 0);
    assert_eq!(report.stats.acknowledged_bytes, 0);
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        2 * bytes
    );
    c.shutdown().await;
}

/// A foreground acknowledgement arrives while the next speculative
/// source read is in flight and is followed by a capacity refusal.
pub async fn staging_reader_late_prefix<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    use arca_lake_protocol::client::{FaultAction, Rpc};
    use std::sync::Arc;
    use tokio::sync::{Notify, Semaphore, watch};

    let bytes = CHUNK - 7;
    let c = start(ClusterOptions {
        cache: Some(CacheTierConfig {
            capacity_bytes: bytes,
            ..ClusterOptions::default_cache()
        }),
        ..options()
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let versions = retained_inputs(&c).await;
    let inputs: Vec<_> = versions.iter().collect();
    let pool = StagingPool::new(&c.backend, 1, 3, 3 * bytes);
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(0, 2, 2 * bytes);
    assert!(reader.reshuffle(1, &[0, 2, 1]).unwrap());
    let last = chunk_id(&inputs[1].version().generation, 0);
    let blocked = Arc::new(Notify::new());
    let permits = Arc::new(Semaphore::new(0));
    let signal = blocked.clone();
    let held = permits.clone();
    c.backend
        .node_clients()
        .set_fault_hook(Some(Arc::new(move |ctx| {
            if ctx.rpc == Rpc::GetShard && ctx.shard.is_some_and(|s| s.chunk_id == last) {
                signal.notify_one();
                return FaultAction::Hold(held.clone());
            }
            FaultAction::None
        })));
    let (tx, rx) = watch::channel(1);
    let foreground = async {
        blocked.notified().await;
        let hits = c.backend.cache_stats().hits;
        // The second position is the current version, already verified.
        assert_eq!(
            s3::get(&c.backend, BUCKET, "input").await.unwrap().0,
            payload(1, 3)
        );
        assert_eq!(c.backend.cache_stats().hits, hits + 1);
        tx.send(2).unwrap();
        permits.add_permits(3);
    };
    let ((), report) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(foreground, reader.follow_after_first_report(rx, 3))
    })
    .await
    .unwrap();
    c.backend.node_clients().set_fault_hook(None);
    assert_eq!(
        report.error.unwrap().message(),
        Some("cache admission rejected: over capacity")
    );
    assert_eq!(report.failed_index, Some(1));
    assert_eq!(report.consumed, 2);
    assert_eq!(report.stats.acknowledged_bytes, u128::from(bytes));
    assert_eq!(report.stats.abandoned_bytes, 0);
    assert_eq!(report.stats.pending_bytes, 0);
    assert_eq!(pool.usage(), StagingUsage::default());
    c.shutdown().await;
}

/// Two readers retry the same missing generation after a shared capacity refusal.
pub async fn staging_shared_reader_recovery<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    use s3s::{S3, dto::GetObjectInput};

    let bytes = CHUNK - 7;
    let cfg = CacheTierConfig {
        capacity_bytes: 2 * bytes,
        high_watermark: 0.8,
        low_watermark: 0.5,
        ..ClusterOptions::default_cache()
    };
    let c = start(ClusterOptions {
        cache: Some(cfg.clone()),
        ..options()
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    let versions = retained_inputs(&c).await;
    let inputs: Vec<_> = versions.iter().collect();
    let store = c.meta.as_ref();
    let groups = c.groups().await;
    c.backend.pin(BUCKET, "input").await.unwrap();
    c.backend
        .prefetch_retained(inputs[0], 1, bytes)
        .await
        .unwrap();
    let pool = StagingPool::new(&c.backend, 2, 3, 3 * bytes);
    let admit = async || {
        pool.admit(&inputs, StagingMode::Fill)
            .await
            .unwrap()
            .reader(1, 1, bytes)
    };
    let (mut first, mut second) = tokio::join!(admit(), admit());
    let shared = StagingUsage {
        jobs: 2,
        generations: 3,
        chunks: 3,
        bytes: 3 * bytes,
    };
    assert_eq!(pool.usage(), shared);
    let (a, b) = tokio::join!(first.advance(1, 1), second.advance(1, 1));
    for result in [a, b] {
        assert_eq!(
            result.unwrap_err().message(),
            Some("cache admission rejected: over capacity")
        );
    }
    drop(first);
    assert_eq!(pool.usage(), StagingUsage { jobs: 1, ..shared });
    let mut replacement = admit().await;
    assert_eq!(pool.usage(), shared);
    let map = c.backend.map();
    let addr = |id| map.node_addr(id).map(str::to_string);
    let evict = async || {
        evict_tier(store, &c.clients, &cfg, &map.groups, &addr)
            .await
            .unwrap()
    };
    let report = evict().await;
    assert_eq!(report.evicted, 1);
    assert_eq!(report.usage_after, bytes);
    assert_eq!(cache_copies(&c, &groups), 1);
    let (a, b) = tokio::join!(second.advance(1, 1), replacement.advance(1, 1));
    assert_eq!(a.unwrap(), Some(1));
    assert_eq!(b.unwrap(), Some(1));
    assert_eq!(
        second.stats().pending_bytes + replacement.stats().pending_bytes,
        bytes
    );
    assert_eq!(
        meta_cache::usage(store, CACHE_TIER).await.unwrap(),
        2 * bytes
    );
    let hits = c.backend.cache_stats().hits;
    for reader in [&mut second, &mut replacement] {
        let response = c
            .backend
            .get_object(s3::request(GetObjectInput {
                bucket: BUCKET.into(),
                key: "input".into(),
                version_id: Some(inputs[1].version().version_id.clone()),
                ..Default::default()
            }))
            .await
            .unwrap()
            .output;
        assert_eq!(s3::collect(response.body).await.unwrap(), payload(1, 2));
        assert!(reader.acknowledge(1, 2).unwrap());
    }
    assert_eq!(c.backend.cache_stats().hits - hits, 2);
    // A completed pass is not a residency flag. Keep both handles and
    // the same generation gate alive across eviction and a new epoch.
    assert_eq!(evict().await.evicted, 1);
    for reader in [&mut second, &mut replacement] {
        assert!(reader.reshuffle(2, &[1, 0, 2]).unwrap());
    }
    let (a, b) = tokio::join!(second.advance(2, 0), replacement.advance(2, 0));
    assert_eq!(a.unwrap(), Some(1));
    assert_eq!(b.unwrap(), Some(1));
    assert_eq!(
        second.stats().pending_bytes + replacement.stats().pending_bytes,
        bytes
    );
    assert!(second.acknowledge(2, 1).unwrap());
    assert!(replacement.acknowledge(2, 1).unwrap());
    let left = second.finish();
    assert_eq!(pool.usage(), StagingUsage { jobs: 1, ..shared });
    let right = replacement.finish();
    assert_eq!(
        left.acknowledged_bytes + right.acknowledged_bytes,
        2 * u128::from(bytes)
    );
    assert_eq!(pool.usage(), StagingUsage::default());
    let report = evict().await;
    assert_eq!(report.delete_failures, 0);
    assert_eq!(report.evicted, 1);
    assert_eq!(cache_copies(&c, &groups), 1);
    assert!(
        meta_cache::get(store, &inputs[2].version().generation, 0)
            .await
            .unwrap()
            .unwrap()
            .pinned
    );
    c.shutdown().await;
}

/// Lookahead must not expand on duplicate or stale consumption notices.
pub async fn staging_reader_window<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    use s3s::{S3, dto::GetObjectInput};

    let c = cluster(&start).await;
    let versions = retained_inputs(&c).await;
    let inputs: Vec<_> = versions.iter().collect();
    let bytes = CHUNK - 7;
    let pool = StagingPool::new(&c.backend, 1, 3, 3 * bytes);
    // A one-input scan needs no speculative I/O. Poll once before and
    // after the first notification while keeping the channel open.
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let (tx, rx) = tokio::sync::watch::channel(0);
    let mut scan = Box::pin(batch.reader(0, 2, 2 * bytes).follow_after_first(rx, 1));
    assert!(futures::poll!(&mut scan).is_pending());
    tx.send(1).unwrap();
    assert!(futures::poll!(&mut scan).is_pending());
    drop(tx);
    assert_eq!(
        scan.await.unwrap(),
        arca_lake_gateway::cluster::ReaderStats::default()
    );
    assert_eq!(pool.usage(), StagingUsage::default());
    for (prefix, end) in [(0, 4), (3, 2)] {
        let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(prefix);
        let report = batch
            .reader(0, 2, 2 * bytes)
            .follow_after_first_report(rx, end)
            .await;
        assert!(report.error.is_some());
        assert_eq!(report.failed_index, None);
        assert_eq!(report.consumed, 0);
        assert_eq!(
            report.stats,
            arca_lake_gateway::cluster::ReaderStats::default()
        );
        assert_eq!(pool.usage(), StagingUsage::default());
    }
    let verify = pool.admit(&inputs, StagingMode::Verify).await.unwrap();
    let mut cold = verify.reader(0, 2, 2 * bytes);
    assert!(cold.advance(0, 0).await.is_err());
    assert_eq!(cold.ahead_bytes(), 0);
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        0
    );
    c.backend
        .prefetch_retained(inputs[0], 1, bytes)
        .await
        .unwrap();
    assert_eq!(cold.advance(0, 0).await.unwrap(), Some(0));
    assert_eq!(cold.stats().pending_bytes, 0);
    drop(cold);
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(1, 2, bytes);
    assert_eq!(reader.advance(1, 0).await.unwrap(), Some(0));
    assert_eq!(reader.advance(1, 0).await.unwrap(), None);
    assert_eq!(reader.stats().pending_bytes, 0);
    assert_eq!(reader.ahead_bytes(), bytes);
    assert!(reader.reshuffle(2, &[1, 1, 0]).is_err());
    assert_eq!(reader.ahead_bytes(), bytes);
    assert!(reader.reshuffle(2, &[2, 1, 0]).unwrap());
    assert_eq!(reader.ahead_bytes(), 0);
    assert!(!reader.reshuffle(1, &[0, 1, 2]).unwrap());
    assert_eq!(reader.advance(1, 1).await.unwrap(), None);
    assert_eq!(reader.advance(2, 0).await.unwrap(), Some(2));
    assert_eq!(reader.stats().pending_bytes, bytes);
    assert!(!reader.acknowledge(1, 1).unwrap());
    assert!(reader.acknowledge(2, 4).is_err());
    assert_eq!(reader.stats().pending_bytes, bytes);
    assert!(reader.advance(2, 4).await.is_err());
    assert!(reader.reshuffle(3, &[2, 1, 0]).unwrap());
    assert_eq!(reader.stats().abandoned_bytes, u128::from(bytes));
    assert_eq!(reader.stats().pending_bytes, 0);
    assert_eq!(reader.advance(3, 0).await.unwrap(), Some(2));
    assert_eq!(reader.stats().pending_bytes, 0);
    assert_eq!(reader.advance(3, 2).await.unwrap(), Some(0));
    assert_eq!(reader.advance(3, 1).await.unwrap(), None);
    assert_eq!(reader.advance(3, 3).await.unwrap(), None);
    assert_eq!(reader.stats().acknowledged_bytes, 0);
    assert_eq!(reader.stats().abandoned_bytes, u128::from(bytes));
    assert_eq!(reader.ahead_bytes(), 0);
    drop(reader);
    assert_eq!(pool.usage(), StagingUsage::default());

    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(3, 1, 3 * bytes);
    assert_eq!(reader.advance(3, 0).await.unwrap(), Some(0));
    assert_eq!(reader.advance(3, 0).await.unwrap(), None);
    assert!(reader.acknowledge(3, 1).unwrap());
    assert_eq!(reader.ahead_bytes(), 0);
    assert_eq!(reader.finish().pending_bytes, 0);
    // Closed before the first poll: coalesce notices and account the
    // final prefix without fetching another version.
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(4, 3, 3 * bytes);
    assert!(reader.reshuffle(5, &[2, 0, 1]).unwrap());
    assert_eq!(reader.advance(5, 0).await.unwrap(), Some(2));
    let (tx, rx) = tokio::sync::watch::channel(0);
    tx.send(1).unwrap();
    tx.send(2).unwrap();
    drop(tx);
    assert_eq!(reader.follow(rx).await.unwrap().pending_bytes, 0);
    assert_eq!(pool.usage(), StagingUsage::default());
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let (tx, rx) = tokio::sync::watch::channel(4);
    assert!(batch.reader(6, 1, bytes).follow(rx).await.is_err());
    assert!(tx.is_closed());
    assert_eq!(pool.usage(), StagingUsage::default());
    // A valid consumption hint reaches an uncached version. Verification
    // fails and closes the channel, but the pinned foreground GET continues.
    let batch = pool.admit(&inputs, StagingMode::Verify).await.unwrap();
    let (tx, rx) = tokio::sync::watch::channel(0);
    let foreground = async {
        tx.send(1).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), tx.closed())
            .await
            .unwrap();
        assert_eq!(pool.usage(), StagingUsage::default());
    };
    let ((), result) = tokio::join!(
        foreground,
        batch.reader(7, 1, bytes).follow_after_first(rx, 3)
    );
    assert!(result.is_err());
    // The skipped version was never populated. GET still reads that version.
    let skipped = inputs[1].version();
    assert!(
        meta_cache::get(c.meta.as_ref(), &skipped.generation, 0)
            .await
            .unwrap()
            .is_none()
    );
    let out = c
        .backend
        .get_object(s3::request(GetObjectInput {
            bucket: BUCKET.into(),
            key: "input".into(),
            version_id: Some(skipped.version_id.clone()),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output;
    assert_eq!(s3::collect(out.body).await.unwrap(), payload(1, 2));
    assert!(tx.send(2).is_err());
    let batch = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(4, 2, 2 * bytes);
    assert_eq!(reader.advance(4, 0).await.unwrap(), Some(0));
    assert_eq!(reader.advance(4, 0).await.unwrap(), Some(1));
    assert_eq!(reader.ahead_bytes(), 2 * bytes);
    assert_eq!(reader.advance(4, 1).await.unwrap(), Some(2));
    assert_eq!(reader.ahead_bytes(), 2 * bytes);
    assert_eq!(reader.advance(4, 2).await.unwrap(), None);
    assert_eq!(reader.ahead_bytes(), bytes);
    drop(reader);
    c.shutdown().await;
}

/// A shared generation remains charged until its last owner leaves.
pub async fn staging_pool_overlapping_jobs<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    let c = cluster(&start).await;
    let versions = retained_inputs(&c).await;
    let (a, b, d) = (&versions[0], &versions[1], &versions[2]);
    let bytes = CHUNK - 7;
    let pool = StagingPool::new(&c.backend, 3, 2, 2 * bytes);
    let first = pool.admit(&[a, b], StagingMode::Fill).await.unwrap();
    let mut second = pool.admit(&[b], StagingMode::Fill).await.unwrap();
    let shared = StagingUsage {
        jobs: 2,
        generations: 2,
        chunks: 2,
        bytes: 2 * bytes,
    };
    assert_eq!(pool.usage(), shared);
    // Failed admission must not leak an extra reference to b.
    assert!(pool.admit(&[b, d], StagingMode::Fill).await.is_err());
    assert_eq!(pool.usage(), shared);
    drop(first);
    assert_eq!(
        pool.usage(),
        StagingUsage {
            jobs: 1,
            generations: 1,
            chunks: 1,
            bytes
        }
    );
    assert!(second.advance().await.unwrap());
    let left = [a];
    let right = [d];
    let (one, two) = tokio::join!(
        pool.admit(&left, StagingMode::Fill),
        pool.admit(&right, StagingMode::Fill)
    );
    assert_ne!(one.is_ok(), two.is_ok());
    assert_eq!(pool.usage(), shared);
    drop((one, two));
    drop(second);
    assert_eq!(pool.usage(), StagingUsage::default());
    // Logical release must not remove a copy needed by a later job.
    let mut again = pool.admit(&[b], StagingMode::Verify).await.unwrap();
    assert!(again.advance().await.unwrap());
    drop(again);
    let capped = StagingPool::new(&c.backend, 1, 2, 2 * bytes);
    let only = capped.admit(&[b], StagingMode::Verify).await.unwrap();
    assert!(capped.admit(&[b], StagingMode::Verify).await.is_err());
    drop(only);
    assert_eq!(capped.usage(), StagingUsage::default());
    // A cold version and a shared warm version occupy two window slots
    // but only one insert belongs to this reader.
    let batch = capped.admit(&[a, b], StagingMode::Fill).await.unwrap();
    let mut reader = batch.reader(1, 2, 2 * bytes);
    assert_eq!(reader.advance(1, 0).await.unwrap(), Some(0));
    assert_eq!(reader.advance(1, 0).await.unwrap(), Some(1));
    assert_eq!(reader.ahead_bytes(), 2 * bytes);
    assert_eq!(reader.stats().pending_bytes, bytes);
    assert_eq!(reader.advance(1, 1).await.unwrap(), None);
    assert_eq!(reader.stats().acknowledged_bytes, u128::from(bytes));
    assert_eq!(reader.stats().pending_bytes, 0);
    assert!(reader.reshuffle(2, &[1, 0]).unwrap());
    assert_eq!(reader.stats().abandoned_bytes, 0);
    drop(reader);
    assert_eq!(capped.usage(), StagingUsage::default());
    check_fill_restart(&c, [a, d, b], bytes).await;
    c.shutdown().await;
}

async fn check_fill_restart<S: KvStore + 'static>(
    c: &TestCluster<S>,
    inputs: [&arca_lake_metadata::ops::dataset::Retained; 3],
    bytes: u64,
) {
    use arca_lake_gateway::cluster::{StagingFailure, StagingMode, StagingPool, StagingUsage};
    let pool = StagingPool::new(&c.backend, 1, 3, 3 * bytes);
    let mut batch = pool.admit(&inputs, StagingMode::Verify).await.unwrap();
    assert!(batch.advance().await.unwrap());
    let prefix = batch.progress();
    let usage = pool.usage();
    let store = c.meta.as_ref();
    // The middle generation is cold. Losing the final version must block
    // the whole switch to fill, even though the prefix is still readable.
    let cold = inputs[1].version().generation;
    assert!(meta_cache::get(store, &cold, 0).await.unwrap().is_none());
    arca_lake_metadata::ops::object::delete_version(
        store,
        BUCKET,
        "input",
        &inputs[2].version().version_id,
        now_ms(),
    )
    .await
    .unwrap();
    for mode in [StagingMode::Fill, StagingMode::AdmittedFill] {
        let err = batch.restart(mode).await.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::VersionGone)
        );
        assert_eq!(batch.progress(), prefix);
        assert_eq!(pool.usage(), usage);
        assert_eq!(pool.pending(), 0);
    }
    assert!(batch.advance().await.is_err());
    assert!(meta_cache::get(store, &cold, 0).await.unwrap().is_none());
    drop(batch);
    assert_eq!(pool.usage(), StagingUsage::default());
    let mut retry = pool.admit(&inputs[..2], StagingMode::Verify).await.unwrap();
    retry.restart(StagingMode::Fill).await.unwrap();
    assert!(retry.advance().await.unwrap());
    assert!(retry.advance().await.unwrap());
    assert_eq!(retry.progress().inserted_bytes, bytes);
}

/// A readable copy is not fully protected if a redundant member is down.
async fn check_lost_redundancy<S: KvStore + 'static>(
    start: impl Starter<S>,
    cache_protection: arca_lake_controller::groups::CacheProtection,
) {
    use arca_lake_gateway::cluster::{StagingBatch, StagingMode};
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };

    let mut c = start(ClusterOptions {
        cache_nodes: 3,
        cache_protection,
        ..options()
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    bucket::set_versioning(c.meta.as_ref(), BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let data = payload(1, 73);
    s3::put(
        &c.backend,
        BUCKET,
        "protected",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let pointer = c.manifest(BUCKET, "protected").await.pointer;
    let dataset::Lookup::Object(binding) =
        dataset::resolve(c.meta.as_ref(), BUCKET, "protected", &pointer.version_id)
            .await
            .unwrap()
    else {
        panic!("missing retained input")
    };
    c.backend
        .prefetch_retained(&binding, 1, CHUNK)
        .await
        .unwrap();
    let placement = meta_cache::get(c.meta.as_ref(), &pointer.generation, 0)
        .await
        .unwrap()
        .unwrap();
    let group = c
        .groups()
        .await
        .into_iter()
        .find(|g| g.id == placement.group_id)
        .unwrap();
    let redundant = c
        .node_index(&group.members[usize::from(group.data_shards)])
        .unwrap();
    c.stop_node(redundant).await;

    let mut pass = StagingBatch::new(&c.backend, &[&binding], 1, CHUNK, StagingMode::Verify)
        .await
        .unwrap();
    assert!(
        pass.advance().await.is_err(),
        "verification missed the unavailable redundant shard"
    );
    assert_eq!(pass.progress().checked, 0);
    drop(pass);
    assert!(
        c.backend
            .prefetch_retained(&binding, 1, CHUNK)
            .await
            .is_err()
    );
    let hits = c.backend.cache_stats().hits;
    assert_eq!(
        s3::get(&c.backend, BUCKET, "protected").await.unwrap().0,
        data
    );
    assert_eq!(c.backend.cache_stats().hits, hits + 1);
    c.shutdown().await;
}

/// A second replica is required for staging even when the first is healthy.
pub async fn staging_requires_second_replica<S: KvStore + 'static>(start: impl Starter<S>) {
    check_lost_redundancy(
        start,
        arca_lake_controller::groups::CacheProtection::Replication { replicas: 2 },
    )
    .await;
}

/// Parity is required for staging even when all data shards are healthy.
pub async fn staging_requires_parity<S: KvStore + 'static>(start: impl Starter<S>) {
    check_lost_redundancy(
        start,
        arca_lake_controller::groups::CacheProtection::ErasureCoding {
            scheme: "rs-gf8-v1".into(),
            data_shards: 2,
            parity_shards: 1,
        },
    )
    .await;
}

/// Budget failure on a later multipart owner must leave earlier parts cold.
pub async fn prefetch_retained_multipart<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_metadata::{ops::bucket, records::Versioning};

    let c = cluster(&start).await;
    bucket::set_versioning(c.meta.as_ref(), BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    let key = "shards";
    let (version, expected) =
        two_part_input(&c, BUCKET, key, [payload(2, 31), payload(1, 32)]).await;
    check_multipart(&c, key, version, expected).await;
    c.shutdown().await;
}

/// Upload two parts to a versioned bucket, returning the version and complete body.
pub async fn two_part_input<S: KvStore + 'static>(
    c: &TestCluster<S>,
    bucket: &str,
    key: &str,
    bodies: [Bytes; 2],
) -> (String, Bytes) {
    use s3s::{
        S3,
        dto::{
            CompleteMultipartUploadInput, CompletedMultipartUpload, CompletedPart,
            CreateMultipartUploadInput, StreamingBlob, UploadPartInput,
        },
    };
    let upload_id = c
        .backend
        .create_multipart_upload(s3::request(CreateMultipartUploadInput {
            bucket: bucket.into(),
            key: key.into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output
        .upload_id
        .unwrap();
    let mut expected = Vec::new();
    let mut parts = Vec::new();
    for (number, data) in [1, 2].into_iter().zip(bodies) {
        expected.extend_from_slice(&data);
        let response = c
            .backend
            .upload_part(s3::request(UploadPartInput {
                bucket: bucket.into(),
                key: key.into(),
                upload_id: upload_id.clone(),
                part_number: number,
                body: Some(StreamingBlob::from_bytes(data)),
                ..Default::default()
            }))
            .await
            .unwrap()
            .output;
        parts.push(CompletedPart {
            part_number: Some(number),
            e_tag: response.e_tag,
            ..Default::default()
        });
    }
    let version = c
        .backend
        .complete_multipart_upload(s3::request(CompleteMultipartUploadInput {
            bucket: bucket.into(),
            key: key.into(),
            upload_id,
            multipart_upload: Some(CompletedMultipartUpload { parts: Some(parts) }),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output
        .version_id
        .unwrap();
    (version, expected.into())
}

/// Reject the tail by one byte, then recover without rewriting the prefix.
pub async fn staging_multipart_tail_retry<S: KvStore + 'static>(start: impl Starter<S>) {
    use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };
    use s3s::{S3, dto::GetObjectInput};

    let cfg = CacheTierConfig {
        capacity_bytes: 4 * CHUNK + 10,
        high_watermark: 0.95,
        low_watermark: 0.75,
        ..ClusterOptions::default_cache()
    };
    let c = start(ClusterOptions {
        cache: Some(cfg.clone()),
        ..options()
    })
    .await;
    let store = c.meta.as_ref();
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    bucket::set_versioning(store, BUCKET, Versioning::Enabled)
        .await
        .unwrap();
    s3::put(
        &c.backend,
        BUCKET,
        "temporary",
        random_bytes(CHUNK_USIZE, 41).into(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    c.backend.prefetch(BUCKET, "temporary").await.unwrap();
    let key = "tail";
    let (version, body) = two_part_input(
        &c,
        BUCKET,
        key,
        [
            random_bytes(2 * CHUNK_USIZE, 43).into(),
            random_bytes(CHUNK_USIZE + 11, 45).into(),
        ],
    )
    .await;
    let manifest = c.manifest(BUCKET, key).await;
    let split = 2 * CHUNK;
    let range = s3::get_range(&c.backend, BUCKET, key, split - 1, split)
        .await
        .unwrap();
    assert_eq!(range, body.slice(2 * CHUNK_USIZE - 1..=2 * CHUNK_USIZE));
    wait_until("middle chunks", Duration::from_secs(10), async || {
        c.backend.cache_stats().populated == 2
    })
    .await;
    // Sparse placements restart at each part: index 1 in the first,
    // then index 0 in the second. Neither byte should need durable I/O.
    let cold = c.backend.cache_stats();
    let repeated = s3::get_range(&c.backend, BUCKET, key, split - 1, split)
        .await
        .unwrap();
    assert_eq!(repeated, range);
    let warm = c.backend.cache_stats();
    assert_eq!(warm.hits - cold.hits, 2);
    assert_eq!(warm.get_durable_bytes, cold.get_durable_bytes);
    s3::put(
        &c.backend,
        BUCKET,
        key,
        Bytes::from_static(b"new"),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let dataset::Lookup::Object(binding) = dataset::resolve(store, BUCKET, key, &version)
        .await
        .unwrap()
    else {
        panic!("missing old version")
    };
    let size = body.len() as u64;
    let pool = StagingPool::new(&c.backend, 2, 4, size);
    let mut batch = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
    let mut reader = pool
        .admit(&[&binding], StagingMode::Fill)
        .await
        .unwrap()
        .reader(1, 1, size);
    let initial = batch.progress();
    let before = c.backend.cache_stats();
    let (a, b) = tokio::join!(batch.advance(), reader.advance(1, 0));
    for error in [a.unwrap_err(), b.unwrap_err()] {
        assert_eq!(
            error.message(),
            Some("cache admission rejected: over capacity")
        );
    }
    assert_eq!(batch.progress(), initial);
    assert_eq!(reader.stats().pending_bytes, 0);
    assert_eq!(pool.usage().bytes, size);
    let failed = c.backend.cache_stats();
    assert_eq!(
        failed.sync_inserted_bytes - before.sync_inserted_bytes,
        CHUNK
    );
    assert_eq!(
        failed.sync_rejected_capacity - before.sync_rejected_capacity,
        2
    );
    assert_eq!(
        meta_cache::usage(store, CACHE_TIER).await.unwrap(),
        4 * CHUNK
    );
    let groups = c.groups().await;
    assert_eq!(cache_copies(&c, &groups), 4);
    let tail = manifest.parts[1].generation;
    assert!(meta_cache::get(store, &tail, 1).await.unwrap().is_none());
    // Make the unrelated copy oldest even if the initial timestamps tied.
    let touched = now_ms() + 1;
    for part in &manifest.parts {
        for (index, _) in meta_cache::placements_of(store, &part.generation)
            .await
            .unwrap()
        {
            meta_cache::touch(store, &part.generation, index, touched)
                .await
                .unwrap();
        }
    }
    let map = c.backend.map();
    let addr = |id| map.node_addr(id).map(str::to_string);
    let report = evict_tier(store, &c.clients, &cfg, &map.groups, &addr)
        .await
        .unwrap();
    assert_eq!(report.evicted, 1);
    assert_eq!(report.delete_failures, 0);
    assert_eq!(c.cache_placements(BUCKET, "temporary").await.len(), 0);
    let (a, b) = tokio::join!(batch.advance(), reader.advance(1, 0));
    assert!(a.unwrap());
    assert_eq!(b.unwrap(), Some(0));
    assert_eq!(
        batch.progress().inserted_bytes + reader.stats().pending_bytes,
        11
    );
    let recovered = c.backend.cache_stats();
    assert_eq!(
        recovered.sync_inserted_bytes - failed.sync_inserted_bytes,
        11
    );
    assert_eq!(
        recovered.sync_rejected_capacity,
        failed.sync_rejected_capacity
    );
    assert_eq!(meta_cache::usage(store, CACHE_TIER).await.unwrap(), size);
    let response = c
        .backend
        .get_object(s3::request(GetObjectInput {
            bucket: BUCKET.into(),
            key: key.into(),
            version_id: Some(version),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output;
    assert_eq!(s3::collect(response.body).await.unwrap(), body);
    assert_eq!(c.backend.cache_stats().hits - recovered.hits, 4);
    drop((reader, batch));
    assert_eq!(pool.usage(), StagingUsage::default());
    // A reader can hold the resolved root while GC collects the part
    // references. A fresh admission must distinguish that from corruption.
    arca_lake_metadata::ops::object::delete_version(
        store,
        BUCKET,
        key,
        &binding.version().version_id,
        now_ms(),
    )
    .await
    .unwrap();
    assert!(c.gc(now_ms() + 120_000, 0).await.collected > 0);
    for mode in [StagingMode::Verify, StagingMode::Fill] {
        use arca_lake_gateway::cluster::StagingFailure;
        let error = pool.admit(&[&binding], mode).await.err().unwrap();
        assert_eq!(
            StagingFailure::from_error(&error),
            Some(StagingFailure::VersionGone)
        );
        assert_eq!(pool.usage(), StagingUsage::default());
    }
    assert_eq!(s3::get(&c.backend, BUCKET, key).await.unwrap().0, "new");
    c.shutdown().await;
}

async fn check_multipart<S: KvStore + 'static>(
    c: &TestCluster<S>,
    key: &str,
    version: String,
    expected: Bytes,
) {
    use s3s::{S3, dto::GetObjectInput};
    let manifest = c.manifest(BUCKET, key).await;
    assert_eq!(manifest.parts.len(), 2);
    s3::put(
        &c.backend,
        BUCKET,
        key,
        payload(1, 33),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let size = expected.len() as u64;
    // Exercise both orders across the eight-input preflight boundary.
    // The multipart root has no count of its own; its three chunks still
    // consume the same global budget as the nine ordinary versions.
    {
        use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
        use arca_lake_metadata::ops::dataset;
        let dataset::Lookup::Object(parts) =
            dataset::resolve(c.meta.as_ref(), BUCKET, key, &version)
                .await
                .unwrap()
        else {
            panic!("missing multipart input")
        };
        assert_eq!(parts.declared_chunks(), None);
        let mut ordinary = Vec::new();
        for _ in 0..3 {
            ordinary.extend(retained_inputs(c).await);
        }
        let total = size + 9 * (CHUNK - 7);
        for position in [0, 8] {
            let mut inputs: Vec<_> = ordinary.iter().collect();
            inputs.insert(position, &parts);
            let short = StagingPool::new(&c.backend, 1, 11, total);
            assert!(short.admit(&inputs, StagingMode::Fill).await.is_err());
            assert_eq!(short.usage(), StagingUsage::default());
            let exact = StagingPool::new(&c.backend, 1, 12, total);
            let batch = exact.admit(&inputs, StagingMode::Fill).await.unwrap();
            assert_eq!(exact.usage().chunks, 12);
            assert_eq!(exact.usage().bytes, total);
            drop(batch);
            assert_eq!(exact.usage(), StagingUsage::default());
        }
    }
    assert!(
        c.backend
            .prefetch_version(BUCKET, key, &version, 2, size)
            .await
            .is_err()
    );
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        c.backend
            .prefetch_version(BUCKET, key, &version, 3, size)
            .await
            .unwrap(),
        3
    );
    for part in &manifest.parts {
        let copies = meta_cache::placements_of(c.meta.as_ref(), &part.generation)
            .await
            .unwrap();
        assert_eq!(copies.len(), part.chunk_count as usize);
    }
    let out = c
        .backend
        .get_object(s3::request(GetObjectInput {
            bucket: BUCKET.into(),
            key: key.into(),
            version_id: Some(version),
            ..Default::default()
        }))
        .await
        .unwrap()
        .output;
    assert_eq!(s3::collect(out.body).await.unwrap(), expected);
    assert_eq!(c.backend.cache_stats().hits, 3);
}

/// E2E case `prefetch_and_pin_populate_synchronously`.
pub async fn prefetch_and_pin_populate_synchronously<S: KvStore + 'static>(start: impl Starter<S>) {
    let c = cluster(&start).await;
    let data = payload(3, 30);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(c.backend.prefetch(BUCKET, "o").await.unwrap(), 3);
    assert_eq!(c.cache_placements(BUCKET, "o").await.len(), 3);
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    let s = c.backend.cache_stats();
    assert_eq!((s.hits, s.misses), (3, 0), "{s:?}");
    assert_eq!(c.backend.pin(BUCKET, "o").await.unwrap(), 3);
    assert!(
        c.cache_placements(BUCKET, "o")
            .await
            .iter()
            .all(|(_, p)| p.pinned)
    );
    assert_eq!(c.backend.unpin(BUCKET, "o").await.unwrap(), 3);
    assert!(
        c.cache_placements(BUCKET, "o")
            .await
            .iter()
            .all(|(_, p)| !p.pinned)
    );
    assert!(c.backend.prefetch(BUCKET, "missing").await.is_err());
    c.shutdown().await;
}

/// E2E case `crash_states_are_recovered_idempotently`.
pub async fn crash_states_are_recovered_idempotently<S: KvStore + 'static>(start: impl Starter<S>) {
    let c = cluster(&start).await;
    let data = payload(2, 40);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    let generation = c.manifest(BUCKET, "o").await.pointer.generation;
    let groups = c.groups().await;
    let cache_group = groups.iter().find(|g| g.is_cache()).unwrap().clone();
    let cache_node = c.node_index(&cache_group.members[0]).unwrap();
    let addr = c.nodes[cache_node].addr.to_string();

    // (a) A copy without a record (crash between write and insert).
    let stray = ShardRef {
        group_id: cache_group.id,
        chunk_id: chunk_id(&generation, 99),
        shard_index: 0,
    };
    c.clients
        .put_shard(
            &addr,
            stray,
            cache_group.epoch,
            Bytes::from_static(b"stray"),
            1024,
        )
        .await
        .unwrap();
    assert_eq!(c.reconcile_cache().await, 1, "orphan copy deleted");
    assert_eq!(c.reconcile_cache().await, 0, "idempotent");
    assert_eq!(
        c.cache_placements(BUCKET, "o").await.len(),
        2,
        "recorded copies kept"
    );

    // (b) A record without a copy: the reader falls back and invalidates.
    let (index, p) = c.cache_placements(BUCKET, "o").await[0].clone();
    let node = groups
        .iter()
        .find(|g| g.id == p.group_id)
        .and_then(|g| c.node_index(&g.members[0]))
        .unwrap();
    c.clients
        .delete_shard(
            &c.nodes[node].addr.to_string(),
            ShardRef {
                group_id: p.group_id,
                chunk_id: chunk_id(&generation, index),
                shard_index: 0,
            },
            p.epoch,
        )
        .await
        .unwrap();
    assert_eq!(s3::get(&c.backend, BUCKET, "o").await.unwrap().0, data);
    wait_until("invalidation", Duration::from_secs(10), async || {
        c.cache_placements(BUCKET, "o").await.len() == 1
    })
    .await;
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;

    // (c) All cache metadata lost: copies become orphans, reads fall back,
    // the cache refills by read-through.
    {
        let mut tx = c.meta.begin().await.unwrap();
        tx.clear_range(&keys::cache_placements_range(&generation));
        tx.clear_range(&keys::cache_recency_range_from(CACHE_TIER, 0));
        tx.clear(&keys::cache_usage(CACHE_TIER));
        tx.commit().await.unwrap();
    }
    assert_eq!(
        c.reconcile_cache().await,
        2,
        "copies without records deleted"
    );
    assert_eq!(s3::get(&c.backend, BUCKET, "o").await.unwrap().0, data);
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;
    assert_eq!(
        meta_cache::usage(c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap(),
        data.len() as u64
    );
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    c.shutdown().await;
}

/// E2E case `cache_survives_durable_repair_gc_and_fenced_cache_epoch`.
pub async fn cache_survives_durable_repair_gc_and_fenced_cache_epoch<S: KvStore + 'static>(
    start: impl Starter<S>,
) {
    let mut c = cluster(&start).await;
    let data = payload(2, 50);
    s3::put(
        &c.backend,
        BUCKET,
        "o",
        data.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    s3::get(&c.backend, BUCKET, "o").await.unwrap();
    c.wait_cached(BUCKET, "o", 2, Duration::from_secs(10)).await;

    // Durable repair while the cache serves hits.
    let group = c
        .groups()
        .await
        .into_iter()
        .find(|g| g.scheme == "rs-gf8-v1")
        .unwrap();
    let lost = c.node_index(&group.members[0]).unwrap();
    c.stop_node(lost).await;
    let new_node = c.add_node().await;
    let report = c.repair(group.id, 0, new_node).await;
    assert!(report.complete);
    let (got, _) = s3::get(&c.backend, BUCKET, "o").await.unwrap();
    assert_eq!(got, data);
    assert_eq!(
        c.cache_placements(BUCKET, "o").await.len(),
        2,
        "repair ignores the cache"
    );

    // GC and reconciliation leave live cache records alone.
    let r = c.gc(now_ms() + 120_000, 0).await;
    assert_eq!(r.collected, 0);
    assert_eq!(
        c.reconcile(now_ms() + 3_600_000, 0).await + c.reconcile_cache().await,
        0
    );
    assert_eq!(c.cache_placements(BUCKET, "o").await.len(), 2);

    // A fenced cache node rejects stale-epoch populations; the GET is fine.
    let other = payload(1, 51);
    s3::put(
        &c.backend,
        BUCKET,
        "p",
        other.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    for g in c.groups().await {
        if g.is_cache() {
            let n = c.node_index(&g.members[0]).unwrap();
            c.clients
                .update_epoch(&c.nodes[n].addr.to_string(), g.id, g.epoch + 1)
                .await
                .unwrap();
        }
    }
    assert_eq!(s3::get(&c.backend, BUCKET, "p").await.unwrap().0, other);
    wait_until("population failure", Duration::from_secs(10), async || {
        c.backend.cache_stats().population_failures >= 1
    })
    .await;
    assert_eq!(c.cache_placements(BUCKET, "p").await.len(), 0);
    assert_eq!(s3::get(&c.backend, BUCKET, "p").await.unwrap().0, other);
    c.shutdown().await;
}

/// Instantiate every cache case as a `#[tokio::test]` for one backend.
#[macro_export]
macro_rules! cache_suite {
    ($start:expr) => {
        $crate::cache_suite!(@each $start;
            miss_then_hit_serves_from_cache,
            partial_hits_and_range_gets,
            concurrent_gets_populate_each_chunk_once,
            population_failure_never_fails_the_get,
            cache_node_failure_falls_back_and_invalidates,
            overwrite_never_serves_a_stale_generation,
            corrupt_cache_copy_falls_back_and_is_invalidated,
            eviction_respects_watermarks_lru_and_pins,
            admission_rejects_over_capacity_and_large_chunks,
            prefetch_and_pin_populate_synchronously,
            prefetch_retained_version,
            prefetch_deleted_plan,
            staging_recheck_and_retry,
            staging_pool_overlapping_jobs,
            staging_reader_window,
            staging_reader_capacity_fallback,
            staging_reader_late_prefix,
            staging_shared_reader_recovery,
            staging_multipart_tail_retry,
            staging_requires_second_replica,
            staging_requires_parity,
            prefetch_retained_multipart,
            crash_states_are_recovered_idempotently,
            cache_survives_durable_repair_gc_and_fenced_cache_epoch,
        );
    };
    (@each $start:expr; $($name:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $name() {
                let Some(start) = $start else {
                    eprintln!("{}: backend not available; skipping", stringify!($name));
                    return;
                };
                $crate::suite_cache::$name(start).await;
            }
        )*
    };
}
