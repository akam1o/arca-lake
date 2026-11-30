//! Cache eviction by a controller leader and the delete fence (ADR-0023):
//! until the leader's fence is open, every delete of this process fails
//! locally, so an eviction pass must not remove a placement whose copies
//! it cannot delete. Once the fence is open, eviction removes placements
//! and copies as before.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arca_lake_controller::process::{ControllerConfig, ControllerHandle, RpcFaultHook, spawn};
use arca_lake_metadata::ops::delete_fence;
use arca_lake_protocol::client::{FaultAction, Rpc};
use arca_lake_testkit::s3::{self, PutOptions};
use arca_lake_testkit::{CACHE_TIER, ClusterOptions, TestCluster};
use bytes::Bytes;

const BUCKET: &str = "evict";

fn payload(n: usize, seed: u8) -> Bytes {
    Bytes::from(
        (0..n)
            .map(|i| seed.wrapping_add(u8::try_from(i % 251).unwrap()))
            .collect::<Vec<u8>>(),
    )
}

/// A leader configured to evict the test cache tier down to empty, every
/// 50 ms, with every other deleting task idle.
fn evicting(id: &str, usage: u64) -> ControllerConfig {
    let mut cfg = ControllerConfig::new(id);
    cfg.lease = Duration::from_millis(600);
    cfg.health_interval = Duration::from_millis(100);
    cfg.evict_interval = Duration::from_millis(50);
    cfg.gc_interval = Duration::from_secs(3600);
    cfg.reclaim_interval = Duration::from_secs(3600);
    cfg.reconcile_interval = Duration::from_secs(3600);
    cfg.repair_interval = Duration::from_secs(3600);
    cfg.stripe_repair_interval = Duration::from_secs(3600);
    cfg.rebalance_interval = Duration::from_secs(3600);
    cfg.tiering_interval = Duration::from_secs(3600);
    cfg.scrub.interval_ms = 0;
    cfg.cache_tiers = vec![arca_lake_tiering::cache::CacheTierConfig {
        capacity_bytes: usage,
        high_watermark: 0.1,
        low_watermark: 0.0,
        ..ClusterOptions::default_cache()
    }];
    cfg
}

fn evict_passes(ctl: &ControllerHandle) -> u64 {
    ctl.metrics
        .render()
        .lines()
        .find_map(|l| l.strip_prefix("arca_controller_passes_total{task=\"evict\"} "))
        .map_or(0, |n| n.parse().unwrap())
}

/// A new leader whose delete fence is not open yet (here: its first
/// `Health` is held, so its first round of node reports never completes;
/// at a real leader start this lasts a round plus a pass) runs eviction
/// passes over a cache tier above its watermark: each pass returns at
/// once and is still counted (`arca_controller_passes_total{task="evict"}`),
/// no placement is removed and no delete is attempted (none refused). Before the fix, the passes
/// removed every placement and every delete was refused locally, the
/// copies left to reconciliation. A leader whose fence opens (and has
/// reached every node) evicts the same tier and deletes the copies, none
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn a_leader_evicts_only_once_its_delete_fence_is_open() {
    let c = TestCluster::start(ClusterOptions {
        groups: 1,
        cache_nodes: 3,
        cache_groups: 1,
        ..ClusterOptions::rs(3, 2, 1, 256 << 10, 0)
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    for (i, key) in ["a", "b"].into_iter().enumerate() {
        let d = payload(200 << 10, u8::try_from(i).unwrap());
        s3::put(&c.backend, BUCKET, key, d.clone(), &PutOptions::default())
            .await
            .unwrap();
        assert_eq!(s3::get(&c.backend, BUCKET, key).await.unwrap().0, d);
        c.wait_cached(BUCKET, key, 1, Duration::from_secs(10)).await;
    }
    let mut cache_groups = Vec::new();
    for key in ["a", "b"] {
        for (_, p) in c.cache_placements(BUCKET, key).await {
            cache_groups.push(p.group_id);
        }
    }
    cache_groups.sort_unstable();
    cache_groups.dedup();
    let copies = || {
        let mut n = 0;
        for i in c.cache_node_indexes() {
            for g in &cache_groups {
                n += c.shard_count(i, *g);
            }
        }
        n
    };
    let usage = || arca_lake_metadata::ops::cache::usage(c.meta.as_ref(), CACHE_TIER);
    let (usage_before, copies_before) = (usage().await.unwrap(), copies());
    assert!(usage_before > 0 && copies_before > 0);

    // Fence never open: passes run, nothing is evicted or refused.
    let mut cfg = evicting("ctl-closed", usage_before);
    let held = Arc::new(tokio::sync::Semaphore::new(0));
    cfg.rpc_fault_hook = Some(RpcFaultHook(Arc::new(move |ctx| {
        if ctx.rpc == Rpc::Health {
            FaultAction::Hold(Arc::clone(&held))
        } else {
            FaultAction::None
        }
    })));
    let ctl = spawn(Arc::clone(&c.meta), cfg).await.unwrap();
    let t = Instant::now();
    while evict_passes(&ctl) < 3 {
        assert!(t.elapsed() < Duration::from_secs(20), "no evict pass ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let refused = ctl
        .metrics
        .node_rpc
        .cleanup_refused
        .load(std::sync::atomic::Ordering::Relaxed);
    let evicted = ctl
        .metrics
        .cache_evicted_total
        .load(std::sync::atomic::Ordering::Relaxed);
    let text = ctl.metrics.render();
    let fenced: u64 = text
        .lines()
        .find_map(|l| l.strip_prefix("arca_controller_evict_fenced_passes_total "))
        .unwrap()
        .parse()
        .unwrap();
    // Its health pass never returns: abandoned (the lease lapses).
    ctl.abort();
    assert!(fenced >= 3, "fenced passes not counted: {fenced}");
    // The gauges show the tier as it is, not a new leader's 0.
    assert!(
        text.contains(&format!(
            "\narca_controller_cache_usage_bytes {usage_before}\n"
        )) && text.contains("\narca_controller_cache_over_watermark 1\n"),
        "{}",
        text.lines()
            .filter(|l| l.contains("arca_controller_cache_"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert_eq!(
        (evicted, refused),
        (0, 0),
        "evicted placements whose copies it could not delete"
    );
    assert_eq!(usage().await.unwrap(), usage_before, "placements removed");
    assert_eq!(c.cache_placements(BUCKET, "a").await.len(), 1);
    assert_eq!(copies(), copies_before);

    // Fence open: the same tier is evicted, copies deleted. The leader
    // opens its fence locally before its health pass has pushed the new
    // generation to every node (a separate, known window): its deletes
    // are held here until every node holds that generation open, so none
    // can be refused by a node still at the former one.
    let mut cfg = evicting("ctl-open", usage_before);
    let deletes = Arc::new(tokio::sync::Semaphore::new(0));
    cfg.rpc_fault_hook = Some(RpcFaultHook({
        let deletes = Arc::clone(&deletes);
        Arc::new(move |ctx| {
            if ctx.rpc == Rpc::DeleteShard {
                FaultAction::Hold(Arc::clone(&deletes))
            } else {
                FaultAction::None
            }
        })
    }));
    let ctl = spawn(Arc::clone(&c.meta), cfg).await.unwrap();
    let t = Instant::now();
    let generation = loop {
        let rec = delete_fence::current(c.meta.as_ref()).await.unwrap();
        if rec.open && ctl.token() != 0 && rec.leader_token == ctl.token() {
            break rec.generation;
        }
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "never opened: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    for n in &c.nodes {
        loop {
            let h = c.clients.health(&n.addr.to_string()).await.unwrap();
            if h.delete_fence_generation == generation && h.delete_fence_open {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(30), "{h:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    deletes.add_permits(1 << 20);
    let t = Instant::now();
    while copies() > 0 {
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "copies left: {}",
            copies()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(usage().await.unwrap(), 0);
    assert_eq!(c.cache_placements(BUCKET, "a").await.len(), 0);
    let rpc = &ctl.metrics.node_rpc;
    assert_eq!(
        (
            rpc.cleanup_refused
                .load(std::sync::atomic::Ordering::Relaxed),
            rpc.cleanup_failed
                .load(std::sync::atomic::Ordering::Relaxed)
        ),
        (0, 0)
    );
    ctl.shutdown().await;
    for (i, key) in ["a", "b"].into_iter().enumerate() {
        let d = payload(200 << 10, u8::try_from(i).unwrap());
        assert_eq!(s3::get(&c.backend, BUCKET, key).await.unwrap().0, d);
    }
    c.shutdown().await;
}
