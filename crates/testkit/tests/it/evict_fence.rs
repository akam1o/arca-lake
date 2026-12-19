//! Cache eviction by a controller leader and the delete fence (ADR-0023):
//! until the leader's fence is open, every delete of this process fails
//! locally, so an eviction pass must not remove a placement whose copies
//! it cannot delete. Once the fence is open, eviction removes placements
//! and copies as before, except on a node that has not acknowledged the
//! leader's generation: no delete is sent there, the copy is counted and
//! left to reconciliation (follow-up E1).

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arca_lake_controller::groups::CacheProtection;
use arca_lake_controller::metrics::Metrics;
use arca_lake_controller::process::{ControllerConfig, ControllerHandle, RpcFaultHook, spawn};
use arca_lake_metadata::ops::delete_fence;
use arca_lake_protocol::client::{FaultAction, NodeClients, Rpc};
use arca_lake_testkit::s3::{self, PutOptions};
use arca_lake_testkit::{CACHE_TIER, ClusterOptions, TestCluster};
use arca_lake_tiering::cache::{CacheTierConfig, EvictStep, evict_tier, evict_tier_observed};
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

    // Fence open: the same tier is evicted, copies deleted. Eviction starts
    // once the leader's first round of pushes of its generation has ended,
    // and its deletes go to a node only once it acknowledged that
    // generation (follow-up E1): none is refused by a node still at the
    // former one, and none is left unsent, without holding them here.
    let ctl = spawn(Arc::clone(&c.meta), evicting("ctl-open", usage_before))
        .await
        .unwrap();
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
    assert_eq!(
        ctl.metrics
            .node_rpc
            .cleanup_left
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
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

/// What the second leader's pushes to the watched node do once its first
/// round of node reports is done (before it, they fail: that round
/// completes without the node, and the next pass opens a new generation).
const PASS: u8 = 0;
const HOLD: u8 = 1;
const FAIL: u8 = 2;

/// A cluster whose cache tier, one group replicated on the three cache
/// nodes, holds copies of `keys`, and the cache node of lowest id (the
/// watched node: every copy has a replica there, and the health pass
/// reaches it before the other cache nodes, so a held push to it holds
/// theirs too).
struct Cached {
    c: TestCluster,
    usage_before: u64,
    group: u64,
    watched: usize,
    addr: String,
}

impl Cached {
    async fn start(keys: &[&str]) -> Self {
        let c = TestCluster::start(ClusterOptions {
            groups: 1,
            cache_nodes: 3,
            cache_groups: 1,
            cache_protection: CacheProtection::Replication { replicas: 3 },
            ..ClusterOptions::rs(3, 2, 1, 256 << 10, 0)
        })
        .await;
        s3::create_bucket(&c.backend, BUCKET).await.unwrap();
        let k = {
            let groups: Vec<_> = c
                .groups()
                .await
                .into_iter()
                .filter(|g| g.tier == CACHE_TIER)
                .collect();
            assert_eq!(groups.len(), 1, "{groups:?}");
            assert_eq!(groups[0].members.len(), 3, "{groups:?}");
            let watched = c
                .cache_node_indexes()
                .into_iter()
                .min_by_key(|i| c.nodes[*i].id)
                .unwrap();
            assert!(
                groups[0]
                    .members
                    .iter()
                    .any(|m| m.node_id == c.nodes[watched].id)
            );
            Self {
                addr: c.nodes[watched].addr.to_string(),
                group: groups[0].id,
                watched,
                usage_before: 0,
                c,
            }
        };
        let mut k = k;
        for key in keys {
            k.cache(key).await;
        }
        k.usage_before = k.usage().await;
        k
    }

    async fn cache(&self, key: &str) {
        let d = payload(200 << 10, key.as_bytes()[0]);
        s3::put(
            &self.c.backend,
            BUCKET,
            key,
            d.clone(),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(s3::get(&self.c.backend, BUCKET, key).await.unwrap().0, d);
        self.c
            .wait_cached(BUCKET, key, 1, Duration::from_secs(10))
            .await;
    }

    async fn usage(&self) -> u64 {
        arca_lake_metadata::ops::cache::usage(self.c.meta.as_ref(), CACHE_TIER)
            .await
            .unwrap()
    }

    fn copies_on_watched(&self) -> usize {
        self.c.shard_count(self.watched, self.group)
    }

    fn copies_elsewhere(&self) -> usize {
        self.c
            .cache_node_indexes()
            .into_iter()
            .filter(|i| *i != self.watched)
            .map(|i| self.c.shard_count(i, self.group))
            .sum()
    }

    /// The fence every node holds open, opened by a first leader that
    /// evicts nothing, which then steps down.
    async fn first_leader(&self) -> u64 {
        let mut cfg = evicting("ctl-first", self.usage_before);
        cfg.cache_tiers.clear();
        let ctl = spawn(Arc::clone(&self.c.meta), cfg).await.unwrap();
        let generation = opened_by(&self.c, &ctl, 0).await;
        let t = Instant::now();
        for n in &self.c.nodes {
            loop {
                let h = self.c.clients.health(&n.addr.to_string()).await.unwrap();
                if h.delete_fence_generation == generation && h.delete_fence_open {
                    break;
                }
                assert!(t.elapsed() < Duration::from_secs(30), "{h:?}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        ctl.shutdown().await;
        generation
    }

    /// `(generation, open)` the watched node holds.
    async fn watched_fence(&self) -> (u64, bool) {
        let h = self.c.clients.health(&self.addr).await.unwrap();
        (h.delete_fence_generation, h.delete_fence_open)
    }

    /// Wait until the tier is under its watermark (empty here).
    async fn evicted(&self) {
        let t = Instant::now();
        while self.usage().await > 0 {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "the tier is not evicted"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Wait until the watched node holds `generation` open.
    async fn watched_holds(&self, generation: u64) {
        let t = Instant::now();
        while self.watched_fence().await != (generation, true) {
            assert!(t.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// The open generation `ctl` recorded, above `above`.
async fn opened_by(c: &TestCluster, ctl: &ControllerHandle, above: u64) -> u64 {
    let t = Instant::now();
    loop {
        let rec = delete_fence::current(c.meta.as_ref()).await.unwrap();
        if rec.open && ctl.token() != 0 && rec.leader_token == ctl.token() && rec.generation > above
        {
            return rec.generation;
        }
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "never opened: {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A second leader evicting the tier, whose `Health` RPCs to the watched
/// node do what `mode` says once its first round is done; deletes sent to
/// that node (past this process's own fence) are counted.
struct Second {
    ctl: ControllerHandle,
    mode: Arc<AtomicU8>,
    held: Arc<tokio::sync::Semaphore>,
    sent: Arc<AtomicU64>,
}

impl Second {
    async fn spawn(k: &Cached, mode: u8) -> Self {
        let mut cfg = evicting("ctl-second", k.usage_before);
        let metrics: Arc<OnceLock<Arc<Metrics>>> = Arc::default();
        let mode = Arc::new(AtomicU8::new(mode));
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let sent = Arc::new(AtomicU64::new(0));
        cfg.rpc_fault_hook = Some(RpcFaultHook({
            let (metrics, mode, held, sent, addr) = (
                Arc::clone(&metrics),
                Arc::clone(&mode),
                Arc::clone(&held),
                Arc::clone(&sent),
                k.addr.clone(),
            );
            Arc::new(move |ctx| {
                if ctx.addr != addr {
                    return FaultAction::None;
                }
                match ctx.rpc {
                    Rpc::DeleteShard => {
                        sent.fetch_add(1, Ordering::SeqCst);
                        FaultAction::None
                    }
                    Rpc::Health => {
                        let round = metrics.get().is_some_and(|m| {
                            m.delete_fence
                                .round_done(m.leader_token.load(Ordering::SeqCst))
                        });
                        let unavailable = FaultAction::FailBefore(
                            tonic::Code::Unavailable,
                            "test: unreachable".into(),
                        );
                        match (round, mode.load(Ordering::SeqCst)) {
                            (false, _) | (true, FAIL) => unavailable,
                            (true, HOLD) => FaultAction::Hold(Arc::clone(&held)),
                            _ => FaultAction::None,
                        }
                    }
                    _ => FaultAction::None,
                }
            })
        }));
        let ctl = spawn(Arc::clone(&k.c.meta), cfg).await.unwrap();
        metrics.set(Arc::clone(&ctl.metrics)).unwrap();
        Self {
            ctl,
            mode,
            held,
            sent,
        }
    }

    fn refused(&self) -> (u64, u64) {
        let rpc = &self.ctl.metrics.node_rpc;
        (
            rpc.cleanup_refused.load(Ordering::Relaxed),
            rpc.cleanup_failed.load(Ordering::Relaxed),
        )
    }

    fn left_copies(&self) -> u64 {
        self.ctl
            .metrics
            .node_rpc
            .cleanup_left
            .load(Ordering::Relaxed)
    }

    fn fenced_passes(&self) -> u64 {
        self.ctl
            .metrics
            .evict_fenced_passes_total
            .load(Ordering::Relaxed)
    }

    /// Eviction waits: the next passes all count as fenced.
    async fn waits(&self) {
        let f0 = self.fenced_passes();
        self.passes(5).await;
        assert!(
            self.fenced_passes() >= f0 + 4,
            "eviction did not wait: {f0} -> {}",
            self.fenced_passes()
        );
    }

    /// Let the watched node's pushes through from now on.
    fn reach(&self) {
        self.mode.store(PASS, Ordering::SeqCst);
        self.held.add_permits(1 << 20);
    }

    /// Wait for `n` more eviction passes.
    async fn passes(&self, n: u64) {
        let p0 = evict_passes(&self.ctl);
        let t = Instant::now();
        while evict_passes(&self.ctl) < p0 + n {
            assert!(t.elapsed() < Duration::from_secs(20), "no evict pass ran");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// While the watched node has not acknowledged the new leader's generation,
/// the new leader sends it no delete and nothing is refused.
///
/// - Its push held (a slow node): the leader's first round of pushes of the
///   generation has not ended, so eviction waits; once the node answers,
///   the tier is evicted and every replica deleted.
/// - Its push failing (a member down): the round ends without it, and
///   eviction still empties the single-group tier: each placement is
///   removed, its replicas deleted on the members that acknowledged, and
///   the watched node's left, counted (`cleanup_left`). Once the
///   node answers, the leader's deletes reach it: its reconciliation
///   removes what was left.
///
/// Before the fix (b8128a72) the leader opened the generation for every
/// node as soon as it recorded it, and its evictions sent deletes there
/// carrying it, refused by the node ("node holds generation g (open),
/// request carries G").
async fn unacknowledged_node_gets_no_delete(mode: u8) {
    let k = Cached::start(&["a", "b", "c", "d"]).await;
    let first = k.first_leader().await;
    let watched_before = k.copies_on_watched();
    assert_eq!(watched_before, 4);
    let second = Second::spawn(&k, mode).await;
    let generation = opened_by(&k.c, &second.ctl, first).await;
    if mode == FAIL {
        // Progress: a member that does not answer does not stop eviction.
        // Safety, checked all along: no delete is sent to it, and nothing
        // is refused.
        let t = Instant::now();
        loop {
            assert_eq!(
                (second.sent.load(Ordering::SeqCst), second.refused()),
                (0, (0, 0)),
                "deletes sent to (or refused by) a node that has not acknowledged generation {generation}"
            );
            if k.usage().await == 0 {
                break;
            }
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "the tier is not evicted"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    } else {
        second.waits().await;
    }
    second.passes(3).await;
    // The window is open: the node still holds the first leader's
    // generation (its rejoin lease on it may have lapsed).
    assert_eq!(k.watched_fence().await.0, first);
    assert_eq!(
        (second.sent.load(Ordering::SeqCst), second.refused()),
        (0, (0, 0)),
        "deletes sent to a node that has not acknowledged generation {generation}"
    );
    assert_eq!(k.copies_on_watched(), watched_before);
    if mode == FAIL {
        // The other members acknowledged: their replicas were deleted; the
        // watched node's are left, and counted.
        assert_eq!(k.copies_elsewhere(), 0);
        assert_eq!(second.left_copies(), 4);
    } else {
        // Waiting for the round: nothing evicted, nothing left.
        assert_eq!(k.usage().await, k.usage_before);
        assert_eq!(second.left_copies(), 0);
    }

    // Positive control: once it answers, it acknowledges, and the leader's
    // deletes reach it, none refused (in the failing case, through a copy
    // cached since).
    second.reach();
    k.watched_holds(generation).await;
    let unsent = second.left_copies();
    if mode == FAIL {
        let d = payload(200 << 10, 9);
        s3::put(&k.c.backend, BUCKET, "e", d.clone(), &PutOptions::default())
            .await
            .unwrap();
        assert_eq!(s3::get(&k.c.backend, BUCKET, "e").await.unwrap().0, d);
    }
    let t = Instant::now();
    while second.sent.load(Ordering::SeqCst) == 0 {
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "no delete reached it"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    k.evicted().await;
    assert_eq!(second.refused(), (0, 0));
    if mode == HOLD {
        assert_eq!(second.left_copies(), 0);
        let t = Instant::now();
        while k.copies_on_watched() > 0 {
            assert!(t.elapsed() < Duration::from_secs(20));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    } else {
        // What was left on the watched node is reconciled now that it is
        // back (with the leader's own generation, while it runs).
        assert!(k.copies_on_watched() >= usize::try_from(unsent).unwrap());
        assert!(k.c.reconcile_cache().await >= usize::try_from(unsent).unwrap());
        assert_eq!(k.copies_on_watched(), 0);
    }
    second.ctl.shutdown().await;
    k.c.shutdown().await;
}

/// E1: the new generation's push to a node is held (a slow link).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_push_is_held_gets_no_delete_until_it_acknowledges() {
    unacknowledged_node_gets_no_delete(HOLD).await;
}

/// E1: the new generation's push to one member of a single-group cache
/// tier fails (unreachable): eviction still empties the tier.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_push_failed_gets_no_delete_until_it_acknowledges() {
    unacknowledged_node_gets_no_delete(FAIL).await;
}

/// E1: an operator close lands while the new leader's push to the watched
/// node is held. The held push, delivered after the close, is answered
/// with the closed generation: no delete goes to that node (or any other
/// cache node), and nothing is refused, until the leader, after the release, opens a later
/// generation and the node acknowledges that one. Before the fix the
/// leader's deletes went there before any acknowledgment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn a_push_answered_after_a_close_acknowledges_nothing() {
    let k = Cached::start(&["a", "b", "c", "d"]).await;
    let first = k.first_leader().await;
    let second = Second::spawn(&k, HOLD).await;
    let generation = opened_by(&k.c, &second.ctl, first).await;
    second.waits().await;
    // Waiting for the round of pushes the held one belongs to.
    assert_eq!(k.usage().await, k.usage_before);
    assert_eq!(k.watched_fence().await.0, first);
    assert_eq!(
        (second.sent.load(Ordering::SeqCst), second.refused()),
        (0, (0, 0))
    );

    // The close, with the hold, reaches every node (not through the
    // leader's held pool).
    let closed = arca_lake_controller::delete_fence::close_and_push(
        k.c.meta.as_ref(),
        &k.c.clients,
        "test: close during a held push",
        true,
        arca_lake_testkit::now_ms(),
    )
    .await
    .unwrap();
    assert!(closed.not_acknowledged().is_empty(), "{closed:?}");
    let gc = closed.record.generation;
    assert!(gc > generation);
    // The held push goes out now: the node keeps the close, and so do the
    // nodes after it, so none acknowledges (whatever the leader evicts
    // before it sees the close is sent nowhere, and counted).
    second.reach();
    let t = Instant::now();
    loop {
        let rec = delete_fence::current(k.c.meta.as_ref()).await.unwrap();
        assert!(!rec.open, "reopened under the hold: {rec:?}");
        // The leader saw the close in a later pass (its gauge follows the
        // record it holds).
        if second.ctl.metrics.delete_fence.generation() >= gc {
            break;
        }
        assert!(t.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // A copy cached now stays: this leader's fence is closed.
    k.cache("e").await;
    second.passes(3).await;
    assert!(k.usage().await > 0);
    assert_eq!(k.watched_fence().await, (gc, false));
    assert_eq!(
        (second.sent.load(Ordering::SeqCst), second.refused()),
        (0, (0, 0))
    );

    // Released: the leader opens a later generation, the node acknowledges
    // it, and the copy cached under the close is evicted on every member,
    // none refused.
    let (_, still) = arca_lake_controller::delete_fence::release_and_push(
        k.c.meta.as_ref(),
        &k.c.clients,
        "test: release",
        arca_lake_testkit::now_ms(),
    )
    .await
    .unwrap();
    assert_eq!(still, Vec::<u64>::new());
    let reopened = opened_by(&k.c, &second.ctl, gc).await;
    k.evicted().await;
    k.watched_holds(reopened).await;
    assert!(second.sent.load(Ordering::SeqCst) > 0);
    assert_eq!(second.refused(), (0, 0));
    // What is left on the nodes is what was counted as left (the
    // placements the leader evicted before it saw the close, when no cache
    // node had acknowledged): left to reconciliation.
    let left = || u64::try_from(k.copies_on_watched() + k.copies_elsewhere()).unwrap();
    let t = Instant::now();
    // Three replicas per copy, none acknowledged.
    while left() != 3 * second.left_copies() {
        assert!(
            t.elapsed() < Duration::from_secs(20),
            "{} left, {} not sent",
            left(),
            second.left_copies()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    second.ctl.shutdown().await;
    k.c.shutdown().await;
}

/// A pool of its own (a close in it leaves the cluster's alone) with what
/// the gateway's deletes carry: the open fence, the incarnation and each
/// node's identity.
fn own_pool(c: &TestCluster) -> NodeClients {
    let gw = c.backend.node_clients();
    let pool = NodeClients::new(Duration::from_secs(5));
    pool.set_incarnation(gw.incarnation());
    pool.set_delete_fence(gw.delete_fence());
    assert!(pool.delete_fence().is_some());
    for n in &c.nodes {
        let addr = n.addr.to_string();
        pool.note_node_id(&addr, n.id);
        pool.note_identity(&addr, gw.noted_identity(&addr));
    }
    pool
}

/// Copies on the cache tier's groups, and the placements of `keys`.
async fn cached_state(c: &TestCluster, keys: &[&str]) -> (usize, usize) {
    let mut placed = 0;
    for key in keys {
        placed += c.cache_placements(BUCKET, key).await.len();
    }
    let mut copies = 0;
    for g in c.groups().await.iter().filter(|g| g.tier == CACHE_TIER) {
        for i in c.cache_node_indexes() {
            copies += c.shard_count(i, g.id);
        }
    }
    (copies, placed)
}

async fn cached_cluster(keys: &[&str]) -> (TestCluster, CacheTierConfig) {
    let c = TestCluster::start(ClusterOptions {
        groups: 1,
        cache_nodes: 3,
        cache_groups: 1,
        ..ClusterOptions::rs(3, 2, 1, 256 << 10, 0)
    })
    .await;
    s3::create_bucket(&c.backend, BUCKET).await.unwrap();
    for (i, key) in keys.iter().enumerate() {
        let d = payload(200 << 10, u8::try_from(i).unwrap());
        s3::put(&c.backend, BUCKET, key, d.clone(), &PutOptions::default())
            .await
            .unwrap();
        assert_eq!(s3::get(&c.backend, BUCKET, key).await.unwrap().0, d);
        c.wait_cached(BUCKET, key, 1, Duration::from_secs(10)).await;
    }
    let usage = arca_lake_metadata::ops::cache::usage(c.meta.as_ref(), CACHE_TIER)
        .await
        .unwrap();
    let cfg = CacheTierConfig {
        capacity_bytes: usage,
        high_watermark: 0.1,
        low_watermark: 0.0,
        ..ClusterOptions::default_cache()
    };
    (c, cfg)
}

const KEYS: [&str; 4] = ["a", "b", "c", "d"];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_accounts_for_a_population_during_the_pass() {
    let (c, mut cfg) = cached_cluster(&["a", "b"]).await;
    cfg.high_watermark = 0.75;
    cfg.low_watermark = 0.5;
    let body = payload(200 << 10, 42);
    s3::put(
        &c.backend,
        BUCKET,
        "late",
        body.clone(),
        &PutOptions::default(),
    )
    .await
    .unwrap();
    let map = c.backend.map();
    let addr = |id| map.node_addr(id).map(str::to_string);
    let pool = own_pool(&c);
    let count = AtomicU64::new(0);
    let observe = |step| {
        if step == EvictStep::Removed && count.fetch_add(1, Ordering::SeqCst) == 0 {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    assert_eq!(s3::get(&c.backend, BUCKET, "late").await.unwrap().0, body);
                    c.wait_cached(BUCKET, "late", 1, Duration::from_secs(10))
                        .await;
                });
            });
        }
    };
    let report = evict_tier_observed(c.meta.as_ref(), &pool, &cfg, &map.groups, &addr, &observe)
        .await
        .unwrap();
    assert_eq!(report.evicted, 2, "{report:?}");
    assert_eq!(report.usage_after, cfg.low_bytes());
    assert!(!report.over_watermark);
    assert_eq!(c.cache_placements(BUCKET, "late").await.len(), 1);
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn eviction_continues_past_a_full_page_of_pins_in_one_millisecond() {
    use arca_lake_metadata::ops::cache;
    let names: Vec<_> = (0..65).map(|i| format!("same-ms-{i}")).collect();
    let keys: Vec<_> = names.iter().map(String::as_str).collect();
    let (c, cfg) = cached_cluster(&keys).await;
    let store = c.meta.as_ref();
    for key in &keys {
        let generation = c.manifest(BUCKET, key).await.pointer.generation;
        cache::touch(store, &generation, 0, u64::MAX - 1)
            .await
            .unwrap();
    }
    let pinned = cache::lru_candidates(store, CACHE_TIER, 0, 64)
        .await
        .unwrap();
    assert_eq!(pinned.len(), 64);
    for (generation, _, _) in &pinned {
        cache::set_pinned(store, generation, true).await.unwrap();
    }
    let map = c.backend.map();
    let addr = |id| map.node_addr(id).map(str::to_string);
    let pool = own_pool(&c);
    let report = evict_tier(store, &pool, &cfg, &map.groups, &addr)
        .await
        .unwrap();
    assert_eq!(report.skipped_pinned, 64);
    assert_eq!(report.evicted, 1, "{report:?}");
    assert_eq!(cached_state(&c, &keys).await, (64, 64));
    for (generation, _, _) in &pinned {
        cache::set_pinned(store, generation, false).await.unwrap();
    }
    let report = evict_tier(store, &pool, &cfg, &map.groups, &addr)
        .await
        .unwrap();
    assert_eq!(report.evicted, 64);
    assert_eq!(report.usage_after, 0);
    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pin_after_lru_scan_preserves_placement_and_shards() {
    use arca_lake_metadata::ops::cache;
    let (c, cfg) = cached_cluster(&["a"]).await;
    let before = cached_state(&c, &["a"]).await;
    let generation = c.manifest(BUCKET, "a").await.pointer.generation;
    let map = c.backend.map();
    let addr = |id| map.node_addr(id).map(str::to_string);
    let pool = own_pool(&c);
    let observe = |step| {
        if step == EvictStep::Checked {
            let changed = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current()
                    .block_on(cache::set_pinned(c.meta.as_ref(), &generation, true))
                    .unwrap()
            });
            assert_eq!(changed, 1);
        }
    };
    let report = evict_tier_observed(c.meta.as_ref(), &pool, &cfg, &map.groups, &addr, &observe)
        .await
        .unwrap();
    assert_eq!(report.evicted, 0, "{report:?}");
    assert_eq!(report.usage_after, cfg.capacity_bytes);
    assert_eq!(cached_state(&c, &["a"]).await, before);
    cache::set_pinned(c.meta.as_ref(), &generation, false)
        .await
        .unwrap();
    let report = evict_tier(c.meta.as_ref(), &pool, &cfg, &map.groups, &addr)
        .await
        .unwrap();
    assert_eq!(report.evicted, 1);
    assert_eq!(cached_state(&c, &["a"]).await, (0, 0));
    c.shutdown().await;
}

/// E2: this process's fence closes during an eviction pass, after its
/// first eviction (here: when that eviction's delete is sent). No further
/// placement is removed: the rest of the tier stays placed with its
/// copies, and the pass reports `fenced`. Before (b8128a72) the pass
/// checked the fence once, at its start: it removed every other placement
/// and their deletes all failed locally, the copies orphaned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evict_pass_removes_no_placement_after_a_close() {
    let (c, cfg) = cached_cluster(&KEYS).await;
    let (copies, placed) = cached_state(&c, &KEYS).await;
    assert!(placed >= 4 && copies >= 4, "{copies} {placed}");
    let pool = own_pool(&c);
    let closed = Arc::new(AtomicU64::new(0));
    pool.set_fault_hook(Some({
        let (pool, closed) = (pool.clone(), Arc::clone(&closed));
        Arc::new(move |ctx| {
            if ctx.rpc == Rpc::DeleteShard && closed.fetch_add(1, Ordering::SeqCst) == 0 {
                pool.stop_deletes(false);
            }
            FaultAction::None
        })
    }));
    let map = c.backend.map();
    let addr_of = |id: u64| map.node_addr(id).map(str::to_string);
    let r = evict_tier(c.meta.as_ref(), &pool, &cfg, &map.groups, &addr_of)
        .await
        .unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 1, "{r:?}");
    assert!(
        r.evicted == 1 && r.delete_failures == 0 && r.fenced && r.stopped && r.over_watermark,
        "{r:?}"
    );
    assert_eq!(
        cached_state(&c, &KEYS).await,
        (copies - 1, placed - 1),
        "placements removed after the close"
    );
    assert_eq!(pool.stats().cleanup_refused, 0);
    c.shutdown().await;
}

/// E2: a close at the boundary between an entry's fence check and its
/// removal is not seen by that entry: that one placement is removed and
/// its delete fails locally, the copy left to cache reconciliation (the
/// documented residual of a check that is not atomic with the removal).
/// No further placement is removed. Positive control: a pass without a
/// close evicts every entry and deletes every copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_close_between_check_and_removal_costs_at_most_that_placement() {
    let (c, cfg) = cached_cluster(&KEYS).await;
    let (copies, placed) = cached_state(&c, &KEYS).await;
    let pool = own_pool(&c);
    let map = c.backend.map();
    let addr_of = |id: u64| map.node_addr(id).map(str::to_string);
    let checks = AtomicU64::new(0);
    let observe = |step: EvictStep| {
        if step == EvictStep::Checked && checks.fetch_add(1, Ordering::SeqCst) == 0 {
            pool.stop_deletes(false);
        }
    };
    let r = evict_tier_observed(
        c.meta.as_ref(),
        &pool,
        &cfg,
        &map.groups,
        &addr_of,
        &observe,
    )
    .await
    .unwrap();
    assert_eq!(checks.load(Ordering::SeqCst), 1, "{r:?}");
    assert!(
        r.evicted == 1 && r.delete_failures == 1 && r.fenced && r.stopped,
        "{r:?}"
    );
    // The copy stays (an orphan), every other placement too.
    assert_eq!(cached_state(&c, &KEYS).await, (copies, placed - 1));
    assert_eq!(pool.stats().cleanup_refused, 1);

    // Positive control: open again, no close.
    let pool = own_pool(&c);
    let r = evict_tier(c.meta.as_ref(), &pool, &cfg, &map.groups, &addr_of)
        .await
        .unwrap();
    assert!(
        r.evicted == placed - 1
            && r.delete_failures == 0
            && !r.fenced
            && !r.stopped
            && !r.over_watermark,
        "{r:?}"
    );
    assert_eq!(cached_state(&c, &KEYS).await, (1, 0));
    assert_eq!(pool.stats().cleanup_refused, 0);
    c.shutdown().await;
}

/// E2 (re-review): the fence closes and reopens (another generation, opened
/// per node) during a pass, after its first eviction. The pass stops at the
/// next check: the new generation has not been pushed to every node yet, so
/// a further eviction could only leave its copies. Before, the check tested
/// only for a closed fence, and the pass removed every other placement and
/// left every copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopen_during_a_pass_stops_it_until_the_round_ends() {
    let (c, cfg) = cached_cluster(&KEYS).await;
    let (copies, placed) = cached_state(&c, &KEYS).await;
    let pool = own_pool(&c);
    let generation = pool.delete_fence().unwrap();
    let map = c.backend.map();
    let addr_of = |id: u64| map.node_addr(id).map(str::to_string);
    let removed = AtomicU64::new(0);
    let observe = |step: EvictStep| {
        if step == EvictStep::Removed && removed.fetch_add(1, Ordering::SeqCst) == 0 {
            pool.stop_deletes(false);
            pool.open_delete_fence_on_ack(Some(generation + 1));
        }
    };
    let r = evict_tier_observed(
        c.meta.as_ref(),
        &pool,
        &cfg,
        &map.groups,
        &addr_of,
        &observe,
    )
    .await
    .unwrap();
    assert!(
        r.evicted == 1 && r.fenced && r.stopped && r.over_watermark,
        "{r:?}"
    );
    // The first eviction's copy is left (its delete was not sent: no node
    // has acknowledged the new generation), every other placement stays.
    assert_eq!(cached_state(&c, &KEYS).await, (copies, placed - 1));
    assert_eq!(pool.stats().cleanup_left, 1);
    assert_eq!(pool.stats().cleanup_refused, 0);
    c.shutdown().await;
}
