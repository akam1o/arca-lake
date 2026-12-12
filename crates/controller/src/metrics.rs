//! Process metrics (Prometheus text exposition, no dependencies) and the
//! health/metrics HTTP endpoint.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// The delete fence: the record this leader holds and each node's last
/// reported generation (Phase 3.9).
#[derive(Debug, Default)]
pub struct FenceView {
    inner: std::sync::Mutex<FenceInner>,
    /// The metadata store was seen locked or replaced under this process
    /// (Phase 3.11, `trip`): the next health pass closes the fence with an
    /// operator hold. Kept across leadership terms.
    suspect: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Debug, Default)]
struct FenceInner {
    /// Drawn at the process's start (see `LeaderView::opener`).
    opener: u64,
    generation: u64,
    open: bool,
    /// Leader token of the last complete round of node reports.
    round: u64,
    /// The lineage counter this process last wrote (Phase 3.10 review).
    lineage: u64,
    nodes: std::collections::HashMap<u64, (u64, bool)>,
}

impl FenceView {
    /// The flag a [`crate::trip::Trip`] sets.
    #[must_use]
    pub fn suspect_flag(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        std::sync::Arc::clone(&self.suspect)
    }

    /// Whether the store was seen locked or replaced and not yet acted on.
    #[must_use]
    pub fn restore_suspected(&self) -> bool {
        self.suspect.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Acted on: the fence was closed with a hold.
    pub fn clear_suspected(&self) {
        self.suspect
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// The lineage counter this process last wrote.
    pub fn lineage(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .lineage
    }

    /// Remember the lineage counter written (never lowered: passes that
    /// write it may finish out of order).
    pub fn set_lineage(&self, v: u64) {
        let mut g = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.lineage = g.lineage.max(v);
    }

    /// The generation of the record held (0: none yet).
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .generation
    }

    /// Remember the record held.
    pub fn set_record(&self, r: &arca_lake_metadata::ops::delete_fence::DeleteFenceRecord) {
        let mut g = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        g.generation = r.generation;
        g.open = r.open;
    }

    /// This process's opener value (drawn once, never 0).
    pub fn opener(&self) -> u64 {
        let mut g = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if g.opener == 0 {
            use std::hash::{BuildHasher as _, Hasher as _};
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u128(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos()),
            );
            h.write_u32(std::process::id());
            g.opener = h.finish().max(1);
        }
        g.opener
    }

    /// The highest generation any node reported, open or closed.
    #[must_use]
    pub fn max_generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .nodes
            .values()
            .map(|n| n.0)
            .max()
            .unwrap_or(0)
    }

    /// A round of node reports finished in the term of `token`.
    pub fn finish_round(&self, token: u64) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .round = token;
    }

    /// Whether a whole round of node reports was collected in this term.
    #[must_use]
    pub fn round_done(&self, token: u64) -> bool {
        token != 0
            && self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .round
                == token
    }

    /// Remember what node `id` reported (a generation no cluster reaches
    /// is not taken into account: one buggy or hostile node must not stop
    /// every close).
    pub fn note_node(&self, id: u64, generation: u64, open: bool) {
        if generation > arca_lake_metadata::ops::delete_fence::MAX_GENERATION {
            return;
        }
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .nodes
            .insert(id, (generation, open));
    }

    /// The lowest generation every node would open: a node's open
    /// generation, or one above a closed one (a node never reopens a
    /// generation it holds closed).
    #[must_use]
    pub fn highest_reported(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .nodes
            .values()
            .map(|&(g, open)| if open { g } else { g.saturating_add(1) })
            .max()
            .unwrap_or(0)
    }

    /// `(generation, open, nodes reporting it, nodes behind or ahead)`.
    #[must_use]
    pub fn summary(&self) -> (u64, bool, u64, u64) {
        let g = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let at = g
            .nodes
            .values()
            .filter(|n| **n == (g.generation, g.open))
            .count() as u64;
        (g.generation, g.open, at, g.nodes.len() as u64 - at)
    }
}

/// Reason labels of `arca_controller_repair_groups` (Phase 3.14), in the
/// order of [`Metrics::repair_groups_by_reason`]; "none": a `Repairing`
/// group with no status yet.
pub const REPAIR_REASONS: [&str; 8] = [
    "progressing",
    "temporarily-blocked",
    "awaiting-capacity",
    "awaiting-nodes",
    "data-unrecoverable",
    "permanently-blocked",
    "awaiting-failure-domain",
    "none",
];

/// One count of the retired queue and the pending index
/// (`metadata::ops::gc::queue_counts`): `started_ms` before its
/// transaction, `finished_ms` after it (0 before the first).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcSnapshot {
    /// Retired generations waiting for GC.
    pub retired: u64,
    /// Pending generations.
    pub pending: u64,
    /// Either count exceeded its cap (the counts are then lower bounds).
    pub truncated: bool,
    /// Retired generations checked and found with no chunk record and no
    /// cache placement (a lower bound).
    pub retired_shardless: u64,
    /// Wall clock before the read, Unix ms.
    pub started_ms: u64,
    /// Wall clock after the read, Unix ms.
    pub finished_ms: u64,
}

/// Counters and gauges of one controller process.
#[derive(Debug, Default)]
pub struct Metrics {
    /// GC work by stage (Phase 3.6).
    pub gc: crate::gc::GcStats,
    /// Write admission (Phase 3.6): devices, state machines, decisions.
    pub admission: crate::admission::Tracker,
    /// The delete fence as this leader holds it and nodes reported it
    /// (Phase 3.9, ADR-0023).
    pub delete_fence: FenceView,
    /// Deletes a node (or this process) refused for the delete fence.
    pub delete_fence_refusals_total: AtomicU64,
    /// Health passes that found the storage nodes ahead of the metadata
    /// (Phase 3.10: restored without `recovery begin`) and held the fence.
    pub delete_fence_metadata_behind_total: AtomicU64,
    /// Durable capacity totals of the last admission pass.
    pub capacity: std::sync::Mutex<crate::admission::Totals>,
    /// GC backlog, logical bytes, after the last GC pass.
    pub gc_backlog_bytes: AtomicU64,
    /// Whether this process currently holds leadership.
    pub leader: AtomicBool,
    /// Current fencing token (0 when not leader).
    pub leader_token: AtomicU64,
    /// The leader token whose term completed a health pass (Phase 3.13):
    /// until then node health is what an earlier leader recorded, stale
    /// by the failover gap, and no repair decision is made on it.
    pub health_seen_term: AtomicU64,
    /// Leadership acquisitions.
    pub leader_acquired_total: AtomicU64,
    /// Leadership losses (renewal failed or fenced).
    pub leader_lost_total: AtomicU64,
    /// GC passes completed.
    pub gc_passes_total: AtomicU64,
    /// Generations collected.
    pub gc_collected_total: AtomicU64,
    /// Shards deleted by GC and reconciliation.
    pub shards_deleted_total: AtomicU64,
    /// Generations skipped because they were still referenced (invariant
    /// violations; should stay 0).
    pub gc_skipped_referenced_total: AtomicU64,
    /// Repairs started.
    pub repairs_started_total: AtomicU64,
    /// Repairs that reached `Active`.
    pub repairs_completed_total: AtomicU64,
    /// Chunks reconstructed.
    pub chunks_reconstructed_total: AtomicU64,
    /// Scheduler iterations that ended in an error (any task).
    pub task_errors_total: AtomicU64,
    /// Nodes considered unhealthy at the last health pass.
    pub nodes_unhealthy: AtomicU64,
    /// Nodes known at the last health pass.
    pub nodes_total: AtomicU64,
    /// Nodes that answered the last health pass without refusing shard
    /// writes that lack the cluster's incarnation (ADR-0037: not strict
    /// yet, or an earlier release).
    pub nodes_write_ownership_lenient: AtomicU64,
    /// Cache entries evicted.
    pub cache_evicted_total: AtomicU64,
    /// Evict passes fenced at their start: they evicted nothing because
    /// this process's delete fence was not open, or not yet pushed to every
    /// node once (ADR-0023).
    pub evict_fenced_passes_total: AtomicU64,
    /// Evict passes that stopped part-way: the delete fence closed (or
    /// reopened, not yet pushed to every node) during the pass (follow-up
    /// E2).
    pub evict_stopped_passes_total: AtomicU64,
    /// Cache usage (bytes) after the last eviction pass (last tier).
    pub cache_usage_bytes: AtomicU64,
    /// Whether the last eviction pass could not reach the low watermark.
    pub cache_over_watermark: AtomicBool,
    /// Chunks promoted to a higher durable tier.
    pub chunks_promoted_total: AtomicU64,
    /// Chunks demoted to a lower durable tier.
    pub chunks_demoted_total: AtomicU64,
    /// Chunks moved between groups of a tier by rebalancing (Phase 3.8).
    pub rebalance_moved_chunks_total: AtomicU64,
    /// Logical bytes moved by rebalancing.
    pub rebalance_moved_bytes_total: AtomicU64,
    /// Chunks rebalancing skipped or failed to move.
    pub rebalance_skipped_chunks_total: AtomicU64,
    /// Imbalance of the move in progress, per mille (0: none planned).
    pub rebalance_imbalance_permille: AtomicU64,
    /// Rebalance passes stopped at a target's placement threshold or
    /// compaction need (Phase 3.10, R-93).
    pub rebalance_capacity_stops_total: AtomicU64,
    /// A tiering pass is moving chunks (rebalancing yields to it, R-93).
    pub tiering_active: std::sync::atomic::AtomicBool,
    /// Held by a tiering pass from its start to its end: the tiering record
    /// is acknowledged only by whoever holds it (ADR-0035 §10.1: a new
    /// generation after the pass that read the previous one).
    pub tiering_gate: tokio::sync::Mutex<()>,
    /// Cache-group repairs started (RFC-006 §5.9).
    pub cache_repairs_started_total: AtomicU64,
    /// Cache-group repairs completed.
    pub cache_repairs_completed_total: AtomicU64,
    /// Cache shards reconstructed by the controller.
    pub cache_chunks_reconstructed_total: AtomicU64,
    /// Scrub passes completed (RFC-008 §8.8).
    pub scrub_passes_total: AtomicU64,
    /// Shards deep-verified by scrubbing.
    pub scrub_shards_verified_total: AtomicU64,
    /// Bytes read by scrubbing.
    pub scrub_bytes_total: AtomicU64,
    /// Node or metadata errors during scrubbing.
    pub scrub_errors_total: AtomicU64,
    /// Groups past their scrub interval at the last pass.
    pub scrub_groups_overdue: AtomicU64,
    /// Integrity findings by class (`Finding::ALL` order; 8 classes):
    /// cumulative detections (a shard found on every pass until repaired
    /// counts each time).
    pub integrity_findings_total: [AtomicU64; 8],
    /// Open repair tasks by class: distinct stripes unresolved now (R-56).
    pub integrity_findings_open: [AtomicU64; 8],
    /// Scrubbed shards that are not findings of their own, by class
    /// ([`SCRUB_SHARD_CLASSES`] order, 0.2.0): kept for reclaim, kept for
    /// reclaim but damaged (also counted under its damage class), held by
    /// an operation in progress, and not classified (information missing
    /// or racing; also counted as a scrub error).
    pub scrub_shard_classes_total: [AtomicU64; 4],
    /// Durable groups rebuilding a member whose former node does not
    /// answer: one shard of redundancy short until the rebuild ends (R-65).
    pub groups_reduced_redundancy: AtomicU64,
    /// Groups whose members break their recorded failure domain (two in
    /// one domain, or one whose domain is unknown), per the last repair
    /// pass (ADR-0038, R-119).
    pub groups_failure_domain_violations: AtomicU64,
    /// Groups of several members without a recorded failure domain: no
    /// member of theirs is moved until one is set (ADR-0038).
    pub groups_failure_domain_unrecorded: AtomicU64,
    /// Of those, groups with a member down or a repair under way: a
    /// failure there is not repaired until a domain is recorded (ADR-0038).
    pub groups_failure_domain_unrecorded_at_risk: AtomicU64,
    /// Member moves refused by the failure-domain rule (ADR-0038).
    pub failure_domain_refusals_total: AtomicU64,
    /// Leader term of the last failure-domain findings logged. Not
    /// exported.
    pub failure_domain_audit_term: AtomicU64,
    /// Retired generations waiting for GC after the last pass (counted up
    /// to a cap) and the age of the oldest (R-64).
    pub gc_backlog: AtomicU64,
    /// See `gc_backlog`.
    pub gc_backlog_oldest_age_seconds: AtomicU64,
    /// The last successful count of the retired queue and the pending
    /// index in one transaction, with the times around it (R-110 cohort
    /// accounting); exported from one lock so the values belong together.
    pub gc_snapshot: std::sync::Mutex<GcSnapshot>,
    /// Snapshot reads that failed (the snapshot then keeps its last value
    /// and times).
    pub gc_snapshot_failures_total: AtomicU64,
    /// Stripe repair tasks in metadata.
    pub repair_queue_depth: AtomicU64,
    /// When the repair queue was last counted (ms; the count is paged and
    /// runs at most every 30 s, Phase 3.11 M4). Not exported.
    pub repair_queue_counted_ms: AtomicU64,
    /// Tasks in `Unrecoverable`.
    pub repair_tasks_unrecoverable: AtomicU64,
    /// Tasks in `Failed`.
    pub repair_tasks_failed: AtomicU64,
    /// Group repairs that failed in a pass while the others went on
    /// (Phase 3.10 audit).
    pub repair_group_errors_total: AtomicU64,
    /// Repairs whose target was replaced because it was gone or kept
    /// failing (Phase 3.13, R-104).
    pub repair_retargets_total: AtomicU64,
    /// Per scheduled task (Phase 4.0): passes run, the last pass's
    /// duration and the longest, ms. The next pass starts an interval after
    /// one ends: a pass as long as its interval halves its rate.
    pub passes: std::sync::Mutex<std::collections::BTreeMap<&'static str, (u64, u64, u64)>>,
    /// Per scheduled task (Phase 4.1, ADR-0033): when its running pass
    /// started, unix ms (0: none running).
    pub running: std::sync::Mutex<std::collections::BTreeMap<&'static str, u64>>,
    /// The last full reconciliation sweep this process measured, ms (0:
    /// none yet; Phase 4.1, ADR-0033: rebalancing's settle time).
    pub reconcile_sweep_ms: AtomicU64,
    /// Rebalancing's settle time in effect at its last pass, ms (ADR-0033).
    pub rebalance_settle_ms: AtomicU64,
    /// `Repairing` groups by the reason of their status at the last repair
    /// pass (Phase 3.14; index: [`REPAIR_REASONS`], the last one "none":
    /// no status yet).
    pub repair_groups_by_reason: [AtomicU64; 8],
    /// Seconds since the `Repairing` group that waited longest last made
    /// progress (its status's `last_progress_ms`, else `since_ms`), and
    /// that group (0: none).
    pub repair_longest_stall_seconds: AtomicU64,
    /// See [`Self::repair_longest_stall_seconds`].
    pub repair_longest_stall_group: AtomicU64,
    /// The longest repair attempt of the last repair pass, milliseconds.
    pub repair_attempt_max_ms: AtomicU64,
    /// `(group, node)` reconciliations that failed (other than a node not
    /// answering) and were passed over until the next sweep (Phase 3.14).
    pub reconcile_errors_total: AtomicU64,
    /// Generations a tiering pass could not examine (an error reading its
    /// records) and passed over until the next sweep (Phase 3.14).
    pub tiering_errors_total: AtomicU64,
    /// Capacity reservations of member moves at the last repair pass
    /// (Phase 3.14, ADR-0032), and the bytes they still need.
    pub capacity_reservations: AtomicU64,
    /// See [`Self::capacity_reservations`].
    pub capacity_reserved_bytes: AtomicU64,
    /// Reservations released because they no longer described their
    /// group's move (completed, retargeted, never begun, or a former
    /// leader's).
    pub capacity_reservations_released_total: AtomicU64,
    /// Moves not started because the reservation found the target's room
    /// taken by other moves.
    pub capacity_reservation_refusals_total: AtomicU64,
    /// Verification results of repair targets (Phase 3.14, differential
    /// verification).
    pub verify_cache: std::sync::Arc<crate::repair::VerifyCache>,
    /// `Repairing` groups whose repair waits (nodes, capacity, an operator,
    /// unrecoverable data) rather than progressing (Phase 3.13).
    pub groups_repair_waiting: AtomicU64,
    /// Health passes that found a node at another incarnation of the
    /// cluster's sequence or above it (Phase 3.10 review).
    pub incarnation_conflicts_total: AtomicU64,
    /// Health passes that found a node holding another identity than the
    /// one the cluster gave it (Phase 3.11, R-100; the node is quarantined).
    pub nodes_quarantined_total: AtomicU64,
    /// Fresh heartbeats of controllers and gateways that read a schema
    /// below `schema_write` once it is 5 or later (ADR-0039), as of the
    /// last health pass.
    pub procs_below_schema: AtomicU64,
    /// Health passes that found a node holding an identity the metadata
    /// does not know (restored from before it; Phase 3.11 review): nothing
    /// pushed to it until confirmed.
    pub identity_unconfirmed_total: AtomicU64,
    /// Health passes that found an earlier release where a node had
    /// acknowledged an identity: no fence pushed to it (Phase 3.12).
    pub identity_unverifiable_total: AtomicU64,
    /// Retired records reclaimed (Phase 3.12, ADR-0028).
    pub reclaimed_total: AtomicU64,
    /// Payload bytes of the records reclaimed (Phase 3.13).
    pub reclaimed_bytes_total: AtomicU64,
    /// Nodes that defer deletes (or did not answer), at the last reclaim
    /// pass (Phase 3.13).
    pub nodes_deferring: AtomicU64,
    /// A reclaim pass ran in this process (until then deferral is unknown
    /// and GC's deletes are not counted as room).
    pub deferral_known: std::sync::atomic::AtomicBool,
    /// Physical bytes given back to the devices, for write admission
    /// (Phase 3.13): what reclaims removed, and what GC deleted while no
    /// node defers (a deferred delete gives nothing back before its
    /// reclaim, a retention later).
    pub room_returned_bytes: AtomicU64,
    /// GC's deleted bytes already looked at for `room_returned_bytes`.
    pub gc_bytes_seen: AtomicU64,
    /// Reclaims a node refused (its retention, sequence or fence checks).
    pub reclaim_refused_total: AtomicU64,
    /// Retired records (or nodes) a reclaim pass skipped on an error,
    /// retried on the next pass.
    pub reclaim_errors_total: AtomicU64,
    /// Nodes that do not defer deletes (an earlier release, or retention
    /// 0): R-94(b) is not bounded on them (last reclaim pass).
    pub nodes_not_deferring: AtomicU64,
    /// Groups whose current move this leader started as a planned move
    /// (a drain keeps no request once its move is under way; re-review).
    /// Lost with the leadership: the next leader takes them as failure
    /// work, the safe side.
    pub planned_moves: std::sync::Mutex<std::collections::BTreeSet<u64>>,
    /// Serializes this process's lineage reads, writes and remembered
    /// value (health pass, GC, reconciliation).
    pub lineage_lock: tokio::sync::Mutex<()>,
    /// Stripe repairs that committed.
    pub stripe_repairs_succeeded_total: AtomicU64,
    /// Stripe repair attempts that failed.
    pub stripe_repairs_failed_total: AtomicU64,
    /// Shards rewritten by stripe repair.
    pub shards_rewritten_total: AtomicU64,
    /// Bytes written by stripe repair.
    pub repair_bytes_total: AtomicU64,
    /// 0 = no open findings; 1 = repairs pending or failed; 2 = unrecoverable
    /// stripes present.
    pub data_integrity_status: AtomicU64,
    /// Multipart roots verified by the manifest scrub (RFC-008 §8.6).
    pub manifest_roots_verified_total: AtomicU64,
    /// Manifest findings (dangling references, mismatches, layout).
    pub manifest_findings_total: AtomicU64,
    /// Manifest findings of the last manifest scrub.
    pub manifest_findings: AtomicU64,
    /// Cluster phase as last read (0 Active, 1 ReadOnly, 2 Restoring,
    /// 3 VerificationPending, 4 RecoveryRequired; RFC-015 §5.3).
    pub cluster_phase: AtomicU64,
    /// Scheduler passes skipped because the cluster state did not admit
    /// them (RFC-015 §5.6).
    pub passes_skipped_by_state_total: AtomicU64,
    /// Recovery passes that did work (catch-up or verification pages).
    pub recovery_passes_total: AtomicU64,
    /// Upgrade finalize step in progress (0 none, 1 requested … 5 format
    /// write raised; RFC-014 §5.5).
    pub upgrade_step: AtomicU64,
    /// Writes refused by the cluster-state guard in controller passes.
    pub guard_refusals_total: AtomicU64,
    /// TLS counters of the node clients (ADR-0017); unset = plaintext.
    pub tls: std::sync::OnceLock<std::sync::Arc<arca_lake_protocol::tls::TlsStats>>,
    /// Counters of the leader's node pools, shared by every term's pool
    /// (cache cleanup refusals and failures, R-117).
    pub node_rpc: Arc<arca_lake_protocol::client::RpcStats>,
    /// Groups in `Repairing` at the last repair pass.
    pub groups_repairing: AtomicU64,
    /// Current byte budget of an adaptive scrub (ADR-0018).
    pub scrub_rate_bytes_per_second: AtomicU64,
    /// Times an adaptive scrub halved its budget under load.
    pub scrub_throttles_total: AtomicU64,
}

/// Metric label of each finding class, in `Finding::ALL` order.
pub const FINDING_LABELS: [&str; 8] = [
    "missing_shard",
    "checksum_mismatch",
    "truncated_shard",
    "invalid_header",
    "unexpected_shard",
    "stale_placement_epoch",
    "metadata_data_mismatch",
    "unrecoverable_stripe",
];

/// Metric label of each scrub shard class of
/// [`Metrics::scrub_shard_classes_total`].
pub const SCRUB_SHARD_CLASSES: [&str; 4] = [
    "retained_for_reclaim",
    "retained_damaged",
    "in_flight",
    "unclassified",
];

impl Metrics {
    /// A pass of the scheduled task `task` starts at `now_ms` (Phase 4.1).
    pub fn note_pass_start(&self, task: &'static str, now_ms: u64) {
        self.running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(task, now_ms);
    }

    /// Record one pass of the scheduled task `task` (Phase 4.0).
    pub fn note_pass(&self, task: &'static str, took: std::time::Duration) {
        self.running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(task, 0);
        let ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
        let mut p = self
            .passes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let e = p.entry(task).or_insert((0, 0, 0));
        e.0 += 1;
        e.1 = ms;
        e.2 = e.2.max(ms);
    }

    /// Record a GC snapshot read: its counts and times when it succeeded
    /// (`counts` Some), else one more failure and the last snapshot kept.
    pub fn note_gc_snapshot(
        &self,
        counts: Option<&arca_lake_metadata::ops::gc::QueueCounts>,
        started_ms: u64,
        finished_ms: u64,
    ) {
        let Some(q) = counts else {
            self.gc_snapshot_failures_total
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        *self
            .gc_snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = GcSnapshot {
            retired: q.retired as u64,
            pending: q.pending as u64,
            truncated: q.truncated,
            retired_shardless: q.retired_shardless as u64,
            started_ms,
            finished_ms,
        };
    }

    /// Prometheus text exposition.
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn render(&self) -> String {
        use std::fmt::Write as _;
        let g = |n: &str, v: u64| format!("# TYPE {n} gauge\n{n} {v}\n");
        let c = |n: &str, v: u64| format!("# TYPE {n} counter\n{n} {v}\n");
        let mut out = String::new();
        out += &g(
            "arca_controller_leader",
            u64::from(self.leader.load(Ordering::Relaxed)),
        );
        out += &g(
            "arca_controller_leader_token",
            self.leader_token.load(Ordering::Relaxed),
        );
        let (generation, open, at, off) = self.delete_fence.summary();
        out += &g("arca_controller_delete_fence_generation", generation);
        out += &g("arca_controller_delete_fence_open", u64::from(open));
        out += &g("arca_controller_delete_fence_nodes_current", at);
        out += &g("arca_controller_delete_fence_nodes_stale", off);
        out += &c(
            "arca_controller_delete_fence_refusals_total",
            self.delete_fence_refusals_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_delete_fence_metadata_behind_total",
            self.delete_fence_metadata_behind_total
                .load(Ordering::Relaxed),
        );
        for (name, v) in [
            (
                "arca_controller_leader_acquired_total",
                &self.leader_acquired_total,
            ),
            ("arca_controller_leader_lost_total", &self.leader_lost_total),
            ("arca_controller_gc_passes_total", &self.gc_passes_total),
            (
                "arca_controller_gc_collected_total",
                &self.gc_collected_total,
            ),
            (
                "arca_controller_shards_deleted_total",
                &self.shards_deleted_total,
            ),
            (
                "arca_controller_gc_skipped_referenced_total",
                &self.gc_skipped_referenced_total,
            ),
            (
                "arca_controller_repairs_started_total",
                &self.repairs_started_total,
            ),
            (
                "arca_controller_repairs_completed_total",
                &self.repairs_completed_total,
            ),
            (
                "arca_controller_chunks_reconstructed_total",
                &self.chunks_reconstructed_total,
            ),
            ("arca_controller_task_errors_total", &self.task_errors_total),
        ] {
            out += &c(name, v.load(Ordering::Relaxed));
        }
        out += &g(
            "arca_controller_nodes_unhealthy",
            self.nodes_unhealthy.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_nodes_write_ownership_lenient",
            self.nodes_write_ownership_lenient.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_nodes_registered",
            self.nodes_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_groups_repairing",
            self.groups_repairing.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_scrub_rate_bytes_per_second",
            self.scrub_rate_bytes_per_second.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_scrub_throttles_total",
            self.scrub_throttles_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cache_evicted_total",
            self.cache_evicted_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_evict_fenced_passes_total",
            self.evict_fenced_passes_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_evict_stopped_passes_total",
            self.evict_stopped_passes_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_cache_usage_bytes",
            self.cache_usage_bytes.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_cache_over_watermark",
            u64::from(self.cache_over_watermark.load(Ordering::Relaxed)),
        );
        out += &c(
            "arca_controller_chunks_promoted_total",
            self.chunks_promoted_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_chunks_demoted_total",
            self.chunks_demoted_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_rebalance_moved_chunks_total",
            self.rebalance_moved_chunks_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_rebalance_moved_bytes_total",
            self.rebalance_moved_bytes_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_rebalance_skipped_chunks_total",
            self.rebalance_skipped_chunks_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_incarnation_conflicts_total",
            self.incarnation_conflicts_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_nodes_quarantined_total",
            self.nodes_quarantined_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_procs_below_schema",
            self.procs_below_schema.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_identity_unconfirmed_total",
            self.identity_unconfirmed_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_identity_unverifiable_total",
            self.identity_unverifiable_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_reclaimed_total",
            self.reclaimed_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_reclaim_refused_total",
            self.reclaim_refused_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_reclaim_errors_total",
            self.reclaim_errors_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_nodes_not_deferring",
            self.nodes_not_deferring.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_reclaimed_bytes_total",
            self.reclaimed_bytes_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_repair_group_errors_total",
            self.repair_group_errors_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_repair_retargets_total",
            self.repair_retargets_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_failure_domain_refusals_total",
            self.failure_domain_refusals_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_reconcile_errors_total",
            self.reconcile_errors_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_tiering_errors_total",
            self.tiering_errors_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_capacity_reservations",
            self.capacity_reservations.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_capacity_reserved_bytes",
            self.capacity_reserved_bytes.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_capacity_reservations_released_total",
            self.capacity_reservations_released_total
                .load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_capacity_reservation_refusals_total",
            self.capacity_reservation_refusals_total
                .load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_repair_verify_shards_read_total",
            self.verify_cache.shards_read.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_repair_verify_passes_differential_total",
            self.verify_cache
                .passes_differential
                .load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_repair_verify_passes_full_total",
            self.verify_cache.passes_full.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_groups_repair_waiting",
            self.groups_repair_waiting.load(Ordering::Relaxed),
        );
        {
            let p = self
                .passes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let _ = writeln!(out, "# TYPE arca_controller_passes_total counter");
            for (task, (n, _, _)) in &p {
                let _ = writeln!(out, "arca_controller_passes_total{{task=\"{task}\"}} {n}");
            }
            #[allow(clippy::cast_precision_loss)]
            for (name, idx) in [
                ("arca_controller_pass_last_seconds", 1),
                ("arca_controller_pass_max_seconds", 2),
            ] {
                let _ = writeln!(out, "# TYPE {name} gauge");
                for (task, v) in &p {
                    let ms = if idx == 1 { v.1 } else { v.2 };
                    let _ = writeln!(out, "{name}{{task=\"{task}\"}} {}", ms as f64 / 1000.0);
                }
            }
        }
        {
            let r = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let _ = writeln!(
                out,
                "# TYPE arca_controller_pass_running_since_seconds gauge"
            );
            for (task, since) in &r {
                let _ = writeln!(
                    out,
                    "arca_controller_pass_running_since_seconds{{task=\"{task}\"}} {}",
                    since / 1000
                );
            }
        }
        #[allow(clippy::cast_precision_loss)]
        let sweep = self.reconcile_sweep_ms.load(Ordering::Relaxed) as f64 / 1000.0;
        let _ = writeln!(
            out,
            "# TYPE arca_controller_reconcile_sweep_last_seconds gauge\narca_controller_reconcile_sweep_last_seconds {sweep}"
        );
        out += &g(
            "arca_controller_rebalance_settle_seconds",
            self.rebalance_settle_ms.load(Ordering::Relaxed) / 1000,
        );
        let _ = writeln!(out, "# TYPE arca_controller_repair_groups gauge");
        for (i, reason) in REPAIR_REASONS.iter().enumerate() {
            let _ = writeln!(
                out,
                "arca_controller_repair_groups{{reason=\"{reason}\"}} {}",
                self.repair_groups_by_reason[i].load(Ordering::Relaxed)
            );
        }
        out += &g(
            "arca_controller_repair_longest_stall_seconds",
            self.repair_longest_stall_seconds.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_repair_longest_stall_group",
            self.repair_longest_stall_group.load(Ordering::Relaxed),
        );
        #[allow(clippy::cast_precision_loss)]
        let attempt = self.repair_attempt_max_ms.load(Ordering::Relaxed) as f64 / 1000.0;
        let _ = writeln!(
            out,
            "# TYPE arca_controller_repair_attempt_max_seconds gauge\narca_controller_repair_attempt_max_seconds {attempt}"
        );
        out += &c(
            "arca_controller_rebalance_capacity_stops_total",
            self.rebalance_capacity_stops_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_rebalance_imbalance_permille",
            self.rebalance_imbalance_permille.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cache_repairs_started_total",
            self.cache_repairs_started_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cache_repairs_completed_total",
            self.cache_repairs_completed_total.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cache_chunks_reconstructed_total",
            self.cache_chunks_reconstructed_total
                .load(Ordering::Relaxed),
        );
        for (name, v) in [
            (
                "arca_controller_scrub_passes_total",
                &self.scrub_passes_total,
            ),
            (
                "arca_controller_scrub_shards_verified_total",
                &self.scrub_shards_verified_total,
            ),
            ("arca_controller_scrub_bytes_total", &self.scrub_bytes_total),
            (
                "arca_controller_scrub_errors_total",
                &self.scrub_errors_total,
            ),
            (
                "arca_controller_stripe_repairs_succeeded_total",
                &self.stripe_repairs_succeeded_total,
            ),
            (
                "arca_controller_stripe_repairs_failed_total",
                &self.stripe_repairs_failed_total,
            ),
            (
                "arca_controller_shards_rewritten_total",
                &self.shards_rewritten_total,
            ),
            (
                "arca_controller_repair_bytes_total",
                &self.repair_bytes_total,
            ),
            (
                "arca_controller_manifest_roots_verified_total",
                &self.manifest_roots_verified_total,
            ),
            (
                "arca_controller_manifest_findings_total",
                &self.manifest_findings_total,
            ),
        ] {
            out += &c(name, v.load(Ordering::Relaxed));
        }
        out += "# TYPE arca_controller_integrity_findings_open gauge\n";
        for (label, v) in FINDING_LABELS.iter().zip(&self.integrity_findings_open) {
            let _ = writeln!(
                out,
                "arca_controller_integrity_findings_open{{class=\"{label}\"}} {}",
                v.load(Ordering::Relaxed)
            );
        }
        out += "# TYPE arca_controller_scrub_shard_classes_total counter\n";
        for (label, v) in SCRUB_SHARD_CLASSES
            .iter()
            .zip(&self.scrub_shard_classes_total)
        {
            let _ = writeln!(
                out,
                "arca_controller_scrub_shard_classes_total{{class=\"{label}\"}} {}",
                v.load(Ordering::Relaxed)
            );
        }
        out += "# TYPE arca_controller_integrity_findings_total counter\n";
        for (label, v) in FINDING_LABELS.iter().zip(&self.integrity_findings_total) {
            let _ = writeln!(
                out,
                "arca_controller_integrity_findings_total{{class=\"{label}\"}} {}",
                v.load(Ordering::Relaxed)
            );
        }
        for (name, v) in [
            (
                "arca_controller_scrub_groups_overdue",
                &self.scrub_groups_overdue,
            ),
            (
                "arca_controller_repair_queue_depth",
                &self.repair_queue_depth,
            ),
            (
                "arca_controller_groups_reduced_redundancy",
                &self.groups_reduced_redundancy,
            ),
            (
                "arca_controller_groups_failure_domain_violations",
                &self.groups_failure_domain_violations,
            ),
            (
                "arca_controller_groups_failure_domain_unrecorded",
                &self.groups_failure_domain_unrecorded,
            ),
            (
                "arca_controller_groups_failure_domain_unrecorded_at_risk",
                &self.groups_failure_domain_unrecorded_at_risk,
            ),
            ("arca_controller_gc_backlog", &self.gc_backlog),
            (
                "arca_controller_gc_backlog_oldest_age_seconds",
                &self.gc_backlog_oldest_age_seconds,
            ),
            (
                "arca_controller_repair_tasks_unrecoverable",
                &self.repair_tasks_unrecoverable,
            ),
            (
                "arca_controller_repair_tasks_failed",
                &self.repair_tasks_failed,
            ),
            (
                "arca_controller_data_integrity_status",
                &self.data_integrity_status,
            ),
            ("arca_controller_manifest_findings", &self.manifest_findings),
            ("arca_controller_cluster_phase", &self.cluster_phase),
            ("arca_controller_upgrade_step", &self.upgrade_step),
        ] {
            out += &g(name, v.load(Ordering::Relaxed));
        }
        for (name, v) in [
            (
                "arca_controller_passes_skipped_by_state_total",
                &self.passes_skipped_by_state_total,
            ),
            (
                "arca_controller_recovery_passes_total",
                &self.recovery_passes_total,
            ),
            (
                "arca_controller_guard_refusals_total",
                &self.guard_refusals_total,
            ),
        ] {
            out += &c(name, v.load(Ordering::Relaxed));
        }
        out += &g(
            "arca_controller_backpressure_state",
            self.admission.worst().code(),
        );
        let t = *self
            .capacity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let _ = writeln!(out, "# TYPE arca_controller_capacity_bytes gauge");
        for (kind, v) in [
            ("total", t.total),
            ("usable", t.usable),
            ("headroom", t.headroom),
            ("reserved", t.reserved),
            ("reclaimable", t.reclaimable),
            ("inflight", t.inflight),
        ] {
            let _ = writeln!(out, "arca_controller_capacity_bytes{{kind=\"{kind}\"}} {v}");
        }
        out += &g(
            "arca_controller_gc_backlog_bytes",
            self.gc_backlog_bytes.load(Ordering::Relaxed),
        );
        let snap = *self
            .gc_snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        out += &g(
            "arca_controller_gc_snapshot_retired_generations",
            snap.retired,
        );
        out += &g(
            "arca_controller_gc_snapshot_pending_generations",
            snap.pending,
        );
        out += &g(
            "arca_controller_gc_snapshot_retired_shardless_generations",
            snap.retired_shardless,
        );
        out += &g(
            "arca_controller_gc_snapshot_truncated",
            u64::from(snap.truncated),
        );
        for (name, ms) in [
            (
                "arca_controller_gc_snapshot_started_timestamp_seconds",
                snap.started_ms,
            ),
            (
                "arca_controller_gc_snapshot_finished_timestamp_seconds",
                snap.finished_ms,
            ),
        ] {
            let _ = writeln!(
                out,
                "# TYPE {name} gauge\n{name} {}.{:03}",
                ms / 1000,
                ms % 1000
            );
        }
        out += &c(
            "arca_controller_gc_snapshot_failures_total",
            self.gc_snapshot_failures_total.load(Ordering::Relaxed),
        );
        out += &g(
            "arca_controller_gc_backlog_physical_bytes",
            t.gc_backlog_physical,
        );
        out += &g(
            "arca_controller_gc_reclaim_bytes_per_second",
            t.gc_reclaim_per_s,
        );
        out += &g(
            "arca_controller_admission_excluded_groups",
            t.excluded_groups,
        );
        out += &g(
            "arca_controller_capacity_domain_conflicts",
            t.domain_conflicts,
        );
        out += &g(
            "arca_controller_capacity_domain_unverified",
            t.domain_unverified,
        );
        let _ = writeln!(out, "# TYPE arca_controller_gc_stage_seconds histogram");
        for (stage, h) in self.gc.stages() {
            h.snapshot().render_prometheus(
                &mut out,
                "arca_controller_gc_stage_seconds",
                &format!("stage=\"{stage}\""),
            );
        }
        let _ = writeln!(out, "# TYPE arca_controller_gc_transactions_total counter");
        for (kind, v) in [
            ("verify", &self.gc.txn_verify),
            ("finish", &self.gc.txn_finish),
            ("root_step", &self.gc.txn_root_step),
        ] {
            let _ = writeln!(
                out,
                "arca_controller_gc_transactions_total{{kind=\"{kind}\"}} {}",
                v.load(Ordering::Relaxed)
            );
        }
        out += &c(
            "arca_controller_gc_reclaimed_bytes_total",
            self.gc.reclaimed_bytes.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_gc_roots_collected_total",
            self.gc.collected_roots.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_gc_parts_retired_total",
            self.gc.parts_retired.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cleanup_refused_total",
            self.node_rpc.cleanup_refused.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cleanup_failed_total",
            self.node_rpc.cleanup_failed.load(Ordering::Relaxed),
        );
        out += &c(
            "arca_controller_cleanup_left_total",
            self.node_rpc.cleanup_left.load(Ordering::Relaxed),
        );
        out += &arca_lake_protocol::tls::render_metrics(
            "arca_controller",
            self.tls.get().map(|t| &**t),
        );
        // HELP lines from the metric registry (RFC-013 §7).
        arca_lake_common::metrics::annotate(&out)
    }

    /// `/healthz` body.
    #[must_use]
    pub fn health_json(&self) -> String {
        format!(
            "{{\"status\":\"ok\",\"leader\":{},\"token\":{}}}\n",
            self.leader.load(Ordering::Relaxed),
            self.leader_token.load(Ordering::Relaxed)
        )
    }
}

/// Serve `/metrics` and `/healthz` over a minimal HTTP/1.1 responder until
/// `shutdown` resolves. Each connection handles one request.
pub async fn serve_http(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        let (mut socket, _) = tokio::select! {
            r = listener.accept() => match r {
                Ok(c) => c,
                Err(_) => continue,
            },
            _ = shutdown.changed() => return,
        };
        let metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 2048];
            let Ok(Ok(n)) =
                tokio::time::timeout(std::time::Duration::from_secs(5), socket.read(&mut buf))
                    .await
            else {
                return;
            };
            let request = String::from_utf8_lossy(&buf[..n]);
            let path = request
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("/");
            let (status, content_type, body) = match path {
                "/metrics" => (
                    "200 OK",
                    "text/plain; version=0.0.4; charset=utf-8",
                    metrics.render(),
                ),
                "/healthz" | "/" => ("200 OK", "application/json", metrics.health_json()),
                _ => ("404 Not Found", "text/plain", "not found\n".to_string()),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arca_lake_metadata::ops::gc::QueueCounts;
    use arca_lake_protocol::client::NodeClients;

    fn value(text: &str, name: &str) -> String {
        text.lines()
            .find_map(|l| l.strip_prefix(&format!("{name} ")))
            .unwrap_or_else(|| panic!("{name} not rendered:\n{text}"))
            .to_string()
    }

    /// The GC snapshot is exported from one value: a successful read sets
    /// its counts and times together; a failed read only counts the failure
    /// and keeps the last snapshot, whose times then show its age.
    #[test]
    fn the_gc_snapshot_is_exported_whole_and_kept_on_a_failed_read() {
        let m = Metrics::default();
        let text = m.render();
        for (name, want) in [
            ("arca_controller_gc_snapshot_retired_generations", "0"),
            ("arca_controller_gc_snapshot_pending_generations", "0"),
            ("arca_controller_gc_snapshot_truncated", "0"),
            (
                "arca_controller_gc_snapshot_started_timestamp_seconds",
                "0.000",
            ),
            (
                "arca_controller_gc_snapshot_finished_timestamp_seconds",
                "0.000",
            ),
            ("arca_controller_gc_snapshot_failures_total", "0"),
        ] {
            assert_eq!(value(&text, name), want, "{name}");
        }
        let q = QueueCounts {
            retired: 3,
            pending: 2,
            truncated: true,
            retired_shardless: 1,
        };
        m.note_gc_snapshot(Some(&q), 1_800_000_000_123, 1_800_000_000_456);
        m.note_gc_snapshot(None, 1_800_000_030_000, 1_800_000_030_100);
        let text = m.render();
        for (name, want) in [
            ("arca_controller_gc_snapshot_retired_generations", "3"),
            ("arca_controller_gc_snapshot_pending_generations", "2"),
            (
                "arca_controller_gc_snapshot_retired_shardless_generations",
                "1",
            ),
            ("arca_controller_gc_snapshot_truncated", "1"),
            (
                "arca_controller_gc_snapshot_started_timestamp_seconds",
                "1800000000.123",
            ),
            (
                "arca_controller_gc_snapshot_finished_timestamp_seconds",
                "1800000000.456",
            ),
            ("arca_controller_gc_snapshot_failures_total", "1"),
        ] {
            assert_eq!(value(&text, name), want, "{name}");
        }
        // Milliseconds below 100 keep their leading zeros.
        m.note_gc_snapshot(Some(&QueueCounts::default()), 1_000_007, 1_000_050);
        let text = m.render();
        assert_eq!(
            value(
                &text,
                "arca_controller_gc_snapshot_started_timestamp_seconds"
            ),
            "1000.007"
        );
        assert_eq!(
            value(
                &text,
                "arca_controller_gc_snapshot_finished_timestamp_seconds"
            ),
            "1000.050"
        );
    }

    /// The leader's pools count cleanup refusals and failures into the
    /// process's counters, which survive a term's pool and are exported
    /// apart.
    #[test]
    fn cleanup_refusals_and_failures_of_every_terms_pool_are_exported_apart() {
        let m = Metrics::default();
        for _term in 0..2 {
            let pool = NodeClients::new(std::time::Duration::from_secs(1))
                .with_stats(Arc::clone(&m.node_rpc));
            pool.note_cleanup_error(&tonic::Status::failed_precondition(
                "identity rejected: the delete was not decided for this node's disk",
            ));
            pool.note_cleanup_error(&tonic::Status::unavailable("transport error"));
            pool.note_cleanup_error(&tonic::Status::deadline_exceeded("timeout"));
            pool.note_cleanup_left();
        }
        let text = m.render();
        assert!(
            text.contains("\narca_controller_cleanup_refused_total 2\n"),
            "{text}"
        );
        assert!(
            text.contains("\narca_controller_cleanup_failed_total 4\n"),
            "{text}"
        );
        assert!(
            text.contains("\narca_controller_cleanup_left_total 2\n"),
            "{text}"
        );
    }
}
