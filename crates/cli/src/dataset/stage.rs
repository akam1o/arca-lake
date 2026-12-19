//! One invocation, one bounded pass. No durable claims or resume tokens.

use std::collections::{BTreeMap, HashSet};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arca_lake_gateway::cluster::{
    ClusterBackend, ClusterConfig, StagingBatch, StagingFailure, StagingMode, StagingTimings,
};
use arca_lake_metadata::ops::dataset::{self, Lookup, Retained};
use arca_lake_metadata::{KvError, KvStore, MetaError};
use arca_lake_tiering::cache::CacheTierConfig;
use futures::{FutureExt, StreamExt, stream};
use serde::Serialize;

use super::{Args, LOOKUP_WINDOW, MAX_CHUNKS, Manifest, read_manifest};
use crate::{NodeRpcArgs, ProfileArgs, fail};

#[derive(Debug, clap::Args)]
pub(crate) struct StageArgs {
    #[command(flatten)]
    input: Args,
    /// Verify only, or explicitly fill missing copies before verifying.
    #[arg(long, value_enum, default_value = "verify")]
    mode: Mode,
    /// Maximum logical input bytes, including warm copies.
    #[arg(long)]
    max_bytes: u64,
    /// Maximum input chunks across distinct versions (at most 1,000,000).
    #[arg(long)]
    max_chunks: usize,
    /// Minimum interval between distinct entry starts, in ms (0–60000).
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u64).range(..=60_000))]
    min_entry_interval_ms: u64,
    /// Concurrent key histories or ordinary version traversals during preflight (1–8).
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u8).range(1..=8))]
    preflight_parallelism: u8,
    /// FoundationDB admission and read priority of this job's metadata
    /// transactions. `background` reduces competition with client
    /// transactions but can be refused under load or while degraded.
    #[arg(long, value_enum, default_value = "normal")]
    metadata_priority: MetadataPriority,
    /// Cache capacity in bytes; required for fill. Match the controller.
    #[arg(long)]
    cache_capacity_bytes: Option<u64>,
    /// Match the gateway's per-chunk cache limit (0 = unlimited).
    #[arg(long, default_value_t = 0)]
    cache_max_chunk_bytes: u64,
    /// Durable tier whose admission state gates fills.
    #[arg(long, default_value = "default")]
    tier: String,
    #[command(flatten)]
    rpc: NodeRpcArgs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Verify,
    Fill,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum MetadataPriority {
    Normal,
    Background,
}

impl StageArgs {
    #[cfg_attr(not(feature = "fdb"), allow(dead_code))]
    pub(crate) fn background_metadata(&self) -> bool {
        self.metadata_priority == MetadataPriority::Background
    }
}

impl StageArgs {
    fn config(&self) -> Result<ClusterConfig, String> {
        let capacity = self.cache_capacity_bytes.unwrap_or_default();
        if self.mode == Mode::Fill && capacity == 0 {
            return Err("fill requires a positive --cache-capacity-bytes".into());
        }
        if self.tier.is_empty() || self.max_chunks > MAX_CHUNKS {
            return Err("invalid durable tier or chunk limit".into());
        }
        // The backend requires a valid write profile. Staging never creates
        // source objects; decoding uses each retained chunk's own layout.
        Ok(ClusterConfig {
            profile: ProfileArgs {
                k: 2,
                m: 1,
                chunk_bytes: 4 << 20,
                small_threshold: 0,
                failure_domain: "host".into(),
            }
            .profile(),
            tier: self.tier.clone(),
            lease: Duration::from_secs(60),
            chunk_batch: 64,
            shard_frame_bytes: 256 << 10,
            node_timeout: Duration::from_secs(10),
            rpc_policy: Some(self.rpc.policy()),
            tls: self.rpc.tls.context(arca_lake_protocol::tls::Role::Admin)?,
            cache: Some(CacheTierConfig {
                tier: self.input.cache_tier.clone(),
                capacity_bytes: capacity,
                // Only the controller evicts. Insertions use the hard capacity.
                high_watermark: 1.0,
                low_watermark: 0.0,
                max_cacheable_bytes: self.cache_max_chunk_bytes,
                admit_after_misses: 1,
                max_populations_in_flight: 1,
            }),
            read_parallelism: 1,
            population_queue_depth: 1,
            populations_per_node: 1,
            write_pipeline: 1,
            failed_write_settle: arca_lake_gateway::cluster::FAILED_WRITE_SETTLE,
            multipart_min_part_bytes: 5 << 20,
            process_id: "dataset-stage".into(),
            heartbeat: None,
            admission_without_controller: false,
            record_access: false,
            access: arca_lake_gateway::cluster::access::AccessConfig::default(),
            commit_queue: arca_lake_gateway::cluster::commit_queue::CommitQueueConfig::default(),
        })
    }
}

#[derive(Default, Serialize)]
struct Timings {
    metadata_open: u64,
    backend_open: u64,
    preflight: u64,
    execution: u64,
    backend_shutdown: u64,
}

fn elapsed_us(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

#[derive(Serialize)]
struct ExecutionCosts {
    records: u64,
    fill: u64,
    readback: u64,
    verification_checks: u64,
}

impl From<StagingTimings> for ExecutionCosts {
    fn from(t: StagingTimings) -> Self {
        let us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        Self {
            records: us(t.records),
            fill: us(t.fill),
            readback: us(t.readback),
            verification_checks: us(t.verification_checks),
        }
    }
}

#[derive(Serialize)]
struct Report {
    format: u32,
    mode: Mode,
    entries: usize,
    duplicates: usize,
    preflight_retries: u8,
    preflight_parallelism: u8,
    metadata_priority: MetadataPriority,
    pacing_wait_ms: u64,
    timings_us: Timings,
    execution_us: ExecutionCosts,
    checked: usize,
    checked_chunks: usize,
    checked_bytes: u64,
    inserted_bytes: u64,
    verified_inserted_bytes: u64,
    cleanup_unconfirmed_copies: u64,
    last_checked_ms: Option<u64>,
    failed_index: Option<usize>,
    admission_reason: Option<&'static str>,
    check_reason: Option<&'static str>,
    error: Option<&'static str>,
}

#[cfg(test)]
pub(super) async fn bind<S: KvStore>(
    store: &S,
    manifest: &Manifest,
) -> Result<Vec<(usize, Retained)>, String> {
    bind_with_limit(store, manifest, LOOKUP_WINDOW).await
}

// Do not forward backend strings: they can contain keys or node addresses.
fn preflight_reason(error: &MetaError) -> Option<&'static str> {
    match error {
        MetaError::Kv(KvError::Locked(_)) => Some("metadata locked"),
        MetaError::Kv(KvError::Replaced(_) | KvError::ClusterState(_)) => Some("cluster changed"),
        _ => None,
    }
}

fn preflight_error(error: &MetaError, fallback: &str) -> String {
    preflight_reason(error).map_or_else(
        || fallback.to_owned(),
        |reason| format!("staging preflight failed: {reason}"),
    )
}

async fn context<S: KvStore>(store: &S) -> Result<dataset::Context, String> {
    let gate = dataset::context(store)
        .await
        .map_err(|e| preflight_error(&e, "cannot read staging context or cluster not readable"))?;
    super::checked_context(gate).map_err(String::from)
}

fn require_object(index: usize, result: Lookup) -> Result<Box<Retained>, String> {
    match result {
        Lookup::Object(binding) => Ok(binding),
        Lookup::Missing => Err(format!("entry {index}: missing version")),
        Lookup::DeleteMarker => Err(format!("entry {index}: delete marker")),
    }
}

pub(super) async fn bind_with_limit<S: KvStore>(
    store: &S,
    manifest: &Manifest,
    parallelism: usize,
) -> Result<Vec<(usize, Retained)>, String> {
    if !(1..=LOOKUP_WINDOW).contains(&parallelism) {
        return Err("invalid preflight parallelism".into());
    }
    let mut seen = HashSet::new();
    let unique: Vec<_> = manifest
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| seen.insert(*e))
        .collect();
    let mut bound = Vec::with_capacity(unique.len());
    // Bound speculative work to one history page of distinct requests.
    // A key can have many versions, interleaved with unrelated keys.
    for window in unique.chunks(dataset::VERSION_BATCH) {
        let mut by_key = BTreeMap::new();
        for &(index, entry) in window {
            by_key
                .entry((&entry.bucket, &entry.key))
                .or_insert_with(Vec::new)
                .push((index, entry.version_id.as_str()));
        }
        // Retire groups by first occurrence so a failed lookup can stop
        // later work without masking earlier missing versions.
        let mut groups: Vec<_> = by_key.into_iter().collect();
        groups.sort_unstable_by_key(|(_, requests)| requests[0].0);
        let mut reads = stream::iter(groups)
            .map(|((bucket, key), requests)| async move {
                let results = super::lookup_versions(store, bucket, key, &requests).await;
                (requests, results)
            })
            .buffered(parallelism);
        let mut rows = Vec::with_capacity(window.len());
        while let Some((requests, results)) = reads.next().await {
            let results = match results {
                Ok(results) => results,
                Err(error) => {
                    let index = requests[0].0;
                    let mut message =
                        format!("cannot resolve version batch starting at entry {index}");
                    if let Some(reason) = preflight_reason(&error) {
                        message.push_str(": ");
                        message.push_str(reason);
                    }
                    rows.push((index, Err(message)));
                    break;
                }
            };
            rows.extend(
                requests
                    .into_iter()
                    .zip(results)
                    .map(|((i, _), result)| (i, require_object(i, result))),
            );
        }
        rows.sort_unstable_by_key(|(index, _)| *index);
        for (index, result) in rows {
            bound.push((index, *result?));
        }
    }
    Ok(bound)
}

async fn execute<S: KvStore + 'static>(
    backend: &ClusterBackend<S>,
    args: &StageArgs,
    manifest: &Manifest,
) -> Result<Report, String> {
    let start = Instant::now();
    let before = context(backend.metadata().as_ref()).await?;
    execute_from(backend, args, manifest, before, start).await
}

fn same_cache_targets(
    old: &arca_lake_gateway::cluster::ClusterMap,
    new: &arca_lake_gateway::cluster::ClusterMap,
    tier: &str,
) -> bool {
    // Health probes update last_seen_ms without changing the map. An
    // unrelated map advance must not spend the one retry on a heartbeat.
    let same_node = |id| {
        let (Some(a), Some(b)) = (old.nodes.get(&id), new.nodes.get(&id)) else {
            return false;
        };
        a.id == b.id
            && a.address == b.address
            && a.labels == b.labels
            && a.devices == b.devices
            && a.registered_ms == b.registered_ms
    };
    let target = |g: &&arca_lake_metadata::records::GroupRecord| g.is_cache() && g.tier == tier;
    old.groups.values().filter(target).count() == new.groups.values().filter(target).count()
        && old.groups.values().filter(target).all(|g| {
            new.groups.get(&g.id) == Some(g) && g.members.iter().all(|m| same_node(m.node_id))
        })
}

async fn execute_from<S: KvStore + 'static>(
    backend: &ClusterBackend<S>,
    args: &StageArgs,
    manifest: &Manifest,
    mut before: dataset::Context,
    start: Instant,
) -> Result<Report, String> {
    if !before.same_incarnation(backend.cluster().incarnation) {
        return Err("cluster changed before staging preflight".into());
    }
    let store = backend.metadata().as_ref();
    for retries in 0..=1 {
        let initial_map = backend.map();
        let parallelism = usize::from(args.preflight_parallelism);
        let bound = bind_with_limit(store, manifest, parallelism).await?;
        let bindings: Vec<_> = bound.iter().map(|(_, b)| b).collect();
        let mode = match args.mode {
            Mode::Verify => StagingMode::Verify,
            Mode::Fill => StagingMode::AdmittedFill,
        };
        let batch = StagingBatch::with_preflight_parallelism(
            backend,
            &bindings,
            args.max_chunks,
            args.max_bytes,
            mode,
            parallelism,
        )
        .await
        .map_err(|e| match StagingFailure::from_error(&e) {
            Some(StagingFailure::ByteBudget) => {
                "staging preflight failed: dataset exceeds --max-bytes"
            }
            Some(StagingFailure::ChunkBudget) => {
                "staging preflight failed: dataset exceeds --max-chunks"
            }
            Some(StagingFailure::MetadataLocked) => "staging preflight failed: metadata locked",
            Some(StagingFailure::ClusterChanged) => "cluster changed during staging preflight",
            Some(StagingFailure::OtherTier) => {
                "staging preflight failed: copy on another cache tier"
            }
            Some(StagingFailure::ChunkLimit) => {
                "staging preflight failed: chunk exceeds --cache-max-chunk-bytes"
            }
            Some(StagingFailure::VersionGone) => {
                "staging preflight failed: version no longer retained"
            }
            Some(StagingFailure::BindingUnreadable) => {
                "staging preflight failed: cannot decode version binding"
            }
            Some(StagingFailure::RetainedMetadata) => {
                "staging preflight failed: inconsistent retained metadata"
            }
            _ => "staging preflight failed: check budgets, version bindings and cache tier",
        })?;
        let after = context(store).await?;
        if before != after {
            if !before.only_map_advanced(&after) {
                break;
            }
            // Durable repair progress also advances the global map. Only
            // a change to actual fill targets warrants another preflight.
            if args.mode == Mode::Fill {
                let fresh = backend
                    .refresh_map()
                    .await
                    .map_err(|e| preflight_error(&e, "cannot refresh staging map"))?;
                let boundary = context(store).await?;
                if after != boundary && !after.only_map_advanced(&boundary) {
                    break;
                }
                if !same_cache_targets(&initial_map, &fresh, &args.input.cache_tier) {
                    before = boundary;
                    continue;
                }
            }
        }
        let preflight = elapsed_us(start);
        let executing = Instant::now();
        let mut report = run_batch(
            backend,
            args,
            manifest.entries.len(),
            &bound,
            batch,
            retries,
            crate::wait_for_shutdown(),
        )
        .await;
        report.timings_us.preflight = preflight;
        report.timings_us.execution = elapsed_us(executing);
        return Ok(report);
    }
    Err("cluster changed during staging preflight".into())
}

fn commit_unknown(source: Option<&(dyn std::error::Error + Send + Sync + 'static)>) -> bool {
    matches!(
        source.and_then(|e| e.downcast_ref::<arca_lake_metadata::KvError>()),
        Some(arca_lake_metadata::KvError::CommitUnknown(_))
    )
}

fn execution_reason(check: StagingFailure) -> Option<&'static str> {
    match check {
        StagingFailure::MissingCopy => Some("missing_copy"),
        StagingFailure::OtherTier => Some("other_tier"),
        StagingFailure::TargetChanged => Some("target_changed"),
        StagingFailure::ReadBack => Some("read_back"),
        StagingFailure::SourceRead => Some("source_read"),
        StagingFailure::CacheWrite => Some("cache_write"),
        StagingFailure::NodeCapacity => Some("node_capacity"),
        StagingFailure::PlacementConflict => Some("placement_conflict"),
        StagingFailure::PlacementMetadata => Some("placement_metadata"),
        StagingFailure::MetadataLocked => Some("metadata_locked"),
        StagingFailure::ClusterChanged => Some("cluster_changed"),
        StagingFailure::VersionGone => Some("version_gone"),
        StagingFailure::BindingUnreadable => Some("binding_unreadable"),
        StagingFailure::RetainedMetadata => Some("retained_metadata"),
        StagingFailure::UsageUnavailable => Some("usage_unavailable"),
        StagingFailure::ChunkLimit => Some("chunk_limit"),
        StagingFailure::ByteBudget | StagingFailure::ChunkBudget | StagingFailure::Capacity => None,
    }
}

async fn run_batch<S: KvStore + 'static>(
    backend: &ClusterBackend<S>,
    args: &StageArgs,
    entries: usize,
    bound: &[(usize, Retained)],
    mut batch: StagingBatch<'_, S>,
    preflight_retries: u8,
    shutdown: impl Future<Output = ()> + Send,
) -> Report {
    let baseline = backend.cache_stats();
    let cleanup_before = backend.node_clients().stats().cleanup_left;
    let mut error = None;
    let mut admission_reason = None;
    let mut check_reason = None;
    let interval = Duration::from_millis(args.min_entry_interval_ms);
    let mut next = tokio::time::Instant::now();
    let mut waited = Duration::ZERO;
    // Never race a write against shutdown by dropping its future. Poll
    // the same signal listener at safe chunk boundaries instead.
    tokio::pin!(shutdown);
    while batch.progress().checked < bound.len() {
        let now = tokio::time::Instant::now();
        let cancelled = tokio::select! {
            biased;
            () = &mut shutdown => true,
            () = async {
                if now < next {
                    tokio::time::sleep_until(next).await;
                }
            } => false,
        };
        if now < next {
            waited += now.elapsed();
        }
        if cancelled {
            error = Some("cancelled");
            break;
        }
        if !interval.is_zero() {
            // Never accumulate missed slots and spend them in a burst.
            next = tokio::time::Instant::now() + interval;
        }
        let mut interrupted = false;
        let result = batch
            .advance_interruptible(|| {
                interrupted = shutdown.as_mut().now_or_never().is_some();
                interrupted
            })
            .await;
        if let Err(failure) = result {
            let check = StagingFailure::from_error(&failure);
            admission_reason = arca_lake_gateway::cluster::admission::staging_reason(&failure);
            error = Some(if interrupted {
                "cancelled"
            } else if admission_reason.is_some() {
                "admission"
            } else if commit_unknown(failure.source()) {
                "commit_unknown"
            } else if check == Some(StagingFailure::Capacity) {
                "capacity"
            } else {
                check_reason = check.and_then(execution_reason);
                "check_failed"
            });
            break;
        }
    }
    let p = batch.progress();
    Report {
        format: 1,
        mode: args.mode,
        entries,
        preflight_retries,
        preflight_parallelism: args.preflight_parallelism,
        metadata_priority: args.metadata_priority,
        pacing_wait_ms: u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
        timings_us: Timings::default(),
        execution_us: batch.timings().into(),
        duplicates: entries - bound.len(),
        checked: p.checked,
        checked_chunks: p.chunks,
        checked_bytes: p.bytes,
        inserted_bytes: backend.cache_stats().sync_inserted_bytes - baseline.sync_inserted_bytes,
        verified_inserted_bytes: p.inserted_bytes,
        cleanup_unconfirmed_copies: backend.node_clients().stats().cleanup_left - cleanup_before,
        last_checked_ms: p.last_checked_ms,
        failed_index: bound.get(p.checked).map(|(index, _)| *index),
        admission_reason,
        check_reason,
        error,
    }
}

pub(crate) async fn stage<S: KvStore + 'static>(
    store: Arc<S>,
    args: &StageArgs,
    metadata_open: Duration,
) -> ExitCode {
    let manifest = match read_manifest(&args.input) {
        Ok(m) => m,
        Err(e) => return fail(e),
    };
    let allowed: HashSet<_> = args.input.allowed.iter().collect();
    if let Some(index) = manifest
        .entries
        .iter()
        .position(|e| !allowed.contains(&e.bucket))
    {
        return fail(format!("entry {index}: bucket outside operator scope"));
    }
    let config = match args.config() {
        Ok(c) => c,
        Err(e) => return fail(e),
    };
    let opening = Instant::now();
    let backend = match ClusterBackend::open_existing(store, config).await {
        Ok(backend) => backend,
        Err(e) => {
            return fail(preflight_error(
                &e,
                "cannot open existing cluster for staging",
            ));
        }
    };
    let open_us = elapsed_us(opening);
    let result = execute(&backend, args, &manifest).await;
    let closing = Instant::now();
    backend.shutdown().await;
    let mut report = match result {
        Ok(r) => r,
        Err(e) => return fail(e),
    };
    report.timings_us.backend_open = open_us;
    report.timings_us.backend_shutdown = elapsed_us(closing);
    report.timings_us.metadata_open = u64::try_from(metadata_open.as_micros()).unwrap_or(u64::MAX);
    match serde_json::to_string(&report) {
        Ok(json) => println!("{json}"),
        Err(e) => return fail(e),
    }
    if report.error.is_some() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arca_lake_metadata::mem::MemKv;
    use arca_lake_metadata::ops::admission::{AdmissionRecord, TierAdmission};
    use arca_lake_metadata::ops::{bucket, cache, compat};
    use arca_lake_metadata::records::Versioning;
    use arca_lake_testkit::{CACHE_TIER, ClusterOptions, TestCluster, s3};
    use clap::Parser;

    fn args() -> Box<StageArgs> {
        let cli = crate::Cli::try_parse_from([
            "arca-lake",
            "admin",
            "--cluster-file",
            "unused",
            "dataset-stage",
            "--manifest",
            "inputs.json",
            "--cache-tier",
            CACHE_TIER,
            "--allow-bucket",
            "inputs",
            "--max-chunks",
            "3",
            "--max-bytes",
            "262156",
            "--insecure-plaintext",
        ])
        .unwrap();
        let crate::Command::Admin(crate::AdminArgs {
            command: crate::AdminCommand::DatasetStage(args),
            ..
        }) = cli.command
        else {
            unreachable!()
        };
        args
    }

    #[tokio::test]
    async fn verify_default_never_initializes_an_empty_store() {
        let mut args = args();
        assert_eq!(args.mode, Mode::Verify);
        assert_eq!(args.preflight_parallelism, 8);
        let store = Arc::new(MemKv::default());
        assert!(
            ClusterBackend::open_existing(store.clone(), args.config().unwrap())
                .await
                .is_err()
        );
        assert_eq!(compat::gate(store.as_ref()).await.unwrap().schema, None);
        args.mode = Mode::Fill;
        assert!(args.config().is_err());
        args.cache_capacity_bytes = Some(0);
        assert!(args.config().is_err());
    }

    #[tokio::test]
    async fn startup_overlaps_identity_scan_but_requires_admission_and_fence() {
        use arca_lake_metadata::{MetaError, Txn, keys};
        use std::sync::atomic::Ordering;

        let store = Arc::new(super::super::tests::Yielding::default());
        compat::init(
            store.as_ref(),
            &arca_lake_gateway::capabilities(),
            "fixture",
            1,
        )
        .await
        .unwrap();
        let mut tx = store.begin().await.unwrap();
        tx.set(&keys::node_identity(1), b"bad");
        tx.commit().await.unwrap();
        let open = || ClusterBackend::open_existing(store.clone(), args().config().unwrap());
        store.peak.store(0, Ordering::Relaxed);
        let backend = open().await.unwrap();
        assert_eq!(store.peak.load(Ordering::Relaxed), 2);
        backend.shutdown().await;

        for key in [keys::admission(), keys::delete_fence()] {
            let mut tx = store.begin().await.unwrap();
            tx.set(&key, b"bad");
            tx.commit().await.unwrap();
            assert!(matches!(open().await, Err(MetaError::Codec(_))));
            let mut tx = store.begin().await.unwrap();
            tx.clear(&key);
            tx.commit().await.unwrap();
        }
    }

    const CHUNK: u64 = 256 << 10;

    fn admit<S: KvStore + 'static>(b: &ClusterBackend<S>) {
        b.cluster().admission.observe(
            Some(AdmissionRecord {
                incarnation: b.cluster().incarnation,
                ttl_ms: 30_000,
                computed_ms: arca_lake_testkit::now_ms(),
                tiers: vec![
                    TierAdmission {
                        tier: "default".into(),
                        ..TierAdmission::default()
                    },
                    TierAdmission {
                        tier: CACHE_TIER.into(),
                        ..TierAdmission::default()
                    },
                ],
                ..AdmissionRecord::default()
            }),
            std::time::Instant::now(),
        );
    }

    #[tokio::test]
    async fn protected_capacity_refusal_precedes_storage_io() {
        use arca_lake_controller::groups::CacheProtection;

        let store = Arc::new(MemKv::default());
        let mut cluster = TestCluster::start_with(
            store.clone(),
            ClusterOptions {
                groups: 1,
                cache_nodes: 3,
                cache_protection: CacheProtection::ErasureCoding {
                    scheme: "rs-gf8-v1".into(),
                    data_shards: 2,
                    parity_shards: 1,
                },
                ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
            },
        )
        .await;
        bucket::create_bucket(store.as_ref(), "inputs", Versioning::Enabled, 1)
            .await
            .unwrap();
        s3::put(
            &cluster.backend,
            "inputs",
            "one",
            vec![1].into(),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        let version_id = cluster.manifest("inputs", "one").await.pointer.version_id;
        let manifest = Manifest {
            format: 1,
            entries: vec![super::super::Entry {
                bucket: "inputs".into(),
                key: "one".into(),
                version_id,
            }],
        };
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(1);
        let backend = ClusterBackend::open_existing(store, args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        // Even with no durable quorum the protected size is known from
        // metadata. Trying to read the one logical byte would fail first.
        cluster.stop_node(0).await;
        cluster.stop_node(1).await;
        let report = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(report.error, Some("capacity"));
        assert_eq!(backend.integrity_stats().unreadable_reads, 0);
        assert_eq!(report.cleanup_unconfirmed_copies, 0);
        assert_eq!(report.inserted_bytes, 0);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    async fn overwritten_inputs<S: KvStore + 'static>(
        store: &Arc<S>,
    ) -> (TestCluster<S>, Manifest) {
        inputs_with_options(
            store,
            CHUNK + 11,
            ClusterOptions {
                groups: 1,
                cache_nodes: 1,
                ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
            },
        )
        .await
    }

    async fn inputs_with_options<S: KvStore + 'static>(
        store: &Arc<S>,
        second_size: u64,
        options: ClusterOptions,
    ) -> (TestCluster<S>, Manifest) {
        let cluster = TestCluster::start_with(store.clone(), options).await;
        bucket::create_bucket(store.as_ref(), "inputs", Versioning::Enabled, 1)
            .await
            .unwrap();
        let mut manifest = Manifest {
            format: 1,
            entries: vec![],
        };
        for (size, copies) in [(1, 2), (usize::try_from(second_size).unwrap(), 1), (44, 0)] {
            s3::put(
                &cluster.backend,
                "inputs",
                "a/b",
                vec![7; size].into(),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            let version = cluster.manifest("inputs", "a/b").await.pointer.version_id;
            for _ in 0..copies {
                manifest.entries.push(super::super::Entry {
                    bucket: "inputs".into(),
                    key: "a/b".into(),
                    version_id: version.clone(),
                });
            }
        }
        (cluster, manifest)
    }

    #[tokio::test]
    async fn uncontended_pool_fill() {
        Box::pin(exercise_pool_fill(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn uncontended_pool_fill_fdb() {
        Box::pin(exercise_pool_fill(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_pool_fill<S: KvStore + 'static>(inner: S) {
        use arca_lake_gateway::cluster::StagingPool;
        use arca_lake_metadata::kv::measure_transactions;
        let store = Arc::new(inner);
        let (cluster, manifest) = inputs_with_options(
            &store,
            1,
            ClusterOptions {
                groups: 1,
                cache_nodes: 1,
                ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
            },
        )
        .await;
        let backend = ClusterBackend::open_existing(store.clone(), args().config().unwrap())
            .await
            .unwrap();
        let inputs = bind(store.as_ref(), &manifest).await.unwrap();
        let pool = StagingPool::new(&backend, 2, 1, 1);
        let mut direct = StagingBatch::new(&backend, &[&inputs[0].1], 1, 1, StagingMode::Fill)
            .await
            .unwrap();
        let mut pooled = pool
            .admit(&[&inputs[1].1], StagingMode::Fill)
            .await
            .unwrap();
        let mut peer = pool
            .admit(&[&inputs[1].1], StagingMode::Fill)
            .await
            .unwrap();
        let (one, a) = measure_transactions(direct.advance()).await;
        let (two, b) = measure_transactions(pooled.advance()).await;
        let (three, warm) = measure_transactions(peer.advance()).await;
        assert!(one.unwrap() && two.unwrap() && three.unwrap());
        assert_eq!(direct.progress().inserted_bytes, 1);
        assert_eq!(pooled.progress().inserted_bytes, 1);
        assert_eq!(peer.progress().inserted_bytes, 0);
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 2);
        eprintln!(
            "single-chunk transactions: direct={} pooled={} warm={}",
            a.attempts, b.attempts, warm.attempts
        );
        assert_eq!(a.attempts, b.attempts);
        assert_eq!(warm.attempts, 2);
        drop((direct, pooled, peer));
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn readback_page_boundary() {
        Box::pin(exercise_readback_page(MemKv::default(), 64)).await;
    }

    #[tokio::test]
    async fn collection_of_current_copy_during_warm_fill() {
        Box::pin(exercise_readback_page(MemKv::default(), 63)).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn reader_late_prefix_fdb() {
        let store = Arc::new(super::super::tests::open_empty_private_store().await);
        let start = move |options| -> futures::future::BoxFuture<'static, _> {
            Box::pin(TestCluster::start_with(store.clone(), options))
        };
        Box::pin(arca_lake_testkit::suite_cache::staging_reader_late_prefix(
            start,
        ))
        .await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn readback_page_boundary_fdb() {
        Box::pin(exercise_readback_page(
            super::super::tests::open_empty_private_store().await,
            64,
        ))
        .await;
    }

    async fn exercise_readback_page<S: KvStore + 'static>(inner: S, collected: u32) {
        let store = Arc::new(inner);
        // Small test chunks put the retained version's last 11 bytes on page two.
        let (cluster, mut manifest) = inputs_with_options(
            &store,
            CHUNK + 11,
            ClusterOptions {
                groups: 1,
                cache_nodes: 1,
                ..ClusterOptions::rs(3, 2, 1, 4096, 0)
            },
        )
        .await;
        manifest.entries = manifest.entries.split_off(2);
        let owner = bind(store.as_ref(), &manifest).await.unwrap()[0]
            .1
            .version()
            .generation;
        let mut args = args();
        args.max_chunks = 65;
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 11);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let fill = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(fill.checked_chunks, 65);
        assert_eq!(fill.inserted_bytes, CHUNK + 11);
        args.mode = Mode::Verify;
        // Withdraw only the tail metadata while chunk 63 is being read.
        // Its physical shard remains intact: using the traversal's stale
        // observation would read it and misclassify this as a later change.
        let (failed, removed) = during_rpc(
            &backend,
            &args,
            &manifest,
            arca_lake_protocol::client::Rpc::GetShard,
            arca_lake_common::chunk_id(&owner, 63),
            cache::remove_with_tokens(store.as_ref(), &owner, 64),
        )
        .await;
        let (copy, tokens) = removed.unwrap().unwrap();
        assert_eq!(failed.check_reason, Some("missing_copy"));
        assert_eq!(failed.failed_index, Some(0));
        assert_eq!(
            (failed.checked, failed.checked_chunks, failed.inserted_bytes),
            (0, 0, 0)
        );
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK
        );
        assert_eq!(
            cache::insert_with_tokens(store.as_ref(), &owner, 64, &copy, &tokens, CHUNK + 11)
                .await
                .unwrap(),
            cache::InsertOutcome::Inserted
        );
        let (warm, stats) =
            arca_lake_metadata::kv::measure_transactions(execute(&backend, &args, &manifest)).await;
        let warm = warm.unwrap();
        let reads = stats.attempts;
        eprintln!("warm verify 65 chunks: {reads} transactions");
        assert!(reads <= 74, "unexpected verification cost: {reads}");
        assert_eq!(
            (warm.checked_chunks, warm.checked_bytes, warm.inserted_bytes),
            (65, CHUNK + 11, 0)
        );
        if collected == 63 {
            args.mode = Mode::Fill;
            admit(&backend);
        }
        check_page_collection(&backend, &args, &manifest, &owner, collected).await;
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    async fn check_page_collection<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
        owner: &[u8; 16],
        collected: u32,
    ) {
        let store = backend.metadata().as_ref();
        let victim = &manifest.entries[0];
        let (failed, removed) = during_rpc(
            backend,
            args,
            manifest,
            arca_lake_protocol::client::Rpc::GetShard,
            arca_lake_common::chunk_id(owner, 63),
            async {
                arca_lake_metadata::ops::object::delete_version(
                    store,
                    &victim.bucket,
                    &victim.key,
                    &victim.version_id,
                    102,
                )
                .await
                .unwrap();
                cache::remove_with_tokens(store, owner, collected)
                    .await
                    .unwrap()
            },
        )
        .await;
        assert!(removed.is_some());
        assert_eq!(failed.check_reason, Some("version_gone"));
        assert_eq!(failed.failed_index, Some(0));
        assert_eq!(
            (
                failed.checked,
                failed.checked_chunks,
                failed.checked_bytes,
                failed.inserted_bytes
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(
            execute(backend, args, manifest).await.err().as_deref(),
            Some("entry 0: missing version")
        );
    }

    #[tokio::test]
    async fn preflight_cap_limits_chunk_walks_without_changing_the_budget() {
        use std::sync::atomic::Ordering;
        let store = Arc::new(super::super::tests::Yielding::default());
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        for byte in 0..7 {
            s3::put(
                &cluster.backend,
                "inputs",
                "a/b",
                vec![byte].into(),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            manifest.entries.push(super::super::Entry {
                bucket: "inputs".into(),
                key: "a/b".into(),
                version_id: cluster.manifest("inputs", "a/b").await.pointer.version_id,
            });
        }
        // One history lookup feeds nine traversals beyond the concurrency cap.
        let mut args = args();
        args.max_chunks = 10;
        args.max_bytes = CHUNK + 19;
        args.cache_capacity_bytes = Some(args.max_bytes + 1025);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let bound = bind(store.as_ref(), &manifest).await.unwrap();
        let refs: Vec<_> = bound.iter().map(|(_, b)| b).collect();
        store.peak.store(0, Ordering::Relaxed);
        assert!(
            StagingBatch::new(&backend, &refs, 9, args.max_bytes, StagingMode::Verify)
                .await
                .is_err()
        );
        assert_eq!(store.peak.load(Ordering::Relaxed), 0);
        args.max_bytes -= 1;
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("staging preflight failed: dataset exceeds --max-bytes")
        );
        args.max_bytes += 1;
        for cap in [1, 3, 8] {
            args.preflight_parallelism = cap;
            store.peak.store(0, Ordering::Relaxed);
            let report = execute(&backend, &args, &manifest).await.unwrap();
            assert_eq!(store.peak.load(Ordering::Relaxed), usize::from(cap));
            assert_eq!(report.check_reason, Some("missing_copy"));
            assert_eq!(report.duplicates, 1);
            args.max_chunks -= 1;
            assert_eq!(
                execute(&backend, &args, &manifest).await.err().as_deref(),
                Some("staging preflight failed: dataset exceeds --max-chunks")
            );
            args.max_chunks += 1;
        }
        // A multipart version must spend its actual two chunks between
        // ordinary runs. No following traversal can reuse that budget.
        let (version_id, _) = arca_lake_testkit::suite_cache::two_part_input(
            &cluster,
            "inputs",
            "middle",
            [vec![1; 1024].into(), vec![2].into()],
        )
        .await;
        manifest.entries.insert(
            5,
            super::super::Entry {
                bucket: "inputs".into(),
                key: "middle".into(),
                version_id,
            },
        );
        args.max_bytes += 1025;
        args.max_chunks = 11;
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("staging preflight failed: dataset exceeds --max-chunks")
        );
        manifest.entries.rotate_left(6);
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("staging preflight failed: dataset exceeds --max-chunks")
        );
        args.max_chunks = 12;
        args.mode = Mode::Fill;
        admit(&backend);
        let filled = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(filled.error, None);
        assert_eq!(filled.checked_chunks, 12);
        assert_eq!(filled.verified_inserted_bytes, args.max_bytes);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn multipart_deleted_during_fill() {
        Box::pin(exercise_multipart_delete(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn multipart_deleted_during_fill_fdb() {
        Box::pin(exercise_multipart_delete(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn delete_before_commit<S: KvStore + 'static>(
        backend: &ClusterBackend<arca_lake_metadata::fault::FaultKv<S>>,
        args: &StageArgs,
        manifest: &Manifest,
        generation: &[u8; 16],
        delete: impl Future<Output = ()>,
    ) -> Report {
        use arca_lake_metadata::fault::CommitFault;
        use arca_lake_metadata::{KvError, keys};
        let store = backend.metadata();
        store.inject_on_key(
            keys::cache_placement(generation, 0),
            CommitFault::TimeoutDelayed,
            1,
        );
        let pending = execute(backend, args, manifest).await.unwrap();
        assert_eq!(pending.error, Some("commit_unknown"));
        assert_eq!(pending.cleanup_unconfirmed_copies, 0);
        delete.await;
        assert!(matches!(
            store.apply_delayed().await.as_slice(),
            [Err(KvError::Conflict)]
        ));
        pending
    }

    async fn seal_cache_group<S: KvStore + 'static>(cluster: &TestCluster<S>) {
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::{GroupRecord, GroupState};
        let group = cluster
            .groups()
            .await
            .into_iter()
            .find(GroupRecord::is_cache)
            .unwrap();
        update_group(cluster.meta.as_ref(), group.id, |g| {
            g.state = GroupState::Sealed;
            true
        })
        .await
        .unwrap();
    }

    async fn exercise_multipart_delete<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::fault::FaultKv;
        use arca_lake_protocol::client::Rpc;
        let store = Arc::new(FaultKv::new(inner));
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        manifest.entries.truncate(2);
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let groups = cluster.groups().await;
        let source = groups.iter().find(|g| !g.is_cache()).unwrap().id;
        for (key, expected) in [
            ("publish", 1025),
            ("source", 2049),
            ("pending", 3073),
            ("sealed", 4097),
        ] {
            admit(&backend);
            let (version_id, _) = arca_lake_testkit::suite_cache::two_part_input(
                &cluster,
                "inputs",
                key,
                [vec![1; 1024].into(), vec![2].into()],
            )
            .await;
            let root = cluster.manifest("inputs", key).await;
            let generation = root.parts[1].generation;
            let tail = arca_lake_common::chunk_id(&generation, 0);
            manifest.entries.push(super::super::Entry {
                bucket: "inputs".into(),
                key: key.into(),
                version_id,
            });
            let delete = async {
                if key == "sealed" {
                    seal_cache_group(&cluster).await;
                }
                arca_lake_metadata::ops::object::delete_version(
                    store.as_ref(),
                    "inputs",
                    key,
                    &manifest.entries[2].version_id,
                    101,
                )
                .await
                .unwrap();
            };
            let failed = match key {
                "publish" | "sealed" => {
                    during_rpc(&backend, &args, &manifest, Rpc::PutShard, tail, delete)
                        .await
                        .0
                }
                "source" => {
                    while_reading_source(&backend, &args, &manifest, source, tail, delete).await
                }
                _ => delete_before_commit(&backend, &args, &manifest, &generation, delete).await,
            };
            if key != "pending" {
                assert_eq!(failed.check_reason, Some("version_gone"));
            }
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!(failed.checked_bytes, 1);
            assert_eq!(
                failed.inserted_bytes,
                if key == "publish" { 1025 } else { 1024 }
            );
            assert!(
                cache::get(store.as_ref(), &generation, 0)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
                expected
            );
            assert_eq!(
                cluster.reconcile_cache().await as u64,
                failed.cleanup_unconfirmed_copies + u64::from(key == "pending")
            );
            assert_eq!(
                execute(&backend, &args, &manifest).await.err().as_deref(),
                Some("entry 2: missing version")
            );
            manifest.entries.pop();
        }
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!((retry.checked_bytes, retry.inserted_bytes), (1, 0));
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn cold_fill_refreshes_routing_after_preflight_and_before_retry() {
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::{GroupRecord, GroupState};

        let store = Arc::new(MemKv::default());
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let bindings = bind(store.as_ref(), &manifest).await.unwrap();
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let mut batch =
            StagingBatch::new(&backend, &[&bindings[0].1], 1, 1, StagingMode::AdmittedFill)
                .await
                .unwrap();
        let target = cluster
            .groups()
            .await
            .into_iter()
            .find(GroupRecord::is_cache)
            .unwrap()
            .id;
        let change = |state| {
            update_group(store.as_ref(), target, move |g| {
                g.state = state;
                true
            })
        };
        change(GroupState::Sealed).await.unwrap();
        let err = batch.advance().await.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::TargetChanged)
        );
        assert_eq!(backend.map().groups[&target].state, GroupState::Sealed);
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        change(GroupState::Active).await.unwrap();
        assert!(batch.advance().await.unwrap());
        assert_eq!(backend.map().groups[&target].state, GroupState::Active);
        assert_eq!(batch.progress().inserted_bytes, 1);
        assert!(!batch.advance().await.unwrap());
        drop(batch);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn changes_during_source_read() {
        Box::pin(exercise_source_changes(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn changes_during_source_read_fdb() {
        Box::pin(exercise_source_changes(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_source_changes<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::{ClusterPhase, GroupRecord, GroupState};
        let store = Arc::new(inner);
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        manifest.entries.drain(..2);
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(2 * CHUNK);
        let first = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let second = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let groups = cluster.groups().await;
        let source = groups.iter().find(|g| !g.is_cache()).unwrap().id;
        let target = groups.into_iter().find(GroupRecord::is_cache).unwrap().id;
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[0]
            .1
            .version()
            .generation;
        let tail = arca_lake_common::chunk_id(&generation, 1);
        let set_target = |state| {
            update_group(store.as_ref(), target, move |g| {
                g.state = state;
                true
            })
        };
        for reason in [Some("cluster_changed"), Some("target_changed"), None] {
            admit(&first);
            admit(&second);
            let report = while_reading_source(&first, &args, &manifest, source, tail, async {
                match reason {
                    Some("cluster_changed") => {
                        compat::set_phase(store.as_ref(), ClusterPhase::ReadOnly, "fixture", 100)
                            .await
                            .unwrap();
                    }
                    Some(_) => {
                        set_target(GroupState::Sealed).await.unwrap();
                    }
                    None => {
                        let winner = execute(&second, &args, &manifest).await.unwrap();
                        assert_eq!(winner.verified_inserted_bytes, 11);
                    }
                }
            })
            .await;
            assert_eq!(report.cleanup_unconfirmed_copies, 0);
            assert_eq!(report.check_reason, reason);
            if let Some(reason) = reason {
                assert_eq!(
                    report.inserted_bytes,
                    if reason == "cluster_changed" {
                        CHUNK
                    } else {
                        0
                    }
                );
                assert_eq!(report.checked_bytes, 0);
                assert_eq!(
                    cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
                    CHUNK
                );
                if reason == "cluster_changed" {
                    compat::set_phase(store.as_ref(), ClusterPhase::Active, "fixture", 101)
                        .await
                        .unwrap();
                } else {
                    set_target(GroupState::Active).await.unwrap();
                }
            } else {
                assert_eq!(report.error, None);
                assert_eq!(report.inserted_bytes, 0);
                assert_eq!(report.checked_bytes, CHUNK + 11);
            }
            assert_eq!(cluster.reconcile_cache().await, 0);
        }
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 11
        );
        Box::pin(collect_during_source(&cluster, &first, &args, source)).await;
        first.shutdown().await;
        second.shutdown().await;
        cluster.shutdown().await;
    }

    async fn collect_during_source<S: KvStore + 'static>(
        cluster: &TestCluster<S>,
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        source: u64,
    ) {
        let store = cluster.meta.as_ref();
        let key = "collect-source";
        s3::put(
            &cluster.backend,
            "inputs",
            key,
            vec![7; 32].into(),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        let pointer = cluster.manifest("inputs", key).await.pointer;
        let manifest = Manifest {
            format: 1,
            entries: vec![super::super::Entry {
                bucket: "inputs".into(),
                key: key.into(),
                version_id: pointer.version_id.clone(),
            }],
        };
        let before = backend.integrity_stats();
        admit(backend);
        let report = while_reading_source(
            backend,
            args,
            &manifest,
            source,
            arca_lake_common::chunk_id(&pointer.generation, 0),
            async {
                arca_lake_metadata::ops::object::delete_version(
                    store,
                    "inputs",
                    key,
                    &pointer.version_id,
                    105,
                )
                .await
                .unwrap();
                assert_eq!(
                    cluster.gc(arca_lake_testkit::now_ms(), 0).await.collected,
                    1
                );
            },
        )
        .await;
        check_failed_fill(&report, "version_gone");
        assert_eq!(report.checked_bytes, 0);
        let after = backend.integrity_stats();
        assert_eq!(after.unreadable_reads, before.unreadable_reads);
        assert_eq!(after.degraded_reads, before.degraded_reads);
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), CHUNK + 11);
    }

    async fn while_reading_source<S: KvStore + 'static>(
        first: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
        source: u64,
        tail: [u8; 16],
        change: impl Future<Output = ()>,
    ) -> Report {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let signal = reached.clone();
        let hold = release.clone();
        let writes = Arc::new(AtomicUsize::new(0));
        let observed = writes.clone();
        first
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if let Some(s) = ctx.shard
                    && s.chunk_id == tail
                {
                    if ctx.rpc == Rpc::GetShard && s.group_id == source && s.shard_index == 0 {
                        signal.notify_one();
                        return FaultAction::Hold(hold.clone());
                    }
                    if ctx.rpc == Rpc::PutShard {
                        observed.fetch_add(1, Ordering::Relaxed);
                    }
                }
                FaultAction::None
            })));
        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(execute(first, args, manifest), async {
                reached.notified().await;
                change.await;
                release.add_permits(1);
            })
        })
        .await
        .unwrap();
        first.node_clients().set_fault_hook(None);
        assert_eq!(writes.load(Ordering::Relaxed), 0);
        result.unwrap()
    }

    #[tokio::test]
    async fn concurrent_tail_reuse() {
        Box::pin(exercise_tail_reuse(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn concurrent_tail_reuse_fdb() {
        Box::pin(exercise_tail_reuse(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_tail_reuse<S: KvStore + 'static>(inner: S) {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = Arc::new(inner);
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        manifest.entries.drain(..2);
        let mut args = args();
        args.mode = Mode::Fill;
        // A second tail would fit: capacity alone cannot detect the winner.
        args.cache_capacity_bytes = Some(2 * CHUNK);
        let first = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let second = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&first);
        admit(&second);
        Box::pin(read_only_before_source(
            &first,
            &args,
            &manifest,
            store.as_ref(),
        ))
        .await;
        let groups = cluster.groups().await;
        let source = groups.iter().find(|g| !g.is_cache()).unwrap().id;
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[0]
            .1
            .version()
            .generation;
        let head = arca_lake_common::chunk_id(&generation, 0);
        let tail = arca_lake_common::chunk_id(&generation, 1);
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let signal = reached.clone();
        let hold = release.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let verified = Arc::new(AtomicUsize::new(0));
        let hits = verified.clone();
        first
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if ctx.rpc == Rpc::PutShard && ctx.shard.is_some_and(|s| s.chunk_id == head) {
                    signal.notify_one();
                    return FaultAction::Hold(hold.clone());
                }
                if ctx.shard.is_some_and(|s| s.chunk_id == tail)
                    && (ctx.rpc == Rpc::PutShard || ctx.group_id == Some(source))
                {
                    observed.fetch_add(1, Ordering::Relaxed);
                    return FaultAction::FailBefore(14_i32.into(), "tail source offline".into());
                }
                if ctx.rpc == Rpc::GetShard && ctx.shard.is_some_and(|s| s.chunk_id == tail) {
                    hits.fetch_add(1, Ordering::Relaxed);
                }
                FaultAction::None
            })));
        let (late, winner) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(execute(&first, &args, &manifest), async {
                reached.notified().await;
                let winner = execute(&second, &args, &manifest).await.unwrap();
                release.add_permits(1);
                winner
            })
        })
        .await
        .unwrap();
        let late = late.unwrap();
        assert_eq!(winner.verified_inserted_bytes, CHUNK + 11);
        assert_eq!(late.check_reason, None);
        assert_eq!(late.error, None);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(verified.load(Ordering::Relaxed), 1);
        assert_eq!(late.checked_bytes, CHUNK + 11);
        assert_eq!(late.inserted_bytes, 0);
        assert_eq!(late.cleanup_unconfirmed_copies, 0);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 11
        );
        assert_eq!(cluster.reconcile_cache().await, 0);
        first.shutdown().await;
        second.shutdown().await;
        cluster.shutdown().await;
    }

    async fn read_only_before_source<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
        store: &S,
    ) {
        use arca_lake_metadata::records::ClusterPhase;
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let bound = bind(store, manifest).await.unwrap();
        let batch = StagingBatch::new(
            backend,
            &[&bound[0].1],
            args.max_chunks,
            args.max_bytes,
            StagingMode::AdmittedFill,
        )
        .await
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        backend
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if matches!(ctx.rpc, Rpc::GetShard | Rpc::PutShard) {
                    seen.fetch_add(1, Ordering::Relaxed);
                }
                FaultAction::None
            })));
        compat::set_phase(store, ClusterPhase::ReadOnly, "fixture", 100)
            .await
            .unwrap();
        let stopped = run_batch(
            backend,
            args,
            manifest.entries.len(),
            &bound,
            batch,
            0,
            std::future::pending(),
        )
        .await;
        backend.node_clients().set_fault_hook(None);
        assert_eq!(stopped.check_reason, Some("cluster_changed"));
        assert_eq!(stopped.inserted_bytes, 0);
        assert_eq!(stopped.cleanup_unconfirmed_copies, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        compat::set_phase(store, ClusterPhase::Active, "fixture", 101)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn competing_fills_share_tier_limit() {
        Box::pin(exercise_competing_fills(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn competing_fills_share_tier_limit_fdb() {
        Box::pin(exercise_competing_fills(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_competing_fills<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::fault::{CommitFault, FaultKv};
        use arca_lake_metadata::{KvError, keys};

        let store = Arc::new(FaultKv::new(inner));
        let (cluster, mut small) = overwritten_inputs(&store).await;
        let large = Manifest {
            format: 1,
            entries: small.entries.split_off(2),
        };
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 11);
        let first = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let second = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&first);
        admit(&second);
        // Park a one-byte insert after the capacity read. Another CLI
        // consumes all remaining space with a different generation.
        store.inject_on_key(
            keys::cache_usage(CACHE_TIER),
            CommitFault::TimeoutDelayed,
            1,
        );
        let pending = execute(&first, &args, &small).await.unwrap();
        assert_eq!(pending.error, Some("commit_unknown"));
        assert_eq!(store.delayed_count(), 1);
        let winner = execute(&second, &args, &large).await.unwrap();
        assert_eq!(winner.error, None);
        assert_eq!(winner.verified_inserted_bytes, CHUNK + 11);
        let delayed = store.apply_delayed().await;
        assert!(
            matches!(delayed.as_slice(), [Err(KvError::Conflict)]),
            "{delayed:?}"
        );
        let blocked = execute(&first, &args, &small).await.unwrap();
        assert_eq!(blocked.error, Some("capacity"));
        assert_eq!(blocked.inserted_bytes, 0);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 11
        );
        assert_eq!(cluster.reconcile_cache().await, 1);
        assert_eq!(cluster.reconcile_cache().await, 0);
        let warm = execute(&second, &args, &large).await.unwrap();
        assert_eq!(warm.error, None);
        assert_eq!(warm.inserted_bytes, 0);
        first.shutdown().await;
        second.shutdown().await;

        args.cache_capacity_bytes = Some(CHUNK + 12);
        let retry = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&retry);
        let resumed = execute(&retry, &args, &small).await.unwrap();
        assert_eq!(resumed.error, None);
        assert_eq!(resumed.verified_inserted_bytes, 1);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        retry.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn cache_write_reply_loss() {
        exercise_write_reply_loss(MemKv::default()).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn cache_write_reply_loss_fdb() {
        exercise_write_reply_loss(super::super::tests::open_empty_private_store().await).await;
    }

    async fn exercise_write_reply_loss<S: KvStore + 'static>(inner: S) {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let target = cluster
            .groups()
            .await
            .into_iter()
            .find(arca_lake_metadata::records::GroupRecord::is_cache)
            .unwrap();
        let node = cluster.node_index(&target.members[0]).unwrap();
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let tail = arca_lake_common::chunk_id(&generation, 1);

        for (pass, (reason, attempts, live, inserted)) in [
            ("node_capacity", 1, 2, CHUNK + 1),
            ("cache_write", 3, 3, 0),
            ("cache_write", 3, 3, 0),
        ]
        .into_iter()
        .enumerate()
        {
            let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
                .await
                .unwrap();
            admit(&backend);
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            backend
                .node_clients()
                .set_fault_hook(Some(Arc::new(move |ctx| {
                    if ctx.rpc != Rpc::PutShard || ctx.shard.is_none_or(|s| s.chunk_id != tail) {
                        return FaultAction::None;
                    }
                    seen.fetch_add(1, Ordering::Relaxed);
                    if reason == "node_capacity" {
                        // gRPC RESOURCE_EXHAUSTED, a decision rather than a timeout.
                        FaultAction::FailBefore(8_i32.into(), "private capacity detail".into())
                    } else {
                        // gRPC UNAVAILABLE after storage, including every retry.
                        FaultAction::FailAfter(14_i32.into(), "lost shard reply".into())
                    }
                })));
            let report = execute(&backend, &args, &manifest).await.unwrap();
            assert_eq!(report.error, Some("check_failed"));
            assert_eq!(report.check_reason, Some(reason));
            assert_eq!(report.failed_index, Some(2));
            assert_eq!(report.checked_bytes, 1);
            assert_eq!(report.inserted_bytes, inserted);
            assert_eq!(report.cleanup_unconfirmed_copies, 0);
            assert_eq!(calls.load(Ordering::Relaxed), attempts);
            assert_eq!(cluster.shard_count(node, target.id), live);
            assert!(
                cache::get(store.as_ref(), &generation, 1)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
                CHUNK + 1
            );
            let json = serde_json::to_string(&report).unwrap();
            assert!(
                !json.contains("private capacity detail") && !json.contains("lost shard reply")
            );
            backend.shutdown().await;
            if pass == 1 {
                // First lost reply: let reconciliation finish before retry.
                assert_eq!(cluster.reconcile_cache().await, 1);
                assert_eq!(cluster.reconcile_cache().await, 0);
                assert_eq!(cluster.shard_count(node, target.id), 2);
            }
        }
        Box::pin(retry_during_cleanup(&cluster, &args, &manifest, tail)).await;
        cluster.shutdown().await;
    }

    async fn retry_during_cleanup<S: KvStore + 'static>(
        cluster: &TestCluster<S>,
        args: &StageArgs,
        manifest: &Manifest,
        tail: [u8; 16],
    ) {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        let store = &cluster.meta;
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        // The second orphan has been listed and found unreferenced, but
        // the conditional delete reaches the node only after repopulation.
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let signal = reached.clone();
        let hold = release.clone();
        cluster.clients.set_fault_hook(Some(Arc::new(move |ctx| {
            if ctx.rpc == Rpc::DeleteShard && ctx.shard.is_some_and(|s| s.chunk_id == tail) {
                signal.notify_one();
                FaultAction::Hold(hold.clone())
            } else {
                FaultAction::None
            }
        })));
        let (deleted, retry) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(cluster.reconcile_cache(), async {
                reached.notified().await;
                let report = execute(&backend, args, manifest).await.unwrap();
                release.add_permits(1);
                report
            })
        })
        .await
        .unwrap();
        cluster.clients.set_fault_hook(None);
        assert_eq!(deleted, 0);
        assert_eq!(retry.error, None);
        assert_eq!(retry.verified_inserted_bytes, 11);
        assert_eq!(retry.checked_chunks, 3);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        assert_eq!(cluster.reconcile_cache().await, 0);
        let warm = execute(&backend, args, manifest).await.unwrap();
        assert_eq!(warm.error, None);
        assert_eq!(warm.checked_bytes, CHUNK + 12);
        assert_eq!(warm.inserted_bytes, 0);
        backend.shutdown().await;
    }

    #[tokio::test]
    async fn fill_storage_outages() {
        Box::pin(exercise_storage_outages(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn fill_storage_outages_fdb() {
        Box::pin(exercise_storage_outages(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    fn check_failed_fill(report: &Report, reason: &str) {
        assert_eq!(report.error, Some("check_failed"));
        assert!(report.execution_us.fill > 0);
        assert_eq!(report.execution_us.readback, 0);
        assert_eq!(report.execution_us.verification_checks, 0);
        assert!(
            report.timings_us.execution >= report.execution_us.fill + report.execution_us.records
        );
        assert_eq!(report.check_reason, Some(reason));
        assert_eq!(report.admission_reason, None);
        assert_eq!(report.failed_index, Some(0));
        assert_eq!((report.checked, report.inserted_bytes), (0, 0));
    }

    async fn failed_replica_cancels_peers<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
    ) {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let clients = backend.node_clients();
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let gate = held.clone();
        let started = AtomicUsize::new(0);
        clients.set_fault_hook(Some(Arc::new(move |ctx| {
            if ctx.rpc != Rpc::GetShard {
                return FaultAction::None;
            }
            if started.fetch_add(1, Ordering::Relaxed) < 2 {
                return FaultAction::Hold(gate.clone());
            }
            // DATA_LOSS on the third replica cancels both pending reads.
            FaultAction::FailBefore(15_i32.into(), "replica unreadable".into())
        })));
        let failed = tokio::time::timeout(Duration::from_secs(5), execute(backend, args, manifest))
            .await
            .unwrap()
            .unwrap();
        clients.set_fault_hook(None);
        assert_eq!(failed.error, Some("check_failed"));
        assert_eq!(failed.check_reason, Some("read_back"));
        assert_eq!(failed.failed_index, Some(0));
        assert_eq!((failed.checked, failed.inserted_bytes), (0, 0));
        assert_eq!(failed.execution_us.fill, 0);
        assert_eq!(Arc::strong_count(&held), 1);
        assert_eq!(clients.reads_in_flight_total(), 0);
    }

    async fn exercise_storage_outages<S: KvStore + 'static>(inner: S) {
        use arca_lake_protocol::client::{FaultAction, Rpc};
        // Cross the node's 256 KiB frame boundary in every replica.
        const LARGE: u64 = 2 * CHUNK;
        let store = Arc::new(inner);
        let (mut cluster, manifest) = inputs_with_options(
            &store,
            LARGE + 11,
            ClusterOptions {
                groups: 1,
                cache_nodes: 3,
                cache_protection: arca_lake_controller::groups::CacheProtection::Replication {
                    replicas: 3,
                },
                ..ClusterOptions::rs(3, 2, 1, LARGE, 0)
            },
        )
        .await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.max_bytes = LARGE + 12;
        let protected = 3 * args.max_bytes;
        args.cache_capacity_bytes = Some(protected);
        let groups = cluster.groups().await;
        let source = groups.iter().find(|g| !g.is_cache()).unwrap();
        let target = groups.iter().find(|g| g.is_cache()).unwrap();
        let first = cluster.node_index(&source.members[0]).unwrap();
        let second = cluster.node_index(&source.members[1]).unwrap();
        let cache_node = cluster.node_index(&target.members[2]).unwrap();

        // Reopen the backend on each retry, as a fresh CLI would.
        cluster.stop_node(first).await;
        cluster.stop_node(second).await;
        for reason in ["source_read", "cache_write"] {
            if reason == "cache_write" {
                cluster.start_node(first).await;
                cluster.stop_node(cache_node).await;
            }
            let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
                .await
                .unwrap();
            admit(&backend);
            // Lose both compensating deletes after the third replica fails.
            backend.node_clients().set_fault_hook(Some(Arc::new(|ctx| {
                if ctx.rpc == Rpc::DeleteShard {
                    // gRPC UNAVAILABLE.
                    FaultAction::FailBefore(14_i32.into(), "cleanup transport failure".into())
                } else {
                    FaultAction::None
                }
            })));
            let failed = execute(&backend, &args, &manifest).await.unwrap();
            check_failed_fill(&failed, reason);
            if reason == "source_read" {
                assert_eq!(backend.integrity_stats().unreadable_reads, 1);
            }
            assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
            let partial = usize::from(reason == "cache_write");
            for member in &target.members[..2] {
                assert_eq!(
                    cluster.shard_count(cluster.node_index(member).unwrap(), target.id),
                    partial
                );
            }
            assert_eq!(failed.cleanup_unconfirmed_copies, partial as u64);
            let json = serde_json::to_string(&failed).unwrap();
            assert!(!json.contains("127.0.0.1"));
            assert!(!json.contains("cleanup transport failure"));
            assert!(!json.contains(&manifest.entries[0].version_id));
            backend.shutdown().await;
        }

        // Two of three source members suffice; verify the retained versions,
        // then restore the last node and ensure the warm pass is read-only.
        cluster.start_node(cache_node).await;
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!(retry.checked_chunks, 3);
        assert_eq!(retry.verified_inserted_bytes, LARGE + 12);
        assert!(backend.integrity_stats().degraded_reads > 0);
        cluster.start_node(second).await;
        Box::pin(failed_replica_cancels_peers(&backend, &args, &manifest)).await;
        let warm = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(warm.error, None);
        assert_eq!(warm.check_reason, None);
        assert_eq!(warm.inserted_bytes, 0);
        assert_eq!(warm.checked_bytes, LARGE + 12);
        for member in &target.members {
            assert_eq!(
                cluster.shard_count(cluster.node_index(member).unwrap(), target.id),
                3
            );
        }
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            protected
        );
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn restore_during_readback() {
        Box::pin(exercise_readback_restore(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn restore_during_readback_fdb() {
        Box::pin(exercise_readback_restore(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn pending_probe<S: KvStore>(writer: &S) -> (S::Tx, Vec<u8>) {
        use arca_lake_metadata::{Txn, keys};
        let mut pending = writer.begin().await.unwrap();
        let bucket = keys::bucket_by_name("inputs");
        assert!(pending.get_for_write(&bucket).await.unwrap().is_some());
        let probe = keys::pending(99, &arca_lake_metadata::records::new_gen_id());
        pending.set(&probe, &[]);
        (pending, probe)
    }

    async fn check_fenced_pending<S: KvStore>(
        writer: &S,
        upload: &arca_lake_metadata::ops::object::PendingGeneration,
    ) {
        use arca_lake_metadata::records::{ChunkRecord, DurablePlacement};
        use arca_lake_metadata::{KvError, MetaError, Txn, keys, ops::object};
        let generation = &upload.generation;
        let chunk = ChunkRecord {
            chunk_id: arca_lake_common::chunk_id(generation, 0),
            offset: 0,
            len: 1,
            scheme: "rs-gf8-v1".into(),
            data_shards: 2,
            parity_shards: 1,
            crc32c: 0,
            placement: DurablePlacement {
                group_id: 1,
                epoch: 1,
            },
        };
        // A shorter lease is a read-only no-op, even on a fenced writer.
        object::renew_lease(writer, generation, 102, 1)
            .await
            .unwrap();
        assert_eq!(
            object::renew_lease(writer, generation, 60_097, 1).await,
            Err(MetaError::LeaseExpired)
        );
        for result in [
            object::renew_lease(writer, generation, 102, 60_000).await,
            object::append_chunks(writer, generation, &[(0, chunk)], 102).await,
            object::commit_pending_put(
                writer,
                upload,
                "in-progress",
                &object::CommitInfo::default(),
                &object::Precondition::default(),
                102,
                None,
            )
            .await
            .map(|_| ()),
            object::commit_put(
                writer,
                generation,
                &object::CommitInfo::default(),
                &object::Precondition::default(),
                102,
            )
            .await
            .map(|_| ()),
        ] {
            assert!(matches!(
                result,
                Err(MetaError::Kv(KvError::ClusterState(_)))
            ));
        }
        let mut tx = writer.begin().await.unwrap();
        assert!(
            tx.get(&keys::object_current(upload.bucket_id, "in-progress"))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tx.get(&keys::gen_chunk(generation, 0))
                .await
                .unwrap()
                .is_none()
        );
    }

    async fn exercise_readback_restore<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::guard::{GuardedKv, OpClass};
        use arca_lake_metadata::records::ClusterPhase;
        use arca_lake_metadata::{KvError, MetaError, Txn, ops::object};
        use arca_lake_protocol::client::Rpc;
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let tail = arca_lake_common::chunk_id(&generation, 1);
        let filled = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(filled.verified_inserted_bytes, CHUNK + 12);
        // Keep a foreground allocation open through the phase transition.
        let writer = GuardedKv::new(
            store.clone(),
            backend.cluster().incarnation,
            OpClass::ClientWrite,
        );
        let upload = object::begin_put(&writer, "inputs", "in-progress", 97, 60_000)
            .await
            .unwrap();
        let (pending, probe) = pending_probe(&writer).await;
        // A warm fill performs no guarded metadata writes, so it must
        // detect the phase change at read-back even in this case.
        let (stopped, changed) = during_rpc(
            &backend,
            &args,
            &manifest,
            Rpc::GetShard,
            tail,
            compat::set_phase(store.as_ref(), ClusterPhase::ReadOnly, "fixture", 98),
        )
        .await;
        changed.unwrap();
        assert!(matches!(pending.commit().await, Err(KvError::Conflict)));
        check_fenced_pending(&writer, &upload).await;
        let mut check = store.begin().await.unwrap();
        assert!(check.get(&probe).await.unwrap().is_none());
        drop(check);
        let allocate = || object::begin_put(&writer, "inputs", "foreground", 99, 60_000);
        assert!(matches!(
            allocate().await,
            Err(MetaError::Kv(KvError::ClusterState(_)))
        ));
        assert_eq!(stopped.check_reason, Some("cluster_changed"));
        assert_eq!(stopped.failed_index, Some(2));
        assert_eq!((stopped.checked_bytes, stopped.inserted_bytes), (1, 0));
        args.mode = Mode::Verify;
        let readable = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(readable.error, None);
        assert_eq!(readable.checked_bytes, CHUNK + 12);
        // Model a complete metadata phase transition while the last
        // node read is held. All version and placement keys survive.
        let (failed, incarnation) =
            during_rpc(&backend, &args, &manifest, Rpc::GetShard, tail, async {
                let marked = compat::mark_restoring(store.as_ref(), None, None, "fixture", 100)
                    .await
                    .unwrap();
                compat::set_phase(store.as_ref(), ClusterPhase::Active, "fixture", 101)
                    .await
                    .unwrap();
                marked.incarnation
            })
            .await;
        assert_ne!(incarnation, backend.cluster().incarnation);
        check_fenced_pending(&writer, &upload).await;
        assert!(matches!(
            allocate().await,
            Err(MetaError::Kv(KvError::ClusterState(_)))
        ));
        assert_eq!(failed.check_reason, Some("cluster_changed"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(
            (failed.checked, failed.checked_bytes, failed.inserted_bytes),
            (1, 1, 0)
        );
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("cluster changed before staging preflight")
        );
        backend.shutdown().await;
        let fresh = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        assert_eq!(fresh.cluster().incarnation, incarnation);
        let verified = execute(&fresh, &args, &manifest).await.unwrap();
        assert_eq!(verified.error, None);
        assert_eq!(verified.checked_bytes, CHUNK + 12);
        assert_eq!(verified.inserted_bytes, 0);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        fresh.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn shard_loss_during_readback_distinguishes_a_deleted_version() {
        use arca_lake_metadata::ops::object;
        use arca_lake_protocol::client::{Rpc, ShardRef};

        let store = Arc::new(MemKv::default());
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        manifest.entries.truncate(1);
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[0]
            .1
            .version()
            .generation;
        let chunk_id = arca_lake_common::chunk_id(&generation, 0);
        let entry = &manifest.entries[0];
        for deleted in [false, true] {
            args.mode = Mode::Fill;
            let filled = execute(&backend, &args, &manifest).await.unwrap();
            assert_eq!(filled.verified_inserted_bytes, 1);
            let copy = cache::get(store.as_ref(), &generation, 0)
                .await
                .unwrap()
                .unwrap();
            let map = backend.map();
            let group = &map.groups[&copy.group_id];
            let addr = &map.nodes[&group.members[0].node_id].address;
            args.mode = Mode::Verify;
            let withdraw = Box::pin(async {
                if deleted {
                    object::delete_version(
                        store.as_ref(),
                        &entry.bucket,
                        &entry.key,
                        &entry.version_id,
                        103,
                    )
                    .await
                    .unwrap();
                    assert!(
                        cache::remove_with_tokens(store.as_ref(), &generation, 0)
                            .await
                            .unwrap()
                            .is_some()
                    );
                }
                cluster
                    .clients
                    .delete_shard(
                        addr,
                        ShardRef {
                            group_id: copy.group_id,
                            chunk_id,
                            shard_index: 0,
                        },
                        copy.epoch,
                    )
                    .await
                    .unwrap();
            });
            let (failed, ()) = during_rpc(
                &backend,
                &args,
                &manifest,
                Rpc::GetShard,
                chunk_id,
                withdraw,
            )
            .await;
            assert_eq!(
                failed.check_reason,
                Some(if deleted { "version_gone" } else { "read_back" })
            );
            assert_eq!(
                (failed.checked, failed.checked_bytes, failed.inserted_bytes),
                (0, 0, 0)
            );
            if !deleted {
                assert!(
                    cache::remove_with_tokens(store.as_ref(), &generation, 0)
                        .await
                        .unwrap()
                        .is_some()
                );
            }
        }
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn unreadable_binding_during_final_readback_is_not_a_deleted_version() {
        Box::pin(exercise_unreadable_binding(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn unreadable_binding_during_readback_fdb() {
        Box::pin(exercise_unreadable_binding(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_unreadable_binding<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::{Txn, keys};
        use arca_lake_protocol::client::Rpc;
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let bound = bind(store.as_ref(), &manifest).await.unwrap();
        let owner = bound[1].1.version().generation;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let warm = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(warm.checked_bytes, CHUNK + 12);
        let bucket_id = bucket::get_bucket(store.as_ref(), "inputs")
            .await
            .unwrap()
            .id;
        let bindings = [&bound[1].1];
        let mut job = StagingBatch::new(
            &backend,
            &bindings,
            args.max_chunks,
            args.max_bytes,
            StagingMode::Verify,
        )
        .await
        .unwrap();
        for key in [
            keys::version(bucket_id, "a/b", 1),
            keys::bucket_by_name("inputs"),
            keys::cluster_state(),
        ] {
            for mode in [Mode::Verify, Mode::Fill] {
                args.mode = mode;
                let (failed, original) = Box::pin(during_rpc(
                    &backend,
                    &args,
                    &manifest,
                    Rpc::GetShard,
                    arca_lake_common::chunk_id(&owner, 1),
                    async {
                        let mut tx = store.begin().await.unwrap();
                        let raw = tx.get(&key).await.unwrap().unwrap();
                        tx.set(&key, b"broken");
                        tx.commit().await.unwrap();
                        raw
                    },
                ))
                .await;
                if key != keys::cluster_state() {
                    let before = job.progress();
                    let err = job.restart(StagingMode::AdmittedFill).await.unwrap_err();
                    assert_eq!(
                        StagingFailure::from_error(&err),
                        Some(StagingFailure::BindingUnreadable)
                    );
                    let err = job.advance().await.unwrap_err();
                    assert_eq!(
                        StagingFailure::from_error(&err),
                        Some(StagingFailure::BindingUnreadable)
                    );
                    assert_eq!(job.progress(), before);
                }
                let mut tx = store.begin().await.unwrap();
                tx.set(&key, &original);
                tx.commit().await.unwrap();
                assert_eq!(failed.error, Some("check_failed"));
                assert_eq!(failed.check_reason, Some("binding_unreadable"));
                assert_eq!(failed.failed_index, Some(2));
                assert_eq!((failed.checked_bytes, failed.inserted_bytes), (1, 0));
                Box::pin(check_warm_reads(&backend, &args, &manifest)).await;
            }
        }
        job.advance().await.unwrap();
        assert_eq!(job.progress().bytes, CHUNK + 11);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn malformed_tail_during_readback() {
        Box::pin(exercise_malformed_tail(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn malformed_tail_during_readback_fdb() {
        Box::pin(exercise_malformed_tail(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn check_broken_preflight<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &mut StageArgs,
        manifest: &Manifest,
    ) {
        let inserted = backend.cache_stats().sync_inserted_bytes;
        for mode in [Mode::Verify, Mode::Fill] {
            args.mode = mode;
            assert_eq!(
                execute(backend, args, manifest).await.err().as_deref(),
                Some("staging preflight failed: inconsistent retained metadata")
            );
            assert_eq!(backend.cache_stats().sync_inserted_bytes, inserted);
        }
    }

    async fn exercise_malformed_tail<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::{Txn, keys};
        use arca_lake_protocol::client::Rpc;
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let owner = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        // A cold fill must acquire its first target again. Corrupt that
        // placement while the last chunk is being written.
        let head = keys::cache_placement(&owner, 0);
        let (failed, original) = Box::pin(during_rpc(
            &backend,
            &args,
            &manifest,
            Rpc::PutShard,
            arca_lake_common::chunk_id(&owner, 1),
            async {
                let mut tx = store.begin().await.unwrap();
                let raw = tx.get(&head).await.unwrap().unwrap();
                tx.set(&head, b"broken");
                tx.commit().await.unwrap();
                raw
            },
        ))
        .await;
        assert_eq!(failed.check_reason, Some("retained_metadata"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(
            (failed.checked_bytes, failed.verified_inserted_bytes),
            (1, 1)
        );
        assert_eq!(failed.inserted_bytes, CHUNK + 12);
        // A new invocation sees the broken placement before any shard I/O.
        Box::pin(check_broken_preflight(&backend, &mut args, &manifest)).await;
        let mut tx = store.begin().await.unwrap();
        tx.set(&head, &original);
        tx.commit().await.unwrap();
        let warm = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(warm.verified_inserted_bytes, 0);
        assert_eq!(warm.checked_bytes, CHUNK + 12);
        let tail = keys::cache_placement(&owner, 1);
        for (blocked, deleted) in [(0, false), (1, false), (0, true)] {
            args.mode = Mode::Verify;
            let (failed, original) = Box::pin(during_rpc(
                &backend,
                &args,
                &manifest,
                Rpc::GetShard,
                arca_lake_common::chunk_id(&owner, blocked),
                async {
                    let mut tx = store.begin().await.unwrap();
                    let raw = tx.get(&tail).await.unwrap().unwrap();
                    tx.set(&tail, b"broken");
                    tx.commit().await.unwrap();
                    if deleted {
                        let victim = &manifest.entries[2];
                        arca_lake_metadata::ops::object::delete_version(
                            store.as_ref(),
                            &victim.bucket,
                            &victim.key,
                            &victim.version_id,
                            103,
                        )
                        .await
                        .unwrap();
                    }
                    raw
                },
            ))
            .await;
            let expected = if deleted {
                "version_gone"
            } else {
                "retained_metadata"
            };
            assert_eq!(failed.check_reason, Some(expected));
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!((failed.checked_bytes, failed.inserted_bytes), (1, 0));
            let mut tx = store.begin().await.unwrap();
            tx.set(&tail, &original);
            tx.commit().await.unwrap();
            if !deleted {
                args.mode = Mode::Fill;
                check_warm_reads(&backend, &args, &manifest).await;
            }
        }
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn malformed_map_during_readback() {
        Box::pin(exercise_malformed_map(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn malformed_map_during_readback_fdb() {
        Box::pin(exercise_malformed_map(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_malformed_map<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::{Txn, keys};
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let owner = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let warm = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(warm.verified_inserted_bytes, CHUNK + 12);
        let node = keys::node(*backend.map().nodes.keys().next().unwrap());
        for (mode, deleted) in [
            (Mode::Verify, false),
            (Mode::Fill, false),
            (Mode::Verify, true),
        ] {
            args.mode = mode;
            let version = backend.map().version;
            let (failed, original) = Box::pin(during_rpc(
                &backend,
                &args,
                &manifest,
                arca_lake_protocol::client::Rpc::GetShard,
                arca_lake_common::chunk_id(&owner, 0),
                async {
                    // Keep the verified group intact. The next chunk sees
                    // the new version and must reload the node table.
                    let mut tx = store.begin().await.unwrap();
                    let raw = tx.get(&node).await.unwrap().unwrap();
                    tx.set(&node, b"broken");
                    tx.set(&keys::map_version(), &(version + 1).to_le_bytes());
                    tx.commit().await.unwrap();
                    if deleted {
                        let victim = &manifest.entries[2];
                        arca_lake_metadata::ops::object::delete_version(
                            store.as_ref(),
                            &victim.bucket,
                            &victim.key,
                            &victim.version_id,
                            103,
                        )
                        .await
                        .unwrap();
                    }
                    raw
                },
            ))
            .await;
            assert_eq!(
                failed.check_reason,
                Some(if deleted {
                    "version_gone"
                } else {
                    "retained_metadata"
                })
            );
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!((failed.checked_bytes, failed.inserted_bytes), (1, 0));
            assert_eq!(backend.map().version, version);
            let mut tx = store.begin().await.unwrap();
            tx.set(&node, &original);
            tx.set(&keys::map_version(), &(version + 2).to_le_bytes());
            tx.commit().await.unwrap();
            if !deleted {
                let retry = execute(&backend, &args, &manifest).await.unwrap();
                assert_eq!(retry.error, None);
                assert_eq!((retry.checked_bytes, retry.inserted_bytes), (CHUNK + 12, 0));
                assert_eq!(backend.map().version, version + 2);
            }
        }
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn next_target_failure_checks_root_before_recommending_retry() {
        for other_tier in [true, false] {
            for deleted in [false, true] {
                Box::pin(replace_tail_during_read(other_tier, deleted)).await;
            }
        }
    }

    async fn replace_tail_during_read(other_tier: bool, deleted: bool) {
        let store = Arc::new(MemKv::default());
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let owner = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let warm = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(warm.verified_inserted_bytes, CHUNK + 12);
        args.mode = Mode::Verify;
        let (failed, ()) = Box::pin(during_rpc(
            &backend,
            &args,
            &manifest,
            arca_lake_protocol::client::Rpc::GetShard,
            arca_lake_common::chunk_id(&owner, 0),
            async {
                // Replace only the next placement metadata, leaving the
                // first copy and its group valid for confirm_and_next.
                let mut tail = cache::remove(store.as_ref(), &owner, 1)
                    .await
                    .unwrap()
                    .unwrap();
                if other_tier {
                    tail.tier = "alternate".into();
                } else {
                    tail.group_id = u64::MAX;
                }
                assert_eq!(
                    cache::insert(store.as_ref(), &owner, 1, &tail, CHUNK + 12)
                        .await
                        .unwrap(),
                    cache::InsertOutcome::Inserted
                );
                if deleted {
                    let victim = &manifest.entries[2];
                    arca_lake_metadata::ops::object::delete_version(
                        store.as_ref(),
                        &victim.bucket,
                        &victim.key,
                        &victim.version_id,
                        103,
                    )
                    .await
                    .unwrap();
                }
            },
        ))
        .await;
        let expected = if deleted {
            "version_gone"
        } else if other_tier {
            "other_tier"
        } else {
            "target_changed"
        };
        assert_eq!(failed.check_reason, Some(expected));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!((failed.checked_bytes, failed.inserted_bytes), (1, 0));
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn delete_during_readback() {
        Box::pin(exercise_readback_deletion(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn delete_during_readback_fdb() {
        Box::pin(exercise_readback_deletion(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn check_warm_reads<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
    ) {
        let (warm, stats) =
            arca_lake_metadata::kv::measure_transactions(execute(backend, args, manifest)).await;
        let warm = warm.unwrap();
        let reads = stats.attempts;
        eprintln!(
            "warm {:?} 2 versions 3 chunks: {reads} transactions",
            args.mode
        );
        assert!(reads <= 10, "warm staging took {reads} transactions");
        assert_eq!(warm.error, None);
        assert_eq!((warm.checked_bytes, warm.inserted_bytes), (CHUNK + 12, 0));
    }

    async fn check_warm_map<S: KvStore + 'static>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
    ) {
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::GroupState;
        let store = backend.metadata();
        let owner = bind(store.as_ref(), manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let target = backend
            .map()
            .groups
            .values()
            .find(|g| g.is_cache())
            .unwrap()
            .id;
        for phase in [GroupState::Sealed, GroupState::Active] {
            let previous = backend.map().version;
            let change = update_group(store.as_ref(), target, move |group| {
                group.state = phase;
                true
            });
            // Even a readable membership must match the one used for the
            // first shard read before advancing to the next chunk.
            let (failed, changed) = during_rpc(
                backend,
                args,
                manifest,
                arca_lake_protocol::client::Rpc::GetShard,
                arca_lake_common::chunk_id(&owner, 0),
                change,
            )
            .await;
            changed.unwrap();
            assert_eq!(failed.check_reason, Some("target_changed"));
            assert_eq!(
                (failed.checked, failed.checked_chunks, failed.checked_bytes),
                (1, 1, 1)
            );
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!(failed.inserted_bytes, 0);
            let verified = execute(backend, args, manifest).await.unwrap();
            assert_eq!(verified.error, None);
            assert_eq!(
                (verified.checked_bytes, verified.inserted_bytes),
                (CHUNK + 12, 0)
            );
            assert!(backend.map().version > previous);
            assert_eq!(backend.map().groups[&target].state, phase);
        }
    }

    async fn exercise_readback_deletion<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::ops::{cache, object};
        use arca_lake_protocol::client::Rpc;
        let store = Arc::new(inner);
        let (cluster, mut manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12 + 1025);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let (fill, stats) =
            arca_lake_metadata::kv::measure_transactions(execute(&backend, &args, &manifest)).await;
        let fill = fill.unwrap();
        eprintln!(
            "cold fill 2 versions 3 chunks: {} transactions",
            stats.attempts
        );
        assert!(stats.attempts <= 21, "redundant cold fill reads");
        assert_eq!(fill.verified_inserted_bytes, CHUNK + 12);
        check_warm_reads(&backend, &args, &manifest).await;
        args.mode = Mode::Verify;
        check_warm_reads(&backend, &args, &manifest).await;
        check_warm_map(&backend, &args, &manifest).await;
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let victim = &manifest.entries[2];
        let delete = object::delete_version(
            store.as_ref(),
            &victim.bucket,
            &victim.key,
            &victim.version_id,
            100,
        );
        let (failed, deleted) = during_rpc(
            &backend,
            &args,
            &manifest,
            Rpc::GetShard,
            arca_lake_common::chunk_id(&generation, 1),
            delete,
        )
        .await;
        deleted.unwrap();
        assert_eq!(failed.check_reason, Some("version_gone"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(
            (failed.checked, failed.checked_chunks, failed.checked_bytes),
            (1, 1, 1)
        );
        assert_eq!(failed.inserted_bytes, 0);
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("entry 2: missing version")
        );
        manifest.entries.truncate(2);
        let survivor = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(survivor.checked_bytes, 1);
        // The cache key is a part's generation; the binding is the root's.
        let (version_id, _) = arca_lake_testkit::suite_cache::two_part_input(
            &cluster,
            "inputs",
            "multipart",
            [vec![1; 1024].into(), vec![2].into()],
        )
        .await;
        let root = cluster.manifest("inputs", "multipart").await;
        let tail = arca_lake_common::chunk_id(&root.parts[1].generation, 0);
        manifest.entries.push(super::super::Entry {
            bucket: "inputs".into(),
            key: "multipart".into(),
            version_id,
        });
        args.mode = Mode::Fill;
        admit(&backend);
        let filled = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(filled.verified_inserted_bytes, 1025);
        args.mode = Mode::Verify;
        let id = &manifest.entries[2].version_id;
        let delete = object::delete_version(store.as_ref(), "inputs", "multipart", id, 101);
        // Collection can also withdraw the part placement before the last
        // shard read returns. The deleted root cannot be recovered by refill.
        let (failed, removed) =
            during_rpc(&backend, &args, &manifest, Rpc::GetShard, tail, async {
                delete.await.unwrap();
                cache::remove_with_tokens(store.as_ref(), &root.parts[1].generation, 0)
                    .await
                    .unwrap()
            })
            .await;
        assert!(removed.is_some());
        assert_eq!(failed.check_reason, Some("version_gone"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(failed.checked_bytes, 1);
        assert_eq!(failed.inserted_bytes, 0);
        let latest = s3::get(&cluster.backend, "inputs", "a/b").await.unwrap();
        assert_eq!(latest.0.as_ref(), &[7; 44]);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn deletion_after_preflight() {
        Box::pin(exercise_deletion(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn deletion_after_preflight_fdb() {
        Box::pin(exercise_deletion(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn check_live_gap<S: KvStore + 'static>(
        store: &S,
        owner: &[u8; 16],
        jobs: [&mut StagingBatch<'_, S>; 2],
    ) {
        use arca_lake_metadata::{Txn, keys};
        // Missing records alone do not prove that a version was deleted.
        let key = keys::gen_chunk(owner, 1);
        let mut tx = store.begin().await.unwrap();
        let raw = tx.get(&key).await.unwrap().unwrap();
        tx.clear(&key);
        tx.commit().await.unwrap();
        for job in jobs {
            let before = job.progress();
            let error = job.restart(StagingMode::AdmittedFill).await.unwrap_err();
            assert_eq!(
                StagingFailure::from_error(&error),
                Some(StagingFailure::RetainedMetadata)
            );
            assert_eq!(job.progress(), before);
            let failure = job.advance().await.unwrap_err();
            assert_eq!(
                StagingFailure::from_error(&failure),
                Some(StagingFailure::RetainedMetadata)
            );
            assert_eq!(job.progress().checked, 0);
            assert_eq!(job.progress().inserted_bytes, 0);
        }
        let mut tx = store.begin().await.unwrap();
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
    }

    async fn check_bucket_loss<S: KvStore + 'static>(
        cluster: &TestCluster<S>,
        backend: &ClusterBackend<S>,
        bound: &Retained,
    ) {
        let store = cluster.meta.as_ref();
        let mut verify = StagingBatch::new(backend, &[bound], 1, 1, StagingMode::Verify)
            .await
            .unwrap();
        let mut fill = StagingBatch::new(backend, &[bound], 1, 1, StagingMode::AdmittedFill)
            .await
            .unwrap();
        let current = cluster.manifest("inputs", "a/b").await.pointer;
        for id in [&bound.version().version_id, &current.version_id] {
            arca_lake_metadata::ops::object::delete_version(store, "inputs", "a/b", id, 101)
                .await
                .unwrap();
        }
        bucket::delete_bucket(store, "inputs").await.unwrap();
        for recreate in [false, true] {
            if recreate {
                bucket::create_bucket(store, "inputs", Versioning::Enabled, 102)
                    .await
                    .unwrap();
                assert!(!bound.still_present(store).await.unwrap());
            } else {
                assert!(matches!(
                    bound.still_present(store).await,
                    Err(arca_lake_metadata::MetaError::NoSuchBucket)
                ));
            }
            assert!(matches!(
                bound
                    .confirm_readback(store, backend.cluster().incarnation, true, None)
                    .await,
                Ok(dataset::Readback::VersionGone)
            ));
            for job in [&mut verify, &mut fill] {
                let before = job.progress();
                let error = job.restart(StagingMode::AdmittedFill).await.unwrap_err();
                assert_eq!(
                    StagingFailure::from_error(&error),
                    Some(StagingFailure::VersionGone)
                );
                assert_eq!(job.progress(), before);
                let failure = job.advance().await.unwrap_err();
                assert_eq!(
                    StagingFailure::from_error(&failure),
                    Some(StagingFailure::VersionGone)
                );
                assert_eq!(job.progress().checked, 0);
                assert_eq!(job.progress().inserted_bytes, 0);
                assert!(job.timings().readback.is_zero());
            }
        }
    }

    async fn exercise_deletion<S: KvStore + 'static>(inner: S) {
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let bound = bind(store.as_ref(), &manifest).await.unwrap();
        let bindings: Vec<_> = bound.iter().map(|(_, b)| b).collect();
        let prepare = |start: usize, mode| {
            StagingBatch::new(
                &backend,
                &bindings[start..],
                args.max_chunks,
                args.max_bytes,
                mode,
            )
        };
        let mut verify = prepare(1, StagingMode::Verify).await.unwrap();
        let mut refill = prepare(1, StagingMode::AdmittedFill).await.unwrap();
        let batch = prepare(0, StagingMode::AdmittedFill).await.unwrap();
        check_live_gap(
            store.as_ref(),
            &bindings[1].version().generation,
            [&mut verify, &mut refill],
        )
        .await;
        let victim = &manifest.entries[2];
        arca_lake_metadata::ops::object::delete_version(
            store.as_ref(),
            &victim.bucket,
            &victim.key,
            &victim.version_id,
            100,
        )
        .await
        .unwrap();
        let report = run_batch(
            &backend,
            &args,
            manifest.entries.len(),
            &bound,
            batch,
            0,
            std::future::pending(),
        )
        .await;
        assert_eq!(report.error, Some("check_failed"));
        assert_eq!(report.check_reason, Some("version_gone"));
        assert_eq!(report.failed_index, Some(2));
        assert_eq!(
            (report.checked, report.checked_bytes, report.inserted_bytes),
            (1, 1, 1)
        );
        assert!(
            !serde_json::to_string(&report)
                .unwrap()
                .contains(&victim.version_id)
        );
        assert_eq!(
            execute(&backend, &args, &manifest).await.err().as_deref(),
            Some("entry 2: missing version")
        );
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 1);
        // The original job saw the deletion while records still existed.
        // Two other preflighted jobs resume after physical collection.
        assert_eq!(
            cluster.gc(arca_lake_testkit::now_ms(), 0).await.collected,
            1
        );
        for job in [&mut verify, &mut refill] {
            let failure = job.advance().await.unwrap_err();
            assert_eq!(
                StagingFailure::from_error(&failure),
                Some(StagingFailure::VersionGone)
            );
            assert_eq!(job.progress().checked, 0);
            assert_eq!(job.progress().inserted_bytes, 0);
            assert!(job.timings().readback.is_zero());
        }
        drop((verify, refill));
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 1);
        assert_eq!(
            s3::get(&cluster.backend, "inputs", "a/b")
                .await
                .unwrap()
                .0
                .as_ref(),
            &[7; 44]
        );
        check_bucket_loss(&cluster, &backend, bindings[0]).await;
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn stop_during_capacity_probe_skips_source_rpc_and_can_resume() {
        use super::super::tests::Counting;
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let store = Arc::new(Counting(MemKv::default(), AtomicUsize::new(0)));
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let bound = bind(store.as_ref(), &manifest).await.unwrap();
        let mut batch =
            StagingBatch::new(&backend, &[&bound[0].1], 1, 1, StagingMode::AdmittedFill)
                .await
                .unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = reads.clone();
        backend
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if ctx.rpc == Rpc::GetShard {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                FaultAction::None
            })));
        // One transaction fetches the short manifest and routing; the
        // second checks the binding, placement, group and capacity.
        let before = store.1.load(Ordering::Relaxed);
        let error = batch
            .advance_interruptible(|| store.1.load(Ordering::Relaxed) >= before + 2)
            .await
            .unwrap_err();
        assert_eq!(error.code().as_str(), "OperationAborted");
        assert_eq!(reads.load(Ordering::Relaxed), 0);
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        assert!(batch.advance().await.unwrap());
        assert!(reads.load(Ordering::Relaxed) > 0);
        assert_eq!(batch.progress().inserted_bytes, 1);
        backend.node_clients().set_fault_hook(None);
        drop(batch);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn cancel_inside_retained_version() {
        exercise_chunk_stop(MemKv::default()).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn cancel_inside_retained_version_fdb() {
        exercise_chunk_stop(super::super::tests::open_empty_private_store().await).await;
    }

    async fn exercise_chunk_stop<S: KvStore + 'static>(inner: S) {
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let bound = bind(store.as_ref(), &manifest).await.unwrap();
        let bindings: Vec<_> = bound.iter().map(|(_, b)| b).collect();
        let batch = StagingBatch::new(
            &backend,
            &bindings,
            args.max_chunks,
            args.max_bytes,
            StagingMode::AdmittedFill,
        )
        .await
        .unwrap();
        // Deliver cancellation on the first poll after the second
        // version's first chunk commits. No sleeps or signal timing race.
        let stop = std::future::poll_fn(|_| {
            if backend.cache_stats().sync_inserted_bytes > 1 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        });
        let stopped = run_batch(
            &backend,
            &args,
            manifest.entries.len(),
            &bound,
            batch,
            0,
            stop,
        )
        .await;
        assert_eq!(stopped.error, Some("cancelled"));
        assert_eq!(stopped.failed_index, Some(2));
        assert_eq!(stopped.checked, 1);
        assert_eq!(stopped.checked_chunks, 1);
        assert_eq!(stopped.verified_inserted_bytes, 1);
        assert_eq!(stopped.inserted_bytes, CHUNK + 1);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 1
        );
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!(retry.verified_inserted_bytes, 11);
        assert_eq!(retry.checked_chunks, 3);
        assert_eq!(retry.checked_bytes, CHUNK + 12);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn placement_failures() {
        Box::pin(exercise_placement_failures(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn placement_failures_fdb() {
        Box::pin(exercise_placement_failures(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_placement_failures<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::fault::{CommitFault, FaultKv};
        use arca_lake_metadata::{keys, kv::MAX_ATTEMPTS};
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let store = Arc::new(FaultKv::new(inner));
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let key = keys::cache_placement(&generation, 1);
        let mut args = args();
        args.preflight_parallelism = 1;
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        for (fault, count, reason, inserted) in [
            (
                CommitFault::Conflict,
                MAX_ATTEMPTS,
                "placement_conflict",
                CHUNK + 1,
            ),
            (CommitFault::Unavailable, 1, "placement_metadata", 0),
            (CommitFault::Locked, 1, "metadata_locked", 0),
        ] {
            let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
                .await
                .unwrap();
            admit(&backend);
            let calls = Arc::new(AtomicUsize::new(0));
            let observed = calls.clone();
            let tail = arca_lake_common::chunk_id(&generation, 1);
            backend
                .node_clients()
                .set_fault_hook(Some(Arc::new(move |ctx| {
                    if ctx.rpc == Rpc::PutShard && ctx.shard.is_some_and(|s| s.chunk_id == tail) {
                        observed.fetch_add(1, Ordering::Relaxed);
                    }
                    FaultAction::None
                })));
            let before = store.fired().len();
            store.inject_on_key(key.clone(), fault, count);
            let failed = execute(&backend, &args, &manifest).await.unwrap();
            assert_eq!(failed.error, Some("check_failed"));
            assert_eq!(failed.check_reason, Some(reason));
            assert_eq!(failed.preflight_parallelism, 1);
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!(failed.checked_bytes, 1);
            assert_eq!(failed.inserted_bytes, inserted);
            assert_eq!(failed.cleanup_unconfirmed_copies, 1);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            assert_eq!(&store.fired()[before..], vec![fault; count]);
            assert!(
                !serde_json::to_string(&failed)
                    .unwrap()
                    .contains("injected:")
            );
            backend.shutdown().await;
            // Each fault has cleared. Only the controller may decide which
            // shards still lack a reference after the metadata interruption.
            assert!(
                cache::get(store.as_ref(), &generation, 1)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
                CHUNK + 1
            );
            assert_eq!(cluster.reconcile_cache().await, 1);
            assert_eq!(cluster.reconcile_cache().await, 0);
        }
        Box::pin(read_only_during_tail(
            &cluster, &args, &manifest, generation,
        ))
        .await;
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        store.inject_on_key(key, CommitFault::Conflict, MAX_ATTEMPTS - 1);
        let before = store.fired().len();
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(store.fired().len() - before, MAX_ATTEMPTS - 1);
        assert_eq!(retry.error, None);
        assert_eq!(retry.verified_inserted_bytes, 11);
        assert_eq!(retry.checked_bytes, CHUNK + 12);
        assert_eq!(retry.cleanup_unconfirmed_copies, 0);
        args.mode = Mode::Verify;
        Box::pin(locked_readback(&backend, &args, &manifest, generation)).await;
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        assert_eq!(cluster.reconcile_cache().await, 0);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    async fn locked_readback<S: KvStore + 'static>(
        backend: &ClusterBackend<arca_lake_metadata::fault::FaultKv<S>>,
        args: &StageArgs,
        manifest: &Manifest,
        generation: [u8; 16],
    ) {
        use arca_lake_metadata::fault::CommitFault;
        use arca_lake_protocol::client::Rpc;

        let store = backend.metadata();
        store.inject(<[_]>::is_empty, CommitFault::Locked, 1);
        assert_eq!(
            bind_with_limit(store.as_ref(), manifest, 1)
                .await
                .err()
                .as_deref(),
            Some("cannot resolve version batch starting at entry 0: metadata locked")
        );
        store.inject(<[_]>::is_empty, CommitFault::Locked, 1);
        assert_eq!(
            execute(backend, args, manifest).await.err().as_deref(),
            Some("staging preflight failed: metadata locked")
        );
        let bound = bind(store.as_ref(), manifest).await.unwrap();
        let refs: Vec<_> = bound.iter().map(|(_, binding)| binding).collect();
        for mode in [StagingMode::Verify, StagingMode::AdmittedFill] {
            store.inject(<[_]>::is_empty, CommitFault::Locked, 1);
            let error = StagingBatch::new(backend, &refs, args.max_chunks, args.max_bytes, mode)
                .await
                .err()
                .expect("locked traversal should reject the batch");
            assert_eq!(
                StagingFailure::from_error(&error),
                Some(StagingFailure::MetadataLocked)
            );
        }
        for blocked in [0, 1] {
            let before = store.fired().len();
            let (failed, ()) = Box::pin(during_rpc(
                backend,
                args,
                manifest,
                Rpc::GetShard,
                arca_lake_common::chunk_id(&generation, blocked),
                async {
                    store.inject(<[_]>::is_empty, CommitFault::Locked, 1);
                },
            ))
            .await;
            assert_eq!(store.fired().len(), before + 1);
            assert_eq!(failed.error, Some("check_failed"));
            assert_eq!(failed.check_reason, Some("metadata_locked"));
            assert_eq!(failed.failed_index, Some(2));
            assert_eq!((failed.checked_bytes, failed.inserted_bytes), (1, 0));
            assert_eq!(failed.cleanup_unconfirmed_copies, 0);
            assert!(
                !serde_json::to_string(&failed)
                    .unwrap()
                    .contains("injected:")
            );
            check_warm_reads(backend, args, manifest).await;
        }
    }

    #[tokio::test]
    async fn unknown_placement_commit() {
        Box::pin(exercise_unknown_commit(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn unknown_placement_commit_fdb() {
        Box::pin(exercise_unknown_commit(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_unknown_commit<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::fault::{CommitFault, FaultKv};
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::{GroupRecord, GroupState};
        use arca_lake_metadata::{KvError, keys};

        let store = Arc::new(FaultKv::new(inner));
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        // The shard is written, but the metadata commit is still in flight
        // when the controller closes this group to new placements.
        let target = cluster
            .groups()
            .await
            .into_iter()
            .find(GroupRecord::is_cache)
            .unwrap();
        store.inject_on_key(
            keys::cache_usage(CACHE_TIER),
            CommitFault::TimeoutDelayed,
            1,
        );
        let pending = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(pending.error, Some("commit_unknown"));
        assert_eq!(pending.inserted_bytes, 0);
        update_group(store.as_ref(), target.id, |g| {
            g.state = GroupState::Sealed;
            true
        })
        .await
        .unwrap();
        assert!(matches!(
            store.apply_delayed().await.as_slice(),
            [Err(KvError::Conflict)]
        ));
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        assert_eq!(
            cache::lru_candidates(store.as_ref(), CACHE_TIER, 0, 1)
                .await
                .unwrap(),
            []
        );
        update_group(store.as_ref(), target.id, |g| {
            g.state = GroupState::Active;
            true
        })
        .await
        .unwrap();
        // The first one-byte placement commits. Two attempts at the next
        // version lose the request or leave it pending past the retry.
        for (fault, index, checked) in [
            (CommitFault::UnknownAfterApply, 0, 0),
            (CommitFault::UnknownWithoutApply, 2, 1),
            (CommitFault::TimeoutDelayed, 2, 1),
        ] {
            store.inject_on_key(keys::cache_usage(CACHE_TIER), fault, 1);
            let report = execute(&backend, &args, &manifest).await.unwrap();
            assert_eq!(report.error, Some("commit_unknown"));
            assert_eq!(report.cleanup_unconfirmed_copies, 0);
            assert_eq!(report.checked, checked);
            assert_eq!(report.failed_index, Some(index));
            assert_eq!(report.inserted_bytes, 0);
            assert_eq!(report.verified_inserted_bytes, 0);
            assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 1);
        }
        assert_eq!(store.delayed_count(), 1);
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!(retry.verified_inserted_bytes, CHUNK + 11);
        assert!(matches!(
            store.apply_delayed().await.as_slice(),
            [Err(KvError::Conflict)]
        ));
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        args.mode = Mode::Verify;
        let verified = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(verified.checked, 2);
        assert_eq!(verified.checked_chunks, 3);
        assert_eq!(verified.inserted_bytes, 0);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn damaged_usage_stops_fill_until_restored() {
        Box::pin(exercise_damaged_usage(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn damaged_usage_fdb() {
        Box::pin(exercise_damaged_usage(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn read_only_during_tail<S: KvStore + 'static>(
        cluster: &TestCluster<S>,
        args: &StageArgs,
        manifest: &Manifest,
        generation: arca_lake_metadata::records::GenId,
    ) {
        use arca_lake_metadata::records::ClusterPhase;
        let store = cluster.meta.as_ref();
        let backend = ClusterBackend::open_existing(cluster.meta.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let set_phase =
            |phase| compat::set_phase(store, phase, "fixture", arca_lake_testkit::now_ms());
        let (failed, change) = during_rpc(
            &backend,
            args,
            manifest,
            arca_lake_protocol::client::Rpc::PutShard,
            arca_lake_common::chunk_id(&generation, 1),
            set_phase(ClusterPhase::ReadOnly),
        )
        .await;
        change.unwrap();
        assert_eq!(failed.check_reason, Some("cluster_changed"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(failed.inserted_bytes, 0);
        assert_eq!(failed.cleanup_unconfirmed_copies, 1);
        assert!(cache::get(store, &generation, 1).await.unwrap().is_none());
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), CHUNK + 1);
        backend.shutdown().await;
        set_phase(ClusterPhase::Active).await.unwrap();
        assert_eq!(cluster.reconcile_cache().await, 1);
        assert_eq!(cluster.reconcile_cache().await, 0);
    }

    async fn exercise_damaged_usage<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::{Txn, keys};
        let store = Arc::new(inner);
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let generation = bind(store.as_ref(), &manifest).await.unwrap()[1]
            .1
            .version()
            .generation;
        let tail = arca_lake_common::chunk_id(&generation, 1);
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let key = keys::cache_usage(CACHE_TIER);
        let mut tx = store.begin().await.unwrap();
        tx.set(&key, &(-1i64).to_le_bytes());
        tx.commit().await.unwrap();
        let stopped = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(stopped.error, Some("check_failed"));
        assert_eq!(stopped.check_reason, Some("usage_unavailable"));
        assert_eq!(stopped.failed_index, Some(0));
        assert_eq!(stopped.inserted_bytes, 0);
        assert_eq!(stopped.cleanup_unconfirmed_copies, 0);
        let mut tx = store.begin().await.unwrap();
        tx.set(&key, &0i64.to_le_bytes());
        tx.commit().await.unwrap();
        // Damage the counter after the tail passed its budget check.
        let (failed, original) = during_rpc(
            &backend,
            &args,
            &manifest,
            arca_lake_protocol::client::Rpc::PutShard,
            tail,
            async {
                let mut tx = store.begin().await.unwrap();
                let original = tx.get(&key).await.unwrap().unwrap();
                tx.set(&key, &[1; 7]);
                tx.commit().await.unwrap();
                original
            },
        )
        .await;
        assert_eq!(failed.check_reason, Some("usage_unavailable"));
        assert_eq!(failed.error, Some("check_failed"));
        assert_eq!(failed.failed_index, Some(2));
        assert_eq!(failed.inserted_bytes, CHUNK + 1);
        assert_eq!(original, (CHUNK + 1).to_le_bytes());
        assert!(
            cache::get(store.as_ref(), &generation, 1)
                .await
                .unwrap()
                .is_none()
        );
        let mut tx = store.begin().await.unwrap();
        assert_eq!(tx.get(&key).await.unwrap(), Some(vec![1; 7]));
        tx.set(&key, &original);
        tx.commit().await.unwrap();
        assert_eq!(
            cluster.reconcile_cache().await as u64,
            failed.cleanup_unconfirmed_copies
        );
        let retry = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!(retry.verified_inserted_bytes, 11);
        assert_eq!(retry.checked_bytes, CHUNK + 12);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    async fn during_rpc<S: KvStore + 'static, T>(
        backend: &ClusterBackend<S>,
        args: &StageArgs,
        manifest: &Manifest,
        rpc: arca_lake_protocol::client::Rpc,
        tail: [u8; 16],
        change: impl Future<Output = T>,
    ) -> (Report, T) {
        use arca_lake_protocol::client::FaultAction;
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        let signal = reached.clone();
        let hold = release.clone();
        backend
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if ctx.rpc == rpc && ctx.shard.is_some_and(|s| s.chunk_id == tail) {
                    signal.notify_one();
                    FaultAction::Hold(hold.clone())
                } else {
                    FaultAction::None
                }
            })));
        let (result, changed) = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::join!(execute(backend, args, manifest), async {
                reached.notified().await;
                let changed = change.await;
                release.add_permits(1);
                changed
            })
        })
        .await
        .unwrap();
        backend.node_clients().set_fault_hook(None);
        (result.unwrap(), changed)
    }

    #[tokio::test]
    async fn retry_only_on_topology_change_before_first_fill() {
        Box::pin(exercise_preflight_map(MemKv::default())).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn preflight_map_fdb() {
        Box::pin(exercise_preflight_map(
            super::super::tests::open_empty_private_store().await,
        ))
        .await;
    }

    async fn exercise_preflight_map<S: KvStore + 'static>(inner: S) {
        use arca_lake_metadata::ops::cluster as routing;
        let store = Arc::new(inner);
        let (mut cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let before = context(store.as_ref()).await.unwrap();
        let verify_before = context(store.as_ref()).await.unwrap();
        let mut incompatible = context(store.as_ref()).await.unwrap();
        incompatible.schema_write += 1;
        let cache_group = cluster
            .groups()
            .await
            .into_iter()
            .find(arca_lake_metadata::records::GroupRecord::is_cache)
            .unwrap();
        let node_id = cache_group.members[0].node_id;
        cluster.add_node().await;
        args.mode = Mode::Verify;
        let cold = execute_from(&backend, &args, &manifest, verify_before, Instant::now())
            .await
            .unwrap();
        assert_eq!(cold.preflight_retries, 0);
        assert_eq!(cold.error, Some("check_failed"));
        assert_eq!(cold.check_reason, Some("missing_copy"));
        args.mode = Mode::Fill;
        assert!(
            execute_from(&backend, &args, &manifest, incompatible, Instant::now())
                .await
                .is_err()
        );
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        // Cold verification can refresh the map. Advance the heartbeat
        // only now, while the unrelated registration is still in scope.
        let seen = backend.map().nodes[&node_id].last_seen_ms;
        let prior = context(store.as_ref()).await.unwrap();
        routing::touch_node(store.as_ref(), node_id, seen + 1)
            .await
            .unwrap();
        assert_eq!(context(store.as_ref()).await.unwrap(), prior);
        let result = execute_from(&backend, &args, &manifest, before, Instant::now())
            .await
            .unwrap();
        assert_eq!(result.preflight_retries, 0);
        assert_eq!(result.error, None);
        assert_eq!(result.checked, 2);
        assert_eq!(result.inserted_bytes, CHUNK + 12);
        let before_registration = context(store.as_ref()).await.unwrap();
        let node = backend.map().nodes[&node_id].clone();
        assert_eq!(node.last_seen_ms, seen + 1);
        let mut labels = node.labels;
        labels.push(("test-label".into(), "changed".into()));
        routing::register_node(
            store.as_ref(),
            &node.address,
            labels,
            node.devices,
            seen + 2,
        )
        .await
        .unwrap();
        let registered = execute_from(
            &backend,
            &args,
            &manifest,
            before_registration,
            Instant::now(),
        )
        .await
        .unwrap();
        assert_eq!(registered.preflight_retries, 1);
        assert_eq!(registered.error, None);
        assert_eq!(registered.inserted_bytes, 0);
        let before_repair = context(store.as_ref()).await.unwrap();
        arca_lake_metadata::ops::cluster::update_group(store.as_ref(), cache_group.id, |g| {
            g.epoch += 1;
            true
        })
        .await
        .unwrap();
        let repaired = execute_from(&backend, &args, &manifest, before_repair, Instant::now())
            .await
            .unwrap();
        assert_eq!(repaired.preflight_retries, 1);
        assert_eq!(repaired.error, None);
        assert_eq!(repaired.inserted_bytes, 0);
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 12
        );
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn paced_fill_rechecks_admission_after_waiting() {
        let store = Arc::new(MemKv::default());
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 12);
        args.min_entry_interval_ms = 200;
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        admit(&backend);
        let throttle = async {
            while backend.cache_stats().sync_inserted_bytes == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            backend.cluster().admission.observe(
                Some(AdmissionRecord {
                    generation: 2,
                    incarnation: backend.cluster().incarnation,
                    ttl_ms: 30_000,
                    computed_ms: arca_lake_testkit::now_ms(),
                    tiers: vec![TierAdmission {
                        tier: "default".into(),
                        state: arca_lake_gateway::cluster::admission::THROTTLED,
                        ..TierAdmission::default()
                    }],
                    ..AdmissionRecord::default()
                }),
                std::time::Instant::now(),
            );
        };
        let (result, change) = tokio::join!(
            execute(&backend, &args, &manifest),
            tokio::time::timeout(Duration::from_secs(5), throttle)
        );
        change.unwrap();
        let report = result.unwrap();
        assert_eq!(report.admission_reason, Some("throttled"));
        assert_eq!(report.failed_index, Some(2));
        assert_eq!(report.checked, 1);
        assert_eq!(report.inserted_bytes, 1);
        assert!(report.pacing_wait_ms > 0);
        backend.shutdown().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn stage_rechecks_the_original_version_and_reports_partial_fills() {
        let store = Arc::new(MemKv::default());
        let (cluster, manifest) = overwritten_inputs(&store).await;
        let mut args = args();
        let cold = execute(&cluster.backend, &args, &manifest).await.unwrap();
        assert_eq!(cold.failed_index, Some(0));
        assert_eq!(cold.inserted_bytes, 0);
        args.mode = Mode::Fill;
        args.cache_capacity_bytes = Some(CHUNK + 11);
        args.cache_max_chunk_bytes = CHUNK - 1;
        let limited = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        assert_eq!(
            execute(&limited, &args, &manifest).await.err().as_deref(),
            Some("staging preflight failed: chunk exceeds --cache-max-chunk-bytes")
        );
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        limited.shutdown().await;
        args.cache_max_chunk_bytes = 0;
        let backend = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        let refused = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(refused.error, Some("admission"));
        assert_eq!(refused.admission_reason, Some("no_record"));
        assert_eq!(refused.inserted_bytes, 0);
        admit(&backend);
        admit(&cluster.backend);
        args.max_chunks = 2;
        assert!(execute(&backend, &args, &manifest).await.is_err());
        assert_eq!(cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(), 0);
        args.max_chunks = 3;
        let partial = execute(&backend, &args, &manifest).await.unwrap();
        assert_eq!(partial.error, Some("capacity"));
        assert_eq!(partial.check_reason, None);
        assert_eq!(partial.failed_index, Some(2));
        assert_eq!(partial.checked, 1);
        assert_eq!(partial.verified_inserted_bytes, 1);
        assert_eq!(partial.inserted_bytes, CHUNK + 1);
        assert_eq!(partial.cleanup_unconfirmed_copies, 0);
        backend.shutdown().await;
        args.input.cache_tier = "other".into();
        let other = ClusterBackend::open_existing(store.clone(), args.config().unwrap())
            .await
            .unwrap();
        assert_eq!(
            execute(&other, &args, &manifest).await.err().as_deref(),
            Some("staging preflight failed: copy on another cache tier")
        );
        args.mode = Mode::Verify;
        let misplaced = execute(&other, &args, &manifest).await.unwrap();
        assert_eq!(misplaced.check_reason, Some("other_tier"));
        args.mode = Mode::Fill;
        assert_eq!(
            cache::usage(store.as_ref(), CACHE_TIER).await.unwrap(),
            CHUNK + 1
        );
        assert_eq!(cache::usage(store.as_ref(), "other").await.unwrap(), 0);
        other.shutdown().await;
        args.input.cache_tier = CACHE_TIER.into();
        let retry = execute(&cluster.backend, &args, &manifest).await.unwrap();
        assert_eq!(retry.error, None);
        assert_eq!(retry.inserted_bytes, 11);
        assert_eq!(retry.checked_bytes, CHUNK + 12);
        args.mode = Mode::Verify;
        let verify = execute(&cluster.backend, &args, &manifest).await.unwrap();
        assert_eq!(
            (verify.checked, verify.duplicates, verify.checked_chunks),
            (2, 1, 3)
        );
        assert_eq!(verify.inserted_bytes, 0);
        assert!(verify.last_checked_ms.is_some());
        cluster.shutdown().await;
    }
}
