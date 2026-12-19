//! Read-through cache operations (RFC-006 §5.3–5.7, §5.9).
//!
//! A cache group is any group with role `Cache`. Its scheme decides how a
//! copy is stored: [`CACHE_SCHEME`] is one raw copy on one member (shard
//! 0); any other scheme is a replicated or erasure-coded copy written and
//! read through the same coder as durable groups. The cache placement
//! record is the only thing that makes a copy visible to readers; copies
//! without a record are orphans and are removed by [`reconcile_node`];
//! records without a copy are removed by [`invalidate`] when a reader finds
//! them wrong.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use arca_lake_common::{chunk_id, split_chunk_id};
use arca_lake_ec::{ErasureCoder, StripeLayout};
use arca_lake_metadata::KvStore;
use arca_lake_metadata::ops::cache as meta_cache;
pub use arca_lake_metadata::ops::cache::CapacityCheck;
use arca_lake_metadata::ops::gc as meta_gc;
use arca_lake_metadata::records::{
    CacheCopyTokens, CachePlacement, CacheShardToken, ChunkRecord, GenId, GroupRecord, GroupState,
};
use arca_lake_protocol::client::{NodeClients, RecordToken, ShardRef, concat_frames, frames_len};
use bytes::Bytes;

use crate::TierError;
use crate::durable::{AddrOf, Coders, encode_bytes, read_coded, write_coded};

/// Scheme identifier of unprotected cache groups: one member, the whole
/// chunk as shard 0, no coder.
pub const CACHE_SCHEME: &str = "cache-v1";

/// Configuration of one cache tier as the gateway and controller see it.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheTierConfig {
    /// Tier name (matches `GroupRecord.tier` of its cache groups).
    pub tier: String,
    /// Capacity in bytes (0 = unlimited; eviction never runs).
    pub capacity_bytes: u64,
    /// Eviction starts above this fraction of the capacity.
    pub high_watermark: f64,
    /// Eviction stops at or below this fraction of the capacity.
    pub low_watermark: f64,
    /// Chunks larger than this are never admitted (0 = no limit).
    pub max_cacheable_bytes: u64,
    /// Admit a chunk only after this many misses were observed for it by
    /// this gateway (0 or 1 = admit on the first miss).
    pub admit_after_misses: u32,
    /// Populations a gateway runs at once; a miss that finds no free slot
    /// is served normally and not populated (counted as skipped). 0 = 8.
    pub max_populations_in_flight: u32,
}

impl CacheTierConfig {
    /// Effective population concurrency.
    #[must_use]
    pub fn population_permits(&self) -> usize {
        if self.max_populations_in_flight == 0 {
            8
        } else {
            usize::try_from(self.max_populations_in_flight).unwrap_or(8)
        }
    }
}

impl CacheTierConfig {
    /// Usage above which eviction runs (admissions are refused only at
    /// `capacity_bytes`).
    #[must_use]
    pub fn high_bytes(&self) -> u64 {
        fraction(self.capacity_bytes, self.high_watermark)
    }

    /// Usage eviction aims for.
    #[must_use]
    pub fn low_bytes(&self) -> u64 {
        fraction(self.capacity_bytes, self.low_watermark)
    }
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]
fn fraction(bytes: u64, f: f64) -> u64 {
    if bytes == 0 {
        return 0;
    }
    ((bytes as f64) * f.clamp(0.0, 1.0)).round() as u64
}

/// Whether `group` stores raw single copies (no coder).
#[must_use]
pub fn is_raw(group: &GroupRecord) -> bool {
    group.scheme == CACHE_SCHEME
}

/// Estimate the protected payload charged by [`populate`] without
/// allocating a chunk or writing any shards.
///
/// # Errors
///
/// Invalid cache group shape, unsupported scheme or size overflow.
pub fn protected_bytes(coders: &Coders, group: &GroupRecord, len: u32) -> Result<u64, TierError> {
    let k = usize::from(group.data_shards);
    let total = k + usize::from(group.parity_shards);
    if !group.is_cache() || group.members.len() != total || (is_raw(group) && (k, total) != (1, 1))
    {
        return Err(TierError::Other("invalid cache group".into()));
    }
    if is_raw(group) {
        return Ok(u64::from(len));
    }
    let coder = coders.for_group(group)?;
    let layout = arca_lake_ec::StripeLayout::new(len as usize, k, coder.shard_alignment());
    (layout.shard_len() as u64)
        .checked_mul(total as u64)
        .ok_or_else(|| TierError::Other("protected cache size overflow".into()))
}

/// Choose the cache group for a chunk: active cache groups of `tier`,
/// spread by a hash of the chunk ID so that the choice is stable across
/// gateways (duplicate populations then write the same bytes to the same
/// place).
pub fn choose_group<'a>(
    groups: impl Iterator<Item = &'a GroupRecord>,
    tier: &str,
    cid: &[u8; 16],
) -> Option<&'a GroupRecord> {
    GroupSelector::new(groups, tier).choose(cid)
}

/// Cache candidates for repeated choices against one topology.
/// Rebuild when the tier or topology changes.
pub struct GroupSelector<'a> {
    candidates: Vec<&'a GroupRecord>,
}

impl<'a> GroupSelector<'a> {
    /// Filter and order active cache groups once for the entire batch.
    pub fn new(groups: impl IntoIterator<Item = &'a GroupRecord>, tier: &str) -> Self {
        let mut candidates: Vec<_> = groups
            .into_iter()
            .filter(|g| g.is_cache() && g.tier == tier && g.state == GroupState::Active)
            .collect();
        candidates.sort_by_key(|g| g.id);
        Self { candidates }
    }

    /// Apply the same chunk hash as [`choose_group`] without allocating.
    pub fn choose(&self, cid: &[u8; 16]) -> Option<&'a GroupRecord> {
        if self.candidates.is_empty() {
            return None;
        }
        let mut h = DefaultHasher::new();
        cid.hash(&mut h);
        let idx = usize::try_from(h.finish() % self.candidates.len() as u64).unwrap_or(0);
        Some(self.candidates[idx])
    }
}

/// Result of a population attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PopulateOutcome {
    /// Copy written and recorded.
    Inserted,
    /// A record already existed (another gateway or an earlier attempt).
    AlreadyPresent,
    /// Not recorded: generation gone, group changed, over capacity or invalid usage;
    /// the copy was deleted (best effort).
    Rejected(PopulateRejection),
}

/// A definitive placement rejection, after best-effort shard cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PopulateRejection {
    /// The generation is no longer committed.
    GenerationGone,
    /// The selected cache group changed before publication.
    GroupChanged,
    /// Protected usage would exceed the configured or representable limit.
    OverCapacity,
    /// The usage counter cannot be interpreted safely.
    InvalidUsage,
}

impl std::fmt::Display for PopulateRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::GenerationGone => "generation gone",
            Self::GroupChanged => "cache group changed",
            Self::OverCapacity => "over capacity",
            Self::InvalidUsage => "invalid usage",
        })
    }
}

/// Write the whole chunk `index` of `generation` to `group` (one raw copy,
/// `r` replicas, or `k + m` shards according to the group's scheme), then
/// record the placement if the generation is still committed and the tier
/// stays within its capacity (RFC-006 §5.3, §5.9); eviction brings usage
/// from the high watermark back to the low one, so admissions continue
/// between the watermarks and LRU turnover happens. A copy that cannot be
/// written completely is deleted and never recorded.
///
/// # Errors
///
/// Node errors on any write, metadata errors, or a CRC mismatch reported
/// by a node.
#[allow(clippy::too_many_arguments)]
pub async fn populate<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    coders: &Coders,
    cfg: &CacheTierConfig,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    bytes: Bytes,
    now_ms: u64,
) -> Result<PopulateOutcome, TierError> {
    populate_with_limit(
        meta,
        clients,
        coders,
        &cfg.tier,
        CapacityCheck::Snapshot(cfg.capacity_bytes),
        group,
        addr_of,
        generation,
        index,
        bytes,
        now_ms,
    )
    .await
}

/// Like [`populate`], with an explicit usage check for the placement
/// transaction. This does not reserve physical space before the writes.
///
/// # Errors
///
/// As for [`populate`].
#[allow(clippy::too_many_arguments)]
pub async fn populate_with_limit<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    coders: &Coders,
    tier: &str,
    capacity: CapacityCheck<'_>,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    bytes: Bytes,
    now_ms: u64,
) -> Result<PopulateOutcome, TierError> {
    let cid = chunk_id(generation, index);
    let (stored, written) = if is_raw(group) {
        let len = bytes.len() as u64;
        (
            len,
            write_coded(clients, group, addr_of, cid, &[bytes], None).await?,
        )
    } else {
        let coder = coders.for_group(group)?;
        let shards = encode_bytes(coder.as_ref(), &bytes)?;
        let stored = shards.iter().map(|s| s.len() as u64).sum();
        (
            stored,
            write_coded(clients, group, addr_of, cid, &shards, None).await?,
        )
    };
    let tokens = CacheCopyTokens {
        group_id: group.id,
        shards: tokens_of(&written),
    };
    let placement = CachePlacement {
        tier: tier.to_owned(),
        group_id: group.id,
        epoch: group.epoch,
        bytes: stored,
        pinned: false,
        last_access_ms: now_ms,
        created_ms: now_ms,
    };
    // A copy that is not recorded is deleted again, by its own tokens: a
    // concurrent population that rewrote the same keys and recorded its
    // copy keeps it (R-73, INT-1).
    let reason = match meta_cache::insert_for_group(
        meta, generation, index, &placement, &tokens, capacity, group,
    )
    .await
    .inspect_err(|error| {
        // Metadata may be locked or replaced. Leave the copy to a fresh
        // reference check, never send deletes based on a failed transaction.
        // An unknown commit may itself own the copy, not a failed cleanup.
        if !matches!(
            error,
            arca_lake_metadata::MetaError::Kv(arca_lake_metadata::KvError::CommitUnknown(_))
        ) {
            clients.note_cleanup_left();
        }
    })? {
        meta_cache::InsertOutcome::Inserted => return Ok(PopulateOutcome::Inserted),
        meta_cache::InsertOutcome::AlreadyPresent => return Ok(PopulateOutcome::AlreadyPresent),
        meta_cache::InsertOutcome::InvalidUsage => PopulateRejection::InvalidUsage,
        meta_cache::InsertOutcome::GroupChanged => PopulateRejection::GroupChanged,
        meta_cache::InsertOutcome::GenerationGone => PopulateRejection::GenerationGone,
        meta_cache::InsertOutcome::OverCapacity => PopulateRejection::OverCapacity,
    };
    delete_copy(clients, group, addr_of, cid, group.epoch, &tokens).await;
    Ok(PopulateOutcome::Rejected(reason))
}

/// The tokens of the shards a write returned (members without one, older
/// nodes, are left out: their deletes stay unconditional).
fn tokens_of(written: &[(String, ShardRef, RecordToken)]) -> Vec<CacheShardToken> {
    written
        .iter()
        .filter(|(_, _, t)| t.is_some())
        .map(|(_, s, t)| CacheShardToken {
            index: s.shard_index,
            store_epoch: t.store_epoch,
            sequence: t.sequence,
        })
        .collect()
}

/// Delete the shards of a cache copy on every member of `group` (R-73). A
/// member with a token in `tokens` is deleted only if it still holds that
/// record: a newer copy written under the same key since is kept (a later
/// eviction or reconciliation removes it when no placement names it). A
/// member without one (a copy recorded before tokens, or an older node)
/// is not deleted: an unconditional delete could remove a copy populated
/// meanwhile, which its new placement then names; reconciliation removes
/// it once no placement does (it lists fresh tokens). Returns the deletes
/// that failed (orphans for reconciliation). A copy of which any shard is
/// not confirmed deleted (refused, failed, not sent, or found rewritten
/// since) is counted once in [`NodeClients::note_cleanup_left`] and
/// logged (E3). A member whose node has not acknowledged this process's
/// delete fence generation (opened per node, ADR-0023) is sent nothing:
/// not sent.
pub async fn delete_copy(
    clients: &NodeClients,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    chunk_id: [u8; 16],
    epoch: u64,
    tokens: &CacheCopyTokens,
) -> usize {
    let mut failed = 0;
    // Deletes refused or failed, shards not sent a delete, and shards
    // holding a newer record.
    let (mut errors, mut not_sent, mut changed) = (0usize, 0usize, 0usize);
    for (i, member) in group.members.iter().enumerate() {
        let Some(addr) = addr_of(member.node_id) else {
            failed += 1;
            not_sent += 1;
            continue;
        };
        let index = u16::try_from(i).unwrap_or(0);
        let shard = ShardRef {
            group_id: group.id,
            chunk_id,
            shard_index: index,
        };
        let Some(token) = (tokens.group_id == group.id)
            .then(|| tokens.of(index))
            .flatten()
            .filter(|t| t.sequence != 0)
            .map(|t| RecordToken {
                store_epoch: t.store_epoch,
                sequence: t.sequence,
            })
        else {
            not_sent += 1;
            continue;
        };
        // Opened per node and not acknowledged there (ADR-0023 follow-up E1):
        // a delete would carry a generation the node may not hold yet. Not
        // sent; the copy is left to reconciliation.
        if clients.delete_fence().is_some() && clients.delete_fence_to(&addr).is_none() {
            tracing::debug!(
                node = %addr,
                group = shard.group_id,
                shard = shard.shard_index,
                "cache copy shard not deleted: the node has not acknowledged the delete fence generation"
            );
            failed += 1;
            not_sent += 1;
            continue;
        }
        match clients.delete_shard_if(&addr, shard, epoch, token).await {
            Ok(()) => {}
            Err(s) if s.code() == tonic::Code::NotFound => {}
            Err(s) if NodeClients::is_changed(&s) => changed += 1,
            Err(s) => {
                // Left to reconciliation (an eviction's, an invalidation's
                // or a failed population's delete): counted and logged.
                clients.note_cleanup_error(&s);
                tracing::warn!(
                    node = %addr,
                    group = shard.group_id,
                    shard = shard.shard_index,
                    error = %s,
                    "cache copy not deleted: left to reconciliation"
                );
                failed += 1;
                errors += 1;
            }
        }
    }
    if errors + not_sent + changed > 0 {
        clients.note_cleanup_left();
        tracing::warn!(
            group = group.id,
            chunk = %hex(&chunk_id),
            errors,
            not_sent,
            changed,
            "cache copy not confirmed deleted: left to reconciliation"
        );
    }
    failed
}

/// A copy whose group this process does not know: nothing can be sent;
/// counted and logged, left to reconciliation (E3).
fn note_copy_left(clients: &NodeClients, group_id: u64, chunk_id: &[u8; 16]) {
    clients.note_cleanup_left();
    tracing::warn!(
        group = group_id,
        chunk = %hex(chunk_id),
        "cache copy of a group unknown here not deleted: left to reconciliation"
    );
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// A chunk served from the cache.
#[derive(Debug, Clone)]
pub struct CachedRead {
    /// The chunk, validated against its record, as the frames received
    /// (see [`crate::durable::CodedRead::parts`]).
    pub parts: Vec<Bytes>,
    /// Member indexes whose shard was missing or unusable (a *degraded*
    /// hit when non-empty; the caller may rewrite them with
    /// [`repair_shards`]).
    pub missing: Vec<usize>,
}

/// Read a cached chunk from `group` and verify it against the chunk record
/// (length and CRC-32C). Any mismatch is an error; the caller falls back to
/// the durable read and invalidates.
///
/// # Errors
///
/// Node errors, [`TierError::Unreadable`], [`TierError::Corrupt`].
pub async fn read_cached(
    clients: &NodeClients,
    coders: &Coders,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    chunk: &ChunkRecord,
) -> Result<CachedRead, TierError> {
    let cid = chunk_id(generation, index);
    if is_raw(group) {
        let member = group
            .members
            .first()
            .ok_or_else(|| TierError::Other(format!("cache group {} has no member", group.id)))?;
        let addr = addr_of(member.node_id)
            .ok_or_else(|| TierError::Other(format!("unknown node {}", member.node_id)))?;
        let shard = ShardRef {
            group_id: group.id,
            chunk_id: cid,
            shard_index: 0,
        };
        let parts = clients
            .get_shard_frames(&addr, shard, 0, 0)
            .await
            .map_err(|status| TierError::Node { addr, status })?;
        if frames_len(&parts) != usize::try_from(chunk.len).unwrap_or(usize::MAX)
            || arca_lake_storage::format::crc32c_parts(&parts) != chunk.crc32c
        {
            return Err(TierError::Corrupt(format!(
                "cached chunk {index} does not match its record"
            )));
        }
        return Ok(CachedRead {
            parts,
            missing: Vec::new(),
        });
    }
    let coder = coders.for_group(group)?;
    let r = read_coded(
        clients,
        group,
        addr_of,
        cid,
        u64::from(chunk.len),
        chunk.crc32c,
        coder.as_ref(),
    )
    .await?;
    Ok(CachedRead {
        parts: r.parts,
        missing: r.missing,
    })
}

/// Verify the entire cache stripe, including padding and redundancy.
/// Ordinary reads deliberately skip parity when the data shards suffice.
/// Staging instead requires every member, without repair or fallback.
///
/// # Errors
///
/// A missing member, failed read, invalid group, or mismatch against the
/// chunk checksum or the canonical encoding of its data.
pub async fn verify_cached(
    clients: &NodeClients,
    coders: &Coders,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    chunk: &ChunkRecord,
) -> Result<(), TierError> {
    let k = usize::from(group.data_shards);
    if !group.is_cache() || k == 0 || group.members.len() != k + usize::from(group.parity_shards) {
        return Err(TierError::Other("invalid cache stripe".into()));
    }
    if is_raw(group) {
        if group.members.len() != 1 {
            return Err(TierError::Other("invalid raw cache group".into()));
        }
        read_cached(clients, coders, group, addr_of, generation, index, chunk).await?;
        return Ok(());
    }
    let coder = coders.for_group(group)?;
    let len =
        usize::try_from(chunk.len).map_err(|_| TierError::Other("invalid chunk length".into()))?;
    let layout = StripeLayout::new(len, k, coder.shard_alignment());
    let cid = chunk_id(generation, index);
    let fetch = |i: usize| {
        let node = group.members[i].node_id;
        async move {
            let addr =
                addr_of(node).ok_or_else(|| TierError::Other(format!("unknown node {node}")))?;
            let shard = ShardRef {
                group_id: group.id,
                chunk_id: cid,
                shard_index: u16::try_from(i)
                    .map_err(|_| TierError::Other("invalid shard index".into()))?,
            };
            let frames = clients
                .get_shard_frames(&addr, shard, 0, 0)
                .await
                .map_err(|status| TierError::Node { addr, status })?;
            if frames_len(&frames) != layout.shard_len() {
                return Err(TierError::Corrupt(format!(
                    "cached chunk {index} shard {i} length mismatch"
                )));
            }
            Ok(frames)
        }
    };
    let reads = (0..group.members.len()).map(fetch);
    let matches =
        if coder.scheme() == arca_lake_ec::SchemeId::ReplicationV1 && layout.shard_len() == len {
            let copies = futures::future::try_join_all(reads).await?;
            arca_lake_storage::format::crc32c_parts(&copies[0]) == chunk.crc32c
                && copies[1..]
                    .iter()
                    .all(|copy| same_payload(&copies[0], copy))
        } else {
            let shards = futures::future::try_join_all(
                reads.map(|read| async move { read.await.map(concat_frames) }),
            )
            .await?;
            stripe_matches(coder.as_ref(), layout, &shards, chunk.crc32c)?
        };
    if !matches {
        return Err(TierError::Corrupt(format!(
            "cached chunk {index} stripe mismatch"
        )));
    }
    Ok(())
}

// Frame boundaries are transport details, not part of the replica.
fn same_payload(left: &[Bytes], right: &[Bytes]) -> bool {
    let mut rest = right.iter().filter(|frame| !frame.is_empty());
    let mut current: &[u8] = &[];
    for frame in left {
        let mut input = frame.as_ref();
        while !input.is_empty() {
            if current.is_empty() {
                let Some(next) = rest.next() else {
                    return false;
                };
                current = next;
            }
            let n = input.len().min(current.len());
            if input[..n] != current[..n] {
                return false;
            }
            input = &input[n..];
            current = &current[n..];
        }
    }
    current.is_empty() && rest.next().is_none()
}

#[test]
fn replica_comparison_ignores_only_framing() {
    let data = Bytes::from_static(b"abcdef");
    for i in 0..=data.len() {
        let frames = [data.slice(..i), Bytes::new(), data.slice(i..)];
        for other in [
            b"abcdef".as_slice(),
            b"abcd",
            b"abcdefg",
            b"xbcdef",
            b"abcdex",
        ] {
            for j in 0..=other.len() {
                let parts = [
                    Bytes::from_static(&other[..j]),
                    Bytes::from_static(&other[j..]),
                ];
                assert_eq!(same_payload(&frames, &parts), data == other);
                assert_eq!(same_payload(&parts, &frames), data == other);
            }
        }
    }
}

// Caller has checked all shard lengths and member counts. Borrow the data
// directly so verification allocates only the regenerated parity payload.
fn stripe_matches(
    coder: &dyn ErasureCoder,
    layout: StripeLayout,
    shards: &[Bytes],
    checksum: u32,
) -> Result<bool, TierError> {
    let (data, parity) = shards.split_at(layout.data_shards());
    let mut remaining = layout.chunk_len();
    let mut logical = Vec::with_capacity(data.len());
    for shard in data {
        let take = remaining.min(shard.len());
        if shard[take..].iter().any(|&b| b != 0) {
            return Ok(false);
        }
        logical.push(&shard[..take]);
        remaining -= take;
    }
    if arca_lake_storage::format::crc32c_parts(&logical) != checksum {
        return Ok(false);
    }
    // Replication-v1 parity is the entire data shard, including padding.
    if coder.scheme() == arca_lake_ec::SchemeId::ReplicationV1 {
        return Ok(parity.iter().all(|replica| replica == &data[0]));
    }
    let refs: Vec<&[u8]> = data.iter().map(AsRef::as_ref).collect();
    let mut expected = vec![vec![0; layout.shard_len()]; parity.len()];
    let mut output: Vec<_> = expected.iter_mut().map(Vec::as_mut_slice).collect();
    coder
        .encode(&refs, &mut output)
        .map_err(|e| TierError::Other(format!("encode: {e}")))?;
    Ok(expected
        .iter()
        .zip(parity)
        .all(|(a, b)| a.as_slice() == b.as_ref()))
}

#[test]
fn shared_stripes_match_canonical_encoding_and_check_each_replica() {
    let coders = Coders::default();
    for scheme in arca_lake_ec::available_schemes() {
        let replicated = scheme == arca_lake_ec::SchemeId::ReplicationV1;
        let k = if replicated { 1 } else { 4 };
        let coder = coders.get(scheme.as_str(), k, 2).unwrap();
        let coder = coder.as_ref();
        let width = coder.shard_alignment() * usize::from(k);
        let buffer = Bytes::from(
            (0..=2 * width + 1)
                .map(|i| i.to_le_bytes()[0])
                .collect::<Vec<_>>(),
        );
        for len in [0, 1, width - 1, width, width + 1, 2 * width] {
            // Start inside the allocation, not necessarily at an aligned address.
            let bytes = buffer.slice(1..=len);
            let (layout, expected) =
                crate::durable::encode_chunk(coder, usize::from(k), &bytes).unwrap();
            let shards = encode_bytes(coder, &bytes).unwrap();
            assert_eq!(shards, expected, "{scheme} length {len}");
            let checksum = arca_lake_storage::format::crc32c(&bytes);
            assert!(stripe_matches(coder, layout, &shards, checksum).unwrap());
            if replicated {
                for i in 0..shards.len() {
                    let mut changed = shards.clone();
                    let mut damaged = changed[i].to_vec();
                    damaged[0] ^= 1;
                    changed[i] = Bytes::from(damaged);
                    assert!(!stripe_matches(coder, layout, &changed, checksum).unwrap());
                }
            }
        }
    }
}

#[test]
fn stripe_verification_checks_redundancy_padding_and_checksum() {
    let coders = Coders::default();
    for scheme in arca_lake_ec::available_schemes() {
        let k = if scheme == arca_lake_ec::SchemeId::ReplicationV1 {
            1
        } else {
            2
        };
        let coder = coders.get(scheme.as_str(), k, 1).unwrap();
        let data = b"abcde";
        let checksum = arca_lake_storage::format::crc32c(data);
        let (layout, shards) =
            crate::durable::encode_chunk(coder.as_ref(), usize::from(k), data).unwrap();
        assert!(stripe_matches(coder.as_ref(), layout, &shards, checksum).unwrap());
        assert!(!stripe_matches(coder.as_ref(), layout, &shards, checksum ^ 1).unwrap());
        for i in 0..shards.len() {
            let mut changed = shards.clone();
            let mut bytes = changed[i].to_vec();
            *bytes.last_mut().unwrap() ^= 1;
            changed[i] = Bytes::from(bytes);
            assert!(!stripe_matches(coder.as_ref(), layout, &changed, checksum).unwrap());
        }
    }
}

/// Rewrite the shards `missing` of a cached chunk from its bytes (after a
/// degraded hit): re-encode and write only those members with the group's
/// epoch. Returns how many shards were written.
///
/// # Errors
///
/// Encoder or node errors (nothing is recorded; the next degraded hit
/// retries).
#[allow(clippy::too_many_arguments)]
pub async fn repair_shards<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    coders: &Coders,
    group: &GroupRecord,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    bytes: &Bytes,
    missing: &[usize],
) -> Result<usize, TierError> {
    if missing.is_empty() {
        return Ok(0);
    }
    let cid = chunk_id(generation, index);
    let shards = if is_raw(group) {
        vec![bytes.clone()]
    } else {
        let coder = coders.for_group(group)?;
        encode_bytes(coder.as_ref(), bytes)?
    };
    let written = write_coded(clients, group, addr_of, cid, &shards, Some(missing)).await?;
    // The rewritten shards' tokens, so that an eviction deletes them too
    // (best effort: stale tokens only leave orphans for reconciliation).
    let _ =
        meta_cache::update_tokens(meta, generation, index, group.id, &tokens_of(&written)).await;
    Ok(written.len())
}

/// Remove the cache placement `read` (the one a reader found bad), then
/// (best effort) delete that copy's shards on every member of `group`.
/// The placement goes first, so that the copy is never served again; the
/// delete names the removed copy's own tokens, taken with the removal, so
/// it never deletes a copy written under the same key since. A placement
/// populated again since `read` is not removed (`false`). Shards not
/// confirmed deleted are counted and left to reconciliation (E3).
/// Idempotent. The gateway runs it in a spawned task: a task that ends
/// (a process exit, a panic) after the removal and before the deletes
/// leaves the copy unreferenced and uncounted; cache reconciliation
/// removes it like any other orphan.
///
/// # Errors
///
/// Metadata errors.
pub async fn invalidate<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    group: Option<&GroupRecord>,
    addr_of: AddrOf<'_>,
    generation: &GenId,
    index: u32,
    read: &CachePlacement,
) -> Result<bool, TierError> {
    let Some((p, tokens)) =
        meta_cache::remove_copy_with_tokens(meta, generation, index, read).await?
    else {
        return Ok(false);
    };
    let cid = chunk_id(generation, index);
    match group.filter(|g| g.id == p.group_id) {
        // At the group's current epoch, as cache repair does: a member
        // replaced since the copy was written moved the nodes past
        // `p.epoch` (a delete at it is refused as stale), and the tokens
        // alone decide which record is deleted.
        Some(g) => {
            delete_copy(clients, g, addr_of, cid, p.epoch.max(g.epoch), &tokens).await;
        }
        None => note_copy_left(clients, p.group_id, &cid),
    }
    Ok(true)
}

/// What an eviction pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvictReport {
    /// Usage before.
    pub usage_before: u64,
    /// Usage after.
    pub usage_after: u64,
    /// Entries evicted.
    pub evicted: usize,
    /// Pinned entries that were skipped.
    pub skipped_pinned: usize,
    /// Shard deletes that failed (orphans for reconciliation).
    pub delete_failures: usize,
    /// Usage is still above the low watermark (pinned entries or node
    /// errors prevented reaching it).
    pub over_watermark: bool,
    /// The pass stopped because this process may not delete (its delete
    /// fence is not open, ADR-0023): at its start (nothing evicted) or
    /// before a later eviction (follow-up E2).
    pub fenced: bool,
    /// The pass saw the fence close (or reopen under a generation not yet
    /// pushed to every node) after it started and stopped there, before a
    /// later eviction (follow-up E2).
    pub stopped: bool,
}

/// LRU eviction of `tier` down to its low watermark when usage exceeds the
/// high watermark (RFC-006 §5.4). Pinned entries are never evicted. Each
/// eviction removes the record first, then deletes the shards on every
/// member with the placement's epoch (a failed delete leaves an orphan for
/// reconciliation). While this process's delete fence is not open (a new
/// leader before its first round of node reports, ADR-0023) every delete
/// would fail locally: nothing is evicted, and the pass reports `fenced`.
/// The same while a generation opened per node has not been pushed to
/// every node once (follow-up E1). After that, a member that did not
/// acknowledge the generation is sent no delete; its copy is counted
/// (`cleanup_left`) and left to reconciliation, as one whose
/// delete failed, and eviction goes on.
///
/// When the estimated usage reaches the low watermark, check actual usage
/// once and continue from the same cursor if concurrent fills added bytes.
/// The final usage can still exceed the target under sustained writes.
///
/// The fence is checked again before each eviction (follow-up E2): once
/// the pass sees it closed, or reopened under a generation not yet pushed
/// to every node, it removes no further placement, ends, and
/// reports `fenced` and `stopped`. An eviction starts with that check and
/// commits with the removal transaction of its placement; the check is not
/// atomic with the removal: a close that lands between them is not seen by
/// that entry, so at most that one placement is removed after the close
/// (its delete then fails locally or is refused, the copy left to cache
/// reconciliation). Atomicity would need the fence in the removal
/// transaction (a metadata change).
///
/// # Errors
///
/// Metadata errors.
#[allow(clippy::implicit_hasher)]
pub async fn evict_tier<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    cfg: &CacheTierConfig,
    groups: &HashMap<u64, GroupRecord>,
    addr_of: AddrOf<'_>,
) -> Result<EvictReport, TierError> {
    evict_tier_observed(meta, clients, cfg, groups, addr_of, &|_| {}).await
}

/// A step of one eviction in [`evict_tier_observed`] (tests only).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictStep {
    /// The entry passed the fence check; its removal transaction has not
    /// started (the check-to-remove boundary).
    Checked,
    /// Its removal committed (the eviction's commit point); its copies'
    /// deletes have not been sent.
    Removed,
}

/// [`evict_tier`], calling `observe` at each [`EvictStep`] of each eviction
/// (tests only: a close at a chosen point; not a stable interface).
///
/// An eviction starts with its fence check and commits with the removal
/// transaction of its placement. The check reads this process's fence
/// (closed, or not settled: the pass ends), never holding a lock across
/// the removal or an RPC, so a close never waits for the pass. What this
/// guarantees: after the pass has seen a close (or an unsettled reopen),
/// no placement is removed. A close that lands after an
/// entry's check and before its removal commits is not seen by that entry:
/// at most that one placement is removed after the close, its deletes then
/// fail locally (this process's fence is closed) or are refused by the
/// nodes, and its copies are left to cache reconciliation, as for any
/// failed eviction delete. The next check sees the close. Making the check
/// and the removal atomic would need the fence in the removal transaction
/// (a metadata change), which this does not do.
///
/// # Errors
///
/// Metadata errors.
#[doc(hidden)]
#[allow(clippy::implicit_hasher)]
pub async fn evict_tier_observed<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    cfg: &CacheTierConfig,
    groups: &HashMap<u64, GroupRecord>,
    addr_of: AddrOf<'_>,
    observe: &(dyn Fn(EvictStep) + Sync),
) -> Result<EvictReport, TierError> {
    let mut report = EvictReport {
        usage_before: meta_cache::usage(meta, &cfg.tier).await?,
        ..EvictReport::default()
    };
    report.usage_after = report.usage_before;
    if cfg.capacity_bytes == 0 || report.usage_before <= cfg.high_bytes() {
        return Ok(report);
    }
    let target = cfg.low_bytes();
    if !clients.delete_fence_settled() {
        report.fenced = true;
        report.over_watermark = report.usage_after > target;
        return Ok(report);
    }
    let mut scan = meta_cache::LruScan::new(&cfg.tier);
    let mut caught_up = false;
    'pass: loop {
        if report.usage_after <= target {
            break;
        }
        let Some(batch) = scan.next_page(meta).await? else {
            break;
        };
        for (generation, index, p) in &batch {
            if report.usage_after <= target {
                break;
            }
            if p.pinned {
                report.skipped_pinned += 1;
                continue;
            }
            // Closed since the pass started (a phase change, a trip, a lost
            // lease), or reopened under a generation not yet pushed to every
            // node: no further placement is removed (follow-up E2).
            if !clients.delete_fence_settled() {
                report.fenced = true;
                report.stopped = true;
                break 'pass;
            }
            observe(EvictStep::Checked);
            if let Some((removed, tokens)) =
                meta_cache::evict_candidate(meta, generation, *index, p).await?
            {
                observe(EvictStep::Removed);
                report.evicted += 1;
                report.usage_after = report.usage_after.saturating_sub(removed.bytes);
                let cid = chunk_id(generation, *index);
                if let Some(g) = groups.get(&removed.group_id) {
                    report.delete_failures +=
                        delete_copy(clients, g, addr_of, cid, removed.epoch, &tokens).await;
                } else {
                    report.delete_failures += 1;
                    note_copy_left(clients, removed.group_id, &cid);
                }
                // The estimate subtracts only our own removals. Reuse the
                // normal final read on a quiet tier. Allow one correction
                // rather than chasing new populations indefinitely.
                if report.usage_after <= target && !caught_up {
                    report.usage_after = meta_cache::usage(meta, &cfg.tier).await?;
                    if report.usage_after <= target {
                        return Ok(report);
                    }
                    caught_up = true;
                }
            }
        }
    }
    report.usage_after = meta_cache::usage(meta, &cfg.tier).await?;
    report.over_watermark = report.usage_after > target;
    Ok(report)
}

/// What reconciling one cache node did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheReconcileReport {
    /// Copies without a matching placement (deleted).
    pub orphans_deleted: usize,
    /// Copies with a placement (kept).
    pub kept: usize,
}

/// Delete shards on a cache member that no placement of a live generation
/// names (RFC-006 §5.6): crashed populations, failed inserts, lost
/// metadata, failed evictions. Idempotent; paged; runs per member.
///
/// # Errors
///
/// Metadata or node errors.
pub async fn reconcile_node<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    node_addr: &str,
    group: &GroupRecord,
    page_size: u32,
) -> Result<CacheReconcileReport, TierError> {
    let mut report = CacheReconcileReport::default();
    let mut after = None;
    loop {
        let page = clients
            .list_shards_page(node_addr, group.id, after, page_size)
            .await
            .map_err(|status| TierError::Node {
                addr: node_addr.to_string(),
                status,
            })?;
        for (shard, _) in &page.entries {
            let (prefix, index) = split_chunk_id(&shard.chunk_id);
            if meta_gc::cache_placement_in_group(meta, &prefix, index, group.id).await? {
                report.kept += 1;
                continue;
            }
            // Only the record listed: a copy populated since under the same
            // key is not touched (Phase 3.5 audit INT-1).
            let seq = page.sequences.get(shard).copied().unwrap_or_default();
            if !seq.is_some() {
                // An older node: a delete there would be unconditional
                // (CON-12); left until the node is upgraded.
                report.kept += 1;
                continue;
            }
            match clients
                .delete_shard_if(node_addr, *shard, group.epoch, seq)
                .await
            {
                Ok(()) => report.orphans_deleted += 1,
                Err(s) if s.code() == tonic::Code::NotFound || NodeClients::is_changed(&s) => {
                    report.kept += 1;
                }
                // The delete fence is closed (or not yet adopted by the
                // node): kept, retried by a later pass (ADR-0023).
                Err(s) if NodeClients::is_fenced(&s) => report.kept += 1,
                Err(status) => {
                    return Err(TierError::Node {
                        addr: node_addr.to_string(),
                        status,
                    });
                }
            }
        }
        match page.next {
            Some(n) => after = Some(n),
            None => return Ok(report),
        }
    }
}
