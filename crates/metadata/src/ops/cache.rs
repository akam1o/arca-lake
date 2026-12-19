//! Cache placements (RFC-006 §5.2–5.4): discardable copies of chunks on
//! cache tiers, recorded per generation and chunk index, with a recency
//! index per tier for LRU eviction and a usage counter per tier.
//!
//! None of these records takes part in durability or visibility: deleting
//! every cache key changes no pointer, header, or chunk record (T3). Cache
//! keys live inside the generation's subspace, so `gc::finish` removes them
//! with the generation (after [`finish_cache`] fixed the index and usage).

use crate::error::Result;
use crate::kv::{Key, KeyRange, KvStore, Txn, Value};
use crate::ops::{dataset::Retained, read, write};
use crate::records::{
    CacheCopyTokens, CachePlacement, CacheShardToken, GenId, GenState, GenerationHeader,
    GroupRecord, decode,
};
use crate::{MetaError, keys, transact};

/// Outcome of [`insert`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    /// The placement was recorded.
    Inserted,
    /// An entry already existed (identical copy written twice).
    AlreadyPresent,
    /// The generation or retained root is gone; the caller must clean up its copy.
    GenerationGone,
    /// The cache group closed or changed after shard selection.
    GroupChanged,
    /// Admitting `bytes` would exceed `capacity_bytes`; the caller must
    /// delete the copy.
    OverCapacity,
    /// Tier usage was malformed or negative; the copy was not recorded.
    InvalidUsage,
}

/// How a cache writer checks protected usage at placement publication.
#[derive(Debug, Clone, Copy)]
pub enum CapacityCheck<'a> {
    /// Read-through population: avoid conflicts with other tier writers.
    Snapshot(u64),
    /// Retained staging: conflict on usage and the root version binding.
    Staging(u64, &'a Retained),
}

fn usage_of(v: Option<&[u8]>) -> Option<u64> {
    let Some(raw) = v else { return Some(0) };
    u64::try_from(i64::from_le_bytes(raw.try_into().ok()?)).ok()
}

/// Check both the configured limit (zero means unlimited) and the
/// representable range of the signed atomic usage counter.
#[must_use]
pub fn fits_capacity(used: u64, charge: u64, limit: u64) -> bool {
    used.checked_add(charge)
        .is_some_and(|total| i64::try_from(total).is_ok() && (limit == 0 || total <= limit))
}

fn delta_of(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/// Usage is kept with an atomic addition so that concurrent populations
/// and evictions of one tier do not conflict on the counter (R-42).
async fn add_usage<X: Txn>(tx: &mut X, tier: &str, delta: i64) -> Result<()> {
    tx.atomic_add(&keys::cache_usage(tier), delta).await?;
    Ok(())
}

// Detect a broken counter at the placement's read version without making
// unrelated removals on a healthy tier conflict (R-42). Concurrent removals
// of the same placement already conflict on its key.
async fn debit_usage<X: Txn>(tx: &mut X, tier: &str, bytes: u64) -> Result<()> {
    let key = keys::cache_usage(tier);
    let raw = tx.get_snapshot(&key).await?;
    let Some(used) = usage_of(raw.as_deref()) else {
        return Err(MetaError::Codec("invalid cache usage counter".into()));
    };
    if bytes > used {
        return Err(MetaError::Codec("cache usage below removal charge".into()));
    }
    tx.atomic_add(&key, -delta_of(bytes)).await?;
    Ok(())
}

/// Record a cache copy of chunk `index` of `generation` as ready, in one
/// transaction that re-checks that the generation is committed and that
/// the tier stays within `capacity_bytes` (0 = unlimited).
///
/// # Errors
///
/// Backend errors.
pub async fn insert<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    placement: &CachePlacement,
    capacity_bytes: u64,
) -> Result<InsertOutcome> {
    insert_with_tokens(
        store,
        generation,
        index,
        placement,
        &CacheCopyTokens::default(),
        capacity_bytes,
    )
    .await
}

/// [`insert`], recording the delete tokens of the copy's shards (R-73).
///
/// # Errors
///
/// Backend errors.
pub async fn insert_with_tokens<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    placement: &CachePlacement,
    tokens: &CacheCopyTokens,
    capacity_bytes: u64,
) -> Result<InsertOutcome> {
    insert_inner(
        store,
        generation,
        index,
        placement,
        tokens,
        CapacityCheck::Snapshot(capacity_bytes),
        None,
    )
    .await
}

/// Publish a newly written copy only if its selected cache group is
/// unchanged at commit. Normal selection only chooses active groups;
/// explicit repair-time populations can target the current rebuilding
/// membership. A concurrent group update must
/// conflict even if the storage nodes accepted all the shard writes.
///
/// # Errors
///
/// Backend or record decoding errors.
pub async fn insert_for_group<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    placement: &CachePlacement,
    tokens: &CacheCopyTokens,
    capacity: CapacityCheck<'_>,
    group: &GroupRecord,
) -> Result<InsertOutcome> {
    insert_inner(
        store,
        generation,
        index,
        placement,
        tokens,
        capacity,
        Some(group),
    )
    .await
}

async fn insert_inner<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    placement: &CachePlacement,
    tokens: &CacheCopyTokens,
    capacity: CapacityCheck<'_>,
    group: Option<&GroupRecord>,
) -> Result<InsertOutcome> {
    transact(
        store,
        (*generation, index, placement, tokens, capacity, group),
        |tx, env| {
            Box::pin(async move {
                let (generation, index, placement, tokens, capacity, group) = *env;
                // Issue the conflict-bearing reads together. Staging must
                // recheck the budget on any intervening usage change; the
                // retry loop repeats only this transaction, not shard I/O.
                let usage_key = keys::cache_usage(&placement.tier);
                let mut reads = vec![
                    keys::gen_header(&generation),
                    keys::cache_placement(&generation, index),
                ];
                if group.is_some() {
                    reads.push(keys::group(placement.group_id));
                }
                let binding_start = reads.len();
                if let CapacityCheck::Staging(_, bound) = capacity {
                    reads.extend_from_slice(&bound.binding_keys);
                    reads.push(usage_key.clone());
                }
                let mut values = tx.get_many(&reads).await?;
                if values.len() != reads.len() {
                    return Err(MetaError::Codec("incomplete cache placement lookup".into()));
                }
                let Some(header) = values[0].as_deref() else {
                    return Ok(InsertOutcome::GenerationGone);
                };
                if decode::<GenerationHeader>(header)?.state != GenState::Committed {
                    return Ok(InsertOutcome::GenerationGone);
                }
                // Preserve a winner's copy even after a group change.
                if values[1].is_some() {
                    return Ok(InsertOutcome::AlreadyPresent);
                }
                // A committed part can outlive its root. As in staging_probe,
                // a lost binding takes precedence over a changed destination.
                // Preserve the winner above: a rejection triggers shard cleanup.
                if let CapacityCheck::Staging(_, bound) = capacity
                    && !bound.matches_binding(&values[binding_start..binding_start + 2])?
                {
                    return Ok(InsertOutcome::GenerationGone);
                }
                if let Some(group) = group {
                    let current = values[2]
                        .as_deref()
                        .map(decode::<GroupRecord>)
                        .transpose()?;
                    if !group.is_cache()
                        || !matches!(
                            group.state,
                            crate::records::GroupState::Active
                                | crate::records::GroupState::Repairing
                        )
                        || group.id != placement.group_id
                        || group.epoch != placement.epoch
                        || group.tier != placement.tier
                        || current.as_ref() != Some(group)
                    {
                        return Ok(InsertOutcome::GroupChanged);
                    }
                }
                // Read-through fills retain snapshot semantics (RFC-006 §5.4).
                let (raw, capacity_bytes) = match capacity {
                    CapacityCheck::Snapshot(limit) => (tx.get_snapshot(&usage_key).await?, limit),
                    CapacityCheck::Staging(limit, _) => (values.pop().flatten(), limit),
                };
                // Use the normal rejection path so the writer can clean up
                // its shards even when the counter became unreadable.
                let Some(used) = usage_of(raw.as_deref()) else {
                    return Ok(InsertOutcome::InvalidUsage);
                };
                if !fits_capacity(used, placement.bytes, capacity_bytes) {
                    return Ok(InsertOutcome::OverCapacity);
                }
                write(tx, &keys::cache_placement(&generation, index), placement)?;
                if tokens.shards.is_empty() {
                    tx.clear(&keys::cache_tokens(&generation, index));
                } else {
                    write(tx, &keys::cache_tokens(&generation, index), tokens)?;
                }
                tx.set(
                    &keys::cache_recency(
                        &placement.tier,
                        placement.last_access_ms,
                        &generation,
                        index,
                    ),
                    &[],
                );
                add_usage(tx, &placement.tier, delta_of(placement.bytes)).await?;
                Ok(InsertOutcome::Inserted)
            })
        },
    )
    .await
}

/// Remove a cache placement (eviction or invalidation). Returns the
/// placement that was removed, if any, so that the caller can delete the
/// copy on the node.
///
/// # Errors
///
/// Backend errors.
pub async fn remove<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
) -> Result<Option<CachePlacement>> {
    Ok(remove_with_tokens(store, generation, index)
        .await?
        .map(|(p, _)| p))
}

/// [`remove`], also returning the copy's delete tokens (empty when none
/// were recorded).
///
/// # Errors
///
/// Backend errors.
pub async fn remove_with_tokens<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
) -> Result<Option<(CachePlacement, CacheCopyTokens)>> {
    remove_where(store, generation, index, |_| true).await
}

/// [`remove_with_tokens`], only while the placement still names the copy
/// `expected` was read from: same group, group epoch and population time
/// (E3). A placement removed and populated again since (another copy, in
/// the same group or another one) is kept and `None` returned, so that the
/// removal of a copy found bad never removes, nor lets its caller delete,
/// a copy populated after it was read.
///
/// # Errors
///
/// Backend errors.
pub async fn remove_copy_with_tokens<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    expected: &CachePlacement,
) -> Result<Option<(CachePlacement, CacheCopyTokens)>> {
    let copy = (expected.group_id, expected.epoch, expected.created_ms);
    remove_where(store, generation, index, |p| {
        copy == (p.group_id, p.epoch, p.created_ms)
    })
    .await
}

/// Remove an LRU candidate only if it is still unpinned and unchanged
/// in the removal transaction. A pin, touch or replacement since the
/// scan makes this candidate stale, including on a conflict retry.
///
/// # Errors
///
/// Backend errors.
pub async fn evict_candidate<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    expected: &CachePlacement,
) -> Result<Option<(CachePlacement, CacheCopyTokens)>> {
    remove_where(store, generation, index, |p| !p.pinned && p == expected).await
}

async fn remove_where<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    eligible: impl Fn(&CachePlacement) -> bool + Send + Sync,
) -> Result<Option<(CachePlacement, CacheCopyTokens)>> {
    transact(store, (*generation, index, eligible), |tx, env| {
        Box::pin(async move {
            let (generation, index, ref eligible) = *env;
            let Some(p) =
                read::<CachePlacement, _>(tx, &keys::cache_placement(&generation, index)).await?
            else {
                return Ok(None);
            };
            if !eligible(&p) {
                return Ok(None);
            }
            let tokens: CacheCopyTokens = read(tx, &keys::cache_tokens(&generation, index))
                .await?
                .filter(|t: &CacheCopyTokens| t.group_id == p.group_id)
                .unwrap_or_default();
            tx.clear(&keys::cache_placement(&generation, index));
            tx.clear(&keys::cache_tokens(&generation, index));
            tx.clear(&keys::cache_recency(
                &p.tier,
                p.last_access_ms,
                &generation,
                index,
            ));
            debit_usage(tx, &p.tier, p.bytes).await?;
            Ok(Some((p, tokens)))
        })
    })
    .await
}

/// Record the tokens of shards a repair rewrote, if the placement still
/// names `group_id` (R-73). Returns whether they were recorded; a copy
/// evicted meanwhile keeps its rewritten shards as orphans for
/// reconciliation.
///
/// # Errors
///
/// Backend errors.
pub async fn update_tokens<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    group_id: u64,
    updates: &[CacheShardToken],
) -> Result<bool> {
    transact(store, (*generation, index, group_id, updates), |tx, env| {
        Box::pin(async move {
            let (generation, index, group_id, updates) = *env;
            let Some(p) =
                read::<CachePlacement, _>(tx, &keys::cache_placement(&generation, index)).await?
            else {
                return Ok(false);
            };
            if p.group_id != group_id {
                return Ok(false);
            }
            let mut tokens: CacheCopyTokens = read(tx, &keys::cache_tokens(&generation, index))
                .await?
                .filter(|t: &CacheCopyTokens| t.group_id == group_id)
                .unwrap_or(CacheCopyTokens {
                    group_id,
                    shards: Vec::new(),
                });
            tokens.merge(updates);
            write(tx, &keys::cache_tokens(&generation, index), &tokens)?;
            Ok(true)
        })
    })
    .await
}

/// Record a hit: move the entry to the front of the recency index.
///
/// # Errors
///
/// Backend errors.
pub async fn touch<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    now_ms: u64,
) -> Result<()> {
    transact(store, (*generation, index, now_ms), |tx, env| {
        Box::pin(async move {
            let (generation, index, now_ms) = *env;
            let Some(mut p) =
                read::<CachePlacement, _>(tx, &keys::cache_placement(&generation, index)).await?
            else {
                return Ok(());
            };
            if p.last_access_ms >= now_ms {
                return Ok(());
            }
            tx.clear(&keys::cache_recency(
                &p.tier,
                p.last_access_ms,
                &generation,
                index,
            ));
            p.last_access_ms = now_ms;
            tx.set(
                &keys::cache_recency(&p.tier, now_ms, &generation, index),
                &[],
            );
            write(tx, &keys::cache_placement(&generation, index), &p)?;
            Ok(())
        })
    })
    .await
}

/// Pin or unpin every cache placement of `generation`. Returns how many
/// entries were changed.
///
/// # Errors
///
/// Backend errors.
pub async fn set_pinned<S: KvStore>(store: &S, generation: &GenId, pinned: bool) -> Result<usize> {
    transact(store, (*generation, pinned), |tx, env| {
        Box::pin(async move {
            let (generation, pinned) = *env;
            let mut changed = 0;
            for (k, v) in tx
                .get_range(
                    &keys::cache_placements_range(&generation),
                    usize::MAX,
                    false,
                )
                .await?
            {
                let mut p: CachePlacement = decode(&v)?;
                if p.pinned != pinned {
                    p.pinned = pinned;
                    write(tx, &k, &p)?;
                    changed += 1;
                }
            }
            Ok(changed)
        })
    })
    .await
}

/// Cache placements of a generation, in index order.
///
/// # Errors
///
/// Backend errors.
pub async fn placements_of<S: KvStore>(
    store: &S,
    generation: &GenId,
) -> Result<Vec<(u32, CachePlacement)>> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move { placements_in_tx(tx, generation).await })
    })
    .await
}

/// Cache placements of a generation inside a transaction.
///
/// # Errors
///
/// Backend or codec errors.
pub async fn placements_in_tx<X: Txn>(
    tx: &mut X,
    generation: &GenId,
) -> Result<Vec<(u32, CachePlacement)>> {
    let range = keys::cache_placements_range(generation);
    let rows = tx.get_range(&range, usize::MAX, false).await?;
    decode_placements(&range.begin, rows)
}

pub(super) fn decode_placements(
    prefix: &[u8],
    rows: Vec<(Key, Value)>,
) -> Result<Vec<(u32, CachePlacement)>> {
    let mut out = Vec::with_capacity(rows.len());
    for (k, v) in rows {
        let index = keys::generation_index_in(prefix, &k)
            .ok_or_else(|| MetaError::Codec("unexpected key in cache range".into()))?;
        out.push((index, decode::<CachePlacement>(&v)?));
    }
    Ok(out)
}

/// One cache placement.
///
/// # Errors
///
/// Backend errors.
pub async fn get<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
) -> Result<Option<CachePlacement>> {
    transact(store, (*generation, index), |tx, env| {
        Box::pin(async move {
            let (generation, index) = *env;
            read(tx, &keys::cache_placement(&generation, index)).await
        })
    })
    .await
}

/// Read a placement and the map version needed to interpret it together.
/// A caller with an older map must refresh before addressing any members.
///
/// # Errors
///
/// Backend errors, incomplete responses or malformed records.
pub async fn get_with_map_version<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
) -> Result<(Option<CachePlacement>, u64)> {
    let reads = [
        keys::cache_placement(generation, index),
        keys::map_version(),
    ];
    transact(store, reads, |tx, reads| {
        Box::pin(async move {
            let values = tx.get_many(reads).await?;
            decode_with_map_version(&values)
        })
    })
    .await
}

pub(super) fn decode_with_map_version(
    values: &[Option<Vec<u8>>],
) -> Result<(Option<CachePlacement>, u64)> {
    let [placement, version] = values else {
        return Err(MetaError::Codec("incomplete cache map lookup".into()));
    };
    Ok((
        placement.as_deref().map(decode).transpose()?,
        super::cluster::decode_map_version(version.as_deref())?,
    ))
}

// Touches and manual pin changes do not replace a copy.
pub(super) fn matches_verified(
    values: &[Option<Vec<u8>>],
    copy: &CachePlacement,
    group: &GroupRecord,
) -> Result<bool> {
    let [Some(raw_copy), Some(raw_group)] = values else {
        return Ok(false);
    };
    let current = decode::<CachePlacement>(raw_copy)?;
    Ok(current.group_id == copy.group_id
        && current.epoch == copy.epoch
        && current.created_ms == copy.created_ms
        && current.tier == copy.tier
        && current.bytes == copy.bytes
        && decode::<GroupRecord>(raw_group)? == *group)
}

/// Observation before a staging read. A placement still needs full read-back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingProbe {
    /// The retained root no longer names the resolved version.
    VersionGone,
    /// No placement at this read version; current protected tier usage.
    Missing(u64),
    /// Another writer already published on the requested tier.
    Present,
    /// A different tier owns the placement key.
    OtherTier,
    /// The selected target no longer matches the writer's map.
    TargetChanged,
    /// The counter cannot be used for admission.
    InvalidUsage,
}

/// Observe the retained root, cluster state, usage, placement and target
/// together around a durable read. This does not reserve space or lock the key.
///
/// # Errors
///
/// Backend errors, malformed records or a stale writer.
pub async fn staging_probe<S: KvStore>(
    store: &S,
    bound: &Retained,
    target: &GroupRecord,
    generation: &GenId,
    index: u32,
    incarnation: [u8; 16],
) -> Result<StagingProbe> {
    let reads = [
        keys::cluster_state(),
        keys::cache_usage(&target.tier),
        keys::cache_placement(generation, index),
        keys::group(target.id),
        bound.binding_keys[0].clone(),
        bound.binding_keys[1].clone(),
    ];
    let expect = crate::guard::Expectation {
        incarnation,
        class: crate::guard::OpClass::ClientWrite,
    };
    transact(store, (reads, expect, target, bound), |tx, env| {
        Box::pin(async move {
            let (reads, expect, target, bound) = env;
            let values = tx.get_many(reads).await?;
            let [state, used, placement, group, _, _] = values.as_slice() else {
                return Err(MetaError::Codec("incomplete staging probe".into()));
            };
            let state = state.as_deref().map(decode).transpose()?;
            crate::guard::check(state.as_ref(), expect)?;
            if !bound.matches_binding(&values[4..])? {
                return Ok(StagingProbe::VersionGone);
            }
            if let Some(raw) = placement {
                return Ok(if decode::<CachePlacement>(raw)?.tier == target.tier {
                    StagingProbe::Present
                } else {
                    StagingProbe::OtherTier
                });
            }
            if group
                .as_deref()
                .map(decode::<GroupRecord>)
                .transpose()?
                .as_ref()
                != Some(*target)
            {
                return Ok(StagingProbe::TargetChanged);
            }
            Ok(usage_of(used.as_deref()).map_or(StagingProbe::InvalidUsage, StagingProbe::Missing))
        })
    })
    .await
}

/// Bytes recorded as cached on `tier`.
///
/// # Errors
///
/// Backend errors, malformed or negative usage counters.
pub async fn usage<S: KvStore>(store: &S, tier: &str) -> Result<u64> {
    transact(store, tier, |tx, tier| {
        Box::pin(async move {
            usage_of(tx.get(&keys::cache_usage(tier)).await?.as_deref())
                .ok_or_else(|| MetaError::Codec("invalid cache usage counter".into()))
        })
    })
    .await
}

/// Least recently used entries of `tier`: up to `limit` `(generation,
/// index, placement)` in ascending recency, pinned entries included (the
/// caller skips them) so that progress through the index is visible.
///
/// # Errors
///
/// Backend errors.
pub async fn lru_candidates<S: KvStore>(
    store: &S,
    tier: &str,
    after_ms: u64,
    limit: usize,
) -> Result<Vec<(GenId, u32, CachePlacement)>> {
    let range = keys::cache_recency_range_from(tier, after_ms);
    Ok(lru_page(store, tier, &range, limit).await?.0)
}

/// In-memory cursor for one eviction pass. Time alone cannot distinguish
/// entries at a page boundary, including entries that remain pinned.
pub struct LruScan<'a> {
    tier: &'a str,
    range: KeyRange,
}

impl<'a> LruScan<'a> {
    /// Start at the oldest entry on this tier.
    #[must_use]
    pub fn new(tier: &'a str) -> Self {
        Self {
            tier,
            range: keys::cache_recency_range_from(tier, 0),
        }
    }

    /// Read at most 64 index rows. A page containing only dangling rows
    /// can yield an empty vector; only `None` ends the scan.
    ///
    /// # Errors
    ///
    /// Metadata or index validation errors. The cursor does not advance on error.
    pub async fn next_page<S: KvStore>(
        &mut self,
        store: &S,
    ) -> Result<Option<Vec<(GenId, u32, CachePlacement)>>> {
        if self.range.is_empty() {
            return Ok(None);
        }
        let (entries, next) = lru_page(store, self.tier, &self.range, 64).await?;
        self.range.begin = next.unwrap_or_else(|| self.range.end.clone());
        Ok(Some(entries))
    }
}

async fn lru_page<S: KvStore>(
    store: &S,
    tier: &str,
    range: &KeyRange,
    limit: usize,
) -> Result<(Vec<(GenId, u32, CachePlacement)>, Option<Key>)> {
    transact(store, (tier, range, limit), |tx, env| {
        Box::pin(async move {
            let (tier, range, limit) = *env;
            let entries = tx.get_range(range, limit, false).await?;
            let next = entries
                .last()
                .filter(|_| entries.len() == limit)
                .map(|(key, _)| KeyRange::point(key).end);
            let mut out = Vec::with_capacity(entries.len());
            // Issue conflicting point reads together. The public candidate
            // query can request more rows than an eviction page.
            for page in entries.chunks(64) {
                let mut rows = Vec::with_capacity(page.len());
                let mut reads = Vec::with_capacity(page.len());
                for (key, _) in page {
                    let (time, generation, index) = keys::cache_recency_entry(key)
                        .ok_or_else(|| MetaError::Codec("invalid cache recency key".into()))?;
                    rows.push((key, time, generation, index));
                    reads.push(keys::cache_placement(&generation, index));
                }
                let values = tx.get_many(&reads).await?;
                if values.len() != rows.len() {
                    return Err(MetaError::Codec("incomplete LRU placement lookup".into()));
                }
                for ((key, time, generation, index), value) in rows.into_iter().zip(values) {
                    let Some(raw) = value else {
                        tx.clear(key);
                        continue;
                    };
                    let p = decode::<CachePlacement>(&raw)?;
                    if p.tier != tier || p.last_access_ms != time {
                        return Err(MetaError::Codec("inconsistent cache recency index".into()));
                    }
                    out.push((generation, index, p));
                }
            }
            Ok((out, next))
        })
    })
    .await
}

// Validate the combined charge, not just each individual placement.
pub(super) async fn release_indexes<X: Txn>(
    tx: &mut X,
    generation: &GenId,
    entries: &[(u32, CachePlacement)],
) -> Result<()> {
    let mut charges = std::collections::BTreeMap::new();
    for (index, p) in entries {
        let total = charges.entry(p.tier.as_str()).or_insert(0u64);
        *total = total
            .checked_add(p.bytes)
            .ok_or_else(|| MetaError::Codec("cache removal charge overflow".into()))?;
        tx.clear(&keys::cache_recency(
            &p.tier,
            p.last_access_ms,
            generation,
            *index,
        ));
    }
    for (tier, bytes) in charges {
        debit_usage(tx, tier, bytes).await?;
    }
    Ok(())
}

/// Before a generation's keys are cleared by GC: drop its recency entries
/// and usage. Returns the placements so that the caller deletes the copies.
///
/// # Errors
///
/// Backend errors.
pub async fn finish_cache<S: KvStore>(
    store: &S,
    generation: &GenId,
) -> Result<Vec<(u32, CachePlacement)>> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move {
            let entries = placements_in_tx(tx, generation).await?;
            release_indexes(tx, generation, &entries).await?;
            for (index, _) in &entries {
                tx.clear(&keys::cache_placement(generation, *index));
                tx.clear(&keys::cache_tokens(generation, *index));
            }
            Ok(entries)
        })
    })
    .await
}
