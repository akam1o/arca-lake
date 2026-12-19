//! Object write protocol (DD-4) and reads.
//!
//! ```text
//! begin_put ─▶ append_chunks* ─▶ commit_put        (success)
//!                              └▶ abort_put         (client abort)
//!              lease expiry ───▶ gc::expire_pending (crash)
//! ```
//!
//! The commit transaction is the linearization point of a PUT. It verifies
//! that the generation is still pending and leased, evaluates conditional
//! headers against the current pointer, publishes the new pointer (and a
//! version record on versioned buckets), and retires the generation it
//! replaces when that generation is not otherwise referenced.

use std::hash::{BuildHasher, RandomState};
use std::ops::Range;

use crate::error::Result;
use crate::kv::{
    ConflictBackoff, KvStore, Txn, transact_idempotent_with_backoff, transact_with_backoff,
};
use crate::ops::{bucket_by_name, current_pointer, generation_header, read, write};
use crate::records::{
    Checksum, ChunkRecord, CurrentPointer, GenId, GenKind, GenState, GenerationHeader,
    NULL_VERSION_ID, VersionRecord, Versioning, encode, new_gen_id, new_version_id,
};
use crate::{MetaError, keys, transact, transact_idempotent};

/// Result of [`begin_put`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingGeneration {
    /// The new generation.
    pub generation: GenId,
    /// Bucket the object belongs to.
    pub bucket_id: u64,
    /// Lease expiry, Unix milliseconds.
    pub lease_until_ms: u64,
}

pub(super) fn pending_deadline(now_ms: u64, lease_ms: u64) -> Result<u64> {
    now_ms.checked_add(lease_ms).ok_or_else(|| {
        MetaError::InvalidArgument("pending lease deadline exceeds timestamp range".into())
    })
}

/// Allocate a pending generation for `bucket/key`.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`], [`MetaError::InvalidArgument`] for an
/// invalid key or unrepresentable lease deadline.
pub async fn begin_put<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    now_ms: u64,
    lease_ms: u64,
) -> Result<PendingGeneration> {
    begin_put_inner(store, bucket, key, now_ms, lease_ms, None).await
}

/// Like [`begin_put`], returning cumulative time in transaction commit
/// across all attempts, including errors. Zero if no commit was attempted.
pub async fn begin_put_timed<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    now_ms: u64,
    lease_ms: u64,
) -> (Result<PendingGeneration>, std::time::Duration) {
    let mut commit = std::time::Duration::ZERO;
    let result = begin_put_inner(store, bucket, key, now_ms, lease_ms, Some(&mut commit)).await;
    (result, commit)
}

async fn begin_put_inner<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    now_ms: u64,
    lease_ms: u64,
    commit: Option<&mut std::time::Duration>,
) -> Result<PendingGeneration> {
    validate_key(key)?;
    let lease_until_ms = pending_deadline(now_ms, lease_ms)?;
    let generation = new_gen_id();
    // The same generation ID is used on retries. begin_inputs fences
    // attempts still in flight when a retry succeeds.
    crate::kv::transact_idempotent_timed(
        store,
        (bucket, key, now_ms, lease_until_ms, generation),
        |tx, env| {
            Box::pin(async move {
                let (bucket, key, now_ms, lease_until_ms, generation) = *env;
                let (b, existing) = begin_inputs(tx, bucket, &generation).await?;
                let header = GenerationHeader {
                    state: GenState::Pending { lease_until_ms },
                    bucket_id: b.id,
                    key: key.to_string(),
                    size: 0,
                    etag: String::new(),
                    content_type: None,
                    user_metadata: Vec::new(),
                    chunk_count: 0,
                    created_ms: now_ms,
                    kind: GenKind::Object,
                    checksum: None,
                };
                write_initial_header(tx, &generation, existing, &header)?;
                tx.set(&keys::pending(lease_until_ms, &generation), &[]);
                Ok(PendingGeneration {
                    generation,
                    bucket_id: b.id,
                    lease_until_ms,
                })
            })
        },
        commit,
    )
    .await
}

// A timed-out begin may commit *after* the retry has already returned
// and its caller has sealed the generation. A blind write would reset
// the header to Pending. Read the header even on the first attempt so a
// later write conflicts, overlapping the bucket and guard reads.
pub(super) async fn begin_inputs<X: Txn>(
    tx: &mut X,
    bucket: &str,
    generation: &GenId,
) -> Result<(crate::records::BucketRecord, Option<GenerationHeader>)> {
    let mut reads = Vec::with_capacity(3);
    reads.extend([keys::bucket_by_name(bucket), keys::gen_header(generation)]);
    let values = tx.get_many_for_write(reads).await?;
    let [name, header] = values.as_slice() else {
        return Err(MetaError::Codec("incomplete generation lookup".into()));
    };
    let bucket = crate::records::decode(name.as_deref().ok_or(MetaError::NoSuchBucket)?)?;
    Ok((
        bucket,
        header.as_deref().map(crate::records::decode).transpose()?,
    ))
}

pub(super) fn write_initial_header<X: Txn>(
    tx: &mut X,
    generation: &GenId,
    existing: Option<GenerationHeader>,
    header: &GenerationHeader,
) -> Result<()> {
    if existing.is_some_and(|h| &h != header) {
        return Err(MetaError::Codec(
            "generation already initialized differently".into(),
        ));
    }
    write(tx, &keys::gen_header(generation), header)
}

/// Record chunk manifest entries for a pending generation. Splits into as
/// many transactions as the backend's size limit requires; each transaction
/// re-checks that the generation is still pending and leased.
///
/// # Errors
///
/// [`MetaError::WrongGenerationState`] or [`MetaError::LeaseExpired`] if the
/// generation can no longer accept chunks.
pub async fn append_chunks<S: KvStore>(
    store: &S,
    generation: &GenId,
    chunks: &[(u32, ChunkRecord)],
    now_ms: u64,
) -> Result<()> {
    append_chunks_renewing(store, generation, chunks, now_ms, 0).await
}

/// [`append_chunks`] that also renews the pending generation's lease to
/// `now_ms + lease_ms` (when that is later than the current lease): an
/// upload that keeps delivering chunks keeps its generation, however slow
/// the link; one that stops still expires (RFC-003, R-47). `lease_ms == 0`
/// renews nothing.
///
/// # Errors
///
/// As [`append_chunks`].
pub async fn append_chunks_renewing<S: KvStore>(
    store: &S,
    generation: &GenId,
    chunks: &[(u32, ChunkRecord)],
    now_ms: u64,
    lease_ms: u64,
) -> Result<()> {
    append_inner(store, generation, chunks, now_ms, lease_ms, None).await
}

/// Like [`append_chunks_renewing`], returning cumulative transaction commit
/// time across all size-limited batches and retries on success.
///
/// # Errors
///
/// As for [`append_chunks_renewing`].
pub async fn append_chunks_renewing_timed<S: KvStore>(
    store: &S,
    generation: &GenId,
    chunks: &[(u32, ChunkRecord)],
    now_ms: u64,
    lease_ms: u64,
) -> Result<std::time::Duration> {
    let mut elapsed = std::time::Duration::ZERO;
    append_inner(
        store,
        generation,
        chunks,
        now_ms,
        lease_ms,
        Some(&mut elapsed),
    )
    .await?;
    Ok(elapsed)
}

async fn append_inner<S: KvStore>(
    store: &S,
    generation: &GenId,
    chunks: &[(u32, ChunkRecord)],
    now_ms: u64,
    lease_ms: u64,
    mut commit: Option<&mut std::time::Duration>,
) -> Result<()> {
    // FoundationDB counts more than the raw key and value bytes of a
    // mutation: each `set` also contributes a write conflict range (the key
    // twice) and per-mutation overhead. Charge a conservative estimate per
    // record and stay well below the documented limit; a batch that is too
    // large fails the whole PUT, while a batch that is too small only costs
    // an extra round trip.
    const PER_MUTATION_OVERHEAD: usize = 128;
    let budget = store.limits().max_transaction_bytes / 4;
    let mut batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut batch_bytes = 0;
    for (index, chunk) in chunks {
        let k = keys::gen_chunk(generation, *index);
        let v = encode(chunk)?;
        let bytes = 3 * k.len() + v.len() + PER_MUTATION_OVERHEAD;
        if batch_bytes + bytes > budget && !batch.is_empty() {
            flush_batch(
                store,
                generation,
                now_ms,
                lease_ms,
                &batch,
                commit.as_deref_mut(),
            )
            .await?;
            batch.clear();
            batch_bytes = 0;
        }
        batch_bytes += bytes;
        batch.push((k, v));
    }
    if !batch.is_empty() {
        flush_batch(store, generation, now_ms, lease_ms, &batch, commit).await?;
    }
    Ok(())
}

/// Renew the lease of a pending generation to `now_ms + lease_ms` if that
/// is later than the current expiry (no-op otherwise). Called by a gateway
/// while an upload is still delivering bytes (R-47: progress keeps the
/// generation alive, a stall lets it expire).
///
/// # Errors
///
/// [`MetaError::WrongGenerationState`] or [`MetaError::LeaseExpired`].
pub async fn renew_lease<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
    lease_ms: u64,
) -> Result<()> {
    transact_idempotent(store, (*generation, now_ms, lease_ms), |tx, env| {
        Box::pin(async move {
            let (generation, now_ms, lease_ms) = *env;
            let mut header = require_pending(tx, &generation, now_ms).await?;
            if let GenState::Pending { lease_until_ms } = header.state
                && now_ms.saturating_add(lease_ms) > lease_until_ms
            {
                let renewed = now_ms.saturating_add(lease_ms);
                tx.clear(&keys::pending(lease_until_ms, &generation));
                tx.set(&keys::pending(renewed, &generation), &[]);
                header.state = GenState::Pending {
                    lease_until_ms: renewed,
                };
                write(tx, &keys::gen_header(&generation), &header)?;
            }
            Ok(())
        })
    })
    .await
}

async fn flush_batch<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
    lease_ms: u64,
    batch: &[(Vec<u8>, Vec<u8>)],
    commit: Option<&mut std::time::Duration>,
) -> Result<()> {
    // Idempotent: chunk records are a pure function of the chunk, and the
    // lease renewal only ever moves the expiry later.
    crate::kv::transact_idempotent_timed(
        store,
        (*generation, now_ms, lease_ms, batch),
        |tx, env| {
            Box::pin(async move {
                let (generation, now_ms, lease_ms, batch) = *env;
                let mut header = require_pending(tx, &generation, now_ms).await?;
                for (k, v) in batch {
                    tx.set(k, v);
                }
                if lease_ms > 0
                    && let GenState::Pending { lease_until_ms } = header.state
                    && now_ms.saturating_add(lease_ms) > lease_until_ms
                {
                    let renewed = now_ms.saturating_add(lease_ms);
                    tx.clear(&keys::pending(lease_until_ms, &generation));
                    tx.set(&keys::pending(renewed, &generation), &[]);
                    header.state = GenState::Pending {
                        lease_until_ms: renewed,
                    };
                    write(tx, &keys::gen_header(&generation), &header)?;
                }
                Ok(())
            })
        },
        commit,
    )
    .await
}

/// Attributes fixed at commit.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommitInfo {
    /// Object size.
    pub size: u64,
    /// ETag.
    pub etag: String,
    /// Content type.
    pub content_type: Option<String>,
    /// User metadata.
    pub user_metadata: Vec<(String, String)>,
    /// Number of chunk records written with [`append_chunks`].
    pub chunk_count: u32,
    /// Client-supplied checksum, verified by the caller before commit.
    pub checksum: Option<Checksum>,
}

/// Conditional-write preconditions, evaluated inside the commit transaction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Precondition {
    /// `If-Match`: the current version's ETag must equal this. A key with
    /// no current version fails with [`MetaError::NoSuchKey`] (AWS
    /// behaviour for conditional PUT and DELETE).
    pub if_match: Option<String>,
    /// `If-None-Match: *`: no current (non-delete-marker) version may exist.
    pub if_none_match_any: bool,
    /// Internal (no S3 header): the key's current pointer must name this
    /// generation (`Some(None)`: the key has no pointer). Used to re-run a
    /// write whose commit outcome is unknown against the state it was
    /// decided on, so that the re-run cannot act on a version written
    /// since (Phase 3.5 audit CON-1).
    pub if_current: Option<Option<VersionIdentity>>,
}

/// What tells published versions of a key apart: the generation and the
/// publication time (delete markers all have the zero generation, Phase
/// 3.5 audit CON-3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionIdentity {
    /// Generation (zero for a delete marker).
    pub generation: GenId,
    /// When it was published (`last_modified_ms` / `committed_ms`).
    pub published_ms: u64,
    /// Its ordinal: every publication of a key takes the next one, so two
    /// markers published in the same millisecond differ (CON-7).
    pub ordinal: u64,
}

impl VersionIdentity {
    fn of_pointer(c: &CurrentPointer) -> Self {
        Self {
            generation: c.generation,
            published_ms: c.last_modified_ms,
            ordinal: c.next_ordinal.saturating_sub(1),
        }
    }

    fn of_record(ordinal: u64, v: &VersionRecord) -> Self {
        Self {
            generation: v.generation,
            published_ms: v.committed_ms,
            ordinal,
        }
    }
}

/// The identity of the current version: its version record's (every
/// publication writes one at its ordinal; a pointer restored from an older
/// version keeps the newer `next_ordinal`, Phase 3.5 audit CON-11), else
/// derived from the pointer (unversioned buckets keep no records).
fn pointer_identity_in(
    c: &CurrentPointer,
    target: Option<&(u64, VersionRecord)>,
) -> Result<VersionIdentity> {
    let Some((ordinal, v)) = target else {
        if c.version_id != NULL_VERSION_ID {
            return Err(MetaError::Codec("missing current version".into()));
        }
        return Ok(VersionIdentity::of_pointer(c));
    };
    if v.generation != c.generation
        || v.committed_ms != c.last_modified_ms
        || v.delete_marker != c.delete_marker
    {
        return Err(MetaError::Codec("inconsistent current version".into()));
    }
    Ok(VersionIdentity::of_record(*ordinal, v))
}

async fn pointer_identity<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    c: &CurrentPointer,
) -> Result<VersionIdentity> {
    let (target, _) = deletion_rows(tx, bucket_id, key, &c.version_id, false, None).await?;
    pointer_identity_in(c, target.as_ref())
}

impl Precondition {
    /// No client condition (`If-Match`, `If-None-Match`).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.if_match.is_none() && !self.if_none_match_any
    }
}

/// The generation the key's current pointer names (a delete marker's too),
/// if any.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn current_generation<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
) -> Result<Option<GenId>> {
    Ok(current_identity(store, bucket, key)
        .await?
        .map(|i| i.generation))
}

/// The identity of the key's current version (a delete marker's too), if
/// any.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn current_identity<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
) -> Result<Option<VersionIdentity>> {
    transact(store, (bucket, key), |tx, env| {
        Box::pin(async move {
            let (bucket, key) = *env;
            let b = bucket_by_name(tx, bucket).await?;
            match current_pointer(tx, b.id, key).await? {
                Some(c) => Ok(Some(pointer_identity(tx, b.id, key, &c).await?)),
                None => Ok(None),
            }
        })
    })
    .await
}

/// Whether a version with this id exists for the key (current or in the
/// history).
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn version_exists<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: &str,
) -> Result<bool> {
    transact(store, (bucket, key, version_id), |tx, env| {
        Box::pin(async move {
            let (bucket, key, version_id) = *env;
            let b = bucket_by_name(tx, bucket).await?;
            if current_pointer(tx, b.id, key)
                .await?
                .is_some_and(|c| c.version_id == version_id)
            {
                return Ok(true);
            }
            Ok(find_version(tx, b.id, key, version_id).await?.is_some())
        })
    })
    .await
}

/// Result of a successful commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Committed {
    /// Generation now current.
    pub generation: GenId,
    /// Version ID assigned.
    pub version_id: String,
    /// Generation that was displaced and retired, if any.
    pub retired: Option<GenId>,
}

/// Publish a pending generation as the current version of its key.
///
/// # Errors
///
/// [`MetaError::WrongGenerationState`], [`MetaError::LeaseExpired`],
/// [`MetaError::PreconditionFailed`], [`MetaError::NoSuchBucket`].
pub async fn commit_put<S: KvStore>(
    store: &S,
    generation: &GenId,
    info: &CommitInfo,
    pre: &Precondition,
    now_ms: u64,
) -> Result<Committed> {
    commit_put_with(store, generation, info, pre, now_ms, None).await
}

/// [`commit_put`], waiting on `backoff` between a conflict and the next
/// attempt (ADR-0041).
///
/// # Errors
///
/// As [`commit_put`].
pub async fn commit_put_with<S: KvStore>(
    store: &S,
    generation: &GenId,
    info: &CommitInfo,
    pre: &Precondition,
    now_ms: u64,
    backoff: Option<&dyn ConflictBackoff>,
) -> Result<Committed> {
    commit_generation(store, *generation, None, info, pre, now_ms, backoff).await
}

/// Commit using the original PUT destination to overlap conflicting reads.
/// The generation header remains authoritative, including its current lease.
///
/// # Errors
///
/// As [`commit_put`], plus [`MetaError::InvalidArgument`] for a mismatched destination.
pub async fn commit_pending_put<S: KvStore>(
    store: &S,
    pending: &PendingGeneration,
    key: &str,
    info: &CommitInfo,
    pre: &Precondition,
    now_ms: u64,
    backoff: Option<&dyn ConflictBackoff>,
) -> Result<Committed> {
    validate_key(key)?;
    commit_generation(
        store,
        pending.generation,
        Some((pending.bucket_id, key)),
        info,
        pre,
        now_ms,
        backoff,
    )
    .await
}

async fn commit_generation<S: KvStore>(
    store: &S,
    generation: GenId,
    destination: Option<(u64, &str)>,
    info: &CommitInfo,
    pre: &Precondition,
    now_ms: u64,
    backoff: Option<&dyn ConflictBackoff>,
) -> Result<Committed> {
    // Chosen once so that retries of the same commit publish the same ID.
    let fresh_version_id = new_version_id();
    transact_with_backoff(
        store,
        (
            generation,
            destination,
            info,
            pre,
            now_ms,
            fresh_version_id.as_str(),
        ),
        |tx, env| {
            Box::pin(async move {
                let (generation, destination, info, pre, now_ms, fresh_version_id) = *env;
                let (header, bucket, current) =
                    publication_inputs(tx, &generation, destination, now_ms).await?;

                check_preconditions(tx, bucket.id, &header.key, pre, current.as_ref()).await?;

                let version_id = if bucket.versioning == Versioning::Enabled {
                    fresh_version_id.to_string()
                } else {
                    NULL_VERSION_ID.to_string()
                };
                let ordinal = current.as_ref().map_or(0, |c| c.next_ordinal);

                let committed = GenerationHeader {
                    state: GenState::Committed,
                    size: info.size,
                    etag: info.etag.clone(),
                    content_type: info.content_type.clone(),
                    user_metadata: info.user_metadata.clone(),
                    chunk_count: info.chunk_count,
                    checksum: info.checksum.clone(),
                    ..header
                };
                write(tx, &keys::gen_header(&generation), &committed)?;
                if let GenState::Pending { lease_until_ms } = header.state {
                    tx.clear(&keys::pending(lease_until_ms, &generation));
                }
                let published = publish_version(
                    tx,
                    &bucket,
                    &committed.key,
                    current.as_ref(),
                    Publish {
                        generation,
                        version_id: &version_id,
                        delete_marker: false,
                        ordinal,
                        size: info.size,
                        etag: &info.etag,
                        now_ms,
                    },
                )
                .await?;
                Ok(Committed {
                    generation,
                    version_id,
                    retired: published,
                })
            })
        },
        backoff,
    )
    .await
}

/// Abandon a pending generation. Its chunks become garbage immediately.
///
/// # Errors
///
/// [`MetaError::NoSuchGeneration`]; aborting a non-pending generation is a
/// [`MetaError::WrongGenerationState`] error.
pub async fn abort_put<S: KvStore>(store: &S, generation: &GenId, now_ms: u64) -> Result<()> {
    transact(store, (*generation, now_ms), |tx, env| {
        Box::pin(async move {
            let (generation, now_ms) = *env;
            let header = generation_header(tx, &generation).await?;
            let GenState::Pending { lease_until_ms } = header.state else {
                return Err(MetaError::WrongGenerationState(
                    header.state.name(),
                    "pending",
                ));
            };
            let _ = lease_until_ms;
            retire(tx, &generation, header, now_ms)
        })
    })
    .await
}

/// What a generation turned out to be after a commit whose outcome was
/// unknown (RFC-003 §5.8).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum CommitOutcome {
    /// The commit was applied: the generation is current (or a version).
    Committed(GenerationHeader),
    /// Not applied yet and still leased: the commit may be retried.
    Pending,
    /// Not applied and the lease has passed: expiry may retire it at any
    /// moment; the caller must not retry the commit.
    PendingExpired,
    /// The generation was retired (aborted, expired, or displaced).
    Retiring,
    /// No metadata for the generation.
    Missing,
}

/// Resolve the state of `generation` after a commit with an unknown
/// outcome. Reads only; the decision what to do next belongs to the caller
/// ([`abort_put`] to fence a late commit, or retry [`commit_put`]).
///
/// # Errors
///
/// Backend errors.
pub async fn resolve_commit<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
) -> Result<CommitOutcome> {
    transact(store, (*generation, now_ms), |tx, env| {
        Box::pin(async move {
            let (generation, now_ms) = *env;
            let header = match generation_header(tx, &generation).await {
                Ok(h) => h,
                Err(MetaError::NoSuchGeneration) => return Ok(CommitOutcome::Missing),
                Err(e) => return Err(e),
            };
            Ok(match header.state {
                GenState::Committed => CommitOutcome::Committed(header),
                GenState::Pending { lease_until_ms } if lease_until_ms > now_ms => {
                    CommitOutcome::Pending
                }
                GenState::Pending { .. } => CommitOutcome::PendingExpired,
                GenState::Retiring { .. } => CommitOutcome::Retiring,
            })
        })
    })
    .await
}

/// Current object and its header, or `None` if the key has no current
/// version or the current version is a delete marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    /// Current pointer.
    pub pointer: CurrentPointer,
    /// Header of the current generation.
    pub header: GenerationHeader,
}

/// How a read resolves the version of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    /// The current version.
    Current,
    /// A specific version id (`"null"` selects the null version).
    Version(&'static str),
}

/// What a lookup found.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum Found {
    /// A data version.
    Object(ObjectInfo),
    /// A delete marker (the current one, or the requested version).
    DeleteMarker {
        /// Its version id.
        version_id: String,
        /// Its time.
        last_modified_ms: u64,
    },
    /// No current version (lookup `Current`) or no such version.
    Missing,
}

/// Resolve `version_id` (or the current version) to a pointer-shaped view:
/// for a non-current version the pointer is synthesized from its version
/// record (`next_ordinal` is 0 and meaningless).
async fn resolve_pointer<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    version_id: Option<&str>,
    current: Option<CurrentPointer>,
) -> Result<Option<(CurrentPointer, bool)>> {
    let Some(wanted) = version_id else {
        return Ok(current.map(|c| (c, true)));
    };
    if let Some(c) = current
        && c.version_id == wanted
    {
        return Ok(Some((c, true)));
    }
    let Some(v) = find_version(tx, bucket_id, key, wanted).await? else {
        return Ok(None);
    };
    Ok(Some((
        CurrentPointer {
            generation: v.generation,
            version_id: v.version_id,
            delete_marker: v.delete_marker,
            next_ordinal: 0,
            size: v.size,
            etag: v.etag,
            last_modified_ms: v.committed_ms,
        },
        false,
    )))
}

/// HEAD semantics for the current version.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn head_object<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
) -> Result<Option<ObjectInfo>> {
    match head_version(store, bucket, key, None).await? {
        Found::Object(info) => Ok(Some(info)),
        Found::DeleteMarker { .. } | Found::Missing => Ok(None),
    }
}

/// The version id under which `generation` was published as a version of
/// `bucket_id`/`key` (`None` if no version record names it: never
/// published, or deleted since). Scans the key's versions newest first: for
/// resolving the answer of a commit whose outcome was unknown, not for a
/// request path (Phase 4.1, R-112).
///
/// # Errors
///
/// Backend errors.
pub async fn version_id_of<S: KvStore>(
    store: &S,
    bucket_id: u64,
    key: &str,
    generation: &GenId,
) -> Result<Option<String>> {
    const PAGE: usize = 256;
    let full = keys::versions_range(bucket_id, key);
    let mut begin = full.begin.clone();
    loop {
        let range = crate::kv::KeyRange::new(begin.clone(), full.end.clone());
        let page = transact(store, range, |tx, range| {
            Box::pin(async move { tx.get_range(range, PAGE, false).await.map_err(Into::into) })
        })
        .await?;
        for (k, v) in &page {
            if !keys::canonical_version_key(&full, k) {
                return Err(MetaError::Codec("unexpected key in version range".into()));
            }
            let rec: VersionRecord = crate::records::decode(v)?;
            if !rec.delete_marker && rec.generation == *generation {
                return Ok(Some(rec.version_id));
            }
        }
        if page.len() < PAGE {
            return Ok(None);
        }
        let Some((last, _)) = page.last() else {
            return Ok(None);
        };
        begin.clone_from(last);
        begin.push(0);
    }
}

/// HEAD semantics for the current version or a specific version id.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn head_version<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Result<Found> {
    transact(store, (bucket, key, version_id), |tx, env| {
        Box::pin(async move {
            let (bucket, key, version_id) = *env;
            let b = bucket_by_name(tx, bucket).await?;
            let current = current_pointer(tx, b.id, key).await?;
            let Some((pointer, _)) = resolve_pointer(tx, b.id, key, version_id, current).await?
            else {
                return Ok(Found::Missing);
            };
            if pointer.delete_marker {
                return Ok(Found::DeleteMarker {
                    version_id: pointer.version_id,
                    last_modified_ms: pointer.last_modified_ms,
                });
            }
            let header = generation_header(tx, &pointer.generation).await?;
            check_object_root(b.id, key, &pointer, &header, ManifestUse::Read)?;
            Ok(Found::Object(ObjectInfo { pointer, header }))
        })
    })
    .await
}

/// Everything a GET needs, read in one transaction: the pointer, the
/// generation header, and either the chunk records (optionally only
/// `chunks`) or, for a multipart root, the part manifest references.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// Pointer of the version read (synthesized for a non-current version).
    pub pointer: CurrentPointer,
    /// Whether the version read is the current one.
    pub is_latest: bool,
    /// Generation header.
    pub header: GenerationHeader,
    /// Chunk records in index order (empty for a multipart root).
    pub chunks: Vec<(u32, ChunkRecord)>,
    /// Cache placements of the same generation, read in the same
    /// transaction, in index order (RFC-006 §5.3).
    pub cache: Vec<(u32, crate::records::CachePlacement)>,
    /// Part manifest references in part-number order (multipart roots
    /// only). Chunk records of each part are read with
    /// [`read_part_manifest`].
    pub parts: Vec<crate::records::PartRef>,
}

/// Read the manifest of the current version.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`]; a missing key or delete marker yields `Ok(None)`.
pub async fn read_manifest<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    chunks: Option<Range<u32>>,
) -> Result<Option<Manifest>> {
    match read_manifest_version(store, bucket, key, None, chunks).await? {
        ManifestFound::Manifest(m) => Ok(Some(m)),
        ManifestFound::DeleteMarker { .. } | ManifestFound::Missing => Ok(None),
    }
}

/// Result of [`read_manifest_version`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum ManifestFound {
    /// A data version.
    Manifest(Manifest),
    /// A delete marker.
    DeleteMarker {
        /// Its version id.
        version_id: String,
        /// Its time.
        last_modified_ms: u64,
    },
    /// No current version, or no such version.
    Missing,
}

/// Read the manifest of the current version or of `version_id`.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn read_manifest_version<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    chunks: Option<Range<u32>>,
) -> Result<ManifestFound> {
    manifest_lookup(
        store,
        bucket,
        key,
        version_id,
        chunks,
        ManifestUse::Read,
        None,
    )
    .await
    .map(|(found, _)| found)
}

/// Read for integrity diagnosis only. Multipart offsets and total size
/// may disagree; callers must check them and never stream from this result.
///
/// # Errors
///
/// As [`read_manifest_version`]. Part keys, count and arithmetic overflow
/// are still checked.
pub async fn inspect_manifest_version<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Result<ManifestFound> {
    manifest_lookup(
        store,
        bucket,
        key,
        version_id,
        None,
        ManifestUse::Inspect,
        None,
    )
    .await
    .map(|(found, _)| found)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ManifestUse {
    Read,
    Get,
    Inspect,
}

/// Full GET manifest and, for short regular objects, the routing version
/// observed with the placements. `None` requires a separate routing check.
///
/// # Errors
///
/// As [`read_manifest_version`], plus a malformed routing counter.
pub async fn read_get_manifest<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
) -> Result<(ManifestFound, Option<u64>)> {
    manifest_lookup(store, bucket, key, version_id, None, ManifestUse::Get, None).await
}

/// One recent bucket and an optional one-shot read-after-write hint.
/// No pointer, object key, permissions or object contents are retained.
#[derive(Default)]
pub struct GetBucketHint {
    recent: std::sync::Mutex<Option<BucketGuess>>,
    hash: RandomState,
}

struct BucketGuess {
    name: String,
    id: u64,
    put: Option<PutGuess>,
}

#[derive(Clone, Copy)]
struct PutGuess {
    key_hash: u64,
    version_hash: u64,
    generation: GenId,
}

impl GetBucketHint {
    /// Like [`read_get_manifest`], always checking the name and current
    /// pointer in the same transaction, including on a hint hit.
    ///
    /// # Errors
    ///
    /// As [`read_get_manifest`].
    pub async fn read_manifest<S: KvStore>(
        &self,
        store: &S,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<(ManifestFound, Option<u64>)> {
        manifest_lookup(
            store,
            bucket,
            key,
            version_id,
            None,
            ManifestUse::Get,
            Some(self),
        )
        .await
    }

    /// After a short PUT has committed, allow one current GET to request
    /// its metadata in parallel with the authoritative pointer lookup.
    pub fn note_put(&self, bucket: &str, key: &str, pending: PendingGeneration, version_id: &str) {
        if let Ok(mut slot) = self.recent.try_lock() {
            let put = Some(PutGuess {
                key_hash: self.hash.hash_one(key),
                version_hash: self.hash.hash_one(version_id),
                generation: pending.generation,
            });
            if let Some(previous) = slot.as_mut().filter(|g| g.name == bucket) {
                previous.id = pending.bucket_id;
                previous.put = put;
                return;
            }
            *slot = Some(BucketGuess {
                name: bucket.to_owned(),
                id: pending.bucket_id,
                put,
            });
        }
    }

    fn guess(
        &self,
        bucket: &str,
        key: &str,
        version: Option<&str>,
    ) -> Option<(u64, Option<GenId>)> {
        let mut guard = self.recent.try_lock().ok()?;
        let guess = guard.as_mut().filter(|g| g.name == bucket)?;
        let generation = guess
            .put
            .take_if(|p| {
                p.key_hash == self.hash.hash_one(key)
                    && version.is_none_or(|v| p.version_hash == self.hash.hash_one(v))
            })
            .map(|p| p.generation);
        Some((guess.id, generation))
    }
}

type RawRows = Vec<(crate::kv::Key, crate::kv::Value)>;
type ManifestRows = [RawRows; 2];
const GET_SCAN_LIMIT: usize = 65;
type HeaderRows = (
    GenerationHeader,
    Option<(ManifestRows, Option<u64>, [crate::kv::Key; 2])>,
);

async fn manifest_pointer<X: Txn>(
    tx: &mut X,
    bucket: &str,
    key: &str,
    hint: Option<&GetBucketHint>,
    version_id: Option<&str>,
) -> Result<(u64, Option<CurrentPointer>, Option<HeaderRows>)> {
    let guess = hint.and_then(|h| h.guess(bucket, key, version_id));
    let id = if let Some((expected, generation)) = guess {
        let name = keys::bucket_by_name(bucket);
        let current = keys::object_current(expected, key);
        let (values, speculative) = if let Some(g) = generation {
            let range = keys::gen_chunks_range(&g);
            let copies = keys::cache_placements_range(&g);
            let (rows, values) = tx
                .get_range_pair_with_values(
                    &range,
                    &copies,
                    GET_SCAN_LIMIT,
                    &[name, current, keys::gen_header(&g), keys::map_version()],
                )
                .await?;
            (values, Some((g, rows, [range.begin, copies.begin])))
        } else {
            (tx.get_many(&[name, current]).await?, None)
        };
        let [name, pointer, rest @ ..] = values.as_slice() else {
            return Err(MetaError::Codec("incomplete GET lookup".into()));
        };
        if rest.len() != 2 * usize::from(speculative.is_some()) {
            return Err(MetaError::Codec("unexpected GET lookup length".into()));
        }
        let actual: crate::records::BucketRecord =
            crate::records::decode(name.as_deref().ok_or(MetaError::NoSuchBucket)?)?;
        // A recreated bucket can have an unrelated pointer at the same
        // key. Discard even malformed bytes belonging to the previous ID.
        if actual.id == expected {
            let pointer = pointer
                .as_deref()
                .map(crate::records::decode::<CurrentPointer>)
                .transpose()?;
            // A hash collision, another writer, or a marker must never
            // expose or even decode the guessed generation's bytes.
            let prefetched = match (pointer.as_ref(), speculative) {
                (Some(p), Some((g, rows, prefix)))
                    if !p.delete_marker
                        && p.generation == g
                        && p.size <= 4 << 20
                        && version_id.is_none_or(|v| p.version_id == v) =>
                {
                    Some(decode_header_rows(rows, rest, prefix)?)
                }
                _ => None,
            };
            return Ok((expected, pointer, prefetched));
        }
        actual.id
    } else {
        bucket_by_name(tx, bucket).await?.id
    };
    if let Some(hint) = hint
        && let Ok(mut slot) = hint.recent.try_lock()
    {
        *slot = Some(BucketGuess {
            name: bucket.to_owned(),
            id,
            put: None,
        });
    }
    Ok((id, current_pointer(tx, id, key).await?, None))
}

// Size is only a hint: even a tiny object may have many chunks or be
// multipart. Bound speculative work and never use a truncated scan.
async fn get_header_and_rows<X: Txn>(
    tx: &mut X,
    pointer: &CurrentPointer,
    full_get: bool,
    recent: Option<HeaderRows>,
) -> Result<HeaderRows> {
    if let Some(found) = recent {
        return Ok(found);
    }
    let generation = &pointer.generation;
    if !full_get || pointer.size > 4 << 20 {
        return Ok((generation_header(tx, generation).await?, None));
    }
    let range = keys::gen_chunks_range(generation);
    let copies = keys::cache_placements_range(generation);
    let (rows, values) = tx
        .get_range_pair_with_values(
            &range,
            &copies,
            GET_SCAN_LIMIT,
            &[keys::gen_header(generation), keys::map_version()],
        )
        .await?;
    decode_header_rows(rows, &values, [range.begin, copies.begin])
}

fn decode_header_rows(
    rows: ManifestRows,
    values: &[Option<crate::kv::Value>],
    prefix: [crate::kv::Key; 2],
) -> Result<HeaderRows> {
    let [header, version] = values else {
        return Err(MetaError::Codec("incomplete GET header lookup".into()));
    };
    let header = crate::records::decode::<GenerationHeader>(
        header.as_deref().ok_or(MetaError::NoSuchGeneration)?,
    )?;
    if matches!(header.kind, GenKind::MultipartRoot { .. }) {
        return Ok((header, None));
    }
    // Long manifests still require the gateway's separate routing check.
    let version = if header.chunk_count > 64 {
        None
    } else {
        Some(super::cluster::decode_map_version(version.as_deref())?)
    };
    Ok((header, Some((rows, version, prefix))))
}

// Stay in the same transaction. The next numeric index would skip
// malformed extensions of the last key, especially in sparse cache rows.
async fn finish_scan<X: Txn>(tx: &mut X, rows: &mut RawRows, end: crate::kv::Key) -> Result<()> {
    let mut begin = rows[GET_SCAN_LIMIT - 1].0.clone();
    begin.push(0);
    let tail = tx
        .get_range(&crate::kv::KeyRange::new(begin, end), usize::MAX, false)
        .await?;
    rows.extend(tail);
    Ok(())
}

fn decode_chunks(rows: RawRows, prefix: Option<&[u8]>) -> Result<Vec<(u32, ChunkRecord)>> {
    let mut out = Vec::with_capacity(rows.len());
    for (k, v) in rows {
        // Only a full scan starts at the bare generation prefix.
        let index = match prefix {
            Some(p) => keys::generation_index_in(p, &k),
            None => keys::chunk_index_from(&k),
        }
        .ok_or_else(|| MetaError::Codec("unexpected key in chunk range".into()))?;
        out.push((index, crate::records::decode(&v)?));
    }
    Ok(out)
}

// Validate the ordered layout before the gateway uses offsets to select
// ranges. Part numbers need not be contiguous. Leave part data reads lazy.
pub(super) async fn manifest_parts<X: Txn>(
    tx: &mut X,
    root: &GenId,
    header: &GenerationHeader,
    count: u32,
    purpose: ManifestUse,
) -> Result<Vec<crate::records::PartRef>> {
    use super::multipart::MAX_PART_NUMBER;
    let invalid = || MetaError::Codec("inconsistent multipart references".into());
    if !(1..=MAX_PART_NUMBER).contains(&count) || header.chunk_count != 0 {
        return Err(invalid());
    }
    let range = keys::part_refs_range(root);
    let rows = tx.get_range(&range, count as usize + 1, false).await?;
    if rows.len() != count as usize {
        return Err(invalid());
    }
    let mut parts = Vec::with_capacity(rows.len());
    let (mut previous, mut offset) = (0, 0u64);
    for (key, value) in rows {
        let part = crate::records::decode::<crate::records::PartRef>(&value)?;
        if keys::generation_index_in(&range.begin, &key) != Some(part.part_number)
            || part.part_number <= previous
            || part.part_number > MAX_PART_NUMBER
            || (purpose != ManifestUse::Inspect && part.offset != offset)
        {
            return Err(invalid());
        }
        previous = part.part_number;
        offset = offset.checked_add(part.size).ok_or_else(invalid)?;
        parts.push(part);
    }
    if purpose != ManifestUse::Inspect && offset != header.size {
        return Err(invalid());
    }
    Ok(parts)
}

// The generation ID comes from the pointer or history. Even when a PUT
// hint agrees with it, the header must belong to the requested object.
fn check_object_root(
    bucket_id: u64,
    key: &str,
    pointer: &CurrentPointer,
    header: &GenerationHeader,
    purpose: ManifestUse,
) -> Result<()> {
    check_root_owner(bucket_id, key, header)?;
    if purpose != ManifestUse::Inspect
        && (header.size != pointer.size || header.etag != pointer.etag)
    {
        return Err(MetaError::Codec("inconsistent object root".into()));
    }
    Ok(())
}

fn check_root_owner(bucket_id: u64, key: &str, header: &GenerationHeader) -> Result<()> {
    if header.bucket_id != bucket_id
        || header.key != key
        || header.state != GenState::Committed
        || matches!(header.kind, GenKind::Part { .. })
    {
        return Err(MetaError::Codec("inconsistent object root".into()));
    }
    Ok(())
}

async fn manifest_lookup<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: Option<&str>,
    chunks: Option<Range<u32>>,
    purpose: ManifestUse,
    hint: Option<&GetBucketHint>,
) -> Result<(ManifestFound, Option<u64>)> {
    let request = (bucket, key, version_id, &chunks, purpose, hint);
    transact(store, request, |tx, env| {
        Box::pin(async move {
            let (bucket, key, version_id, chunks, purpose, hint) = *env;
            let routing = purpose == ManifestUse::Get;
            let full_get = routing && chunks.is_none();
            let (id, current, recent) = manifest_pointer(tx, bucket, key, hint, version_id).await?;
            let Some((pointer, is_latest)) =
                resolve_pointer(tx, id, key, version_id, current).await?
            else {
                return Ok((ManifestFound::Missing, None));
            };
            if pointer.delete_marker {
                return Ok((
                    ManifestFound::DeleteMarker {
                        version_id: pointer.version_id,
                        last_modified_ms: pointer.last_modified_ms,
                    },
                    None,
                ));
            }
            let (header, prefetched) = get_header_and_rows(tx, &pointer, full_get, recent).await?;
            check_object_root(id, key, &pointer, &header, purpose)?;
            let mut parts = Vec::new();
            let mut out = Vec::new();
            let mut placements = None;
            let mut map_version = None;
            if let GenKind::MultipartRoot { part_count, .. } = header.kind {
                parts =
                    manifest_parts(tx, &pointer.generation, &header, part_count, purpose).await?;
            } else if let Some(([mut rows, mut copies], version, [prefix, cache_prefix])) =
                prefetched
            {
                map_version = version;
                if rows.len() == GET_SCAN_LIMIT {
                    finish_scan(tx, &mut rows, crate::kv::strinc(&prefix)).await?;
                }
                out = decode_chunks(rows, Some(&prefix))?;
                if copies.len() == GET_SCAN_LIMIT {
                    finish_scan(tx, &mut copies, crate::kv::strinc(&cache_prefix)).await?;
                }
                placements = Some((cache_prefix, copies));
            } else {
                let range = match chunks {
                    Some(r) => keys::gen_chunks_subrange(&pointer.generation, r.clone()),
                    None => keys::gen_chunks_range(&pointer.generation),
                };
                // Overlap independent lookups for short manifests. Avoid
                // holding both raw scans for large objects. A chunk range
                // never restricts the generation-wide cache observations.
                let rows = if header.chunk_count <= 64 {
                    let copies = keys::cache_placements_range(&pointer.generation);
                    let [rows, cached] = if routing {
                        let (pair, values) = tx
                            .get_range_pair_with_values(
                                &range,
                                &copies,
                                usize::MAX,
                                &[keys::map_version()],
                            )
                            .await?;
                        let [version] = values.as_slice() else {
                            return Err(MetaError::Codec("incomplete GET map lookup".into()));
                        };
                        map_version = Some(super::cluster::decode_map_version(version.as_deref())?);
                        pair
                    } else {
                        tx.get_range_pair(&range, &copies, usize::MAX).await?
                    };
                    placements = Some((copies.begin, cached));
                    rows
                } else {
                    tx.get_range(&range, usize::MAX, false).await?
                };
                out = decode_chunks(rows, chunks.is_none().then_some(&range.begin))?;
            }
            let cache = match placements {
                Some((prefix, rows)) => super::cache::decode_placements(&prefix, rows)?,
                None => super::cache::placements_in_tx(tx, &pointer.generation).await?,
            };
            Ok((
                ManifestFound::Manifest(Manifest {
                    pointer,
                    is_latest,
                    header,
                    chunks: out,
                    cache,
                    parts,
                }),
                map_version,
            ))
        })
    })
    .await
}

/// The chunk record `index` of `generation` as it is now (a reader whose
/// manifest predates a migration finds the chunk's new placement here).
///
/// # Errors
///
/// Backend or codec errors.
pub async fn read_chunk_record<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
) -> Result<Option<ChunkRecord>> {
    transact(store, (*generation, index), |tx, (generation, index)| {
        Box::pin(async move { read(tx, &keys::gen_chunk(generation, *index)).await })
    })
    .await
}

/// Chunk records and cache placements of one part generation (immutable
/// once sealed; RFC-007 §5.3). `None` if the generation is gone.
///
/// # Errors
///
/// Backend or codec errors.
pub async fn read_part_manifest<S: KvStore>(
    store: &S,
    generation: &GenId,
) -> Result<
    Option<(
        Vec<(u32, ChunkRecord)>,
        Vec<(u32, crate::records::CachePlacement)>,
    )>,
> {
    part_manifest(store, generation, None).await
}

type PartRows = (
    Vec<(u32, ChunkRecord)>,
    Vec<(u32, crate::records::CachePlacement)>,
);

/// Read one lazy multipart source, verifying its owner before returning rows.
///
/// # Errors
///
/// Backend, codec or part ownership errors.
pub async fn read_referenced_part<S: KvStore>(
    store: &S,
    root: &GenerationHeader,
    part: &crate::records::PartRef,
) -> Result<Option<PartRows>> {
    part_manifest(store, &part.generation, Some((root, part))).await
}

async fn part_manifest<S: KvStore>(
    store: &S,
    generation: &GenId,
    binding: Option<(&GenerationHeader, &crate::records::PartRef)>,
) -> Result<Option<PartRows>> {
    transact(store, (generation, binding), |tx, env| {
        Box::pin(async move {
            let (generation, binding) = *env;
            let range = keys::gen_chunks_range(generation);
            let header = keys::gen_header(generation);
            let (rows, copies) =
                if let Some((root, part)) = binding.filter(|(_, p)| p.chunk_count <= 64) {
                    let limit = part.chunk_count as usize + 1;
                    let placements = keys::cache_placements_range(generation);
                    let ([rows, copies], values) = tx
                        .get_range_pair_with_values(&range, &placements, limit, &[header])
                        .await?;
                    let [raw] = values.as_slice() else {
                        return Err(MetaError::Codec("incomplete part lookup".into()));
                    };
                    let Some(raw) = raw else { return Ok(None) };
                    super::dataset::validate_part(root, part, &crate::records::decode(raw)?)?;
                    if rows.len() == limit || copies.len() == limit {
                        return Err(MetaError::Codec("extra part rows".into()));
                    }
                    (rows, Some((placements.begin, copies)))
                } else {
                    let Some(raw) = tx.get(&header).await? else {
                        return Ok(None);
                    };
                    if let Some((root, part)) = binding {
                        super::dataset::validate_part(root, part, &crate::records::decode(&raw)?)?;
                    }
                    (tx.get_range(&range, usize::MAX, false).await?, None)
                };
            let out = decode_chunks(rows, Some(&range.begin))?;
            let cache = match copies {
                Some((prefix, rows)) => super::cache::decode_placements(&prefix, rows)?,
                None => super::cache::placements_in_tx(tx, generation).await?,
            };
            Ok(Some((out, cache)))
        })
    })
    .await
}

/// Outcome of a DELETE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deleted {
    /// Version ID of the delete marker created, if versioning is enabled.
    pub delete_marker_version: Option<String>,
    /// Generation retired by this delete, if any.
    pub retired: Option<GenId>,
}

/// DELETE without a version ID.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`]. Deleting a missing key succeeds (S3 semantics).
pub async fn delete_object<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    now_ms: u64,
) -> Result<Deleted> {
    delete_object_if(store, bucket, key, &Precondition::default(), now_ms).await
}

/// DELETE without a version ID, with `If-Match` evaluated in the same
/// transaction (RFC-007 §5.5).
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`], [`MetaError::PreconditionFailed`],
/// [`MetaError::NoSuchKey`] (`If-Match` on a key without a current version).
pub async fn delete_object_if<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    pre: &Precondition,
    now_ms: u64,
) -> Result<Deleted> {
    delete_object_as(store, bucket, key, pre, &new_version_id(), now_ms).await
}

/// [`delete_object_if`] with the delete marker's version id chosen by the
/// caller (used on a versioning-enabled bucket), so that a re-run after an
/// unknown commit outcome creates the same marker and the caller can tell
/// whether the first attempt was applied ([`version_exists`]).
///
/// # Errors
///
/// As [`delete_object_if`].
pub async fn delete_object_as<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    pre: &Precondition,
    fresh_version_id: &str,
    now_ms: u64,
) -> Result<Deleted> {
    delete_object_as_with(store, bucket, key, pre, fresh_version_id, now_ms, None).await
}

/// [`delete_object_as`], waiting on `backoff` between a conflict and the
/// next attempt (ADR-0041).
///
/// # Errors
///
/// As [`delete_object_if`].
pub async fn delete_object_as_with<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    pre: &Precondition,
    fresh_version_id: &str,
    now_ms: u64,
    backoff: Option<&dyn ConflictBackoff>,
) -> Result<Deleted> {
    transact_with_backoff(
        store,
        (bucket, key, pre, now_ms, fresh_version_id),
        |tx, env| {
            Box::pin(async move {
                let (bucket, key, pre, now_ms, fresh_version_id) = *env;
                let b = bucket_by_name(tx, bucket).await?;
                let current = current_pointer(tx, b.id, key).await?;
                check_preconditions(tx, b.id, key, pre, current.as_ref()).await?;
                match b.versioning {
                    Versioning::Disabled => {
                        let retired =
                            retire_displaced(tx, b.id, key, current.as_ref(), now_ms).await?;
                        tx.clear(&keys::object_current(b.id, key));
                        Ok(Deleted {
                            delete_marker_version: None,
                            retired,
                        })
                    }
                    Versioning::Enabled | Versioning::Suspended => {
                        let version_id = if b.versioning == Versioning::Enabled {
                            fresh_version_id.to_string()
                        } else {
                            NULL_VERSION_ID.to_string()
                        };
                        let ordinal = current.as_ref().map_or(0, |c| c.next_ordinal);
                        let retired = publish_version(
                            tx,
                            &b,
                            key,
                            current.as_ref(),
                            Publish {
                                generation: [0; 16],
                                version_id: &version_id,
                                delete_marker: true,
                                ordinal,
                                size: 0,
                                etag: "",
                                now_ms,
                            },
                        )
                        .await?;
                        Ok(Deleted {
                            delete_marker_version: Some(version_id),
                            retired,
                        })
                    }
                }
            })
        },
        backoff,
    )
    .await
}

/// Outcome of a version-specific DELETE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedVersion {
    /// Whether the removed version was a delete marker.
    pub was_delete_marker: bool,
    /// Generation retired, if the version held data.
    pub retired: Option<GenId>,
    /// Whether the version existed (a missing version is a successful,
    /// idempotent no-op, RFC-007 §5.4).
    pub existed: bool,
}

/// DELETE with a version ID: removes exactly that version (data version or
/// delete marker). When it was the current version, the newest remaining
/// version becomes current; when none remains the key disappears.
/// Idempotent on the version id.
///
/// # Errors
///
/// [`MetaError::NoSuchBucket`].
pub async fn delete_version<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: &str,
    now_ms: u64,
) -> Result<DeletedVersion> {
    delete_version_with(store, bucket, key, version_id, now_ms, None).await
}

/// [`delete_version`], waiting on `backoff` between a conflict and the
/// next attempt of the deletion (ADR-0041; the pinning read is read-only).
///
/// # Errors
///
/// As [`delete_version`].
#[allow(clippy::too_many_lines)]
pub async fn delete_version_with<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version_id: &str,
    now_ms: u64,
    backoff: Option<&dyn ConflictBackoff>,
) -> Result<DeletedVersion> {
    // The version is pinned to the generation it names now; the deletion
    // then removes the version only while it still names that generation,
    // so that a re-run after an unknown commit outcome (R-72) cannot remove
    // a version written since under a reused id ("null"; Phase 3.5 audit
    // CON-1). A re-run that finds it gone answers as the deletion did.
    let pinned = transact(store, (bucket, key, version_id), |tx, env| {
        Box::pin(async move {
            let (bucket, key, version_id) = *env;
            let b = bucket_by_name(tx, bucket).await?;
            let current = current_pointer(tx, b.id, key).await?;
            if let Some(c) = current.filter(|c| c.version_id == version_id) {
                let id = pointer_identity(tx, b.id, key, &c).await?;
                return Ok(Some((id, c.delete_marker)));
            }
            let (target, _) = deletion_rows(tx, b.id, key, version_id, false, None).await?;
            Ok(target.map(|(o, v)| (VersionIdentity::of_record(o, &v), v.delete_marker)))
        })
    })
    .await?;
    let Some(pinned) = pinned else {
        return Ok(DeletedVersion {
            was_delete_marker: false,
            retired: None,
            existed: false,
        });
    };
    transact_idempotent_with_backoff(
        store,
        (bucket, key, version_id, now_ms, pinned),
        |tx, env| {
            Box::pin(async move {
                let (bucket, key, version_id, now_ms, pinned) = *env;
                let b = bucket_by_name(tx, bucket).await?;
                let current = current_pointer(tx, b.id, key).await?;
                let is_current = current.as_ref().is_some_and(|c| c.version_id == version_id);
                let retiring = (!pinned.1).then_some(pinned.0.generation);
                let (target, next) =
                    deletion_rows(tx, b.id, key, version_id, is_current, retiring).await?;
                if !is_current && target.is_none() {
                    // Gone since it was pinned: deleted (by an earlier attempt).
                    return Ok(DeletedVersion {
                        was_delete_marker: pinned.1,
                        retired: None,
                        existed: true,
                    });
                }
                let (identity, generation, was_delete_marker) = match (&current, &target) {
                    (Some(c), _) if is_current => (
                        pointer_identity_in(c, target.as_ref())?,
                        c.generation,
                        c.delete_marker,
                    ),
                    (_, Some((o, v))) => (
                        VersionIdentity::of_record(*o, v),
                        v.generation,
                        v.delete_marker,
                    ),
                    _ => {
                        return Ok(DeletedVersion {
                            was_delete_marker: false,
                            retired: None,
                            existed: false,
                        });
                    }
                };
                if identity != pinned.0 {
                    // The id now names another version: the pinned one is gone
                    // (this deletion's earlier attempt, or an overwrite).
                    return Ok(DeletedVersion {
                        was_delete_marker: pinned.1,
                        retired: None,
                        existed: true,
                    });
                }
                if !is_current
                    && current
                        .as_ref()
                        .is_some_and(|c| Some(c.generation) == retiring)
                {
                    return Err(shared_generation());
                }
                if let Some((ordinal, _)) = &target {
                    tx.clear(&keys::version(b.id, key, *ordinal));
                }
                let retired = if was_delete_marker {
                    None
                } else {
                    retire_object(tx, b.id, key, &generation, now_ms).await?;
                    Some(generation)
                };
                if let Some(c) = current.as_ref().filter(|_| is_current) {
                    // History is newest first. The current version must sit
                    // below next_ordinal and above every row it could restore.
                    let ordinal = match &target {
                        Some((o, _)) => *o,
                        None => c.next_ordinal.checked_sub(1).ok_or_else(invalid_ordinal)?,
                    };
                    if ordinal >= c.next_ordinal
                        || next.as_ref().is_some_and(|(o, _)| *o >= ordinal)
                    {
                        return Err(invalid_ordinal());
                    }
                    // Newest remaining version becomes current.
                    match next {
                        Some((_, v)) => {
                            let pointer = CurrentPointer {
                                generation: v.generation,
                                version_id: v.version_id,
                                delete_marker: v.delete_marker,
                                next_ordinal: c.next_ordinal,
                                size: v.size,
                                etag: v.etag,
                                last_modified_ms: v.committed_ms,
                            };
                            // Restoring a data version publishes a new current
                            // pointer. Validate it before committing the delete.
                            if !pointer.delete_marker {
                                let header = generation_header(tx, &pointer.generation).await?;
                                check_object_root(b.id, key, &pointer, &header, ManifestUse::Read)?;
                            }
                            write(tx, &keys::object_current(b.id, key), &pointer)?;
                        }
                        None => tx.clear(&keys::object_current(b.id, key)),
                    }
                }
                Ok(DeletedVersion {
                    was_delete_marker,
                    retired,
                    existed: true,
                })
            })
        },
        backoff,
    )
    .await
}

/// Header of a generation, whatever its state (for tests and tooling).
///
/// # Errors
///
/// [`MetaError::NoSuchGeneration`].
pub async fn get_generation<S: KvStore>(store: &S, generation: &GenId) -> Result<GenerationHeader> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move { generation_header(tx, generation).await })
    })
    .await
}

// ---- helpers -------------------------------------------------------------

/// Check an object key without normalizing its UTF-8 bytes or accessing storage.
///
/// # Errors
///
/// [`MetaError::InvalidArgument`] for an empty key or more than 1,024 bytes.
pub fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() {
        return Err(MetaError::InvalidArgument("empty object key".into()));
    }
    if key.len() > 1024 {
        return Err(MetaError::InvalidArgument(
            "object key longer than 1024 bytes".into(),
        ));
    }
    Ok(())
}

// Both reads must conflict with concurrent changes, including a change
// to versioning or a competing conditional PUT.
async fn publication_inputs<X: Txn>(
    tx: &mut X,
    generation: &GenId,
    destination: Option<(u64, &str)>,
    now_ms: u64,
) -> Result<(
    GenerationHeader,
    crate::records::BucketRecord,
    Option<CurrentPointer>,
)> {
    let (header, values) = if let Some((id, key)) = destination {
        let mut keys = Vec::with_capacity(4);
        keys.extend([
            keys::bucket_by_id(id),
            keys::object_current(id, key),
            keys::gen_header(generation),
        ]);
        let mut values = tx.get_many_for_write(keys).await?;
        if values.len() != 3 {
            return Err(MetaError::Codec("incomplete pending PUT lookup".into()));
        }
        let header = decode_pending(values.pop().flatten(), now_ms)?;
        if header.bucket_id != id || header.key != key {
            return Err(MetaError::InvalidArgument(
                "pending PUT destination mismatch".into(),
            ));
        }
        (header, values)
    } else {
        let header = require_pending(tx, generation, now_ms).await?;
        let values = tx
            .get_many(&[
                keys::bucket_by_id(header.bucket_id),
                keys::object_current(header.bucket_id, &header.key),
            ])
            .await?;
        (header, values)
    };
    let [bucket, current] = values.as_slice() else {
        return Err(MetaError::Codec("incomplete PUT lookup".into()));
    };
    let bucket: crate::records::BucketRecord =
        crate::records::decode(bucket.as_deref().ok_or(MetaError::NoSuchBucket)?)?;
    if bucket.id != header.bucket_id {
        return Err(MetaError::Codec("PUT bucket id mismatch".into()));
    }
    let current = current.as_deref().map(crate::records::decode).transpose()?;
    Ok((header, bucket, current))
}

pub(crate) async fn require_pending<X: Txn>(
    tx: &mut X,
    generation: &GenId,
    now_ms: u64,
) -> Result<GenerationHeader> {
    let raw = tx.get_for_write(&keys::gen_header(generation)).await?;
    decode_pending(raw, now_ms)
}

fn decode_pending(raw: Option<Vec<u8>>, now_ms: u64) -> Result<GenerationHeader> {
    let raw = raw.ok_or(MetaError::NoSuchGeneration)?;
    let header: GenerationHeader = crate::records::decode(&raw)?;
    match header.state {
        GenState::Pending { lease_until_ms } if lease_until_ms > now_ms => Ok(header),
        GenState::Pending { .. } => Err(MetaError::LeaseExpired),
        other => Err(MetaError::WrongGenerationState(other.name(), "pending")),
    }
}

pub(crate) async fn check_preconditions<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    pre: &Precondition,
    current: Option<&CurrentPointer>,
) -> Result<()> {
    if let Some(expected) = &pre.if_current {
        let now = match current {
            Some(c) => Some(pointer_identity(tx, bucket_id, key, c).await?),
            None => None,
        };
        if now != *expected {
            return Err(MetaError::PreconditionFailed);
        }
    }
    let live = current.filter(|c| !c.delete_marker);
    if pre.if_none_match_any && live.is_some() {
        return Err(MetaError::PreconditionFailed);
    }
    if let Some(expected) = &pre.if_match {
        let Some(c) = live else {
            return Err(MetaError::NoSuchKey);
        };
        // The pointer's ETag is authoritative; re-read the header to make
        // the commit depend on the displaced generation as well.
        let header: Option<GenerationHeader> = read(tx, &keys::gen_header(&c.generation)).await?;
        if c.etag != *expected || header.is_none_or(|h| h.etag != *expected) {
            return Err(MetaError::PreconditionFailed);
        }
    }
    Ok(())
}

pub(super) async fn visit_versions<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    mut visit: impl FnMut(u64, VersionRecord) + Send,
) -> Result<()> {
    let range = keys::versions_range(bucket_id, key);
    for (k, v) in tx.get_range(&range, usize::MAX, false).await? {
        let (ordinal, record) = version_row(&range, &k, &v)?;
        visit(ordinal, record);
    }
    Ok(())
}

fn version_row(
    range: &crate::kv::KeyRange,
    key: &[u8],
    raw: &[u8],
) -> Result<(u64, VersionRecord)> {
    let ordinal = keys::version_ordinal_in(range, key)
        .ok_or_else(|| MetaError::Codec("unexpected key in version range".into()))?;
    Ok((ordinal, crate::records::decode(raw)?))
}

// Keep only the newest match, but still validate every key and record.
async fn find_version<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    wanted: &str,
) -> Result<Option<VersionRecord>> {
    let mut found = None;
    visit_versions(tx, bucket_id, key, |_, v| {
        if found.is_none() && v.version_id == wanted {
            found = Some(v);
        }
    })
    .await?;
    Ok(found)
}

fn shared_generation() -> MetaError {
    MetaError::Codec("generation still referenced by another version".into())
}

// Validate all history, retaining only the target and, when deleting
// the current version, the newest other row to restore.
async fn deletion_rows<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    wanted: &str,
    restore: bool,
    retiring: Option<GenId>,
) -> Result<(Option<(u64, VersionRecord)>, Option<(u64, VersionRecord)>)> {
    let mut target = None;
    let mut next: Option<(u64, VersionRecord)> = None;
    let mut duplicate = false;
    let mut shared = false;
    visit_versions(tx, bucket_id, key, |o, v| {
        if v.version_id == wanted {
            duplicate |= target.replace((o, v)).is_some();
        } else {
            shared |= Some(v.generation) == retiring;
            if let Some((_, candidate)) = &next {
                duplicate |= candidate.version_id == v.version_id;
                shared |= !candidate.delete_marker && candidate.generation == v.generation;
            } else if restore {
                next = Some((o, v));
            }
        }
    })
    .await?;
    if duplicate {
        return Err(MetaError::Codec("ambiguous version in history".into()));
    }
    if shared {
        return Err(shared_generation());
    }
    Ok((target, next))
}

/// What [`publish_version`] publishes.
pub(crate) struct Publish<'a> {
    pub generation: GenId,
    pub version_id: &'a str,
    pub delete_marker: bool,
    pub ordinal: u64,
    pub size: u64,
    pub etag: &'a str,
    pub now_ms: u64,
}

fn invalid_ordinal() -> MetaError {
    MetaError::Codec("inconsistent version history ordinal".into())
}

// Ordinals sort newest first. Include the candidate itself and every
// newer row: a missing pointer or a counter rolled back into a hole
// must not publish behind a retained version.
async fn checked_version_key<X: Txn>(
    tx: &mut X,
    bucket: u64,
    key: &str,
    ordinal: u64,
) -> Result<crate::kv::Key> {
    let mut range = keys::versions_through(bucket, key, ordinal);
    if tx.get_many_with_presence(&[], &range).await?.1 {
        return Err(invalid_ordinal());
    }
    // Reuse the checked key without the exclusive-bound suffix.
    range.end.pop();
    Ok(range.end)
}

// A null version can be pointer-only or restored from history. In the
// latter case it need not occupy the immediately preceding ordinal.
async fn preserve_null<X: Txn>(
    tx: &mut X,
    bucket: u64,
    key: &str,
    c: &CurrentPointer,
) -> Result<()> {
    let ordinal = c.next_ordinal.checked_sub(1).ok_or_else(invalid_ordinal)?;
    let record = VersionRecord {
        generation: c.generation,
        version_id: c.version_id.clone(),
        delete_marker: c.delete_marker,
        committed_ms: c.last_modified_ms,
        size: c.size,
        etag: c.etag.clone(),
    };
    let mut found = false;
    let mut invalid = false;
    visit_versions(tx, bucket, key, |n, v| {
        invalid |= n > ordinal;
        if v.version_id == NULL_VERSION_ID {
            invalid |= found || v != record;
            found = true;
        } else {
            invalid |= n == ordinal;
        }
    })
    .await?;
    if invalid {
        return Err(invalid_ordinal());
    }
    if !found {
        write(tx, &keys::version(bucket, key, ordinal), &record)?;
    }
    Ok(())
}

// Suspended writes displace a null even when a newer numbered version
// is current. Check the already fetched prefix if the null's generation
// was unknown at the start. No second FDB scan or set of all generations.
async fn suspended_null<X: Txn>(
    tx: &mut X,
    bucket: u64,
    key: &str,
    next: u64,
    mut retiring: Option<GenId>,
) -> Result<Option<(u64, VersionRecord)>> {
    let range = keys::versions_range(bucket, key);
    let rows = tx.get_range(&range, usize::MAX, false).await?;
    let mut displaced = None;
    for (i, (k, raw)) in rows.iter().enumerate() {
        let (ordinal, v) = version_row(&range, k, raw)?;
        if ordinal >= next {
            return Err(invalid_ordinal());
        }
        if v.version_id != NULL_VERSION_ID {
            if Some(v.generation) == retiring {
                return Err(shared_generation());
            }
            continue;
        }
        if displaced.is_some() {
            return Err(MetaError::Codec("duplicate null version".into()));
        }
        if !v.delete_marker && retiring.is_none() {
            for (_, previous) in &rows[..i] {
                if crate::records::decode::<VersionRecord>(previous)?.generation == v.generation {
                    return Err(shared_generation());
                }
            }
            retiring = Some(v.generation);
        }
        displaced = Some((ordinal, v));
    }
    Ok(displaced)
}

/// Make `p` the current version of `key` (RFC-002 rule V1; RFC-007 §5.4):
/// write the pointer; on `Enabled` buckets write a version record and keep
/// a displaced `null` version as a non-current version (AWS semantics when
/// versioning is enabled after writes); on other buckets retire the
/// displaced `null` version, including a non-current `null` version left
/// from an earlier enabled period (`Suspended`). Returns the generation
/// retired, if any.
pub(crate) async fn publish_version<X: Txn>(
    tx: &mut X,
    bucket: &crate::records::BucketRecord,
    key: &str,
    current: Option<&CurrentPointer>,
    p: Publish<'_>,
) -> Result<Option<GenId>> {
    if current.is_some() && p.ordinal == 0 {
        return Err(invalid_ordinal());
    }
    let pointer = CurrentPointer {
        generation: p.generation,
        version_id: p.version_id.to_string(),
        delete_marker: p.delete_marker,
        next_ordinal: p.ordinal.checked_add(1).ok_or_else(invalid_ordinal)?,
        size: p.size,
        etag: p.etag.to_string(),
        last_modified_ms: p.now_ms,
    };
    write(tx, &keys::object_current(bucket.id, key), &pointer)?;
    if bucket.versioning == Versioning::Enabled {
        let version_key = if let Some(c) = current.filter(|c| c.version_id == NULL_VERSION_ID) {
            preserve_null(tx, bucket.id, key, c).await?;
            keys::version(bucket.id, key, p.ordinal)
        } else {
            checked_version_key(tx, bucket.id, key, p.ordinal).await?
        };
        let record = VersionRecord {
            generation: p.generation,
            version_id: pointer.version_id,
            delete_marker: p.delete_marker,
            committed_ms: p.now_ms,
            size: p.size,
            etag: pointer.etag,
        };
        write(tx, &version_key, &record)?;
        return Ok(None);
    }
    // A damaged pointer or null history row naming the generation being
    // published must not queue the new current version for GC.
    let publishing = (!p.delete_marker).then_some(p.generation);
    if current.is_some_and(|c| !c.delete_marker && Some(c.generation) == publishing) {
        return Err(shared_generation());
    }
    let mut retired = retire_displaced(tx, bucket.id, key, current, p.now_ms).await?;
    if bucket.versioning == Versioning::Suspended
        && let Some((ordinal, v)) = suspended_null(tx, bucket.id, key, p.ordinal, retired).await?
    {
        if let Some(c) = current.filter(|c| c.version_id == NULL_VERSION_ID) {
            pointer_identity_in(c, Some(&(ordinal, v)))?;
        } else if !v.delete_marker {
            if current.is_some_and(|c| c.generation == v.generation)
                || Some(v.generation) == publishing
            {
                return Err(shared_generation());
            }
            retire_object(tx, bucket.id, key, &v.generation, p.now_ms).await?;
            retired = Some(v.generation);
        }
        tx.clear(&keys::version(bucket.id, key, ordinal));
    }
    Ok(retired)
}

/// Retire the generation behind `current` if nothing else references it: a
/// `null` version is referenced only by the pointer, while a real version ID
/// is also referenced by its version record and must stay.
async fn retire_displaced<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    current: Option<&CurrentPointer>,
    now_ms: u64,
) -> Result<Option<GenId>> {
    let Some(c) = current else {
        return Ok(None);
    };
    if c.delete_marker || c.version_id != NULL_VERSION_ID {
        return Ok(None);
    }
    retire_object(tx, bucket_id, key, &c.generation, now_ms).await?;
    Ok(Some(c.generation))
}

// A damaged pointer or history row must not enqueue a different object's
// generation for GC. Use the header read for the retirement itself.
async fn retire_object<X: Txn>(
    tx: &mut X,
    bucket_id: u64,
    key: &str,
    generation: &GenId,
    now_ms: u64,
) -> Result<()> {
    let header = generation_header(tx, generation).await?;
    check_root_owner(bucket_id, key, &header)?;
    retire(tx, generation, header, now_ms)
}

/// Mark a generation retiring (idempotent: an already retiring generation
/// keeps its original `since_ms` and queue entry).
pub(crate) fn retire<X: Txn>(
    tx: &mut X,
    generation: &GenId,
    header: GenerationHeader,
    now_ms: u64,
) -> Result<()> {
    if matches!(header.state, GenState::Retiring { .. }) {
        return Ok(());
    }
    if let GenState::Pending { lease_until_ms } = header.state {
        tx.clear(&keys::pending(lease_until_ms, generation));
    }
    let retiring = GenerationHeader {
        state: GenState::Retiring { since_ms: now_ms },
        ..header
    };
    write(tx, &keys::gen_header(generation), &retiring)?;
    // The entry carries the generation's logical bytes, so that the backlog
    // can be measured in bytes (Phase 3.6). A multipart root holds no
    // chunks of its own: its parts carry theirs when the root retires them.
    // Entries written before carry nothing (counted as unknown).
    let bytes = if matches!(retiring.kind, crate::records::GenKind::MultipartRoot { .. }) {
        0
    } else {
        retiring.size
    };
    tx.set(&keys::retired(now_ms, generation), &bytes.to_le_bytes());
    Ok(())
}

/// What [`switch_placement_fenced`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Switch {
    /// The record now names the target.
    Switched,
    /// The record, the generation, the intent or the target changed.
    Refused,
    /// The tiering policy that decided the move changed or was disabled.
    PolicyChanged,
}

/// Switch the durable placement of chunk `index` of `generation` to
/// `new_record`, only if the generation is committed and the record still
/// has `expected` as its placement (RFC-006 §5.8 step 4). Returns whether
/// the switch happened.
///
/// # Errors
///
/// Backend errors.
pub async fn switch_placement<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    expected: &crate::records::DurablePlacement,
    new_record: &ChunkRecord,
    attempt: &GenId,
) -> Result<bool> {
    Ok(switch_placement_fenced(
        store, generation, index, expected, new_record, attempt, None,
    )
    .await?
        == Switch::Switched)
}

/// [`switch_placement`], refused as [`Switch::PolicyChanged`] when
/// `policy_generation` is given and the tiering record is disabled or at
/// another generation (a move a tiering pass started, ADR-0035 §10.1).
///
/// # Errors
///
/// Backend errors.
pub async fn switch_placement_fenced<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    expected: &crate::records::DurablePlacement,
    new_record: &ChunkRecord,
    attempt: &GenId,
    policy_generation: Option<u64>,
) -> Result<Switch> {
    switch_placement_checked(
        store,
        generation,
        index,
        expected,
        new_record,
        attempt,
        policy_generation,
        None,
    )
    .await
}

/// Like [`switch_placement_fenced`], also comparing the group used for
/// read-back when supplied. The shard order must match even if a broken
/// membership update failed to advance the epoch.
///
/// # Errors
///
/// Backend or codec errors.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn switch_placement_checked<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    expected: &crate::records::DurablePlacement,
    new_record: &ChunkRecord,
    attempt: &GenId,
    policy_generation: Option<u64>,
    verified: Option<&crate::records::GroupRecord>,
) -> Result<Switch> {
    transact(
        store,
        (
            *generation,
            index,
            *expected,
            new_record,
            *attempt,
            policy_generation,
            verified,
        ),
        |tx, env| {
            Box::pin(async move {
                let (generation, index, expected, new_record, attempt, policy_generation, verified) = *env;
                // A move a tiering pass started switches only under the
                // policy that decided it (ADR-0035 §10.1).
                if let Some(g) = policy_generation {
                    let t: Option<crate::ops::tiering::TieringRecord> =
                        read(tx, &keys::tiering()).await?;
                    if t.is_none_or(|t| !t.enabled || t.generation != g) {
                        return Ok(Switch::PolicyChanged);
                    }
                }
                // Only the migration holding the chunk's intent switches,
                // and the intent goes with the switch (the target is then
                // referenced by the record itself).
                let intent: Option<MigrationIntent> =
                    read(tx, &keys::migration(&new_record.chunk_id)).await?;
                if intent.is_none_or(|i| {
                    i.attempt != attempt || i.target_group != new_record.placement.group_id
                }) {
                    return Ok(Switch::Refused);
                }
                let header = match generation_header(tx, &generation).await {
                    Ok(h) => h,
                    Err(MetaError::NoSuchGeneration) => return Ok(Switch::Refused),
                    Err(e) => return Err(e),
                };
                if header.state != GenState::Committed {
                    return Ok(Switch::Refused);
                }
                let Some(current) =
                    read::<ChunkRecord, _>(tx, &keys::gen_chunk(&generation, index)).await?
                else {
                    return Ok(Switch::Refused);
                };
                if current.placement != expected
                    || current.chunk_id != arca_lake_common::chunk_id(&generation, index)
                    || current.chunk_id != new_record.chunk_id
                    || current.offset != new_record.offset
                    || current.len != new_record.len
                    || current.crc32c != new_record.crc32c
                {
                    return Ok(Switch::Refused);
                }
                // The target as the copy wrote it (Phase 3.8 review): a
                // membership change since (repair, replacement) bumped its
                // epoch, and the members that hold the copy may no longer
                // be the group's; the copy is abandoned and retried.
                let target: Option<crate::records::GroupRecord> =
                    read(tx, &keys::group(new_record.placement.group_id)).await?;
                if target.is_none_or(|g| {
                    g.id != new_record.placement.group_id
                        || verified.is_some_and(|written| written != &g)
                        || g.is_cache()
                        || g.scheme != new_record.scheme
                        || g.data_shards != new_record.data_shards
                        || g.parity_shards != new_record.parity_shards
                        || g.epoch != new_record.placement.epoch
                        || g.state != crate::records::GroupState::Active
                }) {
                    return Ok(Switch::Refused);
                }
                write(tx, &keys::gen_chunk(&generation, index), new_record)?;
                tx.clear(&keys::migration(&new_record.chunk_id));
                Ok(Switch::Switched)
            })
        },
    )
    .await
}

/// A tier migration in flight for one chunk (Phase 3.5 audit CON-1,
/// CON-2): written before any target shard, it makes reconciliation keep
/// the target's shards and lets one migration of the chunk run at a time.
/// It goes with the switch, or after the target was cleaned up; one older
/// than [`MIGRATION_INTENT_TTL_MS`] can be taken over and is removed by
/// [`expire_migrations`] (its migration can no longer switch).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationIntent {
    /// Group the chunk is being copied to.
    pub target_group: u64,
    /// The migration attempt (random).
    pub attempt: GenId,
    /// When it was taken.
    pub since_ms: u64,
}

impl crate::records::Record for MigrationIntent {}

/// Age after which a migration intent is stale.
pub const MIGRATION_INTENT_TTL_MS: u64 = 3_600_000;

/// Result of checking a migration plan and claiming its target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationStart {
    /// The source is current and this attempt owns the intent.
    Acquired,
    /// A different attempt holds the intent.
    InFlight,
    /// The source is no longer committed at the recorded placement.
    Stale,
}

/// Claim an intent only while the complete source record is current.
/// A late planner must never write or clean up a previously published
/// target. The source reads conflict with a concurrent switch.
///
/// # Errors
///
/// Backend or codec errors.
pub async fn begin_migration_from<S: KvStore>(
    store: &S,
    generation: &GenId,
    index: u32,
    source: &ChunkRecord,
    intent: MigrationIntent,
) -> Result<MigrationStart> {
    let id = arca_lake_common::chunk_id(generation, index);
    if source.chunk_id != id || source.placement.group_id == intent.target_group {
        return Ok(MigrationStart::Stale);
    }
    transact(store, (*generation, index, source, intent), |tx, env| {
        Box::pin(async move {
            let (generation, index, source, intent) = *env;
            let header: Option<GenerationHeader> = read(tx, &keys::gen_header(&generation)).await?;
            if !matches!(header.map(|h| h.state), Some(GenState::Committed)) {
                return Ok(MigrationStart::Stale);
            }
            let current: Option<ChunkRecord> =
                read(tx, &keys::gen_chunk(&generation, index)).await?;
            if current.as_ref() != Some(source) {
                return Ok(MigrationStart::Stale);
            }
            Ok(if claim_intent(tx, &source.chunk_id, intent).await? {
                MigrationStart::Acquired
            } else {
                MigrationStart::InFlight
            })
        })
    })
    .await
}

async fn claim_intent<X: Txn>(tx: &mut X, id: &[u8; 16], intent: MigrationIntent) -> Result<bool> {
    let key = keys::migration(id);
    let held: Option<MigrationIntent> = read(tx, &key).await?;
    if held.is_some_and(|i| {
        i.attempt != intent.attempt
            && intent.since_ms < i.since_ms.saturating_add(MIGRATION_INTENT_TTL_MS)
    }) {
        return Ok(false);
    }
    write(tx, &key, &intent)?;
    Ok(true)
}

/// Take the migration intent of `chunk_id` for `attempt`; `false` when
/// another live migration holds it. This does not validate the source;
/// use [`begin_migration_from`] before writing shards.
///
/// # Errors
///
/// Backend errors.
pub async fn begin_migration<S: KvStore>(
    store: &S,
    chunk_id: &[u8; 16],
    target_group: u64,
    attempt: &GenId,
    now_ms: u64,
) -> Result<bool> {
    let intent = MigrationIntent {
        target_group,
        attempt: *attempt,
        since_ms: now_ms,
    };
    transact(store, (*chunk_id, intent), |tx, (id, intent)| {
        Box::pin(claim_intent(tx, id, *intent))
    })
    .await
}

/// Whether `attempt` still holds the migration intent of `chunk_id`.
///
/// # Errors
///
/// Backend errors.
pub async fn holds_migration<S: KvStore>(
    store: &S,
    chunk_id: &[u8; 16],
    attempt: &GenId,
) -> Result<bool> {
    transact(store, (*chunk_id, *attempt), |tx, env| {
        Box::pin(async move {
            let (chunk_id, attempt) = *env;
            let held: Option<MigrationIntent> = read(tx, &keys::migration(&chunk_id)).await?;
            Ok(held.is_some_and(|i| i.attempt == attempt))
        })
    })
    .await
}

/// Whether `attempt` holds the migration intent of `chunk_id` with at
/// least `margin_ms` left before another migration could take it over
/// (Phase 3.8 review: an attempt whose intent expired must not delete the
/// target records, which a successor that took the intent over may have
/// committed; the margin keeps the takeover out of the time between this
/// check and the deletes).
///
/// # Errors
///
/// Backend errors.
pub async fn holds_migration_fresh<S: KvStore>(
    store: &S,
    chunk_id: &[u8; 16],
    attempt: &GenId,
    now_ms: u64,
    margin_ms: u64,
) -> Result<bool> {
    transact(store, (*chunk_id, *attempt), |tx, env| {
        Box::pin(async move {
            let (chunk_id, attempt) = *env;
            let held: Option<MigrationIntent> = read(tx, &keys::migration(&chunk_id)).await?;
            Ok(held.is_some_and(|i| {
                i.attempt == attempt
                    && now_ms.saturating_sub(i.since_ms)
                        < MIGRATION_INTENT_TTL_MS.saturating_sub(margin_ms)
            }))
        })
    })
    .await
}

/// Drop the migration intent of `chunk_id` if `attempt` holds it (after
/// the target was cleaned up).
///
/// # Errors
///
/// Backend errors.
pub async fn end_migration<S: KvStore>(
    store: &S,
    chunk_id: &[u8; 16],
    attempt: &GenId,
) -> Result<()> {
    transact(store, (*chunk_id, *attempt), |tx, env| {
        Box::pin(async move {
            let (chunk_id, attempt) = *env;
            let held: Option<MigrationIntent> = read(tx, &keys::migration(&chunk_id)).await?;
            if held.is_some_and(|i| i.attempt == attempt) {
                tx.clear(&keys::migration(&chunk_id));
            }
            Ok(())
        })
    })
    .await
}

/// Remove migration intents older than [`MIGRATION_INTENT_TTL_MS`] (a
/// migration that crashed): reconciliation then reclaims their targets.
/// Returns how many were removed.
///
/// # Errors
///
/// Backend errors.
pub async fn expire_migrations<S: KvStore>(store: &S, now_ms: u64) -> Result<usize> {
    // Bounded pages over the whole range (Phase 3.5 audit OPS-3: one page
    // of young intents hid every later stale one).
    const PAGE: usize = 1000;
    let full = keys::migrations_range();
    let mut begin = full.begin.clone();
    let mut removed = 0;
    loop {
        let range = crate::kv::KeyRange::new(begin.clone(), full.end.clone());
        let (n, last, more) = transact(store, (range, now_ms), |tx, env| {
            Box::pin(async move {
                let (range, now_ms) = env;
                let entries = tx.get_range(range, PAGE, false).await?;
                let more = entries.len() == PAGE;
                let mut n = 0;
                for (k, v) in &entries {
                    let i: MigrationIntent = crate::records::decode(v)?;
                    if *now_ms >= i.since_ms.saturating_add(MIGRATION_INTENT_TTL_MS) {
                        tx.clear(k);
                        n += 1;
                    }
                }
                Ok((n, entries.last().map(|(k, _)| k.clone()), more))
            })
        })
        .await?;
        removed += n;
        match last {
            Some(mut k) if more => {
                k.push(0);
                begin = k;
            }
            _ => return Ok(removed),
        }
    }
}

/// Access record of a generation for automatic tiering (RFC-006 §5.8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct AccessRecord {
    /// Last read, Unix milliseconds.
    pub last_ms: u64,
    /// Reads counted since the record was created or reset.
    pub count: u64,
}

impl crate::records::Record for AccessRecord {}

/// Record a read of `generation` (callers coalesce; one write per call).
///
/// # Errors
///
/// Backend errors.
pub async fn record_access<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
    reads: u64,
) -> Result<()> {
    transact(store, (*generation, now_ms, reads), |tx, env| {
        Box::pin(async move {
            let (generation, now_ms, reads) = *env;
            let mut rec: AccessRecord = read(tx, &keys::access(&generation))
                .await?
                .unwrap_or_default();
            rec.last_ms = rec.last_ms.max(now_ms);
            rec.count = rec.count.saturating_add(reads);
            write(tx, &keys::access(&generation), &rec)
        })
    })
    .await
}

/// One generation's reads to add to its access record (ADR-0034).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccessUpdate {
    /// The generation read.
    pub generation: GenId,
    /// Latest read time, Unix milliseconds.
    pub last_ms: u64,
    /// Reads to add.
    pub reads: u64,
    /// Time of the oldest of these reads (the age bound).
    pub oldest_ms: u64,
}

/// What [`record_accesses`] did with one update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessWrite {
    /// Written (`last_ms = max`, `count += reads`).
    Written,
    /// Not written: the generation is gone (GC finished it).
    Finished,
    /// Not written: its oldest read is older than the age bound at the
    /// attempt that committed.
    Stale,
    /// Not written: its latest read is before the tiering record's
    /// promotion cutoff (ADR-0035 §10.4).
    BeforeCutoff,
}

/// Add many generations' reads to their access records in one transaction
/// (ADR-0034): for each, the generation's header and its record are read
/// together, and nothing is written for a generation whose header is gone
/// (no record for a generation GC finished: its `finish` clears the record
/// with the header, and conflicts with this read). An update whose oldest
/// read is more than `max_age_ms` older than `now()` at the attempt
/// (`0`: no bound) is left out, so that no read is written long after it
/// happened. Returns what was done with each update, in order.
///
/// Not idempotent (it adds): callers must not retry after an unknown
/// commit outcome.
///
/// # Errors
///
/// Backend and codec errors (the whole batch).
pub async fn record_accesses<S: KvStore>(
    store: &S,
    updates: &[AccessUpdate],
    max_age_ms: u64,
    now: impl Fn() -> u64 + Send + Sync,
) -> Result<Vec<AccessWrite>> {
    transact(store, (updates, max_age_ms, &now), |tx, env| {
        Box::pin(async move {
            let (updates, max_age_ms, now) = *env;
            let at = now();
            // The promotion cutoff of the tiering record, read here (ADR-0035
            // §10.4: no gateway's stale copy decides it): an entry whose latest
            // read is before it is dropped, and a record last read before it
            // has its count replaced, not added to, so that counts from before
            // tiering was last enabled never promote.
            let cutoff = read::<crate::ops::tiering::TieringRecord, _>(tx, &keys::tiering())
                .await?
                .map_or(0, |t| t.promotion_from_ms);
            let fresh: Vec<&AccessUpdate> = updates
                .iter()
                .filter(|u| max_age_ms == 0 || at.saturating_sub(u.oldest_ms) <= max_age_ms)
                .collect();
            let mut want = Vec::with_capacity(fresh.len() * 2);
            for u in &fresh {
                want.push(keys::gen_header(&u.generation));
                want.push(keys::access(&u.generation));
            }
            let got = tx.get_many(&want).await?;
            let mut out = Vec::with_capacity(updates.len());
            let mut fresh_at = 0usize;
            for u in updates {
                if max_age_ms != 0 && at.saturating_sub(u.oldest_ms) > max_age_ms {
                    out.push(AccessWrite::Stale);
                    continue;
                }
                let (header, record) = (&got[2 * fresh_at], &got[2 * fresh_at + 1]);
                fresh_at += 1;
                if header.is_none() {
                    out.push(AccessWrite::Finished);
                    continue;
                }
                if u.last_ms < cutoff {
                    out.push(AccessWrite::BeforeCutoff);
                    continue;
                }
                let mut rec: AccessRecord = match record {
                    Some(v) => crate::records::decode(v)?,
                    None => AccessRecord::default(),
                };
                if rec.last_ms < cutoff {
                    rec.count = 0;
                }
                rec.last_ms = rec.last_ms.max(u.last_ms);
                rec.count = rec.count.saturating_add(u.reads);
                write(tx, &keys::access(&u.generation), &rec)?;
                out.push(AccessWrite::Written);
            }
            Ok(out)
        })
    })
    .await
}

/// The access record of a generation.
///
/// # Errors
///
/// Backend errors.
pub async fn access_of<S: KvStore>(store: &S, generation: &GenId) -> Result<Option<AccessRecord>> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move { read(tx, &keys::access(generation)).await })
    })
    .await
}

/// Reset the access count of a generation (after a tiering decision);
/// nothing for a generation that is gone (ADR-0034: a reset must not
/// recreate the record of a generation GC finished).
///
/// # Errors
///
/// Backend errors.
pub async fn reset_access<S: KvStore>(store: &S, generation: &GenId, now_ms: u64) -> Result<()> {
    reset_access_fenced(store, generation, now_ms, None)
        .await
        .map(|_| ())
}

/// [`reset_access`] by a tiering pass decided under the tiering record's
/// `policy_generation` (ADR-0035 §10.1): nothing is reset, and `false`
/// returned, when the record moved on or tiering was disabled (the reads
/// recorded since must not be erased by a pass of an earlier policy).
///
/// # Errors
///
/// Backend errors.
pub async fn reset_access_fenced<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
    policy_generation: Option<u64>,
) -> Result<bool> {
    transact(
        store,
        (*generation, now_ms, policy_generation),
        |tx, env| {
            Box::pin(async move {
                let (generation, now_ms, policy_generation) = *env;
                if let Some(g) = policy_generation {
                    let t: Option<crate::ops::tiering::TieringRecord> =
                        read(tx, &keys::tiering()).await?;
                    if t.is_none_or(|t| !t.enabled || t.generation != g) {
                        return Ok(false);
                    }
                }
                if tx.get(&keys::gen_header(&generation)).await?.is_none() {
                    return Ok(true);
                }
                write(
                    tx,
                    &keys::access(&generation),
                    &AccessRecord {
                        last_ms: now_ms,
                        count: 0,
                    },
                )?;
                Ok(true)
            })
        },
    )
    .await
}

/// What [`reset_access_seen`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessReset {
    /// The record was reset.
    Reset,
    /// Nothing written: a chunk of the generation is not placed in one of
    /// the accepted groups, or the generation is gone.
    Unfinished,
    /// Nothing written: the tiering record moved on or tiering was
    /// disabled (ADR-0035 §10.1).
    PolicyChanged,
}

/// Reset a generation's access record after a tiering move, consuming
/// only the `seen` reads the pass decided on (R-118, ADR-0040), and only
/// while every chunk of the generation is placed in one of `arrived` (the
/// groups of the move's target tier, or past it), checked in the same
/// transaction. Reads recorded since the pass read the record are kept:
/// the count becomes `count - seen` and `last_ms` the later of `now_ms`
/// and the record's; a count last read before the tiering record's
/// promotion cutoff counts as 0, as the flush treats it (ADR-0035 §10.4).
/// Fenced by `policy_generation` as [`reset_access_fenced`].
///
/// # Errors
///
/// Backend and codec errors.
pub async fn reset_access_seen<S: KvStore>(
    store: &S,
    generation: &GenId,
    now_ms: u64,
    policy_generation: Option<u64>,
    seen: u64,
    arrived: &[u64],
) -> Result<AccessReset> {
    transact(
        store,
        (*generation, now_ms, policy_generation, seen, arrived),
        |tx, env| {
            Box::pin(async move {
                let (generation, now_ms, policy_generation, seen, arrived) = *env;
                let t: Option<crate::ops::tiering::TieringRecord> =
                    read(tx, &keys::tiering()).await?;
                if let Some(g) = policy_generation
                    && t.as_ref().is_none_or(|t| !t.enabled || t.generation != g)
                {
                    return Ok(AccessReset::PolicyChanged);
                }
                let cutoff = t.map_or(0, |t| t.promotion_from_ms);
                if tx.get(&keys::gen_header(&generation)).await?.is_none() {
                    return Ok(AccessReset::Unfinished);
                }
                let chunks = tx
                    .get_range(&keys::gen_chunks_range(&generation), usize::MAX, false)
                    .await?;
                if chunks.is_empty() {
                    return Ok(AccessReset::Unfinished);
                }
                for (_, v) in &chunks {
                    let r: ChunkRecord = crate::records::decode(v)?;
                    if !arrived.contains(&r.placement.group_id) {
                        return Ok(AccessReset::Unfinished);
                    }
                }
                let current: AccessRecord = read(tx, &keys::access(&generation))
                    .await?
                    .unwrap_or_default();
                let count = if current.last_ms < cutoff {
                    0
                } else {
                    current.count
                };
                write(
                    tx,
                    &keys::access(&generation),
                    &AccessRecord {
                        last_ms: now_ms.max(current.last_ms),
                        count: count.saturating_sub(seen),
                    },
                )?;
                Ok(AccessReset::Reset)
            })
        },
    )
    .await
}

/// Generations in ID order after `after`, with their headers, at most
/// `limit` (one transaction; jumps over each generation's subspace).
///
/// # Errors
///
/// Backend errors.
pub async fn list_generations<S: KvStore>(
    store: &S,
    after: Option<GenId>,
    limit: usize,
) -> Result<Vec<(GenId, GenerationHeader)>> {
    transact(store, (after, limit), |tx, env| {
        Box::pin(async move {
            let (after, limit) = *env;
            let full = keys::all_generations_range();
            let mut begin = match after {
                Some(g) => keys::gen_range(&g).end,
                None => full.begin.clone(),
            };
            let mut out = Vec::new();
            while out.len() < limit && begin < full.end {
                let first = tx
                    .get_range(
                        &crate::kv::KeyRange::new(begin.clone(), full.end.clone()),
                        1,
                        false,
                    )
                    .await?;
                let Some((k, _)) = first.into_iter().next() else {
                    break;
                };
                let Some(generation) = keys::gen_from_gen_key(&k) else {
                    break;
                };
                if let Some(h) =
                    read::<GenerationHeader, _>(tx, &keys::gen_header(&generation)).await?
                {
                    out.push((generation, h));
                }
                begin = keys::gen_range(&generation).end;
            }
            Ok(out)
        })
    })
    .await
}

/// Chunk records of a generation by ID (any state), in index order.
///
/// # Errors
///
/// Backend errors.
pub async fn read_manifest_of<S: KvStore>(
    store: &S,
    generation: &GenId,
) -> Result<Option<Vec<(u32, ChunkRecord)>>> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move {
            if tx.get(&keys::gen_header(generation)).await?.is_none() {
                return Ok(None);
            }
            let mut out = Vec::new();
            for (k, v) in tx
                .get_range(&keys::gen_chunks_range(generation), usize::MAX, false)
                .await?
            {
                let index = keys::chunk_index_from(&k)
                    .ok_or_else(|| MetaError::Codec("unexpected key in chunk range".into()))?;
                out.push((index, crate::records::decode::<ChunkRecord>(&v)?));
            }
            Ok(Some(out))
        })
    })
    .await
}

/// Where a generation sits in its key's history (R-54).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Located {
    /// The object version's generation: the generation itself, or for a
    /// multipart part the root that references it.
    pub root: GenId,
    /// S3 version id (`null` for an unversioned key), when a version of
    /// the key references the root.
    pub version_id: Option<String>,
    /// Whether that version is the current one.
    pub is_current: bool,
    /// Part number, when the generation is a multipart part.
    pub part_number: Option<u32>,
}

/// Find which version of its key a generation belongs to. Reads only the
/// key's current pointer and version records (and, for a part, their
/// generation headers): the cost is bounded by the versions of one key,
/// never a scan of the bucket.
///
/// # Errors
///
/// Backend or codec errors; `Ok(None)` when the header is gone.
pub async fn locate_generation<S: KvStore>(
    store: &S,
    generation: &GenId,
) -> Result<Option<Located>> {
    transact(store, *generation, |tx, generation| {
        Box::pin(async move {
            let header: Option<GenerationHeader> = read(tx, &keys::gen_header(generation)).await?;
            let Some(header) = header else {
                return Ok(None);
            };
            let (part_upload, part_number) = match header.kind {
                GenKind::Part {
                    upload_id,
                    part_number,
                } => (Some(upload_id), Some(part_number)),
                _ => (None, None),
            };
            // Candidate versions: the current pointer first, then the
            // version records newest first.
            let mut candidates: Vec<(GenId, String, bool)> = Vec::new();
            if let Some(p) = current_pointer(tx, header.bucket_id, &header.key).await?
                && !p.delete_marker
            {
                candidates.push((p.generation, p.version_id.clone(), true));
            }
            visit_versions(tx, header.bucket_id, &header.key, |_, r| {
                if !r.delete_marker && !candidates.iter().any(|c| c.0 == r.generation) {
                    candidates.push((r.generation, r.version_id, false));
                }
            })
            .await?;
            for (g, version_id, is_current) in candidates {
                let matches = match part_upload {
                    None => g == *generation,
                    Some(upload) => {
                        let h: Option<GenerationHeader> = read(tx, &keys::gen_header(&g)).await?;
                        h.is_some_and(|h| {
                            matches!(
                                h.kind,
                                GenKind::MultipartRoot { upload_id, .. } if upload_id == upload
                            )
                        })
                    }
                };
                if matches {
                    return Ok(Some(Located {
                        root: g,
                        version_id: Some(version_id),
                        is_current,
                        part_number,
                    }));
                }
            }
            Ok(Some(Located {
                root: *generation,
                version_id: None,
                is_current: false,
                part_number,
            }))
        })
    })
    .await
}
