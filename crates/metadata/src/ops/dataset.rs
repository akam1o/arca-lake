//! Read-only, version-bound metadata for dataset estimates (RFC-016).
//! Each page is a separate transaction, never a snapshot across entries.

use super::bucket_by_name;
use crate::error::Result;
use crate::kv::{Key, KeyRange, Value};
use crate::records::{
    BucketRecord, CachePlacement, ChunkRecord, GenId, GenKind, GenState, GenerationHeader,
    GroupRecord, PartRef, VersionRecord, decode,
};
use crate::{KvStore, MetaError, Txn, keys, transact};

const PAGE: u32 = 64;

/// The schema, incarnation and topology observed at one planning boundary.
#[derive(Debug, PartialEq, Eq)]
pub struct Context {
    /// Current schema.
    pub schema: u64,
    /// Schema used for new writes.
    pub schema_write: u64,
    incarnation: [u8; 16],
    map_version: u64,
}

impl Context {
    /// Whether the metadata still belongs to the backend's startup incarnation.
    #[must_use]
    pub fn same_incarnation(&self, incarnation: [u8; 16]) -> bool {
        self.incarnation == incarnation
    }

    /// Only placement advanced. Never retry across a restore, schema
    /// transition or a regressing map version.
    #[must_use]
    pub fn only_map_advanced(&self, next: &Self) -> bool {
        self.incarnation == next.incarnation
            && self.schema == next.schema
            && self.schema_write == next.schema_write
            && self.map_version < next.map_version
    }
}

/// Read only global metadata, without the startup gate's bucket and
/// generation probes. Each boundary has a single transaction read version.
///
/// # Errors
///
/// Backend errors, missing initialization, unreadable phase or corrupt records.
pub async fn context<S: KvStore>(store: &S) -> Result<Context> {
    fn number(bytes: &[u8]) -> Result<u64> {
        Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| {
            MetaError::Codec("invalid dataset context counter".into())
        })?))
    }
    transact(store, (), |tx, ()| {
        Box::pin(async move {
            let values = tx
                .get_many(&[
                    keys::schema_version(),
                    keys::schema_write(),
                    keys::cluster_state(),
                    keys::map_version(),
                ])
                .await?;
            let [Some(schema), Some(write), Some(state), map] = values.as_slice() else {
                return Err(MetaError::Codec("uninitialized metadata".into()));
            };
            let cluster = decode::<crate::records::ClusterStateRecord>(state)?;
            if !cluster.state.admits_client_reads() {
                return Err(MetaError::InvalidArgument("cluster not readable".into()));
            }
            Ok(Context {
                schema: number(schema)?,
                schema_write: number(write)?,
                incarnation: cluster.incarnation,
                map_version: map.as_deref().map(number).transpose()?.unwrap_or(0),
            })
        })
    })
    .await
}

/// Advance by the last returned key, not by a numeric part or version
/// ordinal: both ranges may contain gaps.
async fn next_page<S: KvStore>(
    store: &S,
    range: &mut KeyRange,
    must_be_empty: &[KeyRange],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let rows = transact(store, (&*range, must_be_empty), |tx, &(range, empty)| {
        Box::pin(async move {
            if !empty.is_empty() && tx.get_first_many(empty).await?.iter().any(Option::is_some) {
                return Err(invalid());
            }
            Ok(tx.get_range(range, PAGE as usize, false).await?)
        })
    })
    .await?;
    advance(range, &rows);
    Ok(rows)
}

fn advance(range: &mut KeyRange, rows: &[(Vec<u8>, Vec<u8>)]) {
    if let Some((key, _)) = rows.last() {
        range.begin.clone_from(key);
        range.begin.push(0);
    }
}

/// A non-null version record, not a current-key alias. The record key
/// includes the bucket ID, object key and immutable version ordinal.
#[derive(Debug)]
pub struct Retained {
    bucket_id: u64,
    pub(super) binding_keys: [Key; 2],
    record: VersionRecord,
    // Exact bytes already decoded at resolution. Keep only small buffers.
    record_bytes: Vec<u8>,
    header: GenerationHeader,
}

/// Final read-back observation for one retained input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readback {
    /// The last copy, group and version binding still match.
    Confirmed,
    /// The copy or its membership changed during the read.
    TargetChanged,
    /// The named version no longer belongs to the same bucket.
    VersionGone,
    /// A different incarnation or a phase that no longer permits this pass.
    ClusterChanged,
}

/// A copy read from storage, possibly belonging to a multipart part.
pub struct VerifiedCopy<'a> {
    /// Chunk owner, not necessarily the root version's generation.
    pub generation: &'a GenId,
    /// Chunk index within its owner.
    pub index: u32,
    /// Placement used for read-back.
    pub copy: &'a CachePlacement,
    /// Membership used for read-back.
    pub group: &'a GroupRecord,
}

impl VerifiedCopy<'_> {
    /// Confirm this read-back and look up the next target at one read
    /// version. The next owner may be a different multipart generation.
    /// `None` means the current copy or group changed. A confirmed copy
    /// can be followed by a missing placement. Refresh a stale map and
    /// reread the placement before addressing members.
    ///
    /// # Errors
    ///
    /// Backend, incomplete response or decoding error.
    pub async fn confirm_and_next<S: KvStore>(
        &self,
        store: &S,
        generation: &GenId,
        index: u32,
    ) -> Result<Option<(Option<CachePlacement>, u64)>> {
        let reads = [
            keys::cache_placement(self.generation, self.index),
            keys::group(self.copy.group_id),
            keys::cache_placement(generation, index),
            keys::map_version(),
        ];
        transact(store, (self, reads), |tx, (current, reads)| {
            Box::pin(async move {
                let values = tx.get_many(reads).await?;
                if values.len() != reads.len() {
                    return Err(MetaError::Codec("incomplete read-back transition".into()));
                }
                if !super::cache::matches_verified(&values[..2], current.copy, current.group)? {
                    return Ok(None);
                }
                super::cache::decode_with_map_version(&values[2..]).map(Some)
            })
        })
        .await
    }
}

impl Retained {
    /// Exact object identity observed during resolution.
    #[must_use]
    pub fn version(&self) -> &VersionRecord {
        &self.record
    }

    /// Chunk budget for an ordinary object, before validation. Multipart
    /// counts live on individual parts and require traversal. This hint
    /// never substitutes for checking the records and final binding.
    #[must_use]
    pub fn declared_chunks(&self) -> Option<usize> {
        matches!(self.header.kind, GenKind::Object).then_some(self.header.chunk_count as usize)
    }

    /// Check that the named bucket still owns this exact version, even
    /// if a newer version has since become current.
    ///
    /// # Errors
    ///
    /// Missing bucket, backend or decoding errors.
    pub async fn still_present<S: KvStore>(&self, store: &S) -> Result<bool> {
        transact(store, self, |tx, bound| {
            Box::pin(async move {
                // Both keys are fixed at resolution. Issue the reads together,
                // but never interpret an old bucket's record after name reuse.
                let values = tx.get_many(&bound.binding_keys).await?;
                // Preserve the public planner's missing-bucket error.
                if matches!(values.as_slice(), [None, _]) {
                    return Err(MetaError::NoSuchBucket);
                }
                bound.matches_binding(&values)
            })
        })
        .await
    }

    pub(super) fn matches_binding(&self, values: &[Option<Vec<u8>>]) -> Result<bool> {
        let [bucket, version] = values else {
            return Err(MetaError::Codec("incomplete dataset binding".into()));
        };
        // For an already bound staging operation, bucket deletion and
        // replacement both invalidate the original version, including
        // at publication where a normal rejection permits shard cleanup.
        let Some(raw) = bucket else {
            return Ok(false);
        };
        let bucket = decode::<BucketRecord>(raw)?;
        if bucket.id != self.bucket_id {
            return Ok(false);
        }
        // Compare the freshly read version, never a hash or the pointer.
        // A schema rewrite can preserve the logical record.
        if !self.record_bytes.is_empty() && version.as_ref() == Some(&self.record_bytes) {
            return Ok(true);
        }
        Ok(version
            .as_deref()
            .map(decode::<VersionRecord>)
            .transpose()?
            .as_ref()
            == Some(&self.record))
    }

    /// Check the cluster, last verified chunk and root binding at one read
    /// version. Pass `None` for an empty input or to diagnose a failed
    /// placement check. Without a copy this confirms only the cluster
    /// and root binding, never a nonempty input's cache residency.
    ///
    /// # Errors
    ///
    /// Backend or decoding errors. A missing bucket loses the binding.
    pub async fn confirm_readback<S: KvStore>(
        &self,
        store: &S,
        incarnation: [u8; 16],
        require_active: bool,
        last: Option<VerifiedCopy<'_>>,
    ) -> Result<Readback> {
        let mut reads = vec![
            keys::cluster_state(),
            self.binding_keys[0].clone(),
            self.binding_keys[1].clone(),
        ];
        if let Some(last) = &last {
            reads.push(keys::cache_placement(last.generation, last.index));
            reads.push(keys::group(last.copy.group_id));
        }
        transact(store, (self, reads, last), move |tx, env| {
            Box::pin(async move {
                let (bound, reads, last) = env;
                let values = tx.get_many(reads).await?;
                if values.len() != reads.len() {
                    return Err(MetaError::Codec("incomplete dataset readback".into()));
                }
                let Some(raw) = &values[0] else {
                    return Ok(Readback::ClusterChanged);
                };
                let state = decode::<crate::records::ClusterStateRecord>(raw)?;
                if state.incarnation != incarnation
                    || !state.state.admits_client_reads()
                    || (require_active && state.state != crate::records::ClusterPhase::Active)
                {
                    return Ok(Readback::ClusterChanged);
                }
                // Collection can withdraw a part placement along with the
                // root. A missing binding cannot be repaired by refilling.
                if !bound.matches_binding(&values[1..3])? {
                    return Ok(Readback::VersionGone);
                }
                if let Some(last) = last
                    && !super::cache::matches_verified(&values[3..], last.copy, last.group)?
                {
                    return Ok(Readback::TargetChanged);
                }
                Ok(Readback::Confirmed)
            })
        })
        .await
    }
}

/// Result of a lookup; a delete marker never exposes a data generation.
#[derive(Debug)]
pub enum Lookup {
    /// The version was not found.
    Missing,
    /// The version identifies a delete marker.
    DeleteMarker,
    /// A committed object or multipart root.
    Object(Box<Retained>),
}

/// Whether this is a canonical non-null S3 version ID issued by this server.
#[must_use]
pub fn valid_version(version: &str) -> bool {
    version.len() == 32
        && version
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

/// Read cache group candidates in bounded pages, limiting retained state.
///
/// # Errors
///
/// Backend and codec errors, mismatched group IDs, or more than 4096
/// groups on this cache tier.
pub async fn cache_groups<S: KvStore>(
    store: &S,
    tier: &str,
) -> Result<Vec<crate::records::GroupRecord>> {
    let mut range = KeyRange::prefix(&keys::groups_prefix());
    let mut groups = Vec::new();
    loop {
        let page = next_page(store, &mut range, &[]).await?;
        let more = page.len() == PAGE as usize;
        for (key, value) in page {
            let group = decode::<crate::records::GroupRecord>(&value)?;
            if key != keys::group(group.id) {
                return Err(MetaError::Codec("inconsistent dataset group ID".into()));
            }
            if group.is_cache() && group.tier == tier {
                if groups.len() >= 4096 {
                    return Err(MetaError::InvalidArgument("too many cache groups".into()));
                }
                groups.push(group);
            }
        }
        if !more {
            return Ok(groups);
        }
    }
}

/// Resolve a retained version in bounded pages, without loading its
/// manifest or touching access records. Every non-null version, including
/// the current one, has a version record. Never fall back to the pointer.
///
/// # Errors
///
/// Invalid version syntax, missing bucket, inconsistent records, backend
/// or decoding errors.
pub async fn resolve<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    version: &str,
) -> Result<Lookup> {
    Ok(resolve_many(store, bucket, key, &[version])
        .await?
        .remove(0))
}

/// Maximum number of generation headers held in one history lookup.
pub const VERSION_BATCH: usize = PAGE as usize;

/// Resolve distinct IDs for one key in a single paged history walk.
/// Results follow request order, not version ordinal. Callers must still
/// recheck each binding after reading its chunks.
///
/// # Errors
///
/// As for [`resolve`], plus invalid object keys and empty, oversized or duplicate requests.
pub async fn resolve_many<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    versions: &[&str],
) -> Result<Vec<Lookup>> {
    super::object::validate_key(key)?;
    if !(1..=VERSION_BATCH).contains(&versions.len()) {
        return Err(MetaError::InvalidArgument(
            "invalid version batch size".into(),
        ));
    }
    let mut pending = std::collections::HashMap::with_capacity(versions.len());
    for (i, &version) in versions.iter().enumerate() {
        if !valid_version(version) || pending.insert(version, i).is_some() {
            return Err(MetaError::InvalidArgument(
                "expected distinct retained version IDs".into(),
            ));
        }
    }
    let mut results: Vec<_> = versions.iter().map(|_| Lookup::Missing).collect();
    let mut cursor = None;
    loop {
        // Publish neither matches nor cursor movement until the retry loop succeeds.
        let (next, matches) = transact(store, (bucket, key, cursor, &pending), |tx, env| {
            let (bucket, key, cursor, pending) = env;
            Box::pin(history_page(tx, bucket, key, cursor.as_ref(), pending))
        })
        .await?;
        for (index, result) in matches {
            pending.remove(versions[index]);
            results[index] = result;
        }
        if pending.is_empty() || next.is_none() {
            return Ok(results);
        }
        cursor = next;
    }
}

async fn history_page<X: Txn>(
    tx: &mut X,
    bucket: &str,
    key: &str,
    cursor: Option<&(u64, KeyRange)>,
    pending: &std::collections::HashMap<&str, usize>,
) -> Result<(Option<(u64, KeyRange)>, Vec<(usize, Lookup)>)> {
    let (bucket_id, mut range) = if let Some(previous) = cursor {
        previous.clone()
    } else {
        let id = bucket_by_name(tx, bucket).await?.id;
        (id, keys::versions_range(id, key))
    };
    let page = tx.get_range(&range, PAGE as usize, false).await?;
    let more = page.len() == PAGE as usize;
    if more {
        advance(&mut range, &page);
    }
    let mut seen = [false; VERSION_BATCH];
    let mut matches = Vec::new();
    let mut hits = Vec::new();
    for (record_key, bytes) in page {
        let record = decode::<VersionRecord>(&bytes)?;
        if let Some(&index) = pending.get(record.version_id.as_str()) {
            if !keys::canonical_version_key(&range, &record_key) {
                return Err(MetaError::Codec("invalid dataset version key".into()));
            }
            if seen[index] {
                continue;
            }
            seen[index] = true;
            if record.delete_marker {
                matches.push((index, Lookup::DeleteMarker));
            } else {
                // Drop large buffers before fetching the header batch.
                let raw = if bytes.capacity() <= 128 {
                    bytes
                } else {
                    Vec::new()
                };
                hits.push((index, record_key, record, raw));
            }
            if matches.len() + hits.len() == pending.len() {
                break;
            }
        }
    }
    if !hits.is_empty() {
        // Read only matching data headers at the history page's read version.
        let keys: Vec<_> = hits
            .iter()
            .map(|(_, _, r, _)| keys::gen_header(&r.generation))
            .collect();
        let headers = tx.get_many(&keys).await?;
        if headers.len() != hits.len() {
            return Err(MetaError::Codec("incomplete dataset header batch".into()));
        }
        for ((index, record_key, record, raw), bytes) in hits.into_iter().zip(headers) {
            let header = decode(&bytes.ok_or(MetaError::NoSuchGeneration)?)?;
            matches.push((
                index,
                bind(bucket, bucket_id, key, record_key, record, raw, header)?,
            ));
        }
    }
    Ok((more.then_some((bucket_id, range)), matches))
}

fn bind(
    bucket: &str,
    bucket_id: u64,
    key: &str,
    record_key: Vec<u8>,
    record: VersionRecord,
    raw: Vec<u8>,
    header: GenerationHeader,
) -> Result<Lookup> {
    if header.state != GenState::Committed {
        return Ok(Lookup::Missing);
    }
    if header.bucket_id != bucket_id
        || header.key != key
        || header.size != record.size
        || header.etag != record.etag
        || matches!(header.kind, GenKind::Part { .. })
    {
        return Err(MetaError::Codec("inconsistent dataset version".into()));
    }
    let bound = Retained {
        bucket_id,
        binding_keys: [keys::bucket_by_name(bucket), record_key],
        record,
        record_bytes: raw,
        header,
    };
    Ok(Lookup::Object(Box::new(bound)))
}

/// One physical chunk and its optional recorded copy. Multipart chunks
/// belong to the part generation, never the root.
#[derive(Debug)]
pub struct DatasetChunk {
    /// Immutable owner.
    pub generation: GenId,
    /// Zero-based index within the owner.
    pub index: u32,
    /// Unprotected length in bytes.
    pub len: u32,
    /// Metadata observation only, without reading any cached bytes.
    pub placement: Option<CachePlacement>,
}

/// First target at the read version of the final traversal binding check.
/// `None` means the version disappeared; an empty object has no target.
pub enum VerificationStart {
    /// No chunks to read back.
    Empty,
    /// First placement (possibly absent) and the map version for addressing it.
    First(Option<CachePlacement>, u64),
}

/// Chunk owner, index, validated descriptor and provisional placement.
pub type RetainedRecord = (GenId, u32, ChunkRecord, Option<CachePlacement>);

/// Bounded observations for checking a fill before any storage I/O.
#[derive(Default)]
pub struct FillPreflight {
    /// Number of validated descriptors, including existing placements.
    pub chunks: usize,
    /// At least one placement belongs to a different cache tier.
    pub other_tier: bool,
    /// Largest unplaced chunk in bytes, or zero if none are missing.
    pub largest_missing: u32,
}

fn invalid() -> MetaError {
    MetaError::Codec("inconsistent dataset manifest".into())
}

struct ChunkCursor {
    generation: GenId,
    records: KeyRange,
    placements: KeyRange,
    index: u32,
    offset: u64,
}

impl ChunkCursor {
    fn new(generation: GenId) -> Self {
        Self {
            generation,
            records: keys::gen_chunks_range(&generation),
            placements: keys::cache_placements_range(&generation),
            index: 0,
            offset: 0,
        }
    }

    fn consume(
        &mut self,
        end: u32,
        [rows, copies]: [Vec<(Key, Value)>; 2],
        visit: &mut impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<()> {
        if rows.len() != (end - self.index) as usize || copies.len() > rows.len() {
            return Err(invalid());
        }
        // A sparse copy can be ahead of many chunks. Decode its key once
        // when it first reaches the cursor, not once per missing index.
        let generation = self.generation;
        let cache_prefix = &self.placements.begin;
        let mut copies = copies
            .into_iter()
            .map(|(key, value)| (keys::generation_index_in(cache_prefix, &key), value))
            .peekable();
        for (k, v) in rows {
            let index = self.index;
            let chunk = decode::<ChunkRecord>(&v)?;
            if keys::generation_index_in(&self.records.begin, &k) != Some(index)
                || chunk.offset != self.offset
                || chunk.chunk_id != arca_lake_common::chunk_id(&generation, index)
            {
                return Err(invalid());
            }
            let placement = copies
                .next_if(|(i, _)| *i == Some(index))
                .map(|(_, value)| decode::<CachePlacement>(&value))
                .transpose()?;
            self.offset = self
                .offset
                .checked_add(u64::from(chunk.len))
                .ok_or_else(invalid)?;
            visit(
                DatasetChunk {
                    generation,
                    index,
                    len: chunk.len,
                    placement,
                },
                chunk,
            );
            self.index += 1;
        }
        if copies.next().is_some() {
            return Err(invalid());
        }
        Ok(())
    }
}

async fn chunks<S: KvStore>(
    store: &S,
    generation: GenId,
    root: &GenerationHeader,
    part: Option<&PartRef>,
    remaining: &mut usize,
    visit: &mut impl FnMut(DatasetChunk, ChunkRecord),
) -> Result<()> {
    let (count, size) = part.map_or((root.chunk_count, root.size), |p| (p.chunk_count, p.size));
    if count as usize > *remaining {
        return Err(MetaError::InvalidArgument(
            "dataset chunk limit exceeded".into(),
        ));
    }
    let mut cursor = ChunkCursor::new(generation);
    loop {
        let index = cursor.index;
        let end = count.min(index.saturating_add(PAGE));
        let last = end == count;
        // Keep the original prefixes for validation even when the scan
        // starts at a numeric index. Only long manifests need subranges.
        let subranges = (count > PAGE).then(|| {
            let page = |all: &KeyRange, at: fn(&GenId, u32) -> Key| {
                KeyRange::new(
                    if index == 0 {
                        all.begin.clone()
                    } else {
                        at(&generation, index)
                    },
                    if last {
                        all.end.clone()
                    } else {
                        at(&generation, end)
                    },
                )
            };
            (
                page(&cursor.records, keys::gen_chunk),
                page(&cursor.placements, keys::cache_placement),
            )
        });
        let ranges = subranges
            .as_ref()
            .map_or((&cursor.records, &cursor.placements), |(a, b)| (a, b));
        let page = transact(
            store,
            (generation, index, end, last, part, root, ranges),
            |tx, env| {
                Box::pin(async move {
                    let (g, start, end, last, part, root, (records, placements)) = *env;
                    // Even a full page needs a sentinel: a malformed key
                    // can sort between index 63 and the numeric bound 64.
                    let limit = (end - start) as usize + 1;
                    // Issue the header read with the first page, including
                    // the empty page of a zero-chunk part.
                    let page = if let Some(part) = part.filter(|_| start == 0) {
                        let (page, values) = tx
                            .get_range_pair_with_values(
                                records,
                                placements,
                                limit,
                                &[keys::gen_header(&g)],
                            )
                            .await?;
                        let [raw] = values.as_slice() else {
                            return Err(invalid());
                        };
                        let header = decode(raw.as_deref().ok_or(MetaError::NoSuchGeneration)?)?;
                        validate_part(root, part, &header)?;
                        page
                    } else {
                        tx.get_range_pair(records, placements, limit).await?
                    };
                    // A hole can hide an out-of-range row from the length
                    // check. Reject such tails before calling the visitor.
                    if last
                        && end - start == PAGE
                        && (page[0]
                            .last()
                            .is_some_and(|(key, _)| *key >= keys::gen_chunk(&g, end))
                            || page[1]
                                .last()
                                .is_some_and(|(key, _)| *key >= keys::cache_placement(&g, end)))
                    {
                        return Err(invalid());
                    }
                    Ok(page)
                })
            },
        )
        .await?;
        cursor.consume(end, page, visit)?;
        if last {
            break;
        }
    }
    if cursor.offset != size {
        return Err(invalid());
    }
    *remaining -= count as usize;
    Ok(())
}

pub(super) fn validate_part(
    root: &GenerationHeader,
    part: &PartRef,
    h: &GenerationHeader,
) -> Result<()> {
    let GenKind::MultipartRoot { upload_id, .. } = root.kind else {
        return Err(invalid());
    };
    let kind = GenKind::Part {
        upload_id,
        part_number: part.part_number,
    };
    if h.kind != kind
        || h.state != GenState::Committed
        || h.bucket_id != root.bucket_id
        || h.key != root.key
        || h.size != part.size
        || h.chunk_count != part.chunk_count
        || h.etag != part.etag
        || h.checksum != part.checksum
    {
        return Err(invalid());
    }
    Ok(())
}

impl Retained {
    /// Validate a read-only staging entry without returning observations.
    /// A short ordinary manifest and its binding fit one read version.
    /// `None` means the binding was lost. Recheck during execution.
    ///
    /// # Errors
    ///
    /// Budget, backend or consistency failures as for [`Self::visit_chunks`].
    pub async fn verify_preflight<S: KvStore>(
        &self,
        store: &S,
        budget: usize,
    ) -> Result<Option<usize>> {
        let Some(count) = self.declared_chunks().filter(|&n| n <= PAGE as usize) else {
            let mut remaining = budget;
            let present = self.visit_chunks(store, &mut remaining, |_| {}).await?;
            return Ok(present.then_some(budget - remaining));
        };
        Ok(self
            .short_page(store, budget, false, |_, _| {})
            .await?
            .map(|_| count))
    }

    /// Summarize placements without exposing provisional observations.
    /// `None` means the binding was lost. Read fresh records at execution.
    ///
    /// # Errors
    ///
    /// Budget, backend or consistency failures as for [`Self::visit_chunks`].
    pub async fn fill_preflight<S: KvStore>(
        &self,
        store: &S,
        budget: usize,
        tier: &str,
    ) -> Result<Option<FillPreflight>> {
        let mut summary = FillPreflight::default();
        let collect = |c: DatasetChunk, _: ChunkRecord| {
            summary.chunks += 1;
            if let Some(copy) = c.placement {
                summary.other_tier |= copy.tier != tier;
            } else {
                summary.largest_missing = summary.largest_missing.max(c.len);
            }
        };
        let present = if self.declared_chunks().is_some_and(|n| n <= PAGE as usize) {
            self.short_page(store, budget, false, collect)
                .await?
                .is_some()
        } else {
            let mut remaining = budget;
            self.visit_records(store, &mut remaining, collect).await?
        };
        Ok(present.then_some(summary))
    }

    /// Collect fresh descriptors for a verification pass. Unlike
    /// a streaming visitor, no caller sees the records before the binding
    /// check. A short ordinary entry therefore needs just one read version.
    /// Use the returned start target, not provisional page placements,
    /// for addressing the first read. `None` means the version was lost.
    /// Discard the start target across any fill or writer wait.
    /// Confirm again after shard I/O.
    ///
    /// # Errors
    ///
    /// Budget, backend or consistency failures as for [`Self::visit_records`].
    pub async fn verification_records<S: KvStore>(
        &self,
        store: &S,
        budget: usize,
    ) -> Result<Option<(Vec<RetainedRecord>, VerificationStart)>> {
        let mut records = Vec::with_capacity(
            self.declared_chunks()
                .unwrap_or(0)
                .min(budget)
                .min(PAGE as usize),
        );
        let collect = |c: DatasetChunk, record| {
            records.push((c.generation, c.index, record, c.placement));
        };
        let start = if self.declared_chunks().is_some_and(|n| n <= PAGE as usize) {
            let Some(version) = self.short_page(store, budget, true, collect).await? else {
                return Ok(None);
            };
            match records.first() {
                Some(first) => VerificationStart::First(first.3.clone(), version),
                None => VerificationStart::Empty,
            }
        } else {
            let mut remaining = budget;
            let Some(start) = self
                .visit_for_verification(store, &mut remaining, collect)
                .await?
            else {
                return Ok(None);
            };
            start
        };
        Ok(Some((records, start)))
    }

    // Only internal collectors: external visitor callbacks must precede
    // the binding check, even when the object fits on a single page.
    async fn short_page<S: KvStore>(
        &self,
        store: &S,
        budget: usize,
        with_map: bool,
        mut collect: impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<Option<u64>> {
        let count = self.header.chunk_count as usize;
        if count > budget {
            return Err(MetaError::InvalidArgument(
                "dataset chunk limit exceeded".into(),
            ));
        }
        let map = with_map && count > 0;
        let reads = map.then(|| {
            let [bucket, version] = &self.binding_keys;
            [bucket.clone(), version.clone(), keys::map_version()]
        });
        let keys = reads
            .as_ref()
            .map_or(self.binding_keys.as_slice(), |v| v.as_slice());
        let mut cursor = ChunkCursor::new(self.record.generation);
        let (page, binding) =
            transact(store, (&cursor, keys, count), |tx, (scan, reads, count)| {
                Box::pin(async move {
                    // Leave one extra slot in each scan to catch even sparse tails.
                    Ok(tx
                        .get_range_pair_with_values(
                            &scan.records,
                            &scan.placements,
                            count + 1,
                            reads,
                        )
                        .await?)
                })
            })
            .await?;
        if binding.len() != 2 + usize::from(map) {
            return Err(invalid());
        }
        // GC may already have removed the entire page. Check ownership at
        // this read version before interpreting an absent page as damage.
        if !self.matches_binding(&binding[..2])? {
            return Ok(None);
        }
        cursor.consume(self.header.chunk_count, page, &mut collect)?;
        if cursor.offset != self.header.size {
            return Err(invalid());
        }
        let version =
            super::cluster::decode_map_version(binding.get(2).and_then(Option::as_deref))?;
        Ok(Some(version))
    }

    /// Collect at most `limit` chunk observations using bounded metadata
    /// pages. A version deleted before the final check returns `None`.
    ///
    /// # Errors
    ///
    /// Backend, limit or consistency failures (including concurrent GC).
    pub async fn chunks<S: KvStore>(
        &self,
        store: &S,
        mut limit: usize,
    ) -> Result<Option<Vec<DatasetChunk>>> {
        self.chunks_with_budget(store, &mut limit).await
    }

    /// As [`Self::chunks`], sharing a chunk observation budget across a plan.
    /// A lost binding discards the estimate, not the work already performed.
    ///
    /// # Errors
    ///
    /// Any traversal error aborts the plan; do not reuse its budget.
    pub async fn chunks_with_budget<S: KvStore>(
        &self,
        store: &S,
        remaining: &mut usize,
    ) -> Result<Option<Vec<DatasetChunk>>> {
        let mut out = Vec::new();
        let present = self
            .visit_chunks(store, remaining, |chunk| out.push(chunk))
            .await?;
        Ok(present.then_some(out))
    }

    /// Visit observations as pages arrive, outside retryable transactions.
    /// Keep all effects provisional: discard them on error or `false` (lost
    /// version binding). The observation budget is shared across entries.
    ///
    /// # Errors
    ///
    /// Any traversal error aborts the plan; do not reuse its budget.
    pub async fn visit_chunks<S: KvStore>(
        &self,
        store: &S,
        remaining: &mut usize,
        mut visit: impl FnMut(DatasetChunk),
    ) -> Result<bool> {
        self.visit_records(store, remaining, |chunk, _| visit(chunk))
            .await
    }

    /// As [`Self::visit_chunks`], retaining the validated read descriptor
    /// from the same page. Do not start I/O in the visitor: a later part
    /// may exceed the budget or the source binding may disappear.
    ///
    /// # Errors
    ///
    /// Discard all observations on error or `false`, as for [`Self::visit_chunks`].
    pub async fn visit_records<S: KvStore>(
        &self,
        store: &S,
        remaining: &mut usize,
        visit: impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<bool> {
        self.walk_records(store, remaining, visit).await?;
        self.still_present(store).await
    }

    /// Like [`Self::visit_records`], but also refresh the first placement
    /// alongside the root binding after the last visitor call. For read-only
    /// verification: never reuse the observation across a fill or map refresh.
    ///
    /// # Errors
    ///
    /// Discard all observations on error or `None` (lost binding).
    pub async fn visit_for_verification<S: KvStore>(
        &self,
        store: &S,
        remaining: &mut usize,
        mut visit: impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<Option<VerificationStart>> {
        let mut first = None;
        self.walk_records(store, remaining, |chunk, record| {
            first.get_or_insert((chunk.generation, chunk.index));
            visit(chunk, record);
        })
        .await?;
        let Some((generation, index)) = first else {
            return Ok(self
                .still_present(store)
                .await?
                .then_some(VerificationStart::Empty));
        };
        let reads = [
            self.binding_keys[0].clone(),
            self.binding_keys[1].clone(),
            keys::cache_placement(&generation, index),
            keys::map_version(),
        ];
        transact(store, (self, reads), |tx, (bound, reads)| {
            Box::pin(async move {
                let values = tx.get_many(reads).await?;
                if values.len() != reads.len() {
                    return Err(MetaError::Codec("incomplete verification lookup".into()));
                }
                if !bound.matches_binding(&values[..2])? {
                    return Ok(None);
                }
                let (copy, version) = super::cache::decode_with_map_version(&values[2..])?;
                Ok(Some(VerificationStart::First(copy, version)))
            })
        })
        .await
    }

    async fn walk_records<S: KvStore>(
        &self,
        store: &S,
        remaining: &mut usize,
        mut visit: impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<()> {
        match self.header.kind {
            GenKind::Object => {
                chunks(
                    store,
                    self.record.generation,
                    &self.header,
                    None,
                    remaining,
                    &mut visit,
                )
                .await?;
            }
            GenKind::MultipartRoot { part_count, .. } => {
                if !(1..=super::multipart::MAX_PART_NUMBER).contains(&part_count)
                    || self.header.chunk_count != 0
                {
                    return Err(invalid());
                }
                let mut range = keys::part_refs_range(&self.record.generation);
                // A multipart root owns references only. Probe both entire
                // subspaces once, even when a stray index is far above zero.
                let forbidden = [
                    keys::gen_chunks_range(&self.record.generation),
                    keys::cache_placements_range(&self.record.generation),
                ];
                let (mut offset, mut count, mut previous) = (0u64, 0, 0);
                loop {
                    let empty = if count == 0 { &forbidden[..] } else { &[] };
                    let refs = next_page(store, &mut range, empty).await?;
                    let more = refs.len() == PAGE as usize;
                    for (k, v) in refs {
                        let part = decode::<PartRef>(&v)?;
                        if keys::part_ref_number_from(&k) != Some(part.part_number)
                            || part.part_number <= previous
                            || part.part_number > super::multipart::MAX_PART_NUMBER
                            || part.offset != offset
                            || count >= part_count
                        {
                            return Err(invalid());
                        }
                        chunks(
                            store,
                            part.generation,
                            &self.header,
                            Some(&part),
                            remaining,
                            &mut visit,
                        )
                        .await?;
                        offset = offset.checked_add(part.size).ok_or_else(invalid)?;
                        count += 1;
                        previous = part.part_number;
                    }
                    if !more {
                        break;
                    }
                }
                if count != part_count || offset != self.header.size {
                    return Err(invalid());
                }
            }
            GenKind::Part { .. } => return Err(invalid()),
        }
        Ok(())
    }
}
