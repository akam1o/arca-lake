//! Read-only, version-bound metadata for dataset estimates (RFC-016).
//! Each page is a separate transaction, never a snapshot across entries.

use super::bucket_by_name;
use crate::error::Result;
use crate::kv::{Key, KeyRange};
use crate::records::{
    BucketRecord, CachePlacement, ChunkRecord, GenId, GenKind, GenState, GenerationHeader, PartRef,
    VersionRecord, decode,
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
    binding_keys: [Key; 2],
    record: VersionRecord,
    header: GenerationHeader,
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
                let [bucket, version] = values.as_slice() else {
                    return Err(MetaError::Codec("incomplete dataset binding".into()));
                };
                let bucket =
                    decode::<BucketRecord>(bucket.as_deref().ok_or(MetaError::NoSuchBucket)?)?;
                if bucket.id != bound.bucket_id {
                    return Ok(false);
                }
                Ok(version
                    .as_deref()
                    .map(decode::<VersionRecord>)
                    .transpose()?
                    .as_ref()
                    == Some(&bound.record))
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
    let mut pending = std::collections::HashMap::new();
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
    let next = (page.len() == PAGE as usize).then(|| {
        advance(&mut range, &page);
        (bucket_id, range)
    });
    let mut seen = [false; VERSION_BATCH];
    let mut matches = Vec::new();
    let mut hits = Vec::new();
    for (record_key, bytes) in page {
        let record = decode::<VersionRecord>(&bytes)?;
        if let Some(&index) = pending.get(record.version_id.as_str()) {
            if seen[index] {
                continue;
            }
            seen[index] = true;
            if record.delete_marker {
                matches.push((index, Lookup::DeleteMarker));
            } else {
                hits.push((index, record_key, record));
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
            .map(|(_, _, r)| keys::gen_header(&r.generation))
            .collect();
        let headers = tx.get_many(&keys).await?;
        if headers.len() != hits.len() {
            return Err(MetaError::Codec("incomplete dataset header batch".into()));
        }
        for ((index, record_key, record), bytes) in hits.into_iter().zip(headers) {
            let header = decode(&bytes.ok_or(MetaError::NoSuchGeneration)?)?;
            matches.push((
                index,
                bind(bucket, bucket_id, key, record_key, record, header)?,
            ));
        }
    }
    Ok((next, matches))
}

fn bind(
    bucket: &str,
    bucket_id: u64,
    key: &str,
    record_key: Vec<u8>,
    record: VersionRecord,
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

fn invalid() -> MetaError {
    MetaError::Codec("inconsistent dataset manifest".into())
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
    let mut offset = 0u64;
    let mut index = 0u32;
    loop {
        let end = count.min(index.saturating_add(PAGE));
        let last = end == count;
        let [rows, copies] = transact(
            store,
            (generation, index, end, last, part, root),
            |tx, env| {
                Box::pin(async move {
                    let (g, start, end, last, part, root) = *env;
                    // Check the part header in the same transaction as its first
                    // chunk page, including the empty page of a zero-chunk part.
                    if start == 0
                        && let Some(part) = part
                    {
                        let header = super::generation_header(tx, &g).await?;
                        validate_part(root, part, &header)?;
                    }
                    let mut records = keys::gen_chunks_range(&g);
                    let mut placements = keys::cache_placements_range(&g);
                    if start > 0 {
                        records.begin = keys::gen_chunk(&g, start);
                        placements.begin = keys::cache_placement(&g, start);
                    }
                    // A short final page has room to expose an extra row.
                    // For a full final page probe both tails at this same
                    // read version, rather than starting an empty page.
                    if end - start == PAGE {
                        let chunk_end = keys::gen_chunk(&g, end);
                        let copy_end = keys::cache_placement(&g, end);
                        if last {
                            let tails = [
                                KeyRange::new(chunk_end.clone(), records.end),
                                KeyRange::new(copy_end.clone(), placements.end),
                            ];
                            if tx.get_first_many(&tails).await?.iter().any(Option::is_some) {
                                return Err(invalid());
                            }
                        }
                        records.end = chunk_end;
                        placements.end = copy_end;
                    }
                    Ok(tx
                        .get_range_pair(&records, &placements, PAGE as usize)
                        .await?)
                })
            },
        )
        .await?;
        if rows.len() != (end - index) as usize {
            return Err(invalid());
        }
        let mut copies = copies.into_iter().peekable();
        for (k, v) in rows {
            let chunk = decode::<ChunkRecord>(&v)?;
            if keys::chunk_index_from(&k) != Some(index)
                || chunk.offset != offset
                || chunk.chunk_id != arca_lake_common::chunk_id(&generation, index)
            {
                return Err(invalid());
            }
            let placement = copies
                .next_if(|(k, _)| keys::cache_index_from(k) == Some(index))
                .map(|(_, value)| decode::<CachePlacement>(&value))
                .transpose()?;
            offset = offset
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
            index += 1;
        }
        if copies.next().is_some() {
            return Err(invalid());
        }
        if last {
            break;
        }
    }
    if offset != size {
        return Err(invalid());
    }
    *remaining -= count as usize;
    Ok(())
}

fn validate_part(root: &GenerationHeader, part: &PartRef, h: &GenerationHeader) -> Result<()> {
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
    {
        return Err(invalid());
    }
    Ok(())
}

impl Retained {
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
        mut visit: impl FnMut(DatasetChunk, ChunkRecord),
    ) -> Result<bool> {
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
                if !(1..=10_000).contains(&part_count) || self.header.chunk_count != 0 {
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
                            || part.part_number > 10_000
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
        self.still_present(store).await
    }
}
