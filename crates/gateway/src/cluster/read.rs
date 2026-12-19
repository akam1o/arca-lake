//! Read path (RFC-004 §5.6, RFC-006 §5.3, §5.9, RFC-007 §5.3–5.5):
//! manifest (current or a version; inline chunks or part references) →
//! conditional headers → per chunk, a validated cache hit (possibly
//! degraded, then repaired asynchronously) or a durable read with
//! asynchronous cache population → stream. Part manifests of a multipart
//! object are resolved lazily, part by part, only for the requested range.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arca_lake_metadata::ops::integrity::Finding;
use arca_lake_metadata::ops::object::{self, Manifest, ManifestFound};
use arca_lake_metadata::ops::{cache as meta_cache, dataset};
use arca_lake_metadata::records::{
    CachePlacement, Checksum, ChecksumAlgorithm, ChunkRecord, GenId, GenKind, GroupRecord, PartRef,
};
use arca_lake_metadata::{KvStore, MetaError};
use arca_lake_protocol::client::{NodeClients, concat_frames};
use arca_lake_tiering::TierError;
use arca_lake_tiering::cache::{self as tcache, CacheTierConfig, PopulateRejection};
use bytes::Bytes;
use s3s::dto::{
    ETag, ETagCondition, GetObjectInput, GetObjectOutput, HeadObjectInput, HeadObjectOutput,
    StreamingBlob, Timestamp,
};
use s3s::{S3Error, S3Response, S3Result, s3_error};

use super::backend::{ClusterBackend, meta_err, ms_to_timestamp, now_ms};
use super::map::ClusterMap;
use super::staging::{StagingFailure, StagingMode, StagingTimings, StopCheck, checkpoint};
use crate::checksum;

async fn observe_get<T>(
    phase: &arca_lake_common::timing::Histogram,
    work: impl Future<Output = T>,
) -> T {
    let start = std::time::Instant::now();
    let result = work.await;
    phase.observe(start.elapsed());
    result
}

fn timed<T>(
    total: &mut std::time::Duration,
    work: impl Future<Output = T>,
) -> impl Future<Output = T> {
    let start = std::time::Instant::now();
    futures::FutureExt::map(work, move |result| {
        *total += start.elapsed();
        result
    })
}

/// Dropping a plain JoinHandle detaches the read. Keep ownership even
/// while awaiting the head of the delivery queue.
struct ChunkTask(tokio::task::JoinHandle<Result<Vec<Bytes>, S3Error>>);
type StreamChunk = (GenId, u32, ChunkRecord, Option<CachePlacement>);

impl Drop for ChunkTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type PrefetchChunk = dataset::RetainedRecord;

struct StagedChunks {
    records: Vec<PrefetchChunk>,
    first: Option<(Option<CachePlacement>, u64)>,
}

fn verification_target<'a>(
    copy: Option<&'a CachePlacement>,
    map: &'a ClusterMap,
    tier: &str,
) -> Result<(&'a CachePlacement, &'a GroupRecord), S3Error> {
    let copy = copy.ok_or_else(|| {
        StagingFailure::MissingCopy.tag(s3_error!(InternalError, "missing target cache copy"))
    })?;
    if copy.tier != tier {
        return Err(
            StagingFailure::OtherTier.tag(s3_error!(InternalError, "copy on another cache tier"))
        );
    }
    // Repairs can advance membership without changing placement epochs.
    let group = map
        .groups
        .get(&copy.group_id)
        .filter(|g| {
            g.id == copy.group_id
                && g.epoch >= copy.epoch
                && g.tier == tier
                && g.is_cache()
                && matches!(
                    g.state,
                    arca_lake_metadata::records::GroupState::Active
                        | arca_lake_metadata::records::GroupState::Sealed
                )
        })
        .ok_or_else(|| {
            StagingFailure::TargetChanged.tag(s3_error!(InternalError, "cache group changed"))
        })?;
    Ok((copy, group))
}

// A paged traversal may lose rows to GC before its final binding check.
// Only a malformed traversal needs another read. Never replay the visitor.
pub(super) async fn retained_result<S: KvStore, T>(
    store: &S,
    bound: &dataset::Retained,
    result: Result<Option<T>, MetaError>,
) -> Result<T, S3Error> {
    match result {
        Ok(Some(value)) => return Ok(value),
        Ok(None) | Err(MetaError::NoSuchBucket) => {}
        Err(error @ (MetaError::Codec(_) | MetaError::NoSuchGeneration)) => {
            match bound.still_present(store).await {
                Ok(false) | Err(MetaError::NoSuchBucket) => {}
                Ok(true) => return Err(StagingFailure::RetainedMetadata.tag(meta_err(error))),
                Err(e) => return Err(binding_read_error(e)),
            }
        }
        Err(error) => return Err(staging_read_error(error)),
    }
    Err(StagingFailure::VersionGone.tag(s3_error!(NoSuchVersion)))
}

// Only use for reads isolated from placement and map decoding. A broken
// record here proves neither that the version is gone nor that it is live.
fn binding_read_error(error: MetaError) -> S3Error {
    match error {
        MetaError::Codec(_) => StagingFailure::BindingUnreadable.tag(meta_err(error)),
        other => staging_read_error(other),
    }
}

fn staging_read_error(error: MetaError) -> S3Error {
    use arca_lake_metadata::KvError;
    // A read-only check cannot establish a publication failure. Preserve
    // actionable restore signals without attaching backend details.
    match error {
        MetaError::Kv(KvError::Locked(_)) => StagingFailure::MetadataLocked.tag(meta_err(error)),
        MetaError::Kv(KvError::ClusterState(_) | KvError::Replaced(_)) => {
            StagingFailure::ClusterChanged.tag(meta_err(error))
        }
        other => meta_err(other),
    }
}

fn placement_failure(meta: &arca_lake_metadata::MetaError) -> StagingFailure {
    use arca_lake_metadata::{KvError, MetaError};
    match meta {
        MetaError::TooManyRetries => StagingFailure::PlacementConflict,
        MetaError::Kv(KvError::Locked(_)) => StagingFailure::MetadataLocked,
        MetaError::Kv(KvError::ClusterState(_) | KvError::Replaced(_)) => {
            StagingFailure::ClusterChanged
        }
        _ => StagingFailure::PlacementMetadata,
    }
}

fn population_error(mode: StagingMode, cause: TierError) -> S3Error {
    use arca_lake_metadata::{KvError, MetaError};
    if mode == StagingMode::AdmittedFill
        && let TierError::Meta(MetaError::Kv(unknown @ KvError::CommitUnknown(_))) = cause
    {
        // A placement may already be visible. Never retry or delete its shards
        // on the strength of a metadata timeout.
        let mut error = s3_error!(InternalError, "cache placement commit unknown");
        error.set_source(Box::new(unknown));
        return error;
    }
    let error = s3_error!(InternalError, "cache population failed: {cause}");
    match &cause {
        TierError::Meta(meta) if mode == StagingMode::AdmittedFill => {
            placement_failure(meta).tag(error)
        }
        TierError::Node { status, .. } if NodeClients::is_capacity_refused(status) => {
            StagingFailure::NodeCapacity.tag(error)
        }
        TierError::Node { .. } | TierError::Corrupt(_) => StagingFailure::CacheWrite.tag(error),
        _ => error,
    }
}

/// Shared only by live pool handles for one generation. The sequence
/// identifies a completed fill pass, not a promise of continued residency.
#[derive(Default)]
pub(super) struct FillGate {
    // Increment on entry, including attempts that fail or get cancelled.
    writer: tokio::sync::Mutex<u64>,
    completed: std::sync::atomic::AtomicU64,
}

impl FillGate {
    async fn wait_for_writer(
        &self,
        stop: &mut StopCheck<'_>,
    ) -> Result<tokio::sync::MutexGuard<'_, u64>, S3Error> {
        if stop.is_none() {
            return Ok(self.writer.lock().await);
        }
        // Keep one lock future queued across checks. Re-enqueuing at
        // each timeout would lose our place behind other writers.
        let mut queued = std::pin::pin!(self.writer.lock());
        let interval = std::time::Duration::from_millis(50);
        checkpoint(stop)?;
        loop {
            let result = tokio::time::timeout(interval, &mut queued).await;
            checkpoint(stop)?;
            if let Ok(guard) = result {
                return Ok(guard);
            }
        }
    }
}

/// Server-side copies share this pipeline but do not emit a GET response.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadPurpose {
    Get,
    Copy,
}

fn addr_of(map: &ClusterMap) -> impl Fn(u64) -> Option<String> + Sync + '_ {
    move |node_id| map.node_addr(node_id).map(str::to_string)
}

// ---- conditional requests (RFC 9110 §13.1, RFC-007 §5.5) -----------------

/// The four conditional headers of a read.
#[derive(Debug, Clone, Copy, Default)]
#[allow(clippy::struct_field_names)]
pub(super) struct Conditions<'a> {
    pub if_match: Option<&'a ETagCondition>,
    pub if_none_match: Option<&'a ETagCondition>,
    pub if_modified_since: Option<&'a Timestamp>,
    pub if_unmodified_since: Option<&'a Timestamp>,
}

/// Unix seconds of a timestamp (HTTP dates have second precision).
pub(super) fn timestamp_secs(t: &Timestamp) -> Option<i64> {
    let mut buf = Vec::new();
    t.format(s3s::dto::TimestampFormat::EpochSeconds, &mut buf)
        .ok()?;
    let s = std::str::from_utf8(&buf).ok()?;
    s.split('.').next()?.parse().ok()
}

/// Whether `cond` matches `etag`. `strong`: strong comparison (If-Match);
/// otherwise weak comparison (If-None-Match), where a weak tag matches by
/// opaque-tag equality.
fn etag_matches(cond: &ETagCondition, etag: &str, strong: bool) -> bool {
    match cond {
        ETagCondition::Any => true,
        ETagCondition::ETag(ETag::Strong(s)) => s == etag,
        ETagCondition::ETag(ETag::Weak(s)) => !strong && s == etag,
    }
}

/// Evaluate the conditions in RFC 9110 §13.2.2 order: `If-Match` (else
/// `If-Unmodified-Since`) → `412`; then `If-None-Match` (else
/// `If-Modified-Since`) → `304`. `last_modified_ms` is truncated to seconds
/// for the date comparisons.
pub(super) fn evaluate_conditions(
    c: &Conditions<'_>,
    etag: &str,
    last_modified_ms: u64,
) -> Result<(), S3Error> {
    let lm_secs = i64::try_from(last_modified_ms / 1000).unwrap_or(i64::MAX);
    if let Some(m) = c.if_match {
        if !etag_matches(m, etag, true) {
            return Err(s3_error!(PreconditionFailed));
        }
    } else if let Some(t) = c.if_unmodified_since
        && let Some(since) = timestamp_secs(t)
        && lm_secs > since
    {
        return Err(s3_error!(PreconditionFailed));
    }
    if let Some(n) = c.if_none_match {
        if etag_matches(n, etag, false) {
            return Err(s3_error!(NotModified));
        }
    } else if let Some(t) = c.if_modified_since
        && let Some(since) = timestamp_secs(t)
        && lm_secs <= since
    {
        return Err(s3_error!(NotModified));
    }
    Ok(())
}

/// An error carrying `x-amz-delete-marker: true` (and the marker's version
/// id): `404 NoSuchKey` for the current version, `405 MethodNotAllowed`
/// for an explicit version (AWS behaviour).
pub(super) fn delete_marker_error(explicit_version: bool, version_id: &str) -> S3Error {
    let mut e = if explicit_version {
        s3_error!(MethodNotAllowed, "the specified version is a delete marker")
    } else {
        s3_error!(NoSuchKey)
    };
    let mut h = hyper::HeaderMap::new();
    h.insert(
        "x-amz-delete-marker",
        hyper::header::HeaderValue::from_static("true"),
    );
    if let Ok(v) = hyper::header::HeaderValue::from_str(version_id) {
        h.insert("x-amz-version-id", v);
    }
    e.set_headers(h);
    e
}

/// The checksum headers of a stored checksum, as `(crc32, crc32c,
/// crc64nvme, sha1, sha256, type)` output fields.
pub(super) type ChecksumFields = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<s3s::dto::ChecksumType>,
);

pub(super) fn checksum_fields(c: Option<&Checksum>) -> ChecksumFields {
    let Some(c) = c else {
        return (None, None, None, None, None, None);
    };
    let v = Some(checksum::header_value(c));
    let kind = Some(s3s::dto::ChecksumType::from(c.kind.name().to_string()));
    match c.algorithm {
        ChecksumAlgorithm::Crc32 => (v, None, None, None, None, kind),
        ChecksumAlgorithm::Crc32c => (None, v, None, None, None, kind),
        ChecksumAlgorithm::Crc64Nvme => (None, None, v, None, None, kind),
        ChecksumAlgorithm::Sha1 => (None, None, None, v, None, kind),
        ChecksumAlgorithm::Sha256 => (None, None, None, None, v, kind),
    }
}

/// What a GET or HEAD describes: the version resolved and, with
/// `partNumber`, the byte range of that part.
pub(super) struct Described {
    pub manifest: Manifest,
    /// `(start, end)` of the selected part, if any.
    pub part: Option<(u64, u64)>,
    /// Number of parts of a multipart object.
    pub parts_count: Option<u32>,
}

impl<S: KvStore + 'static> ClusterBackend<S> {
    /// Resolve the version a GET/HEAD addresses, evaluate the conditional
    /// headers and select the part (RFC-007 §5.4–5.5).
    pub(super) async fn describe(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
        conditions: &Conditions<'_>,
        part_number: Option<i32>,
    ) -> Result<Described, S3Error> {
        let found =
            object::read_manifest_version(self.meta.as_ref(), bucket, key, version_id, None)
                .await
                .map_err(meta_err)?;
        Self::select_description(found, version_id, conditions, part_number)
    }

    fn select_description(
        found: ManifestFound,
        version_id: Option<&str>,
        conditions: &Conditions<'_>,
        part_number: Option<i32>,
    ) -> Result<Described, S3Error> {
        let manifest = match found {
            ManifestFound::Manifest(m) => m,
            ManifestFound::DeleteMarker { version_id: v, .. } => {
                return Err(delete_marker_error(version_id.is_some(), &v));
            }
            ManifestFound::Missing => {
                return Err(if version_id.is_some() {
                    s3_error!(NoSuchVersion)
                } else {
                    s3_error!(NoSuchKey)
                });
            }
        };
        evaluate_conditions(
            conditions,
            &manifest.header.etag,
            manifest.pointer.last_modified_ms,
        )?;
        let parts_count = match manifest.header.kind {
            GenKind::MultipartRoot { part_count, .. } => Some(part_count),
            _ => None,
        };
        let part = match part_number {
            None => None,
            Some(n) if n < 1 => {
                return Err(s3_error!(InvalidRange, "part number must be >= 1"));
            }
            Some(n) => {
                let n = usize::try_from(n).unwrap_or(usize::MAX);
                if manifest.parts.is_empty() {
                    if n == 1 {
                        Some((0, manifest.header.size))
                    } else {
                        return Err(s3_error!(
                            InvalidRange,
                            "the requested part number is not satisfiable"
                        ));
                    }
                } else {
                    let Some(p) = manifest.parts.get(n - 1) else {
                        return Err(s3_error!(
                            InvalidRange,
                            "the requested part number is not satisfiable"
                        ));
                    };
                    Some((p.offset, p.offset + p.size))
                }
            }
        };
        Ok(Described {
            manifest,
            part,
            parts_count,
        })
    }

    async fn describe_get(
        &self,
        input: &GetObjectInput,
    ) -> Result<(Described, Option<u64>), S3Error> {
        let version = input.version_id.as_deref();
        let (found, routing) = self
            .get_bucket
            .read_manifest(self.meta.as_ref(), &input.bucket, &input.key, version)
            .await
            .map_err(meta_err)?;
        let conditions = Conditions {
            if_match: input.if_match.as_ref(),
            if_none_match: input.if_none_match.as_ref(),
            if_modified_since: input.if_modified_since.as_ref(),
            if_unmodified_since: input.if_unmodified_since.as_ref(),
        };
        Ok((
            Self::select_description(found, version, &conditions, input.part_number)?,
            routing,
        ))
    }

    async fn map_for_version(&self, version: Option<u64>) -> Result<Arc<ClusterMap>, MetaError> {
        let Some(version) = version else {
            return self.map_up_to_date().await;
        };
        let map = self.map();
        if version == map.version {
            Ok(map)
        } else {
            self.refresh_map().await
        }
    }

    pub(super) async fn read_object(
        &self,
        input: GetObjectInput,
    ) -> S3Result<S3Response<GetObjectOutput>> {
        let (d, routing) = observe_get(&self.get_stats.describe, self.describe_get(&input)).await?;
        let manifest = d.manifest;
        let total = manifest.header.size;
        let (base_start, base_end) = d.part.unwrap_or((0, total));
        let span = base_end - base_start;
        let (start, end, content_range) = match &input.range {
            None => (
                base_start,
                base_end,
                d.part
                    .map(|_| format!("bytes {base_start}-{}/{total}", base_end.saturating_sub(1))),
            ),
            Some(r) => {
                let r = r.check(span)?;
                (
                    base_start + r.start,
                    base_start + r.end,
                    Some(format!(
                        "bytes {}-{}/{total}",
                        base_start + r.start,
                        (base_start + r.end).saturating_sub(1)
                    )),
                )
            }
        };

        let map = observe_get(&self.get_stats.map, self.map_for_version(routing))
            .await
            .map_err(meta_err)?;
        self.note_access(manifest.pointer.generation);
        let checksum_on = input
            .checksum_mode
            .as_ref()
            .is_some_and(|m| m.as_str().eq_ignore_ascii_case("ENABLED"));
        // Checksums describe whole objects (or, with `partNumber`, one
        // part): a ranged read gets none, as AWS clients validate whatever
        // header they receive against the bytes they got.
        let stored = match (input.part_number, &input.range) {
            (_, Some(_)) => None,
            (Some(n), None) if !manifest.parts.is_empty() => manifest
                .parts
                .get(usize::try_from(n).unwrap_or(usize::MAX).saturating_sub(1))
                .and_then(|p| p.checksum.as_ref()),
            _ => manifest.header.checksum.as_ref(),
        };
        let (crc32, crc32c, crc64nvme, sha1, sha256, checksum_type) = if checksum_on {
            checksum_fields(stored)
        } else {
            (None, None, None, None, None, None)
        };
        let version_id =
            (manifest.pointer.version_id != "null").then(|| manifest.pointer.version_id.clone());
        let mut resp = S3Response::new(GetObjectOutput {
            content_length: Some(i64::try_from(end - start).unwrap_or(i64::MAX)),
            content_range,
            e_tag: Some(ETag::Strong(manifest.header.etag.clone())),
            last_modified: Some(ms_to_timestamp(manifest.pointer.last_modified_ms)),
            content_type: input
                .response_content_type
                .or_else(|| manifest.header.content_type.clone()),
            metadata: (!manifest.header.user_metadata.is_empty())
                .then(|| manifest.header.user_metadata.iter().cloned().collect()),
            accept_ranges: Some("bytes".into()),
            version_id,
            checksum_crc32: crc32,
            checksum_crc32c: crc32c,
            checksum_crc64nvme: crc64nvme,
            checksum_sha1: sha1,
            checksum_sha256: sha256,
            checksum_type,
            ..Default::default()
        });
        if let Some(n) = d.parts_count.filter(|_| input.part_number.is_some()) {
            resp.headers.insert(
                "x-amz-mp-parts-count",
                hyper::header::HeaderValue::from_str(&n.to_string())
                    .unwrap_or_else(|_| hyper::header::HeaderValue::from_static("0")),
            );
        }
        if d.part.is_some() {
            resp.status = Some(hyper::StatusCode::PARTIAL_CONTENT);
        }
        resp.output.body = Some(self.stream_range(map, manifest, start, end, ReadPurpose::Get)?);
        Ok(resp)
    }

    pub(super) async fn head_object_impl(
        &self,
        input: HeadObjectInput,
    ) -> S3Result<S3Response<HeadObjectOutput>> {
        let conditions = Conditions {
            if_match: input.if_match.as_ref(),
            if_none_match: input.if_none_match.as_ref(),
            if_modified_since: input.if_modified_since.as_ref(),
            if_unmodified_since: input.if_unmodified_since.as_ref(),
        };
        let d = self
            .describe(
                &input.bucket,
                &input.key,
                input.version_id.as_deref(),
                &conditions,
                input.part_number,
            )
            .await?;
        let manifest = d.manifest;
        let total = manifest.header.size;
        let (start, end) = d.part.unwrap_or((0, total));
        let checksum_on = input
            .checksum_mode
            .as_ref()
            .is_some_and(|m| m.as_str().eq_ignore_ascii_case("ENABLED"));
        let stored = match (input.part_number, &input.range) {
            (_, Some(_)) => None,
            (Some(n), None) if !manifest.parts.is_empty() => manifest
                .parts
                .get(usize::try_from(n).unwrap_or(usize::MAX).saturating_sub(1))
                .and_then(|p| p.checksum.as_ref()),
            _ => manifest.header.checksum.as_ref(),
        };
        let (crc32, crc32c, crc64nvme, sha1, sha256, checksum_type) = if checksum_on {
            checksum_fields(stored)
        } else {
            (None, None, None, None, None, None)
        };
        let version_id =
            (manifest.pointer.version_id != "null").then(|| manifest.pointer.version_id.clone());
        let mut resp = S3Response::new(HeadObjectOutput {
            content_length: Some(i64::try_from(end - start).unwrap_or(i64::MAX)),
            content_range: d
                .part
                .map(|_| format!("bytes {start}-{}/{total}", end.saturating_sub(1))),
            e_tag: Some(ETag::Strong(manifest.header.etag.clone())),
            last_modified: Some(ms_to_timestamp(manifest.pointer.last_modified_ms)),
            content_type: manifest.header.content_type.clone(),
            metadata: (!manifest.header.user_metadata.is_empty())
                .then(|| manifest.header.user_metadata.iter().cloned().collect()),
            accept_ranges: Some("bytes".into()),
            version_id,
            checksum_crc32: crc32,
            checksum_crc32c: crc32c,
            checksum_crc64nvme: crc64nvme,
            checksum_sha1: sha1,
            checksum_sha256: sha256,
            checksum_type,
            ..Default::default()
        });
        if let Some(n) = d.parts_count.filter(|_| input.part_number.is_some()) {
            resp.headers.insert(
                "x-amz-mp-parts-count",
                hyper::header::HeaderValue::from_str(&n.to_string())
                    .unwrap_or_else(|_| hyper::header::HeaderValue::from_static("0")),
            );
        }
        Ok(resp)
    }

    /// Stream bytes `[start, end)` of the object, chunk by chunk, with up
    /// to `read_parallelism` chunks in flight ahead of the one being sent
    /// (RFC-009 §9). Delivery stays in order; memory is bounded by the
    /// in-flight chunks plus the channel buffer; a dropped body (client
    /// cancellation) aborts every in-flight read. Errors after the first
    /// byte terminate the stream with an error (the client observes a
    /// truncated body), never with wrong bytes. For a multipart object the
    /// part manifests are read lazily, in order, for the parts overlapping
    /// the range (RFC-007 §5.3.2).
    pub(super) fn stream_range(
        &self,
        map: Arc<ClusterMap>,
        manifest: Manifest,
        start: u64,
        end: u64,
        purpose: ReadPurpose,
    ) -> Result<StreamingBlob, S3Error> {
        check_root_layout(&manifest)?;
        // Consume the rows after validating the entire layout. Copies
        // should not retain a second manifest throughout the write.
        let capacity = if start == 0 && end == manifest.header.size {
            manifest.chunks.len()
        } else {
            0
        };
        let mut source = ChunkSource {
            root: (!manifest.parts.is_empty()).then(|| Box::new(manifest.header)),
            inline: std::collections::VecDeque::with_capacity(capacity),
            parts: std::collections::VecDeque::new(),
            start,
            end,
        };
        if manifest.parts.is_empty() {
            let generation = manifest.pointer.generation;
            let mut placements = manifest.cache.as_slice();
            for (i, c) in manifest.chunks {
                if c.offset < end && c.offset + u64::from(c.len) > start {
                    let cached = placement_at(&mut placements, i);
                    source.inline.push_back((generation, i, c, cached));
                }
            }
        } else {
            // Binary search for the first part overlapping the range.
            let first = manifest
                .parts
                .partition_point(|p| p.offset + p.size <= start);
            for p in manifest.parts.into_iter().skip(first) {
                if p.offset >= end {
                    break;
                }
                source.parts.push_back(p);
            }
        }
        let backend = self.clone();
        let parallelism = self.cfg.read_parallelism.max(1);
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, S3Error>>(1);
        tokio::spawn(async move {
            let produce = async {
                let mut pending = std::collections::VecDeque::new();
                loop {
                    let Some((cs, ce, parts)) = source
                        .read_next(&backend, &map, purpose, parallelism, &mut pending)
                        .await?
                    else {
                        return Ok::<(), S3Error>(());
                    };
                    let from = usize::try_from(start.max(cs) - cs).unwrap_or(0);
                    let to = usize::try_from(end.min(ce) - cs).unwrap_or(usize::MAX);
                    // Hand the frames through as received, clipped to the
                    // requested range; no concatenation.
                    let mut pos = 0usize;
                    for part in parts {
                        let p_end = pos + part.len();
                        let lo = from.max(pos);
                        let hi = to.min(p_end);
                        if lo < hi {
                            let piece = if lo == pos && hi == p_end {
                                part
                            } else {
                                part.slice(lo - pos..hi - pos)
                            };
                            if tx.send(Ok(piece)).await.is_err() {
                                return Ok(());
                            }
                            if purpose == ReadPurpose::Get {
                                backend
                                    .cache_stats
                                    .get_streamed_bytes
                                    .fetch_add((hi - lo) as u64, Ordering::Relaxed);
                            }
                        }
                        pos = p_end;
                        if pos >= to {
                            break;
                        }
                    }
                }
            };
            // A stalled shard or part lookup may never reach tx.send.
            // Listen for cancellation throughout the entire pipeline.
            tokio::select! {
                biased;
                () = tx.closed() => {}
                result = produce => {
                    if let Err(error) = result {
                        let _ = tx.send(Err(error)).await;
                    }
                }
            }
        });
        Ok(StreamingBlob::wrap(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }
}

// Both metadata ranges are in chunk-index order. Advance once across
// sparse placements, including when the requested range skips a prefix.
fn placement_at<T: Clone>(placements: &mut &[(u32, T)], index: u32) -> Option<T> {
    while let Some(((i, placement), rest)) = placements.split_first() {
        if *i >= index {
            return (*i == index).then(|| placement.clone());
        }
        *placements = rest;
    }
    None
}

/// Chunks to read, in object order: inline chunk records, then the chunk
/// manifests of the remaining parts, resolved one part at a time. Offsets
/// of part chunks are rebased to the object.
struct ChunkSource {
    root: Option<Box<arca_lake_metadata::records::GenerationHeader>>,
    inline: std::collections::VecDeque<StreamChunk>,
    parts: std::collections::VecDeque<PartRef>,
    start: u64,
    end: u64,
}

// A missing row must not turn into a clean EOF: CopyObject and
// UploadPartCopy would otherwise publish the remaining bytes. Check the
// entire owner before clipping offsets or starting any of its shard RPCs.
fn check_chunk_layout(
    generation: &GenId,
    count: u32,
    size: u64,
    chunks: &[(u32, ChunkRecord)],
) -> Result<(), S3Error> {
    let invalid = || s3_error!(InternalError, "invalid chunk layout (data integrity error)");
    if chunks.len() != count as usize {
        return Err(invalid());
    }
    let mut offset = 0u64;
    for (expected, (index, chunk)) in chunks.iter().enumerate() {
        if *index as usize != expected
            || chunk.offset != offset
            || chunk.chunk_id != arca_lake_common::chunk_id(generation, *index)
        {
            return Err(invalid());
        }
        offset = offset
            .checked_add(u64::from(chunk.len))
            .ok_or_else(invalid)?;
    }
    if offset != size {
        return Err(invalid());
    }
    Ok(())
}

fn check_root_layout(manifest: &Manifest) -> Result<(), S3Error> {
    if manifest.header.size != manifest.pointer.size
        || matches!(manifest.header.kind, GenKind::Part { .. })
    {
        return Err(s3_error!(
            InternalError,
            "invalid object root (data integrity error)"
        ));
    }
    if manifest.parts.is_empty() {
        check_chunk_layout(
            &manifest.pointer.generation,
            manifest.header.chunk_count,
            manifest.header.size,
            &manifest.chunks,
        )?;
    }
    Ok(())
}

impl ChunkSource {
    async fn read_next<S: KvStore + 'static>(
        &mut self,
        backend: &ClusterBackend<S>,
        map: &Arc<ClusterMap>,
        purpose: ReadPurpose,
        parallelism: usize,
        pending: &mut std::collections::VecDeque<(u64, u64, ChunkTask)>,
    ) -> Result<Option<(u64, u64, Vec<Bytes>)>, S3Error> {
        while pending.len() < parallelism {
            let Some(item) = self.next(backend).await? else {
                break;
            };
            let start = item.2.offset;
            let end = start + u64::from(item.2.len);
            if pending.is_empty() && self.inline.is_empty() && self.parts.is_empty() {
                // Nothing to overlap. Read in the producer task, retaining
                // the same error boundary as a failed worker join. The
                // future is discarded on panic; never resume it or send EOF.
                let read = backend.read_stream_chunk(map, item, purpose);
                let parts = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(read))
                    .await
                    .map_err(|_| s3_error!(InternalError, "chunk read task failed"))??;
                return Ok(Some((start, end, parts)));
            }
            let backend = backend.clone();
            let map = Arc::clone(map);
            let task =
                tokio::spawn(async move { backend.read_stream_chunk(&map, item, purpose).await });
            pending.push_back((start, end, ChunkTask(task)));
        }
        let Some((start, end, mut task)) = pending.pop_front() else {
            return Ok(None);
        };
        let parts = (&mut task.0)
            .await
            .map_err(|join| s3_error!(InternalError, "chunk read task failed: {join}"))??;
        Ok(Some((start, end, parts)))
    }

    async fn next<S: KvStore + 'static>(
        &mut self,
        backend: &ClusterBackend<S>,
    ) -> Result<Option<StreamChunk>, S3Error> {
        loop {
            if let Some(c) = self.inline.pop_front() {
                return Ok(Some(c));
            }
            let Some(part) = self.parts.pop_front() else {
                return Ok(None);
            };
            let root = self
                .root
                .as_deref()
                .ok_or_else(|| s3_error!(InternalError))?;
            let Some((chunks, cache)) =
                object::read_referenced_part(backend.meta.as_ref(), root, &part)
                    .await
                    .map_err(meta_err)?
            else {
                return Err(s3_error!(
                    InternalError,
                    "part {} manifest is missing (data integrity error)",
                    part.part_number
                ));
            };
            check_chunk_layout(&part.generation, part.chunk_count, part.size, &chunks)?;
            let mut placements = cache.as_slice();
            for (i, mut c) in chunks {
                c.offset += part.offset;
                if c.offset < self.end && c.offset + u64::from(c.len) > self.start {
                    let cached = placement_at(&mut placements, i);
                    self.inline.push_back((part.generation, i, c, cached));
                }
            }
        }
    }
}

impl<S: KvStore + 'static> ClusterBackend<S> {
    async fn read_stream_chunk(
        &self,
        map: &Arc<ClusterMap>,
        (generation, index, chunk, cached): StreamChunk,
        purpose: ReadPurpose,
    ) -> Result<Vec<Bytes>, S3Error> {
        let read = self.read_chunk_bytes(map, generation, index, &chunk, cached.as_ref(), purpose);
        if purpose == ReadPurpose::Get {
            observe_get(&self.get_stats.chunk, read).await
        } else {
            read.await
        }
    }

    /// One whole chunk: from the cache when a validated copy exists,
    /// otherwise from the durable placement (then possibly populated).
    async fn read_chunk_bytes(
        &self,
        map: &Arc<ClusterMap>,
        generation: GenId,
        index: u32,
        chunk: &ChunkRecord,
        cached: Option<&CachePlacement>,
        purpose: ReadPurpose,
    ) -> Result<Vec<Bytes>, S3Error> {
        // Count completed speculative reads even if the consumer later cancels.
        let bytes = u64::from(chunk.len);
        if let (Some(_), Some(p)) = (self.cfg.cache.as_ref(), cached) {
            self.cache_stats.lookup_hits.fetch_add(1, Ordering::Relaxed);
            if let Some(parts) = self.try_cache_hit(map, generation, index, chunk, p).await {
                self.cache_stats.hits.fetch_add(1, Ordering::Relaxed);
                if purpose == ReadPurpose::Get {
                    self.cache_stats
                        .get_cache_bytes
                        .fetch_add(bytes, Ordering::Relaxed);
                }
                self.touch_cache(generation, index);
                return Ok(parts);
            }
            self.cache_stats.fallbacks.fetch_add(1, Ordering::Relaxed);
        } else if self.cfg.cache.is_some() {
            self.cache_stats.misses.fetch_add(1, Ordering::Relaxed);
        }
        let parts = self
            .read_durable_current(map, generation, index, chunk, None)
            .await?;
        if purpose == ReadPurpose::Get {
            self.cache_stats
                .get_durable_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        if self.cfg.cache.is_some() && cached.is_none() {
            self.maybe_populate(map, generation, index, chunk, &parts);
        }
        Ok(parts)
    }

    /// [`Self::read_durable`], following a move (Phase 3.8): a chunk not
    /// readable where the manifest read placed it may have been migrated
    /// or rebalanced since, and reconciliation may already have deleted
    /// its old shards. The record is read again; if it names another
    /// placement, the chunk is read there (once) before anything is
    /// reported as an integrity problem.
    pub(super) async fn read_durable_current(
        &self,
        map_in: &ClusterMap,
        generation: GenId,
        index: u32,
        chunk: &ChunkRecord,
        staging: Option<(&GroupRecord, &dataset::Retained)>,
    ) -> Result<Vec<Bytes>, S3Error> {
        // The record as it is now, if it differs from `tried` (a move;
        // a chunk can move again while it is followed, so up to a few).
        let current =
            async |tried: &ChunkRecord| match arca_lake_metadata::ops::object::read_chunk_record(
                self.meta.as_ref(),
                &generation,
                index,
            )
            .await
            {
                Ok(Some(now)) if now.chunk_id == tried.chunk_id && now != *tried => Some(now),
                _ => None,
            };
        let mut tried = chunk.clone();
        let mut map = None::<Arc<ClusterMap>>;
        let mut retried_membership = false;
        for attempt in 0..4 {
            let m: &ClusterMap = map.as_deref().unwrap_or(map_in);
            if let Some((target, _)) = staging {
                // A retry may follow a move to another durable tier. Never
                // use a decision for the old tier to read the new source.
                if !m
                    .groups
                    .get(&tried.placement.group_id)
                    .is_some_and(|g| !g.is_cache() && g.tier == self.cfg.tier)
                {
                    return Err(super::admission::refuse_staging("source_tier_mismatch"));
                }
                self.check_fill_admission(StagingMode::AdmittedFill, Some(target))?;
            }
            let read = self.read_durable_quiet(m, &tried).await;
            let impaired = !read.as_ref().is_ok_and(|r| r.missing.is_empty());
            // Repair can replace a member without rewriting the chunk
            // descriptor. Before reporting a failure against an old map,
            // retry once if this group's readers have actually changed.
            if !retried_membership
                && attempt < 3
                && impaired
                && let Ok(fresh) = self.map_up_to_date().await
                && fresh.version != m.version
            {
                let id = tried.placement.group_id;
                if fresh.groups.get(&id).map(|g| &g.members)
                    != m.groups.get(&id).map(|g| &g.members)
                    || fresh.alternates.get(&id) != m.alternates.get(&id)
                {
                    retried_membership = true;
                    map = Some(fresh);
                    continue;
                }
            }
            let moved = if impaired {
                current(&tried).await
            } else {
                None
            };
            // Collection may retire the descriptor and its shards while
            // the source RPC is in flight. Check before reporting missing
            // shards or queuing a repair for a deleted staging input.
            if impaired && let Some((_, root)) = staging {
                self.finish_readback(root, StagingMode::AdmittedFill, None)
                    .await?;
            }
            match read {
                // Shards missing where a moved chunk used to be are not an
                // integrity finding (reconciliation is deleting them).
                Ok(r) if moved.is_some() => {
                    self.integrity
                        .stats
                        .moved_reads
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(r.parts);
                }
                Ok(r) => return Ok(self.note_read(&tried, r)),
                Err(e) => {
                    let Some(now) = moved else {
                        // Still where it was read: a real failure.
                        let failure = self.note_failure(&tried, e);
                        return Err(if staging.is_some() {
                            StagingFailure::SourceRead.tag(failure)
                        } else {
                            failure
                        });
                    };
                    self.integrity
                        .stats
                        .moved_reads
                        .fetch_add(1, Ordering::Relaxed);
                    tried = now;
                    map = Some(self.map());
                }
            }
        }
        Err(s3_error!(
            ServiceUnavailable,
            "chunk moved repeatedly while being read; retry"
        ))
    }

    fn note_read(
        &self,
        chunk: &ChunkRecord,
        r: arca_lake_tiering::durable::CodedRead,
    ) -> Vec<Bytes> {
        if !r.missing.is_empty() {
            self.integrity
                .stats
                .degraded_reads
                .fetch_add(1, Ordering::Relaxed);
            self.report_integrity(chunk, Finding::MissingShard, &r.missing);
        }
        r.parts
    }

    fn note_failure(&self, chunk: &ChunkRecord, e: TierError) -> S3Error {
        match e {
            TierError::Unreadable { have, need } => {
                self.integrity
                    .stats
                    .unreadable_reads
                    .fetch_add(1, Ordering::Relaxed);
                self.report_integrity(chunk, Finding::UnrecoverableStripe, &[]);
                s3_error!(
                    InternalError,
                    "chunk unreadable: only {have} of {need} required shards available (data integrity error)"
                )
            }
            other => s3_error!(InternalError, "{other}"),
        }
    }

    /// The durable read itself, nothing reported.
    async fn read_durable_quiet(
        &self,
        map: &ClusterMap,
        chunk: &ChunkRecord,
    ) -> Result<arca_lake_tiering::durable::CodedRead, TierError> {
        let group = map.groups.get(&chunk.placement.group_id).ok_or_else(|| {
            TierError::Other(format!("unknown stripe group {}", chunk.placement.group_id))
        })?;
        let coder = self
            .coders
            .get(&chunk.scheme, chunk.data_shards, chunk.parity_shards)?;
        arca_lake_tiering::durable::read_chunk_alternates(
            &self.clients,
            group,
            &addr_of(map),
            map.alternates.get(&group.id).map_or(&[][..], Vec::as_slice),
            chunk,
            coder.as_ref(),
        )
        .await
    }

    /// Report a degraded or unreadable chunk to the stripe repair queue
    /// (RFC-008 §8.7), deduplicated per chunk and off the GET's path. A
    /// second detection of a chunk that already has a task is a no-op in
    /// metadata, so this is safe to race with the scrubber.
    fn report_integrity(&self, chunk: &ChunkRecord, reason: Finding, missing: &[usize]) {
        if !self.integrity.should_report(chunk.chunk_id, now_ms()) {
            self.integrity
                .stats
                .integrity_reports_dropped
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        let backend = self.clone();
        let group_id = chunk.placement.group_id;
        let chunk_id = chunk.chunk_id;
        let hints: Vec<u16> = missing
            .iter()
            .map(|i| u16::try_from(*i).unwrap_or(u16::MAX))
            .collect();
        tokio::spawn(async move {
            match arca_lake_metadata::ops::integrity::enqueue(
                backend.meta_repair.as_ref(),
                group_id,
                chunk_id,
                reason,
                &hints,
                now_ms(),
            )
            .await
            {
                Ok(_) => {
                    backend
                        .integrity
                        .stats
                        .integrity_reports
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(_) => {
                    backend
                        .integrity
                        .stats
                        .integrity_reports_dropped
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }

    /// A cache hit (clean or degraded), or `None` after invalidating a copy
    /// that could not be read or did not match its record.
    async fn try_cache_hit(
        &self,
        map: &Arc<ClusterMap>,
        generation: GenId,
        index: u32,
        chunk: &ChunkRecord,
        p: &CachePlacement,
    ) -> Option<Vec<Bytes>> {
        let Some(group) = map.groups.get(&p.group_id) else {
            self.cache_stats
                .fallback_unknown_group
                .fetch_add(1, Ordering::Relaxed);
            self.invalidate_cache(Arc::clone(map), None, generation, index, p.clone());
            return None;
        };
        let r = match tcache::read_cached(
            &self.clients,
            &self.coders,
            group,
            &addr_of(map),
            &generation,
            index,
            chunk,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                let counter = match e {
                    TierError::Unreadable { .. } => &self.cache_stats.fallback_unreadable,
                    TierError::Corrupt(_) => &self.cache_stats.fallback_corrupt,
                    TierError::Node { .. } => &self.cache_stats.fallback_node,
                    TierError::Meta(_) | TierError::Other(_) => {
                        &self.cache_stats.fallback_unknown_group
                    }
                };
                counter.fetch_add(1, Ordering::Relaxed);
                self.invalidate_cache(
                    Arc::clone(map),
                    Some(group.clone()),
                    generation,
                    index,
                    p.clone(),
                );
                return None;
            }
        };
        if !r.missing.is_empty() {
            self.cache_stats
                .degraded_hits
                .fetch_add(1, Ordering::Relaxed);
            self.repair_cache_shards(
                Arc::clone(map),
                group.clone(),
                generation,
                index,
                &r.parts,
                r.missing,
            );
        }
        Some(r.parts)
    }

    fn invalidate_cache(
        &self,
        map: Arc<ClusterMap>,
        group: Option<GroupRecord>,
        generation: GenId,
        index: u32,
        read: CachePlacement,
    ) {
        self.cache_stats
            .invalidations
            .fetch_add(1, Ordering::Relaxed);
        let backend = self.clone();
        tokio::spawn(async move {
            let _ = tcache::invalidate(
                backend.meta.as_ref(),
                &backend.clients,
                group.as_ref(),
                &addr_of(&map),
                &generation,
                index,
                &read,
            )
            .await;
        });
    }

    /// Read-triggered cache repair after a degraded hit (RFC-006 §5.9):
    /// rewrite the missing shards, bounded by a per-gateway concurrency
    /// limit; when no permit is free the repair is skipped (the next
    /// degraded hit retries).
    fn repair_cache_shards(
        &self,
        map: Arc<ClusterMap>,
        group: GroupRecord,
        generation: GenId,
        index: u32,
        parts: &[Bytes],
        missing: Vec<usize>,
    ) {
        let Ok(permit) = Arc::clone(&self.cache_state.repair_permits).try_acquire_owned() else {
            self.cache_stats
                .shard_repairs_skipped
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let parts = parts.to_vec();
        let backend = self.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let bytes = concat_frames(parts);
            let r = tcache::repair_shards(
                backend.meta.as_ref(),
                &backend.clients,
                &backend.coders,
                &group,
                &addr_of(&map),
                &generation,
                index,
                &bytes,
                &missing,
            )
            .await;
            match r {
                Ok(n) => {
                    backend
                        .cache_stats
                        .shards_repaired
                        .fetch_add(n as u64, Ordering::Relaxed);
                }
                Err(_) => {
                    backend
                        .cache_stats
                        .shard_repair_failures
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        });
    }

    /// Record a hit in the recency index, at most once per entry per
    /// `touch_interval` (per gateway).
    fn touch_cache(&self, generation: GenId, index: u32) {
        let now = now_ms();
        if !self.cache_state.should_touch(generation, index, now) {
            return;
        }
        let backend = self.clone();
        tokio::spawn(async move {
            let _ = arca_lake_metadata::ops::cache::touch(
                backend.meta.as_ref(),
                &generation,
                index,
                now,
            )
            .await;
        });
    }

    /// Admission control, then asynchronous population (never on the GET's
    /// critical path; failures only count, RFC-006 §5.3).
    fn maybe_populate(
        &self,
        map: &Arc<ClusterMap>,
        generation: GenId,
        index: u32,
        chunk: &ChunkRecord,
        parts: &[Bytes],
    ) {
        let Some(cfg) = self.cfg.cache.as_ref() else {
            return;
        };
        if cfg.max_cacheable_bytes > 0 && u64::from(chunk.len) > cfg.max_cacheable_bytes {
            self.cache_stats
                .admissions_rejected
                .fetch_add(1, Ordering::Relaxed);
            self.cache_stats
                .admission_rejected_size
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        if !self
            .cache_state
            .admit(generation, index, cfg.admit_after_misses)
        {
            self.cache_stats
                .admission_rejected_threshold
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        let cid = arca_lake_common::chunk_id(&generation, index);
        let Some(group) = tcache::choose_group(map.groups.values(), &cfg.tier, &cid).cloned()
        else {
            return;
        };
        if !self.cache_state.begin_populate(generation, index) {
            self.cache_stats
                .populations_deduplicated
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        let nodes: Vec<String> = group
            .members
            .iter()
            .filter_map(|m| map.node_addr(m.node_id).map(str::to_string))
            .collect();
        let backend = self.clone();
        let cfg = cfg.clone();
        let map = Arc::clone(map);
        let group = Arc::new(group);
        // Share the verified frames with the GET. Only a worker that
        // actually starts the job needs a contiguous chunk. Consume the
        // frames once and keep just the assembled bytes across retries.
        let parts = parts.to_vec();
        let payload = std::sync::LazyLock::new(move || concat_frames(parts));
        let attempt: super::popqueue::Attempt = Arc::new(move || {
            let backend = backend.clone();
            let cfg = cfg.clone();
            let map = Arc::clone(&map);
            let group = Arc::clone(&group);
            let bytes = Bytes::clone(&payload);
            Box::pin(async move {
                tcache::populate(
                    backend.meta.as_ref(),
                    &backend.clients,
                    &backend.coders,
                    &cfg,
                    &group,
                    &addr_of(&map),
                    &generation,
                    index,
                    bytes,
                    now_ms(),
                )
                .await
            })
        });
        self.pop_queue.enqueue(super::popqueue::Job {
            nodes,
            attempt,
            done: self.population_done(generation, index),
        });
    }

    /// The completion callback of a queued population: releases the dedup
    /// marker and counts the outcome.
    fn population_done(&self, generation: GenId, index: u32) -> super::popqueue::Done {
        let done_backend = self.clone();
        Box::new(move |r| {
            done_backend.cache_state.end_populate(generation, index);
            let stats = &done_backend.cache_stats;
            match r {
                None => {
                    stats.populations_skipped.fetch_add(1, Ordering::Relaxed);
                }
                Some(Ok(tcache::PopulateOutcome::Inserted)) => {
                    stats.populated.fetch_add(1, Ordering::Relaxed);
                }
                Some(Ok(tcache::PopulateOutcome::AlreadyPresent)) => {}
                Some(Ok(tcache::PopulateOutcome::Rejected(PopulateRejection::InvalidUsage))) => {
                    stats.population_failures.fetch_add(1, Ordering::Relaxed);
                    stats
                        .population_failures_meta
                        .fetch_add(1, Ordering::Relaxed);
                }
                Some(Ok(tcache::PopulateOutcome::Rejected(why))) => {
                    stats.admissions_rejected.fetch_add(1, Ordering::Relaxed);
                    let counter = if why == PopulateRejection::OverCapacity {
                        &stats.admission_rejected_capacity
                    } else {
                        &stats.admission_rejected_generation
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                Some(Err(e)) => {
                    tracing::debug!(error = %e, index, "cache population failed");
                    stats.population_failures.fetch_add(1, Ordering::Relaxed);
                    let counter = match e {
                        TierError::Node { .. } => &stats.population_failures_node,
                        TierError::Corrupt(_) => &stats.population_failures_corrupt,
                        _ => &stats.population_failures_meta,
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
    }

    /// Coalesced access record for automatic tiering (RFC-006 §5.8).
    pub(super) fn note_access(&self, generation: GenId) {
        if !self.cfg.record_access {
            return;
        }
        // ADR-0035 §10.3: no record while tiering is confirmed disabled.
        if !self
            .cluster
            .access_recording_required(self.cfg.access.lease_skew_ms)
        {
            self.access
                .stats
                .unrecorded
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return;
        }
        let now = now_ms();
        if !self.cfg.access.legacy {
            self.access.note(generation, now);
            return;
        }
        // Earlier releases' path (`--access-records legacy`): one task and
        // one transaction per flushed generation.
        let Some(reads) = self.cache_state.flush_access(generation, now) else {
            return;
        };
        let backend = self.clone();
        tokio::spawn(async move {
            let _ = object::record_access(backend.meta.as_ref(), &generation, now, reads).await;
        });
    }

    /// Every `(generation, index, chunk record, cache placement)` of the
    /// current version of `bucket/key`, parts resolved (RFC-006 §5.5 tooling).
    async fn all_chunks(
        &self,
        bucket: &str,
        key: &str,
    ) -> Result<(Manifest, Vec<PrefetchChunk>), S3Error> {
        let manifest = object::read_manifest(self.meta.as_ref(), bucket, key, None)
            .await
            .map_err(meta_err)?
            .ok_or_else(|| s3_error!(NoSuchKey))?;
        check_root_layout(&manifest)?;
        let mut source = ChunkSource {
            root: (!manifest.parts.is_empty()).then(|| Box::new(manifest.header.clone())),
            inline: std::collections::VecDeque::new(),
            parts: manifest.parts.iter().cloned().collect(),
            start: 0,
            end: manifest.header.size,
        };
        let g = manifest.pointer.generation;
        let mut placements = manifest.cache.as_slice();
        for (i, c) in &manifest.chunks {
            let cached = placement_at(&mut placements, *i);
            source.inline.push_back((g, *i, c.clone(), cached));
        }
        let mut out = Vec::new();
        while let Some(c) = source.next(self).await? {
            out.push(c);
        }
        Ok((manifest, out))
    }

    /// Populate every chunk of the current version of `bucket/key`
    /// synchronously (RFC-006 §5.5). Returns how many chunks are now
    /// recorded as cached.
    ///
    /// # Errors
    ///
    /// Missing object, no cache tier, or read errors.
    pub async fn prefetch(&self, bucket: &str, key: &str) -> Result<usize, S3Error> {
        let (_, chunks) = self.all_chunks(bucket, key).await?;
        self.fill_chunks(&chunks, None, None, &mut None)
            .await
            .map(|_| chunks.len())
    }

    /// Populate and read back one retained version without pinning it.
    /// Each chunk is verified separately; this is not a reservation or snapshot.
    /// Both limits cover the entire input, including existing copies. Bytes
    /// are logical object bytes, not physical cache usage or wire traffic.
    ///
    /// # Errors
    ///
    /// Missing or mutable version, exceeded limit, failed admission, unreadable or degraded
    /// cache copy, changed placement during read-back, or metadata failure.
    pub async fn prefetch_version(
        &self,
        bucket: &str,
        key: &str,
        version: &str,
        max_chunks: usize,
        max_bytes: u64,
    ) -> Result<usize, S3Error> {
        if !dataset::valid_version(version) {
            return Err(s3_error!(InvalidArgument, "expected a retained version ID"));
        }
        let store = self.meta.as_ref();
        let dataset::Lookup::Object(bound) = dataset::resolve(store, bucket, key, version)
            .await
            .map_err(meta_err)?
        else {
            return Err(s3_error!(NoSuchVersion));
        };
        self.prefetch_retained(&bound, max_chunks, max_bytes).await
    }

    /// Fill a previously resolved planner entry without scanning its version
    /// history again. The caller must use the same metadata store. The paged
    /// traversal rechecks the binding before the first storage request.
    ///
    /// # Errors
    ///
    /// As [`Self::prefetch_version`], including loss of the original binding.
    pub async fn prefetch_retained(
        &self,
        bound: &dataset::Retained,
        max_chunks: usize,
        max_bytes: u64,
    ) -> Result<usize, S3Error> {
        self.check_retained(
            bound,
            (max_chunks, max_bytes),
            StagingMode::Fill,
            None,
            &mut None,
            &mut StagingTimings::default(),
        )
        .await
        .map(|(chunks, _, _)| chunks)
    }

    async fn retained_chunks(
        &self,
        bound: &dataset::Retained,
        max_chunks: usize,
    ) -> Result<StagedChunks, S3Error> {
        let store = self.meta.as_ref();
        let result = bound.verification_records(store, max_chunks).await;
        let (records, start) = retained_result(store, bound, result).await?;
        let first = match start {
            dataset::VerificationStart::Empty => None,
            dataset::VerificationStart::First(copy, version) => Some((copy, version)),
        };
        Ok(StagedChunks { records, first })
    }

    pub(super) async fn check_retained(
        &self,
        bound: &dataset::Retained,
        (max_chunks, max_bytes): (usize, u64),
        mode: StagingMode,
        gate: Option<&FillGate>,
        stop: &mut StopCheck<'_>,
        timings: &mut StagingTimings,
    ) -> Result<(usize, u64, std::time::Duration), S3Error> {
        if bound.version().size > max_bytes {
            return Err(s3_error!(InvalidArgument, "dataset byte limit exceeded"));
        }
        self.check_fill_admission(mode, None)?;
        let observed = gate.map(|g| g.completed.load(Ordering::Acquire));
        // Sample only while idle. Never hold a writer lock over the
        // speculative traversal: warm readers must remain independent.
        let idle = gate.and_then(|g| g.writer.try_lock().ok().map(|guard| *guard));
        let mut chunks = timed(
            &mut timings.records,
            self.retained_chunks(bound, max_chunks),
        )
        .await?;
        let mut waited = std::time::Duration::ZERO;
        let needs_fill =
            mode != StagingMode::Verify && chunks.records.iter().any(|c| c.3.is_none());
        let inserted = if needs_fill {
            let staged = (mode, bound);
            if let Some(gate) = gate {
                let (mut guard, reuse) = if let Ok(guard) = gate.writer.try_lock() {
                    let unchanged = idle == Some(*guard);
                    (guard, unchanged)
                } else {
                    let start = std::time::Instant::now();
                    let guard = gate.wait_for_writer(stop).await?;
                    waited = start.elapsed();
                    (guard, false)
                };
                if observed == Some(gate.completed.load(Ordering::Acquire)) {
                    *guard = guard.wrapping_add(1);
                    // An intervening writer can leave partial copies without
                    // advancing completed. Discard stale routing and records.
                    if !reuse {
                        drop(chunks);
                        chunks = timed(
                            &mut timings.records,
                            self.retained_chunks(bound, max_chunks),
                        )
                        .await?;
                    }
                    let inserted =
                        timed(&mut timings.fill, self.fill_staged(&chunks, staged, stop)).await?;
                    gate.completed.fetch_add(1, Ordering::Release);
                    inserted
                } else {
                    // Use our own immutable chunk records. A lost placement
                    // or binding still fails the checks below.
                    0
                }
            } else {
                timed(&mut timings.fill, self.fill_staged(&chunks, staged, stop)).await?
            }
        } else {
            0
        };
        // A peer can complete while we wait, or win publication even
        // when our own fill inserts zero bytes. Always re-read in either case.
        if needs_fill {
            chunks.first = None;
        }
        let mut readback = std::time::Duration::ZERO;
        let start = std::time::Instant::now();
        let result = self
            .verify_staged_chunks(bound, &mut chunks, mode, stop, &mut readback)
            .await;
        timings.verification_checks += start.elapsed().saturating_sub(readback);
        timings.readback += readback;
        result?;
        Ok((chunks.records.len(), inserted, waited))
    }

    async fn finish_readback(
        &self,
        bound: &dataset::Retained,
        mode: StagingMode,
        last: Option<dataset::VerifiedCopy<'_>>,
    ) -> Result<(), S3Error> {
        let store = self.meta.as_ref();
        let incarnation = self.cluster.incarnation;
        let active = mode == StagingMode::AdmittedFill;
        let checking_copy = last.is_some();
        let result = bound
            .confirm_readback(store, incarnation, active, last)
            .await;
        let status = match result {
            Err(error @ MetaError::Codec(_)) if checking_copy => {
                // Separate corrupt placement metadata from an unreadable
                // cluster or root record. A successful probe alone must
                // never credit a chunk whose final check failed.
                let probe = bound
                    .confirm_readback(store, incarnation, active, None)
                    .await;
                match probe.map_err(binding_read_error)? {
                    dataset::Readback::Confirmed => {
                        return Err(StagingFailure::RetainedMetadata.tag(meta_err(error)));
                    }
                    changed => changed,
                }
            }
            // A codec failure with a copy was isolated above.
            other => other.map_err(binding_read_error)?,
        };
        match status {
            dataset::Readback::Confirmed => Ok(()),
            dataset::Readback::VersionGone => {
                Err(StagingFailure::VersionGone.tag(s3_error!(NoSuchVersion)))
            }
            dataset::Readback::ClusterChanged => Err(StagingFailure::ClusterChanged.tag(
                s3_error!(OperationAborted, "cluster changed during verification"),
            )),
            dataset::Readback::TargetChanged => Err(StagingFailure::TargetChanged.tag(s3_error!(
                InternalError,
                "cache copy changed during verification"
            ))),
        }
    }

    // These reads do not share a snapshot with the root binding. On
    // decode failure, check for concurrent collection before reporting
    // corruption. Never turn the failed read into a success.
    async fn checked_observation<T>(
        &self,
        bound: &dataset::Retained,
        mode: StagingMode,
        result: Result<T, MetaError>,
    ) -> Result<T, S3Error> {
        match result {
            Err(error @ MetaError::Codec(_)) => {
                self.finish_readback(bound, mode, None).await?;
                Err(StagingFailure::RetainedMetadata.tag(meta_err(error)))
            }
            other => other.map_err(staging_read_error),
        }
    }

    async fn verify_staged_chunks(
        &self,
        bound: &dataset::Retained,
        staged: &mut StagedChunks,
        mode: StagingMode,
        stop: &mut StopCheck<'_>,
        readback: &mut std::time::Duration,
    ) -> Result<(), S3Error> {
        let store = self.meta.as_ref();
        let cfg = self
            .cfg
            .cache
            .as_ref()
            .ok_or_else(|| s3_error!(InternalError, "no cache tier configured"))?;
        let mut map = self.map();
        let chunks = &staged.records;
        let mut target = staged.first.take();
        for (position, (generation, index, chunk, _)) in chunks.iter().enumerate() {
            checkpoint(stop)?;
            // Only the traversal's first observation shares a read version
            // with the root binding. A fill or map refresh discards it.
            let bound_target = position == 0
                && target
                    .as_ref()
                    .is_some_and(|(_, version)| *version == map.version);
            let (copy, version) = if let Some(observation) = target.take() {
                observation
            } else {
                let result = meta_cache::get_with_map_version(store, generation, *index).await;
                self.checked_observation(bound, mode, result).await?
            };
            let copy = if version == map.version {
                copy
            } else {
                let refreshed = self.refresh_map().await;
                map = self.checked_observation(bound, mode, refreshed).await?;
                // A replacement may have published while the map loaded.
                let result = meta_cache::get(store, generation, *index).await;
                self.checked_observation(bound, mode, result).await?
            };
            let (copy, group) = match verification_target(copy.as_ref(), &map, &cfg.tier) {
                Ok(pair) => pair,
                Err(error) => {
                    // A later placement observation has no root binding.
                    // A deleted version cannot be recovered by changing tier.
                    if !bound_target {
                        self.finish_readback(bound, mode, None).await?;
                    }
                    return Err(error);
                }
            };
            if let Err(e) = timed(
                readback,
                tcache::verify_cached(
                    &self.clients,
                    &self.coders,
                    group,
                    &addr_of(&map),
                    generation,
                    *index,
                    chunk,
                ),
            )
            .await
            {
                // Collection can remove the physical shard before the RPC
                // returns. A live binding still leaves the read failed.
                self.finish_readback(bound, mode, None).await?;
                return Err(StagingFailure::ReadBack
                    .tag(s3_error!(InternalError, "cache verification failed: {e}")));
            }
            let verified = dataset::VerifiedCopy {
                generation,
                index: *index,
                copy,
                group,
            };
            let Some((owner, next_index, _, _)) = chunks.get(position + 1) else {
                return self.finish_readback(bound, mode, Some(verified)).await;
            };
            let result = verified.confirm_and_next(store, owner, *next_index).await;
            target = self.checked_observation(bound, mode, result).await?;
            if target.is_none() {
                // Collection may have withdrawn the copy along with its
                // root. Recheck only on failure; a live root cannot turn
                // the failed placement check into a successful read.
                self.finish_readback(bound, mode, None).await?;
                return Err(StagingFailure::TargetChanged.tag(s3_error!(
                    InternalError,
                    "cache copy changed during verification"
                )));
            }
        }
        self.finish_readback(bound, mode, None).await
    }

    fn check_fill_admission(
        &self,
        mode: StagingMode,
        target: Option<&GroupRecord>,
    ) -> Result<(), S3Error> {
        if mode == StagingMode::AdmittedFill {
            if self.cluster.phase() != Some(arca_lake_metadata::records::ClusterPhase::Active) {
                return Err(super::admission::refuse_staging("cluster_inactive"));
            }
            if let Some(reason) = self
                .cluster
                .admission
                .staging_refusal(target.map(|g| (g.tier.as_str(), g.id)))
            {
                return Err(super::admission::refuse_staging(reason));
            }
        }
        Ok(())
    }

    // A short-lived admin process may not have a delete fence. Avoid
    // writing a copy we already know cannot be recorded. The insertion
    // transaction still checks usage after I/O; this is not a reservation.
    async fn staging_needs_copy(
        &self,
        bound: &dataset::Retained,
        cfg: &CacheTierConfig,
        group: &GroupRecord,
        generation: &GenId,
        index: u32,
        len: u32,
    ) -> Result<bool, S3Error> {
        use meta_cache::StagingProbe;
        let usage = match meta_cache::staging_probe(
            self.meta.as_ref(),
            bound,
            group,
            generation,
            index,
            self.cluster.incarnation,
        )
        .await
        {
            Ok(StagingProbe::Present) => return Ok(false),
            Ok(StagingProbe::VersionGone) => {
                return Err(StagingFailure::VersionGone.tag(s3_error!(NoSuchVersion)));
            }
            Ok(StagingProbe::TargetChanged) => {
                return Err(StagingFailure::TargetChanged
                    .tag(s3_error!(InternalError, "cache group changed")));
            }
            Ok(StagingProbe::OtherTier) => {
                return Err(StagingFailure::OtherTier
                    .tag(s3_error!(InvalidArgument, "copy on another cache tier")));
            }
            Ok(StagingProbe::InvalidUsage) => {
                return Err(StagingFailure::UsageUnavailable
                    .tag(s3_error!(InternalError, "invalid cache usage counter")));
            }
            Ok(StagingProbe::Missing(usage)) => usage,
            Err(e) => return Err(placement_failure(&e).tag(meta_err(e))),
        };
        let charge = tcache::protected_bytes(&self.coders, group, len)
            .map_err(|_| s3_error!(InternalError, "cannot estimate cache charge"))?;
        if meta_cache::fits_capacity(usage, charge, cfg.capacity_bytes) {
            return Ok(true);
        }
        self.cache_stats
            .sync_rejected_capacity
            .fetch_add(1, Ordering::Relaxed);
        Err(StagingFailure::Capacity.tag(s3_error!(
            InternalError,
            "cache admission rejected: over capacity"
        )))
    }

    fn population_rejected(&self, why: PopulateRejection) -> S3Error {
        let reason = match why {
            PopulateRejection::OverCapacity => {
                self.cache_stats
                    .sync_rejected_capacity
                    .fetch_add(1, Ordering::Relaxed);
                StagingFailure::Capacity
            }
            PopulateRejection::InvalidUsage => StagingFailure::UsageUnavailable,
            PopulateRejection::GroupChanged => StagingFailure::TargetChanged,
            PopulateRejection::GenerationGone => StagingFailure::VersionGone,
        };
        reason.tag(s3_error!(InternalError, "cache admission rejected: {why}"))
    }

    async fn fill_staged(
        &self,
        chunks: &StagedChunks,
        staged: (StagingMode, &dataset::Retained),
        stop: &mut StopCheck<'_>,
    ) -> Result<u64, S3Error> {
        // Only admitted fills check the selected group in a fresh probe
        // before source I/O. Use the execution traversal's routing version,
        // never a preflight placement or an observation from before a wait.
        let routing = chunks
            .first
            .as_ref()
            .filter(|_| staged.0 == StagingMode::AdmittedFill)
            .map(|(_, version)| *version);
        self.fill_chunks(&chunks.records, Some(staged), routing, stop)
            .await
    }

    // Logical bytes inserted by this call. Do not credit a concurrent winner.
    async fn fill_chunks(
        &self,
        chunks: &[PrefetchChunk],
        staged: Option<(StagingMode, &dataset::Retained)>,
        routing: Option<u64>,
        stop: &mut StopCheck<'_>,
    ) -> Result<u64, S3Error> {
        let Some(cfg) = self.cfg.cache.as_ref() else {
            return Err(s3_error!(InternalError, "no cache tier configured"));
        };
        self.map_for_version(routing)
            .await
            .map_err(staging_read_error)?;
        // A bounded retained reader can race population for the last
        // chunk. Fence its publication without requiring controller
        // admission or adding probes to the ordinary reader path.
        let mode = staged.map_or(StagingMode::Fill, |(mode, _)| mode);
        let admitted =
            staged.and_then(|(m, root)| (m == StagingMode::AdmittedFill).then_some(root));
        let capacity = match staged {
            Some((_, root)) if admitted.is_some() || cfg.capacity_bytes != 0 => {
                tcache::CapacityCheck::Staging(cfg.capacity_bytes, root)
            }
            _ => tcache::CapacityCheck::Snapshot(cfg.capacity_bytes),
        };
        let mut inserted = 0;
        for (generation, index, chunk, placement) in chunks {
            if placement.is_some() {
                continue;
            }
            checkpoint(stop)?;
            if cfg.max_cacheable_bytes != 0 && u64::from(chunk.len) > cfg.max_cacheable_bytes {
                return Err(StagingFailure::ChunkLimit
                    .tag(s3_error!(InvalidArgument, "chunk exceeds cache size limit")));
            }
            let map = self.map();
            let cid = arca_lake_common::chunk_id(generation, *index);
            let Some(group) = tcache::choose_group(map.groups.values(), &cfg.tier, &cid) else {
                return Err(StagingFailure::TargetChanged.tag(s3_error!(
                    InternalError,
                    "no active cache group on tier {}",
                    cfg.tier
                )));
            };
            self.check_fill_admission(mode, Some(group))?;
            let needs_copy =
                |root| self.staging_needs_copy(root, cfg, group, generation, *index, chunk.len);
            if let Some(root) = admitted {
                if !needs_copy(root).await? {
                    continue;
                }
                // A stop can arrive during the metadata probe. Avoid
                // starting a durable stripe read just to discard it.
                checkpoint(stop)?;
            }
            let parts = self
                .read_durable_current(
                    &map,
                    *generation,
                    *index,
                    chunk,
                    admitted.map(|root| (group, root)),
                )
                .await?;
            if parts.len() > 1 {
                checkpoint(stop)?;
            }
            let bytes = concat_frames(parts);
            checkpoint(stop)?;
            self.check_fill_admission(mode, Some(group))?;
            // A slow source read can outlive the phase, capacity decision
            // or another writer's publication. Avoid a stale shard write.
            if let Some(root) = admitted {
                if !needs_copy(root).await? {
                    continue;
                }
                checkpoint(stop)?;
                self.check_fill_admission(mode, Some(group))?;
            }
            match tcache::populate_with_limit(
                self.meta.as_ref(),
                &self.clients,
                &self.coders,
                &cfg.tier,
                capacity,
                group,
                &addr_of(&map),
                generation,
                *index,
                bytes,
                now_ms(),
            )
            .await
            {
                Ok(tcache::PopulateOutcome::Inserted) => {
                    let bytes = u64::from(chunk.len);
                    self.cache_stats
                        .sync_inserted_bytes
                        .fetch_add(bytes, Ordering::Relaxed);
                    inserted += bytes;
                }
                Ok(tcache::PopulateOutcome::AlreadyPresent) => {}
                Ok(tcache::PopulateOutcome::Rejected(why)) => {
                    return Err(self.population_rejected(why));
                }
                Err(e) => return Err(population_error(mode, e)),
            }
        }
        Ok(inserted)
    }

    /// Prefetch and pin the current version of `bucket/key`.
    ///
    /// # Errors
    ///
    /// As [`Self::prefetch`].
    pub async fn pin(&self, bucket: &str, key: &str) -> Result<usize, S3Error> {
        let (manifest, chunks) = self.all_chunks(bucket, key).await?;
        self.fill_chunks(&chunks, None, None, &mut None).await?;
        self.set_pinned(&manifest, true).await?;
        Ok(chunks.len())
    }

    /// Unpin the current version of `bucket/key` (entries become evictable).
    ///
    /// # Errors
    ///
    /// Missing object or metadata errors.
    pub async fn unpin(&self, bucket: &str, key: &str) -> Result<usize, S3Error> {
        let manifest = object::read_manifest(self.meta.as_ref(), bucket, key, None)
            .await
            .map_err(meta_err)?
            .ok_or_else(|| s3_error!(NoSuchKey))?;
        self.set_pinned(&manifest, false).await
    }

    async fn set_pinned(&self, manifest: &Manifest, pinned: bool) -> Result<usize, S3Error> {
        let mut gens = vec![manifest.pointer.generation];
        gens.extend(manifest.parts.iter().map(|p| p.generation));
        let mut n = 0;
        for g in gens {
            n += arca_lake_metadata::ops::cache::set_pinned(self.meta.as_ref(), &g, pinned)
                .await
                .map_err(meta_err)?;
        }
        Ok(n)
    }

    /// Run LRU eviction of the configured cache tier (RFC-006 §5.4).
    ///
    /// # Errors
    ///
    /// No cache tier, or metadata errors.
    pub async fn evict(&self) -> Result<tcache::EvictReport, S3Error> {
        let cfg = self
            .cfg
            .cache
            .clone()
            .ok_or_else(|| s3_error!(InternalError, "no cache tier configured"))?;
        let map = self.map_up_to_date().await.map_err(meta_err)?;
        tcache::evict_tier(
            self.meta.as_ref(),
            &self.clients,
            &cfg,
            &map.groups,
            &addr_of(&map),
        )
        .await
        .map_err(|e| s3_error!(InternalError, "{e}"))
    }

    /// The cache tier configuration, if any.
    #[must_use]
    pub fn cache_config(&self) -> Option<&CacheTierConfig> {
        self.cfg.cache.as_ref()
    }
}
