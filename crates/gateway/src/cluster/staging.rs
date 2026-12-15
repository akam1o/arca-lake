//! Process-local traversal of operator-resolved retained versions.
//! No controller lease, persistent job records, pins or reservations.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use arca_lake_metadata::KvStore;
use arca_lake_metadata::ops::dataset::Retained;
use arca_lake_metadata::records::GenId;
use s3s::{S3Error, s3_error};

use super::ClusterBackend;
use super::backend::{meta_err, now_ms};

/// Whether this pass may write missing copies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagingMode {
    /// Populate missing placements and read back the cache.
    Fill,
    /// Only inspect the cache. A missing copy fails the step.
    Verify,
}

/// Observations from the current pass, not a guarantee of future residency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StagingProgress {
    /// Operation performed for every entry in this pass.
    pub mode: StagingMode,
    /// Number of distinct retained inputs in the batch.
    pub entries: usize,
    /// Length of the successfully checked prefix; also the next input index.
    pub checked: usize,
    /// Total chunks read back in that prefix.
    pub chunks: usize,
    /// Logical input bytes in that prefix, including already cached inputs.
    pub bytes: u64,
    /// Newly inserted logical bytes in successfully verified inputs only.
    pub inserted_bytes: u64,
    /// Wall-clock completion time of the last successful step, in Unix ms.
    pub last_checked_ms: Option<u64>,
}

impl StagingProgress {
    fn empty(mode: StagingMode, entries: usize) -> Self {
        Self {
            mode,
            entries,
            checked: 0,
            chunks: 0,
            bytes: 0,
            inserted_bytes: 0,
            last_checked_ms: None,
        }
    }
}

struct Entry<'a> {
    binding: &'a Retained,
    chunks: usize,
    // Valid only for positions in the current reader window.
    reader_inserted: u64,
}

async fn preflight<'a, S: KvStore>(
    store: &S,
    binding: &'a Retained,
    budget: usize,
) -> Result<Entry<'a>, S3Error> {
    let mut remaining = budget;
    if !binding
        .visit_chunks(store, &mut remaining, |_| {})
        .await
        .map_err(meta_err)?
    {
        return Err(s3_error!(NoSuchVersion));
    }
    Ok(Entry {
        binding,
        chunks: budget - remaining,
        reader_inserted: 0,
    })
}

/// Usage of an in-process staging pool, not a cache occupancy estimate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StagingUsage {
    /// Live batch handles, including completed passes awaiting release.
    pub jobs: usize,
    /// Distinct object generations held by at least one job.
    pub generations: usize,
    /// Logical bytes, charged once per distinct retained generation.
    pub bytes: u64,
    /// Chunk observations, charged once per distinct retained generation.
    pub chunks: usize,
}

#[derive(Default)]
struct Active {
    usage: StagingUsage,
    pending: usize,
    owners: HashMap<GenId, Charge>,
}

// A pending admission owns a job slot but no generation charges. Drop on
// cancellation or preflight failure; transfer under the same accounting lock.
struct PreflightSlot<'a>(Option<&'a Mutex<Active>>);

impl Drop for PreflightSlot<'_> {
    fn drop(&mut self) {
        if let Some(pool) = self.0 {
            pool.lock().unwrap_or_else(PoisonError::into_inner).pending -= 1;
        }
    }
}

struct Charge {
    jobs: usize,
    bytes: u64,
    chunks: usize,
    fill: Option<Arc<super::read::FillGate>>,
}

/// A single backend's process-local work budget. Sharing input versions
/// saves logical budget; this does not reserve physical cache space, pin
/// copies or coordinate independent processes. Fills of the same generation
/// are serialized within this pool and each waiter verifies its own copy.
pub struct StagingPool<'a, S> {
    backend: &'a ClusterBackend<S>,
    max_jobs: usize,
    max_chunks: usize,
    max_bytes: u64,
    active: Mutex<Active>,
}

impl<'a, S: KvStore + 'static> StagingPool<'a, S> {
    /// Set ceilings for pending plus live jobs and the union of admitted inputs.
    #[must_use]
    pub fn new(
        backend: &'a ClusterBackend<S>,
        max_jobs: usize,
        max_chunks: usize,
        max_bytes: u64,
    ) -> Self {
        Self {
            backend,
            max_jobs,
            max_chunks,
            max_bytes,
            active: Mutex::default(),
        }
    }

    /// Current usage. Dropping the last handle for a version frees its charge.
    #[must_use]
    pub fn usage(&self) -> StagingUsage {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .usage
    }

    /// Jobs currently validating metadata. These count against the job limit
    /// but are not yet included in [`Self::usage`].
    #[must_use]
    pub fn pending(&self) -> usize {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pending
    }

    /// Claim a job slot before metadata I/O, then admit the whole batch or none.
    /// Cancelling this future releases its pending slot.
    /// Drop the returned handle to release its share, even after interruption.
    ///
    /// # Errors
    ///
    /// As [`StagingBatch::new`], or `SlowDown` if active jobs leave insufficient budget.
    pub async fn admit<'b>(
        &'b self,
        bindings: &[&'b Retained],
        mode: StagingMode,
    ) -> Result<StagingBatch<'b, S>, S3Error> {
        let mut slot = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            if active.pending >= self.max_jobs - active.usage.jobs {
                return Err(s3_error!(SlowDown, "staging job limit reached"));
            }
            active.pending += 1;
            PreflightSlot(Some(&self.active))
        };
        let mut batch = StagingBatch::new(
            self.backend,
            bindings,
            self.max_chunks,
            self.max_bytes,
            mode,
        )
        .await?;
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        active.pending -= 1;
        slot.0 = None;
        let mut next = active.usage;
        next.jobs += 1;
        for entry in &batch.entries {
            let version = entry.binding.version();
            if let Some(charge) = active.owners.get(&version.generation) {
                if charge.bytes != version.size || charge.chunks != entry.chunks {
                    return Err(s3_error!(InternalError, "inconsistent shared generation"));
                }
            } else {
                if version.size > self.max_bytes - next.bytes
                    || entry.chunks > self.max_chunks - next.chunks
                {
                    return Err(s3_error!(SlowDown, "staging input budget exhausted"));
                }
                next.bytes += version.size;
                next.chunks += entry.chunks;
            }
        }
        for entry in &batch.entries {
            let version = entry.binding.version();
            active
                .owners
                .entry(version.generation)
                .or_insert(Charge {
                    jobs: 0,
                    bytes: version.size,
                    chunks: entry.chunks,
                    fill: None,
                })
                .jobs += 1;
        }
        next.generations = active.owners.len();
        active.usage = next;
        batch.pool = Some(&self.active);
        Ok(batch)
    }
}

/// A bounded, sequential staging pass. Drop to cancel; ordinary cache
/// eviction owns cleanup. Keep the batch to retry an interrupted step.
pub struct StagingBatch<'a, S> {
    backend: &'a ClusterBackend<S>,
    entries: Vec<Entry<'a>>,
    progress: StagingProgress,
    pool: Option<&'a Mutex<Active>>,
}

impl<S> Drop for StagingBatch<'_, S> {
    fn drop(&mut self) {
        let Some(pool) = self.pool else { return };
        let mut active = pool.lock().unwrap_or_else(PoisonError::into_inner);
        for entry in &self.entries {
            let version = entry.binding.version();
            let charge = active
                .owners
                .get_mut(&version.generation)
                .expect("admitted generation");
            charge.jobs -= 1;
            if charge.jobs == 0 {
                active.owners.remove(&version.generation);
                active.usage.bytes -= version.size;
                active.usage.chunks -= entry.chunks;
            }
        }
        active.usage.generations = active.owners.len();
        active.usage.jobs -= 1;
    }
}

impl<'a, S: KvStore + 'static> StagingBatch<'a, S> {
    /// Hand this batch to one reader. Indices always refer to the original
    /// binding order. The full batch stays charged until the reader drops it.
    /// No I/O runs in the background. Zero lookahead disables speculation.
    #[must_use]
    pub fn reader(self, epoch: u64, lookahead: usize, max_ahead_bytes: u64) -> ReaderWindow<'a, S> {
        ReaderWindow {
            order: (0..self.entries.len()).collect(),
            batch: self,
            epoch,
            lookahead,
            max_ahead_bytes,
            consumed: 0,
            next: 0,
            ahead_bytes: 0,
            stats: ReaderStats::default(),
        }
    }

    /// Preflight the entire input before any storage I/O. Resolve bindings
    /// against this backend's metadata store. Limits count logical inputs,
    /// not protected bytes; cache admission is checked separately at fill.
    ///
    /// # Errors
    ///
    /// Empty, duplicate, missing, inconsistent or over-budget inputs, a
    /// disabled cache, more than 10,000 entries, or metadata errors.
    pub async fn new(
        backend: &'a ClusterBackend<S>,
        bindings: &[&'a Retained],
        max_chunks: usize,
        max_bytes: u64,
        mode: StagingMode,
    ) -> Result<Self, S3Error> {
        if backend.cfg.cache.is_none() {
            return Err(s3_error!(InvalidArgument, "no cache tier configured"));
        }
        if !(1..=10_000).contains(&bindings.len()) {
            return Err(s3_error!(InvalidArgument, "expected 1 to 10000 entries"));
        }
        let mut seen = HashSet::new();
        let mut bytes = max_bytes;
        for binding in bindings {
            if !seen.insert(binding.version().generation) {
                return Err(s3_error!(InvalidArgument, "duplicate dataset generation"));
            }
            bytes = bytes
                .checked_sub(binding.version().size)
                .ok_or_else(|| s3_error!(InvalidArgument, "dataset byte limit exceeded"))?;
        }
        let mut remaining = max_chunks;
        let mut entries = Vec::with_capacity(bindings.len());
        let store = backend.meta.as_ref();
        for window in bindings.chunks(8) {
            // Only overlap reads with disjoint, prepaid observation budgets.
            // A multipart root has no aggregate count: walk that window
            // serially so no concurrent traversal can overspend the limit.
            let Some(counts) = window
                .iter()
                .map(|b| b.declared_chunks())
                .collect::<Option<Vec<_>>>()
            else {
                for &binding in window {
                    let entry = preflight(store, binding, remaining).await?;
                    remaining -= entry.chunks;
                    entries.push(entry);
                }
                continue;
            };
            let mut reads = Vec::with_capacity(window.len());
            for (&binding, chunks) in window.iter().zip(counts) {
                remaining = remaining
                    .checked_sub(chunks)
                    .ok_or_else(|| s3_error!(InvalidArgument, "dataset chunk limit exceeded"))?;
                reads.push(preflight(store, binding, chunks));
            }
            // Preserve manifest order even if a later read completes first.
            for result in futures::future::join_all(reads).await {
                entries.push(result?);
            }
        }
        Ok(Self {
            backend,
            entries,
            progress: StagingProgress::empty(mode, bindings.len()),
            pool: None,
        })
    }

    /// Current prefix, including all steps completed before a failed retry.
    #[must_use]
    pub fn progress(&self) -> StagingProgress {
        self.progress
    }

    /// Start a new pass over the same bindings. No coverage carries over.
    pub fn restart(&mut self, mode: StagingMode) {
        self.progress = StagingProgress::empty(mode, self.entries.len());
    }

    /// Verify one input, returning `false` only at the end. There is no
    /// await between a successful read-back and advancing the cursor.
    ///
    /// # Errors
    ///
    /// Source or cache loss, admission refusal, or read failure. The cursor
    /// stays on that input. Partial writes can remain as evictable copies.
    pub async fn advance(&mut self) -> Result<bool, S3Error> {
        let Some(entry) = self.entries.get(self.progress.checked) else {
            return Ok(false);
        };
        let size = entry.binding.version().size;
        let (chunks, inserted, _) = self.check_entry(entry).await?;
        self.progress.checked += 1;
        self.progress.chunks += chunks;
        self.progress.bytes += size;
        self.progress.inserted_bytes += inserted;
        self.progress.last_checked_ms = Some(now_ms());
        Ok(true)
    }

    async fn check_entry(
        &self,
        entry: &Entry<'_>,
    ) -> Result<(usize, u64, std::time::Duration), S3Error> {
        let fill = self.progress.mode == StagingMode::Fill;
        let version = entry.binding.version();
        let gate = self.pool.filter(|_| fill).map(|pool| {
            let mut active = pool.lock().unwrap_or_else(PoisonError::into_inner);
            let charge = active
                .owners
                .get_mut(&version.generation)
                .expect("admitted generation");
            Arc::clone(charge.fill.get_or_insert_with(Arc::default))
        });
        self.backend
            .check_retained(
                entry.binding,
                entry.chunks,
                version.size,
                fill,
                gate.as_deref(),
            )
            .await
    }
}

/// Logical bytes newly inserted by successful reader steps only. Excludes
/// partial failures, interrupted fills, hits and physical protocol overhead.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReaderStats {
    /// Cumulative contended same-generation lock wait on successful steps.
    pub fill_wait: std::time::Duration,
    /// Outstanding inserts in the current window.
    pub pending_bytes: u64,
    /// Inserts passed by the reported consumer prefix, not proof of cache hits.
    pub acknowledged_bytes: u128,
    /// Inserts outstanding at reshuffle or explicit reader shutdown.
    pub abandoned_bytes: u128,
}

/// Outcome of bounded speculation, independent of foreground GET success.
#[derive(Debug)]
#[must_use]
pub struct ReaderReport {
    /// Successful insert accounting at shutdown, including on failure.
    pub stats: ReaderStats,
    /// Last accepted absolute prefix in this reader order.
    pub consumed: usize,
    /// Original batch index of a failed staging step, not a hint validation error.
    pub failed_index: Option<usize>,
    /// Staging or hint error, if any. No batch reservation is retained.
    pub error: Option<S3Error>,
}

/// Demand-driven lookahead over a preflighted batch. The reader still
/// issues normal versioned GETs, even when hints fail or stop arriving.
pub struct ReaderWindow<'a, S> {
    batch: StagingBatch<'a, S>,
    order: Vec<usize>,
    epoch: u64,
    lookahead: usize,
    max_ahead_bytes: u64,
    consumed: usize,
    next: usize,
    ahead_bytes: u64,
    stats: ReaderStats,
}

impl<S: KvStore + 'static> ReaderWindow<'_, S> {
    /// Sample before dropping the reader to include outstanding inserts.
    #[must_use]
    pub fn stats(&self) -> ReaderStats {
        self.stats
    }

    /// Logical bytes checked ahead of the consumer, including cache hits.
    /// Sample before reshuffling to count abandoned coverage, not traffic.
    #[must_use]
    pub fn ahead_bytes(&self) -> u64 {
        self.ahead_bytes
    }

    /// Install a new permutation, abandoning old hints but retaining copies.
    /// Returns `false` for stale or duplicate epochs.
    ///
    /// # Errors
    ///
    /// An invalid permutation leaves the current window intact.
    pub fn reshuffle(&mut self, epoch: u64, order: &[usize]) -> Result<bool, S3Error> {
        if epoch <= self.epoch {
            return Ok(false);
        }
        let mut seen = vec![false; self.order.len()];
        if order.len() != seen.len()
            || order
                .iter()
                .any(|&i| i >= seen.len() || std::mem::replace(&mut seen[i], true))
        {
            return Err(s3_error!(InvalidArgument, "invalid reader permutation"));
        }
        self.order.copy_from_slice(order);
        self.stats.abandoned_bytes += u128::from(std::mem::take(&mut self.stats.pending_bytes));
        self.epoch = epoch;
        self.consumed = 0;
        self.next = 0;
        self.ahead_bytes = 0;
        Ok(true)
    }

    /// Record an absolute consumed prefix without starting I/O. Returns
    /// `false` for a different epoch or a prefix behind the current one.
    ///
    /// # Errors
    ///
    /// A prefix beyond the dataset in the current epoch.
    pub fn acknowledge(&mut self, epoch: u64, consumed: usize) -> Result<bool, S3Error> {
        if epoch != self.epoch || consumed < self.consumed {
            return Ok(false);
        }
        if consumed > self.order.len() {
            return Err(s3_error!(InvalidArgument, "reader prefix exceeds dataset"));
        }
        for &i in &self.order[self.consumed..consumed.min(self.next)] {
            self.ahead_bytes -= self.batch.entries[i].binding.version().size;
            let inserted = self.batch.entries[i].reader_inserted;
            self.stats.pending_bytes -= inserted;
            self.stats.acknowledged_bytes += u128::from(inserted);
        }
        self.consumed = consumed;
        self.next = self.next.max(consumed);
        Ok(true)
    }

    /// Release the batch, counting remaining inserts as abandoned. Call
    /// [`Self::acknowledge`] first if the consumer has made more progress.
    #[must_use]
    pub fn finish(mut self) -> ReaderStats {
        self.stats.abandoned_bytes += u128::from(std::mem::take(&mut self.stats.pending_bytes));
        self.stats
    }

    /// Follow a known-length prefix of a fresh reader order. Wait for the
    /// first completed foreground read before speculating, and never stage
    /// positions at or beyond `end`. The whole batch remains charged until
    /// shutdown, including the unused suffix. As in [`Self::follow`], close
    /// the channel after sending the final consumed prefix.
    ///
    /// # Errors
    ///
    /// An already started window, invalid end or prefix, or staging failure.
    pub async fn follow_after_first(
        self,
        prefixes: tokio::sync::watch::Receiver<usize>,
        end: usize,
    ) -> Result<ReaderStats, S3Error> {
        let report = self.follow_after_first_report(prefixes, end).await;
        report.error.map_or(Ok(report.stats), Err)
    }

    /// Like [`Self::follow_after_first`], but retain accounting if speculation
    /// stops early. Outstanding inserts are abandoned at follower exit, even
    /// if the consumer subsequently reads those copies without sending hints.
    pub async fn follow_after_first_report(
        mut self,
        mut prefixes: tokio::sync::watch::Receiver<usize>,
        end: usize,
    ) -> ReaderReport {
        let mut failed_index = None;
        let error = self
            .follow_bounded(&mut prefixes, end, &mut failed_index)
            .await
            .err();
        ReaderReport {
            consumed: self.consumed,
            stats: self.finish(),
            failed_index,
            error,
        }
    }

    async fn follow_bounded(
        &mut self,
        prefixes: &mut tokio::sync::watch::Receiver<usize>,
        end: usize,
        failed_index: &mut Option<usize>,
    ) -> Result<(), S3Error> {
        if self.next != 0 || end > self.order.len() {
            return Err(s3_error!(InvalidArgument, "invalid reader start or end"));
        }
        self.order.truncate(end);
        while *prefixes.borrow_and_update() == 0 {
            if prefixes.changed().await.is_err() {
                return Ok(());
            }
        }
        self.follow_loop(prefixes, failed_index).await
    }

    /// Follow one epoch's monotonically increasing consumed prefixes.
    /// Poll alongside the reader; sending a prefix never waits for storage.
    /// Updates coalesce while one step is in flight. Closing all senders
    /// cancels that step, accounts the final prefix and releases the batch.
    /// As with dropping `advance`, interrupted copies can remain evictable.
    ///
    /// # Errors
    ///
    /// Invalid prefix or staging failure. The foreground reader can keep
    /// using ordinary versioned GETs after this future returns an error.
    pub async fn follow(
        mut self,
        mut prefixes: tokio::sync::watch::Receiver<usize>,
    ) -> Result<ReaderStats, S3Error> {
        self.follow_loop(&mut prefixes, &mut None).await?;
        Ok(self.finish())
    }

    async fn follow_loop(
        &mut self,
        prefixes: &mut tokio::sync::watch::Receiver<usize>,
        failed_index: &mut Option<usize>,
    ) -> Result<(), S3Error> {
        let epoch = self.epoch;
        let mut shutdown = prefixes.clone();
        tokio::select! {
            biased;
            // Observe shutdown independently, without cancelling a storage
            // operation for every update or stealing its next notification.
            () = async { while shutdown.changed().await.is_ok() {} } => {}
            result = async {
                loop {
                    let consumed = *prefixes.borrow_and_update();
                    let step = self.advance(epoch, consumed).await.inspect_err(|_| {
                        if consumed <= self.order.len() {
                            *failed_index = self.order.get(self.next).copied();
                        }
                    })?;
                    if step.is_none()
                        && prefixes.changed().await.is_err()
                    {
                        return Ok::<(), S3Error>(());
                    }
                }
            } => result?,
        }
        self.acknowledge(epoch, *prefixes.borrow())?;
        Ok(())
    }

    /// Acknowledge an absolute prefix and check at most one upcoming input
    /// in the batch's mode. Returns its original index, or `None` for an
    /// outdated hint, a full window or end of input. Never backfill skipped
    /// entries. An oversized next entry waits for normal reader consumption.
    ///
    /// # Errors
    ///
    /// Invalid prefix, or a staging error. Consumption remains acknowledged
    /// on I/O failure; retrying the same hint retries the unchecked entry.
    pub async fn advance(&mut self, epoch: u64, consumed: usize) -> Result<Option<usize>, S3Error> {
        if !self.acknowledge(epoch, consumed)? {
            return Ok(None);
        }
        if self.next == self.order.len() || self.next - consumed >= self.lookahead {
            return Ok(None);
        }
        let index = self.order[self.next];
        let entry = &self.batch.entries[index];
        let size = entry.binding.version().size;
        if size > self.max_ahead_bytes - self.ahead_bytes {
            return Ok(None);
        }
        let (_, inserted, waited) = self.batch.check_entry(entry).await?;
        self.stats.fill_wait += waited;
        self.next += 1;
        self.ahead_bytes += size;
        self.batch.entries[index].reader_inserted = inserted;
        self.stats.pending_bytes += inserted;
        Ok(Some(index))
    }
}
