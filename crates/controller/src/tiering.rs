//! Automatic promotion and demotion between durable tiers (RFC-006 §5.8).
//!
//! Distinct from the read-through cache: this moves the **durable**
//! placement of a generation's chunks, through
//! [`arca_lake_tiering::migrate::migrate_chunk`] (copy, verify, switch,
//! retire). The policy is recency and frequency from the access records
//! the gateway writes; tiers are ordered by configuration (first = lowest).

use std::collections::HashMap;
use std::time::Duration;

use arca_lake_metadata::KvStore;
use arca_lake_metadata::ops::{bg_cursor, cluster, object};
use arca_lake_metadata::records::GenId;
use arca_lake_metadata::records::{GenState, GroupRecord, GroupState, NodeRecord};
use arca_lake_protocol::client::NodeClients;
use arca_lake_tiering::durable::Coders;
use arca_lake_tiering::migrate::{MigrateOutcome, migrate_chunk_for_tiering, migrate_chunk_with};

use crate::ControlError;

/// The policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TieringPolicy {
    /// Durable tiers from lowest (coldest) to highest (hottest).
    pub tiers: Vec<String>,
    /// Promote a generation read at least this many times within
    /// `promote_window`.
    pub promote_reads: u64,
    /// Window for `promote_reads`, measured from the last read.
    pub promote_window: Duration,
    /// Demote a generation not read for this long.
    pub demote_after: Duration,
}

/// What a pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TieringReport {
    /// Committed generations examined.
    pub examined: usize,
    /// Chunks moved to a higher tier.
    pub promoted_chunks: usize,
    /// Chunks moved to a lower tier.
    pub demoted_chunks: usize,
    /// Chunks whose migration was skipped or failed (logged; retried later).
    pub skipped_chunks: usize,
    /// Generations whose records could not be read (logged, passed over;
    /// Phase 3.14).
    pub errors: usize,
    /// The last generation examined, and whether the pass reached the end
    /// (Phase 3.14 cursor).
    pub last: Option<GenId>,
    /// See [`Self::last`].
    pub reached_end: bool,
    /// The pass stopped because the tiering record changed under it
    /// (ADR-0035 §10.1: a move refused at its switch).
    pub policy_changed: bool,
}

/// A hook a pass calls once a chunk's target is written and verified,
/// right before its switch, with the generation and chunk index (tests
/// interleave other work there; [`run_once_bounded_fenced_with`]).
pub type BeforeSwitch =
    dyn Fn(GenId, u32) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync;

/// The tiering record's terms a pass runs under (ADR-0035 §10.1, §10.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolicyFence {
    /// The record's generation: every move switches only while it holds.
    pub generation: u64,
    /// Demotion counts a generation as touched no earlier than this plus
    /// `margin_ms`.
    pub grace_from_ms: u64,
    /// Counts of records last read before this do not promote.
    pub promotion_from_ms: u64,
    /// Propagation, flush delay and clock skew
    /// ([`arca_lake_metadata::ops::tiering::grace_margin_ms`]).
    pub margin_ms: u64,
}

impl TieringPolicy {
    /// The policy a tiering record holds.
    #[must_use]
    pub fn from_record(r: &arca_lake_metadata::ops::tiering::TieringPolicyRecord) -> Self {
        Self {
            tiers: r.tiers.clone(),
            promote_reads: r.promote_reads,
            promote_window: Duration::from_millis(r.promote_window_ms),
            demote_after: Duration::from_millis(r.demote_after_ms),
        }
    }

    /// This policy as a tiering record holds it.
    #[must_use]
    pub fn to_record(&self) -> arca_lake_metadata::ops::tiering::TieringPolicyRecord {
        arca_lake_metadata::ops::tiering::TieringPolicyRecord {
            tiers: self.tiers.clone(),
            promote_reads: self.promote_reads,
            promote_window_ms: ms(self.promote_window),
            demote_after_ms: ms(self.demote_after),
        }
    }
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// One policy pass over every committed generation.
///
/// # Errors
///
/// Metadata errors. Migration errors of individual chunks are counted,
/// not returned.
pub async fn run_once<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    policy: &TieringPolicy,
    now_ms: u64,
) -> Result<TieringReport, ControlError> {
    let mut report = TieringReport::default();
    sweep(
        meta,
        clients,
        policy,
        now_ms,
        None,
        usize::MAX,
        None,
        None,
        &mut report,
    )
    .await?;
    Ok(report)
}

/// A pass over at most `budget` generations (0: every one) from the
/// persisted cursor (Phase 3.14, [`bg_cursor::TIERING`]): a large keyspace
/// is swept over several passes, a new leader resumes where the last pass
/// stopped, and a generation whose records cannot be read is passed over
/// (logged and counted) instead of stopping every pass at it.
///
/// # Errors
///
/// As [`run_once`]; `Fenced` for a former leader.
pub async fn run_once_bounded<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    policy: &TieringPolicy,
    now_ms: u64,
    budget: usize,
) -> Result<TieringReport, ControlError> {
    run_once_bounded_fenced(meta, clients, policy, now_ms, budget, None).await
}

/// [`run_once_bounded`] under a tiering record's terms (ADR-0035): moves
/// switch only while the record stays at `fence.generation` (a refused
/// switch ends the pass, nothing reset), demotion waits for the grace,
/// counts from before the promotion cutoff do not promote.
///
/// # Errors
///
/// As [`run_once_bounded`].
pub async fn run_once_bounded_fenced<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    policy: &TieringPolicy,
    now_ms: u64,
    budget: usize,
    fence: Option<PolicyFence>,
) -> Result<TieringReport, ControlError> {
    run_once_bounded_fenced_with(meta, clients, policy, now_ms, budget, fence, None).await
}

/// [`run_once_bounded_fenced`] calling `before_switch` before each switch.
///
/// # Errors
///
/// As [`run_once_bounded`].
pub async fn run_once_bounded_fenced_with<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    policy: &TieringPolicy,
    now_ms: u64,
    budget: usize,
    fence: Option<PolicyFence>,
    before_switch: Option<std::sync::Arc<BeforeSwitch>>,
) -> Result<TieringReport, ControlError> {
    let mut cursor = bg_cursor::get(meta, bg_cursor::TIERING).await?;
    let after = GenId::try_from(cursor.after.as_slice()).ok();
    if after.is_none() {
        cursor.sweep_started_ms = now_ms;
    }
    let budget = if budget == 0 { usize::MAX } else { budget };
    // The position is kept even when the pass stops on an error (review):
    // the generations before the one it stopped at are not examined again.
    let mut report = TieringReport::default();
    let result = sweep(
        meta,
        clients,
        policy,
        now_ms,
        after,
        budget,
        fence,
        before_switch.as_ref(),
        &mut report,
    )
    .await;
    if let Err(e) = &result
        && crate::process::is_fenced(e)
    {
        return result.map(|()| report);
    }
    if report.reached_end {
        cursor.after.clear();
        cursor.sweeps += 1;
        cursor.last_sweep_ms = now_ms;
    } else if let Some(last) = report.last {
        cursor.after = last.to_vec();
    }
    cursor.last_pass_ms = now_ms;
    cursor.last_pass_items = report.examined as u64;
    cursor.last_pass_errors = report.errors as u64;
    bg_cursor::put(meta, bg_cursor::TIERING, &cursor).await?;
    result.map(|()| report)
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn sweep<S: KvStore>(
    meta: &S,
    clients: &NodeClients,
    policy: &TieringPolicy,
    now_ms: u64,
    start: Option<GenId>,
    budget: usize,
    fence: Option<PolicyFence>,
    before_switch: Option<&std::sync::Arc<BeforeSwitch>>,
    report: &mut TieringReport,
) -> Result<(), ControlError> {
    // Intents of migrations that crashed: their targets become reclaimable.
    object::expire_migrations(meta, now_ms).await?;
    let nodes: HashMap<u64, NodeRecord> = cluster::list_nodes(meta)
        .await?
        .into_iter()
        .map(|n| (n.id, n))
        .collect();
    let groups: HashMap<u64, GroupRecord> = cluster::list_groups(meta)
        .await?
        .into_iter()
        .map(|g| (g.id, g))
        .collect();
    let addr_of = |id: u64| nodes.get(&id).map(|n| n.address.clone());
    let coders = Coders::default();
    let tier_index = |tier: &str| policy.tiers.iter().position(|t| t == tier);

    let mut after = start;
    let mut seen = 0usize;
    loop {
        let page = object::list_generations(meta, after, 256).await?;

        let Some((last, _)) = page.last() else {
            report.reached_end = true;
            break;
        };
        after = Some(*last);
        for (generation, header) in &page {
            if seen >= budget {
                return Ok(());
            }
            seen += 1;
            // Where the cursor stays if this generation stops the pass.
            let before = report.last;
            report.last = Some(*generation);
            if header.state != GenState::Committed {
                continue;
            }
            report.examined += 1;
            let records = async {
                let access = object::access_of(meta, generation).await?;
                let manifest = object::read_manifest_of(meta, generation).await?;
                // A generation never read (or whose reads were all lost)
                // counts as touched when it was written, not at time 0
                // (ADR-0034 decision 5): it is not demoted before
                // `demote_after` from its write.
                let access = access.unwrap_or(object::AccessRecord {
                    last_ms: header.created_ms,
                    count: 0,
                });
                Ok::<_, arca_lake_metadata::MetaError>((access, manifest))
            }
            .await;
            let (access, manifest) = match records {
                Ok(r) => r,
                Err(e @ arca_lake_metadata::MetaError::Codec(_)) => {
                    tracing::warn!(error = %e, "tiering: a generation's records could not be read; passed over until the next sweep");
                    report.errors += 1;
                    continue;
                }
                Err(e) => {
                    report.last = before;
                    return Err(e.into());
                }
            };
            let Some(manifest) = manifest else {
                continue;
            };
            // The tier of each chunk (R-118, ADR-0040): a generation an
            // earlier pass moved in part spans two tiers; it is promoted
            // from its lowest chunk and demoted from its highest, so that
            // the chunks left behind are moved by a later pass.
            let tier_of = |r: &arca_lake_metadata::records::ChunkRecord| {
                groups
                    .get(&r.placement.group_id)
                    .and_then(|g| tier_index(&g.tier).map(|t| (t, g)))
            };
            let placed: Vec<(usize, &GroupRecord)> =
                manifest.iter().filter_map(|(_, r)| tier_of(r)).collect();
            let Some(((lowest, lowest_group), (highest, highest_group))) = tier_span(&placed)
            else {
                continue;
            };
            // ADR-0035 §10.4: counts from before the promotion cutoff do not
            // promote; demotion counts a generation as touched no earlier
            // than the grace start plus the margin.
            let (count, touched) = match fence {
                Some(f) => (
                    if access.last_ms < f.promotion_from_ms {
                        0
                    } else {
                        access.count
                    },
                    access
                        .last_ms
                        .max(f.grace_from_ms.saturating_add(f.margin_ms)),
                ),
                None => (access.count, access.last_ms),
            };
            let recent = now_ms.saturating_sub(access.last_ms) <= ms(policy.promote_window);
            let target =
                if count >= policy.promote_reads && recent && lowest + 1 < policy.tiers.len() {
                    Some((lowest + 1, true, lowest_group))
                } else if now_ms.saturating_sub(touched) > ms(policy.demote_after) && highest > 0 {
                    Some((highest - 1, false, highest_group))
                } else {
                    None
                };
            let Some((target_index, promote, current_group)) = target else {
                continue;
            };
            let Some(target_group) = target_group(
                &groups,
                &policy.tiers[target_index],
                current_group,
                generation,
            ) else {
                continue;
            };
            // A chunk in the target tier, or past it in the move's
            // direction, has nothing left to do.
            let reached = |t: usize| {
                if promote {
                    t >= target_index
                } else {
                    t <= target_index
                }
            };
            let arrived = |r: &arca_lake_metadata::records::ChunkRecord| {
                tier_of(r).is_some_and(|(t, _)| reached(t))
            };
            for (index, record) in &manifest {
                let Some(source) = groups.get(&record.placement.group_id) else {
                    continue;
                };
                if arrived(record) {
                    report.skipped_chunks += 1;
                    continue;
                }
                let (g, i) = (*generation, *index);
                #[cfg(feature = "fault-injection")]
                let pg = fence.map(|f| f.generation);
                let hook = before_switch.cloned();
                let hook = move || -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
                    let next = hook.as_ref().map(|h| h(g, i));
                    Box::pin(async move {
                        #[cfg(feature = "fault-injection")]
                        if let Some(pg) = pg {
                            crate::fault_control::before_tiering_switch(g, i, pg).await;
                        }
                        if let Some(next) = next {
                            next.await;
                        }
                    })
                };
                // Boxed as `Send` here: the closure in the future type
                // otherwise defeats the spawned pass's `Send` proof.
                let moved: std::pin::Pin<
                    Box<
                        dyn Future<Output = Result<MigrateOutcome, arca_lake_tiering::TierError>>
                            + Send
                            + '_,
                    >,
                > = match fence {
                    Some(f) => Box::pin(migrate_chunk_for_tiering(
                        meta,
                        clients,
                        &coders,
                        &addr_of,
                        source,
                        target_group,
                        generation,
                        *index,
                        record,
                        f.generation,
                        hook,
                    )),
                    None => Box::pin(migrate_chunk_with(
                        meta,
                        clients,
                        &coders,
                        &addr_of,
                        source,
                        target_group,
                        generation,
                        *index,
                        record,
                        None,
                        hook,
                    )),
                };
                let moved = moved.await;
                match moved {
                    // ADR-0035 §10.1: the policy changed under the pass. It
                    // ends here and resets nothing (a reset would erase the
                    // reads recorded since).
                    Ok(MigrateOutcome::PolicyChanged) => {
                        tracing::info!("tiering: the tiering record changed, pass stopped");
                        report.skipped_chunks += 1;
                        report.policy_changed = true;
                        // Examined again under the new policy.
                        report.last = before;
                        return Ok(());
                    }
                    // Another migration of the chunk holds its intent (a
                    // deposed leader's move, ADR-0035 §10.1): nothing was
                    // done, so the generation is not settled and its access
                    // record is not reset; tried again at a later pass.
                    Ok(o) if o.in_flight() => {
                        tracing::debug!(
                            generation = %arca_lake_metadata::ops::compat::hex(generation),
                            index,
                            "tiering: another move of the chunk is in flight; skipped, access record kept"
                        );
                        report.skipped_chunks += 1;
                    }
                    Ok(MigrateOutcome::Switched { .. }) => {
                        if promote {
                            report.promoted_chunks += 1;
                        } else {
                            report.demoted_chunks += 1;
                        }
                    }
                    // Found there, or the switch refused (`Skipped`: the
                    // intent lost, the target or the record changed): judged
                    // by the placement read back below.
                    Ok(_) => {
                        report.skipped_chunks += 1;
                    }
                    // The target is at its reserve (Phase 3.12 liveness
                    // audit): the pass stops, as rebalancing's does. Every
                    // further attempt would write shards it cannot finish,
                    // whose cleanup durable targets retain for their
                    // reclaim retention.
                    Err(arca_lake_tiering::TierError::Node { addr, status })
                        if status.code() == tonic::Code::ResourceExhausted =>
                    {
                        tracing::info!(%addr, "tiering: target at its reserve, pass stopped");
                        report.skipped_chunks += 1;
                        // Passed over (review: a target that stays full must
                        // not hold the rest of the sweep); tried again at
                        // the next sweep.
                        return Ok(());
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, index, "chunk migration failed");
                        report.skipped_chunks += 1;
                    }
                }
            }
            // R-118, ADR-0040: the record is reset only once every chunk of
            // the generation is in the target tier (moved by this pass or
            // found there, by whichever mover), checked in the reset's
            // transaction. A generation with a chunk left behind (failed,
            // refused, held by another move) keeps its record and is tried
            // again; a generation whose every move failed keeps it too
            // (Phase 3.12 liveness audit). Only the reads this pass decided
            // on are consumed: those recorded since it read the record are
            // kept.
            let accepted: Vec<u64> = groups
                .values()
                .filter(|g| tier_index(&g.tier).is_some_and(reached))
                .map(|g| g.id)
                .collect();
            match object::reset_access_seen(
                meta,
                generation,
                now_ms,
                fence.map(|f| f.generation),
                count,
                &accepted,
            )
            .await?
            {
                object::AccessReset::Reset => {}
                object::AccessReset::Unfinished => {
                    tracing::debug!(
                        generation = %arca_lake_metadata::ops::compat::hex(generation),
                        "tiering: a chunk is not in the target tier yet; access record kept"
                    );
                }
                object::AccessReset::PolicyChanged => {
                    // ADR-0035 §10.1: the policy changed after the last
                    // switch; the reads recorded since are kept and the pass
                    // ends.
                    tracing::info!(
                        "tiering: the tiering record changed, pass stopped before a reset"
                    );
                    report.policy_changed = true;
                    // Examined again under the new policy.
                    report.last = before;
                    return Ok(());
                }
            }
        }
        if page.len() < 256 {
            report.reached_end = true;
            break;
        }
    }
    Ok(())
}

/// The lowest and the highest of a generation's chunks (`(tier, group)` in
/// chunk order), each the first chunk at its tier: a generation in one
/// tier is judged by its first chunk's group.
fn tier_span<T: Copy>(placed: &[(usize, T)]) -> Option<((usize, T), (usize, T))> {
    Some((
        *placed.iter().min_by_key(|(t, _)| *t)?,
        // `max_by_key` keeps the last of equal keys.
        *placed.iter().rev().max_by_key(|(t, _)| *t)?,
    ))
}

/// The group of `tier` a generation moves to: the Active durable groups of
/// the tier with the source group's scheme and shape (any of the tier when
/// none has it), in id order, chosen by the generation id
/// ([`tier_move_index`]). Taking the first group of a hash map sent every
/// move of a controller process to one group, and the next leader to
/// another (Phase 3.4 soak).
fn target_group<'a>(
    groups: &'a HashMap<u64, GroupRecord>,
    tier: &str,
    source: &GroupRecord,
    generation: &[u8; 16],
) -> Option<&'a GroupRecord> {
    let mut of_tier: Vec<&GroupRecord> = groups
        .values()
        .filter(|g| g.tier == tier && g.state == GroupState::Active && !g.is_cache())
        .collect();
    of_tier.sort_by_key(|g| g.id);
    let same: Vec<&GroupRecord> = of_tier
        .iter()
        .copied()
        .filter(|g| {
            g.scheme == source.scheme
                && g.data_shards == source.data_shards
                && g.parity_shards == source.parity_shards
        })
        .collect();
    let pool = if same.is_empty() { of_tier } else { same };
    if pool.is_empty() {
        return None;
    }
    Some(pool[tier_move_index(generation, pool.len())])
}

/// The index, among `pool_len` eligible groups in id order, of the group a
/// generation's tier move goes to: its id's salt
/// ([`arca_lake_placement::id_salt`]) modulo `pool_len`. The id's low bytes
/// taken as they were (before 0.2.1) start with six UUID v7 counter bits,
/// fixed for every generation of one millisecond of a gateway process,
/// then the variant bits (`0`, `1`), fixed for every id. So within one
/// millisecond the index modulo the power-of-two factor of `pool_len`
/// (up to 64) was fixed (2 groups: one reachable; 6 groups: 3), and with
/// `pool_len` a multiple of 128 half of the groups were never chosen (of
/// 256, three quarters).
#[must_use]
pub fn tier_move_index(generation: &[u8; 16], pool_len: usize) -> usize {
    if pool_len == 0 {
        return 0;
    }
    usize::try_from(arca_lake_placement::id_salt(generation) % pool_len as u64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{tier_move_index, tier_span};

    /// `N` generation ids of one millisecond, as one gateway process makes
    /// them: one UUID v7 context, so the counter is seeded once and then
    /// incremented, and only the trailing random bits differ freely.
    fn ids_of_one_millisecond() -> Vec<[u8; 16]> {
        let ctx = uuid::timestamp::context::ContextV7::new();
        (0..N)
            .map(|_| {
                let ts = uuid::Timestamp::from_unix(&ctx, 1_795_000_000, 0);
                *uuid::Uuid::new_v7(ts).as_bytes()
            })
            .collect()
    }

    const N: usize = 4096;
    /// Bounds on the moves to the first of two groups among `N`: with the
    /// choice a fair coin per generation, X ~ Binomial(4096, 1/2) and
    /// P(X < 1880 or X > 2216) = 1.4e-7 (exact binomial sum), the
    /// false-alarm rate of [`split_check`] per run. A 60/40 chooser passes
    /// with probability 1.1e-14.
    const LOW: usize = 1880;
    const HIGH: usize = N - LOW;

    type Chooser = fn(&[u8; 16], usize) -> usize;

    fn split_check(ids: &[[u8; 16]], choose: Chooser) -> Result<(), String> {
        let first = ids.iter().filter(|g| choose(g, 2) == 0).count();
        if (LOW..=HIGH).contains(&first) {
            Ok(())
        } else {
            Err(format!(
                "{first} of {N} to the first group, not in {LOW}..={HIGH}"
            ))
        }
    }

    /// Every one of 128 groups is chosen. With the choice uniform and
    /// independent, a given group is missed by all `N` ids with probability
    /// (127/128)^4096, so some group is with at most 128 (127/128)^4096 =
    /// 1.4e-12 per run.
    fn reach_check(ids: &[[u8; 16]], choose: Chooser) -> Result<(), String> {
        let mut hit = [false; 128];
        for g in ids {
            hit[choose(g, 128)] = true;
        }
        let missed = hit.iter().filter(|h| !**h).count();
        if missed == 0 {
            Ok(())
        } else {
            Err(format!("{missed} of 128 groups never chosen"))
        }
    }

    /// The rule before 0.2.1: the id's low 8 bytes as they are.
    fn low_bytes_rule(g: &[u8; 16], n: usize) -> usize {
        let salt = u64::from_le_bytes(g[8..].try_into().unwrap());
        usize::try_from(salt % n as u64).unwrap()
    }

    /// Generations of one millisecond of one process spread over the groups
    /// of the target tier like independent fair choices, and every group of
    /// a tier of 128 is reached. Fails on the low-bytes rule (before
    /// 0.2.1): its two-group choice is the UUID v7 counter's bit 24, the
    /// same for the whole millisecond, and its bit 6 of byte 8 is the
    /// variant's, always 0, so half of 128 groups are never chosen.
    #[test]
    fn tier_moves_of_one_millisecond_spread_over_the_groups() {
        let ids = ids_of_one_millisecond();
        split_check(&ids, tier_move_index).unwrap();
        reach_check(&ids, tier_move_index).unwrap();
    }

    /// Negative controls: the checks above reject a biased chooser.
    #[test]
    fn the_spread_checks_reject_a_biased_choice() {
        let ids = ids_of_one_millisecond();
        // Exact: the variant bit is never set.
        assert!(reach_check(&ids, low_bytes_rule).is_err());
        assert!(split_check(&ids, |_, _| 0).is_err());
        // 60/40 between two groups.
        assert!(
            split_check(&ids, |g, n| {
                usize::from(n == 2 && arca_lake_placement::id_salt(g) % 5 >= 3)
            })
            .is_err()
        );
        // The low-bytes rule over two groups is the counter's bit 24: one
        // group for the whole millisecond, and over 6 groups 3 of them,
        // unless the counter carried into bit 24 during the `N` ids
        // (probability (N - 1) / 2^24 = 2.4e-4 per run), which splits the
        // ids at the carry into two runs, each of one group.
        let high = |g: &[u8; 16]| g[8] & 0x3f;
        match ids.iter().position(|g| high(g) != high(&ids[0])) {
            None => {
                assert!(split_check(&ids, low_bytes_rule).is_err());
                let reached: std::collections::BTreeSet<usize> =
                    ids.iter().map(|g| low_bytes_rule(g, 6)).collect();
                assert_eq!(reached.len(), 3, "{reached:?}");
            }
            Some(at) => {
                for run in [&ids[..at], &ids[at..]] {
                    let one = low_bytes_rule(&run[0], 2);
                    assert!(run.iter().all(|g| low_bytes_rule(g, 2) == one));
                }
            }
        }
    }

    /// The chunk a generation is judged by is the first at its tier, as the
    /// first chunk was before ADR-0040 for a generation in one tier (review).
    #[test]
    fn a_generation_is_judged_by_the_first_chunk_at_each_end() {
        assert_eq!(tier_span::<u64>(&[]), None);
        assert_eq!(
            tier_span(&[(1, 10), (1, 11), (1, 12)]),
            Some(((1, 10), (1, 10)))
        );
        assert_eq!(
            tier_span(&[(0, 10), (1, 11), (0, 12), (1, 13)]),
            Some(((0, 10), (1, 11)))
        );
    }
}
