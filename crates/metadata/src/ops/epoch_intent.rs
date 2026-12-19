//! Epoch change intents (Phase 3.11, M2 of the Phase 3.10 audit).
//!
//! A member move raises the group's epoch on the nodes before it commits
//! the new membership in metadata (the nodes must refuse the old epoch
//! first). A crash, or an error, between the two left nodes ahead of the
//! metadata: the group refused writes and GC deferred until the same move
//! happened to run again, which nothing ensured. The intent is recorded
//! before any node is raised, under a key of its own
//! (`("al","epochint",group)`; `GroupRecord`'s encoding is pinned):
//!
//! 1. [`begin`]: conditioned on the group's epoch, and on no other intent
//!    for that epoch;
//! 2. the caller raises the nodes (idempotent);
//! 3. [`commit`]: the membership change and the intent's removal in one
//!    transaction, conditioned on the group still at the intent's epoch
//!    (a retry after an unknown commit finds it done and changes
//!    nothing).
//!
//! A leader finding an intent ([`open`]) resumes it: the group still at
//! the intent's epoch means steps 2-3 may not have happened, so it raises
//! again and commits, or, when the move is no longer wanted, settles the
//! epoch alone ([`settle`]: metadata at the raised epoch, membership
//! unchanged, so that nodes and metadata agree again); a group past it
//! means the intent is finished, and it is removed ([`discard`]). An
//! intent never changes a group that moved on: every write is conditioned
//! on the intent's epoch.

use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::kv::{KeyRange, KvStore, Txn};
use crate::ops::{cluster::read_group, write};
use crate::records::{GroupMember, GroupRecord, Record, decode};
use crate::{MetaError, keys, transact};

/// `("al","epochint",group)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochIntent {
    /// Group.
    pub group: u64,
    /// The group's epoch when the change began; it goes to `from_epoch + 1`.
    pub from_epoch: u64,
    /// Member index replaced.
    pub index: u16,
    /// The new member.
    pub replacement: GroupMember,
    /// When recorded.
    pub since_ms: u64,
}

impl Record for EpochIntent {}

fn checked_intent(key: &[u8], raw: &[u8]) -> Result<EpochIntent> {
    let intent = decode::<EpochIntent>(raw)?;
    if key != keys::epoch_intent(intent.group) {
        return Err(MetaError::Codec(
            "inconsistent epoch intent group ID".into(),
        ));
    }
    Ok(intent)
}

pub(super) async fn read_intent<X: Txn>(tx: &mut X, group: u64) -> Result<Option<EpochIntent>> {
    let key = keys::epoch_intent(group);
    tx.get(&key)
        .await?
        .map(|raw| checked_intent(&key, &raw))
        .transpose()
}

/// What [`begin`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begin {
    /// Recorded now.
    Recorded,
    /// The same change was already recorded (a resumed attempt).
    Same,
    /// Another change of this epoch is open: it is resolved first.
    Other(EpochIntent),
    /// The group is no longer at the intent's epoch.
    Stale {
        /// The group's epoch now.
        found: u64,
    },
}

/// Epoch to publish and fence on the storage nodes.
///
/// # Errors
///
/// [`MetaError::Codec`] when the current epoch cannot be advanced.
pub fn next_epoch(current: u64) -> Result<u64> {
    current
        .checked_add(1)
        .ok_or_else(|| MetaError::Codec("group epoch exhausted".into()))
}

/// Record the intent to raise `intent.group` from `intent.from_epoch`.
///
/// # Errors
///
/// [`MetaError::NoSuchGroup`]; backend errors.
pub async fn begin<S: KvStore>(store: &S, intent: &EpochIntent) -> Result<Begin> {
    transact(store, intent.clone(), |tx, intent| {
        Box::pin(async move {
            let g = read_group(tx, intent.group).await?;
            if g.epoch != intent.from_epoch {
                return Ok(Begin::Stale { found: g.epoch });
            }
            next_epoch(g.epoch)?;
            let cur = read_intent(tx, intent.group).await?;
            match cur {
                Some(c) if c.from_epoch == g.epoch => {
                    if c.index == intent.index && c.replacement == intent.replacement {
                        Ok(Begin::Same)
                    } else {
                        Ok(Begin::Other(c))
                    }
                }
                // None, or a finished one of an earlier epoch.
                _ => {
                    write(tx, &keys::epoch_intent(intent.group), intent)?;
                    Ok(Begin::Recorded)
                }
            }
        })
    })
    .await
}

/// Commit: apply `change` to the group (which must still be at
/// `from_epoch`, with the intent open), set its epoch to `from_epoch + 1`,
/// and remove the intent, in one transaction. Returns the group as it is
/// afterwards; a group already past `from_epoch` is returned unchanged
/// (the caller compares). Any membership change must match the open
/// intent's slot and replacement. Use [`commit_member`] for the
/// controller's failure-domain check.
///
/// # Errors
///
/// [`MetaError::NoSuchGroup`], [`MetaError::Codec`] for inconsistent
/// records, [`MetaError::InvalidArgument`] for an unrelated membership
/// or group ID change, or backend errors.
pub async fn commit<S, F>(store: &S, group: u64, from_epoch: u64, change: F) -> Result<GroupRecord>
where
    S: KvStore,
    F: Fn(&mut GroupRecord) + Send + Sync,
{
    commit_inner(store, group, from_epoch, Completion::Generic, change).await
}

/// [`commit`] of a member move: in the same transaction, the move of slot
/// `index` to `replacement` must target an active node and keep the group's recorded failure domain
/// (ADR-0038; a group without one refuses). A refusal leaves the intent
/// open: the next leader pass re-validates it and settles it.
///
/// # Errors
///
/// As [`commit`]; [`MetaError::InvalidArgument`] for a move the failure
/// domain refuses.
pub async fn commit_member<S, F>(
    store: &S,
    group: u64,
    from_epoch: u64,
    index: usize,
    replacement: GroupMember,
    change: F,
) -> Result<GroupRecord>
where
    S: KvStore,
    F: Fn(&mut GroupRecord) + Send + Sync,
{
    commit_inner(
        store,
        group,
        from_epoch,
        Completion::Replace(index, replacement),
        change,
    )
    .await
}

#[derive(Clone, Copy)]
enum Completion {
    Generic,
    Replace(usize, GroupMember),
    Settle(usize, GroupMember),
}

async fn commit_inner<S, F>(
    store: &S,
    group: u64,
    from_epoch: u64,
    check: Completion,
    change: F,
) -> Result<GroupRecord>
where
    S: KvStore,
    F: Fn(&mut GroupRecord) + Send + Sync,
{
    transact(store, (group, from_epoch, check, &change), |tx, env| {
        Box::pin(async move {
            let (group, from_epoch, check, change) = *env;
            let mut g = read_group(tx, group).await?;
            let Some(cur) = read_intent(tx, group).await? else {
                return Ok(g);
            };
            if g.epoch != from_epoch || cur.from_epoch != from_epoch {
                return Ok(g);
            }
            if let Completion::Replace(index, replacement)
            | Completion::Settle(index, replacement) = check
                && (index != usize::from(cur.index) || replacement != cur.replacement)
            {
                return Err(MetaError::Codec("conflicting epoch intent".into()));
            }
            if let Completion::Replace(index, replacement) = check {
                if index >= g.members.len() {
                    return Err(MetaError::Codec("invalid epoch intent index".into()));
                }
                // Fencing involves RPCs. The candidate may have started
                // draining or been quarantined since it was selected.
                let state = super::node_lifecycle::state_in_tx(tx, replacement.node_id).await?;
                if state != super::node_lifecycle::State::Active {
                    return Err(MetaError::InvalidArgument(format!(
                        "replacement node {} is {}", replacement.node_id, state.name()
                    )));
                }
                crate::ops::group_domain::check_member_in_tx(tx, &g, index, replacement).await?;
            }
            let next = next_epoch(from_epoch)?;
            let previous = g.members.clone();
            change(&mut g);
            if g.id != group {
                return Err(MetaError::InvalidArgument("cannot change group ID".into()));
            }
            if previous != g.members || matches!(check, Completion::Replace(..)) {
                let mut expected = previous;
                let slot = expected.get_mut(usize::from(cur.index))
                    .ok_or_else(|| MetaError::Codec("invalid epoch intent index".into()))?;
                *slot = cur.replacement;
                if g.members != expected {
                    return Err(MetaError::InvalidArgument("membership differs from epoch intent".into()));
                }
            }
            g.epoch = next;
            write(tx, &keys::group(group), &g)?;
            tx.clear(&keys::epoch_intent(group));
            crate::ops::cluster::bump_map_version_in_tx(tx).await?;
            Ok(g)
        })
    })
    .await
}

/// Settle an intent whose move is no longer wanted: the group goes to the
/// raised epoch with its membership unchanged (the nodes may already hold
/// it), and the intent is removed. Only while the group is still at the
/// intent's epoch. Returns the group afterwards.
///
/// # Errors
///
/// [`MetaError::NoSuchGroup`]; backend errors.
pub async fn settle<S: KvStore>(store: &S, intent: &EpochIntent) -> Result<GroupRecord> {
    commit_inner(
        store,
        intent.group,
        intent.from_epoch,
        Completion::Settle(usize::from(intent.index), intent.replacement),
        |_| {},
    )
    .await
}

/// Remove an intent the group has moved past (finished, or overtaken).
/// Returns whether one was removed.
///
/// # Errors
///
/// Backend errors.
pub async fn discard<S: KvStore>(store: &S, group: u64) -> Result<bool> {
    transact(store, group, |tx, group| {
        Box::pin(async move {
            let cur = read_intent(tx, *group).await?;
            let Some(c) = cur else { return Ok(false) };
            match read_group(tx, *group).await {
                Ok(g) if g.epoch == c.from_epoch => return Ok(false),
                Ok(_) | Err(MetaError::NoSuchGroup(_)) => {}
                Err(e) => return Err(e),
            }
            tx.clear(&keys::epoch_intent(*group));
            Ok(true)
        })
    })
    .await
}

/// Every open intent.
///
/// # Errors
///
/// Backend errors.
pub async fn open<S: KvStore>(store: &S) -> Result<Vec<EpochIntent>> {
    transact(store, (), |tx, ()| {
        Box::pin(async move {
            tx.get_range(
                &KeyRange::prefix(&keys::epoch_intents_prefix()),
                usize::MAX,
                false,
            )
            .await?
            .into_iter()
            .map(|(key, v)| checked_intent(&key, &v))
            .collect()
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemKv;
    use crate::records::{GroupRole, GroupState};

    fn member(n: u64) -> GroupMember {
        GroupMember {
            node_id: n,
            device_id: 0,
        }
    }

    async fn group(kv: &MemKv) -> GroupRecord {
        crate::ops::cluster::create_group(
            kv,
            GroupRecord {
                id: 0,
                profile: "p".into(),
                tier: "t".into(),
                scheme: "rs-gf8-v1".into(),
                data_shards: 2,
                parity_shards: 1,
                members: vec![member(1), member(2), member(3)],
                epoch: 1,
                state: GroupState::Active,
                repair_cursor: None,
                role: GroupRole::Durable,
            },
        )
        .await
        .unwrap()
    }

    #[test]
    fn member_commit_cannot_borrow_another_groups_or_nodes_domain() {
        use crate::ops::{
            cluster,
            group_domain::{self, DomainSource, GroupDomain},
        };
        use crate::records::NodeRecord;
        futures::executor::block_on(async {
            let kv = MemKv::default();
            let g = group(&kv).await;
            let intent = EpochIntent {
                group: g.id,
                from_epoch: g.epoch,
                index: 0,
                replacement: member(4),
                since_ms: 1,
            };
            begin(&kv, &intent).await.unwrap();
            let version = cluster::map_version(&kv).await.unwrap();
            for bad in [Some(0), Some(2), Some(4), None] {
                let mut tx = kv.begin().await.unwrap();
                let domain = GroupDomain {
                    group: if bad == Some(0) { g.id + 1 } else { g.id },
                    label: "host".into(),
                    source: DomainSource::Created,
                    set_ms: 1,
                };
                write(&mut tx, &keys::group_domain(g.id), &domain).unwrap();
                for id in 2..=4 {
                    let owner = if bad == Some(id) { 9 } else { id };
                    write(
                        &mut tx,
                        &keys::node(id),
                        &NodeRecord {
                            id: owner,
                            address: format!("n{owner}"),
                            labels: vec![("host".into(), format!("h{owner}"))],
                            devices: vec![0],
                            registered_ms: 0,
                            last_seen_ms: 0,
                        },
                    )
                    .unwrap();
                }
                tx.commit().await.unwrap();
                let result = commit_member(&kv, g.id, g.epoch, 0, member(4), |g| {
                    g.members[0] = member(4);
                })
                .await;
                if bad.is_none() {
                    assert_eq!(result.unwrap().members[0], member(4));
                    assert_eq!(open(&kv).await.unwrap(), Vec::new());
                    break;
                }
                assert!(
                    matches!(result, Err(MetaError::Codec(_))),
                    "{bad:?}: {result:?}"
                );
                if bad == Some(0) {
                    assert!(matches!(
                        group_domain::get(&kv, g.id).await,
                        Err(MetaError::Codec(_))
                    ));
                    assert!(matches!(
                        group_domain::list(&kv).await,
                        Err(MetaError::Codec(_))
                    ));
                    assert!(matches!(
                        group_domain::set(&kv, g.id, "rack", true, 2).await,
                        Err(MetaError::Codec(_))
                    ));
                }
                assert_eq!(cluster::get_group(&kv, g.id).await.unwrap(), g);
                assert_eq!(cluster::map_version(&kv).await.unwrap(), version);
                assert_eq!(open(&kv).await.unwrap(), vec![intent.clone()]);
            }
        });
    }

    #[test]
    fn a_different_move_at_the_same_epoch_cannot_consume_the_intent() {
        futures::executor::block_on(async {
            let kv = MemKv::default();
            let g = group(&kv).await;
            let intent = EpochIntent {
                group: g.id,
                from_epoch: g.epoch,
                index: 0,
                replacement: member(4),
                since_ms: 1,
            };
            begin(&kv, &intent).await.unwrap();
            let version = crate::ops::cluster::map_version(&kv).await.unwrap();
            for other in [
                EpochIntent {
                    index: 1,
                    ..intent.clone()
                },
                EpochIntent {
                    replacement: member(5),
                    ..intent.clone()
                },
            ] {
                assert!(matches!(
                    settle(&kv, &other).await,
                    Err(MetaError::Codec(_))
                ));
                let result = commit_member(
                    &kv,
                    g.id,
                    g.epoch,
                    usize::from(other.index),
                    other.replacement,
                    |_| panic!("wrong move"),
                )
                .await;
                assert!(matches!(result, Err(MetaError::Codec(_))));
            }
            let wrong = commit(&kv, g.id, g.epoch, |g| g.members[1] = member(4)).await;
            assert!(matches!(wrong, Err(MetaError::InvalidArgument(_))));
            assert_eq!(open(&kv).await.unwrap(), vec![intent.clone()]);
            assert_eq!(
                crate::ops::cluster::map_version(&kv).await.unwrap(),
                version
            );
            assert_eq!(crate::ops::cluster::get_group(&kv, g.id).await.unwrap(), g);
            settle(&kv, &intent).await.unwrap();
        });
    }

    #[test]
    fn miskeyed_epoch_intent_cannot_be_resumed_or_discarded() {
        futures::executor::block_on(async {
            let kv = MemKv::default();
            let g = group(&kv).await;
            let intent = EpochIntent {
                group: g.id + 1,
                from_epoch: g.epoch + 1,
                index: 0,
                replacement: member(4),
                since_ms: 1,
            };
            let key = keys::epoch_intent(g.id);
            let mut tx = kv.begin().await.unwrap();
            let raw = crate::records::encode(&intent).unwrap();
            tx.set(&key, &raw);
            tx.commit().await.unwrap();
            assert!(matches!(open(&kv).await, Err(MetaError::Codec(_))));
            assert!(matches!(discard(&kv, g.id).await, Err(MetaError::Codec(_))));
            let local = EpochIntent {
                group: g.id,
                from_epoch: g.epoch,
                ..intent
            };
            assert!(matches!(begin(&kv, &local).await, Err(MetaError::Codec(_))));
            assert!(matches!(
                settle(&kv, &local).await,
                Err(MetaError::Codec(_))
            ));
            assert_eq!(
                kv.begin().await.unwrap().get(&key).await.unwrap(),
                Some(raw)
            );
        });
    }

    #[test]
    fn exhausted_epoch_never_opens_or_settles_an_intent() {
        futures::executor::block_on(async {
            let kv = MemKv::default();
            let g = group(&kv).await;
            let g = crate::ops::cluster::update_group(&kv, g.id, |g| {
                g.epoch = u64::MAX;
                true
            })
            .await
            .unwrap();
            let intent = EpochIntent {
                group: g.id,
                from_epoch: g.epoch,
                index: 0,
                replacement: member(4),
                since_ms: 1,
            };
            assert!(matches!(
                begin(&kv, &intent).await,
                Err(MetaError::Codec(_))
            ));
            assert_eq!(open(&kv).await.unwrap(), Vec::new());
            // Simulate an intent left by an earlier build.
            transact(&kv, intent.clone(), |tx, i| {
                Box::pin(async move { write(tx, &keys::epoch_intent(i.group), i) })
            })
            .await
            .unwrap();
            assert!(matches!(
                settle(&kv, &intent).await,
                Err(MetaError::Codec(_))
            ));
            assert_eq!(open(&kv).await.unwrap(), vec![intent]);
            assert_eq!(crate::ops::cluster::get_group(&kv, g.id).await.unwrap(), g);
        });
    }

    #[test]
    fn begin_commit_settle_and_discard_never_touch_a_group_that_moved_on() {
        futures::executor::block_on(async {
            let kv = MemKv::default();
            let g = group(&kv).await;
            let intent = EpochIntent {
                group: g.id,
                from_epoch: g.epoch,
                index: 0,
                replacement: member(4),
                since_ms: 1,
            };
            assert_eq!(begin(&kv, &intent).await.unwrap(), Begin::Recorded);
            assert_eq!(begin(&kv, &intent).await.unwrap(), Begin::Same);
            let other = EpochIntent {
                replacement: member(5),
                ..intent.clone()
            };
            assert_eq!(
                begin(&kv, &other).await.unwrap(),
                Begin::Other(intent.clone())
            );
            assert_eq!(open(&kv).await.unwrap(), vec![intent.clone()]);
            // Not finished: nothing to discard.
            assert!(!discard(&kv, g.id).await.unwrap());
            let after = commit(&kv, g.id, g.epoch, |g| g.members[0] = member(4))
                .await
                .unwrap();
            assert_eq!((after.epoch, after.members[0]), (g.epoch + 1, member(4)));
            assert_eq!(open(&kv).await.unwrap(), Vec::new());
            // A retry (an unknown commit) changes nothing more.
            let again = commit(&kv, g.id, g.epoch, |g| g.members[0] = member(9))
                .await
                .unwrap();
            assert_eq!(again, after);
            // An old intent of an earlier epoch never changes the group.
            assert_eq!(
                begin(&kv, &intent).await.unwrap(),
                Begin::Stale { found: g.epoch + 1 }
            );
            let settled = settle(&kv, &intent).await.unwrap();
            assert_eq!(settled, after);
            // Settling an open intent: epoch raised, membership unchanged.
            let next = EpochIntent {
                from_epoch: after.epoch,
                ..intent
            };
            assert_eq!(begin(&kv, &next).await.unwrap(), Begin::Recorded);
            let s = settle(&kv, &next).await.unwrap();
            assert_eq!(
                (s.epoch, s.members.clone()),
                (after.epoch + 1, after.members.clone())
            );
            assert_eq!(open(&kv).await.unwrap(), Vec::new());
        });
    }
}
