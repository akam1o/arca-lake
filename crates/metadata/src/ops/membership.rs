//! Operator membership intents (RFC-013 device replacement and node
//! decommission, Phase 3.3 §6): a node's lifecycle (`("al","nstate",id)`)
//! and per-group replacement requests (`("al","replace",group)`). The
//! controller leader carries them out with the existing member-replacement
//! state machine (epoch fencing, persisted repair cursor, completeness
//! check); these records only say what the operator asked for, so a
//! controller crash or failover resumes from them.

use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::kv::{KvStore, Txn};
use crate::ops::{cluster, write};
use crate::records::{GroupRecord, GroupState, Record, decode};
use crate::{MetaError, keys, transact};

/// Lifecycle of a node beyond plain registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeLifecycle {
    /// Being emptied: every group member on it is replaced; never chosen
    /// as a replacement.
    Draining {
        /// When requested.
        since_ms: u64,
        /// Who requested.
        by: String,
    },
    /// No group lists the node and every group was Active when this was
    /// recorded: its shards are no longer needed by any placement.
    Decommissioned {
        /// When draining started.
        since_ms: u64,
        /// When it completed.
        at_ms: u64,
    },
}

/// `("al","nstate",node_id)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStateRecord {
    /// Node.
    pub node_id: u64,
    /// Lifecycle.
    pub state: NodeLifecycle,
    /// Why the drain cannot progress right now, if it cannot.
    pub blocked: Option<String>,
}

impl Record for NodeStateRecord {}

fn checked_state(key: &[u8], raw: &[u8]) -> Result<NodeStateRecord> {
    let r = decode::<NodeStateRecord>(raw)?;
    if key != keys::node_state(r.node_id) {
        return Err(MetaError::Codec("inconsistent drain node ID".into()));
    }
    Ok(r)
}

pub(super) async fn read_drain<X: Txn>(
    tx: &mut X,
    node_id: u64,
) -> Result<Option<NodeStateRecord>> {
    let key = keys::node_state(node_id);
    tx.get(&key)
        .await?
        .map(|raw| checked_state(&key, &raw))
        .transpose()
}

/// `("al","replace",group)`: replace member `index` of `group`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplaceRequest {
    /// Group.
    pub group: u64,
    /// Member index.
    pub index: u16,
    /// Node at that index when requested (the request is satisfied once a
    /// different node holds the index and the group is Active).
    pub from_node: u64,
    /// Requested replacement node, if the operator named one.
    pub to_node: Option<u64>,
    /// When requested.
    pub requested_ms: u64,
    /// Who requested.
    pub by: String,
    /// Why it cannot progress right now, if it cannot.
    pub last_error: Option<String>,
}

impl Record for ReplaceRequest {}

impl ReplaceRequest {
    /// Only a completed rebuild on another node satisfies this request.
    #[must_use]
    pub fn satisfied_by(&self, group: &GroupRecord) -> bool {
        group.id == self.group
            && group.state == GroupState::Active
            && group
                .members
                .get(usize::from(self.index))
                .is_some_and(|m| m.node_id != self.from_node)
    }
}

pub(super) fn checked_request(key: &[u8], raw: &[u8]) -> Result<ReplaceRequest> {
    let r = decode::<ReplaceRequest>(raw)?;
    if key != keys::replace_request(r.group) {
        return Err(MetaError::Codec(
            "inconsistent replacement request group ID".into(),
        ));
    }
    Ok(r)
}

async fn read_request<X: Txn>(tx: &mut X, group: u64) -> Result<Option<ReplaceRequest>> {
    let key = keys::replace_request(group);
    tx.get(&key)
        .await?
        .map(|raw| checked_request(&key, &raw))
        .transpose()
}

/// Start draining a node. Idempotent; refused for a decommissioned node.
///
/// # Errors
///
/// [`MetaError::InvalidArgument`] for an unknown or decommissioned node.
pub async fn drain_node<S: KvStore>(
    store: &S,
    node_id: u64,
    by: &str,
    now_ms: u64,
) -> Result<NodeStateRecord> {
    transact(store, (node_id, by.to_string(), now_ms), |tx, env| {
        Box::pin(async move {
            let (node_id, by, now_ms) = env;
            if super::cluster::read_node(tx, *node_id).await?.is_none() {
                return Err(MetaError::InvalidArgument(format!(
                    "node {node_id} unknown"
                )));
            }
            let cur = read_drain(tx, *node_id).await?;
            match cur {
                Some(r) if matches!(r.state, NodeLifecycle::Draining { .. }) => Ok(r),
                Some(_) => Err(MetaError::InvalidArgument(format!(
                    "node {node_id} is already decommissioned"
                ))),
                None => {
                    let r = NodeStateRecord {
                        node_id: *node_id,
                        state: NodeLifecycle::Draining {
                            since_ms: *now_ms,
                            by: by.clone(),
                        },
                        blocked: None,
                    };
                    write(tx, &keys::node_state(*node_id), &r)?;
                    Ok(r)
                }
            }
        })
    })
    .await
}

/// Stop draining (members already moved stay moved). Refused once
/// decommissioned.
///
/// # Errors
///
/// [`MetaError::InvalidArgument`] when decommissioned.
pub async fn cancel_drain<S: KvStore>(store: &S, node_id: u64) -> Result<bool> {
    transact(store, node_id, |tx, node_id| {
        Box::pin(async move {
            let cur = read_drain(tx, *node_id).await?;
            match cur {
                Some(r) if matches!(r.state, NodeLifecycle::Draining { .. }) => {
                    tx.clear(&keys::node_state(*node_id));
                    Ok(true)
                }
                Some(_) => Err(MetaError::InvalidArgument(format!(
                    "node {node_id} is decommissioned"
                ))),
                None => Ok(false),
            }
        })
    })
    .await
}

/// Record that a draining node is decommissioned, or why it is blocked
/// (`done = None` keeps it draining with `blocked`).
///
/// # Errors
///
/// Backend errors.
pub async fn update_drain<S: KvStore>(
    store: &S,
    node_id: u64,
    done_at_ms: Option<u64>,
    blocked: Option<String>,
) -> Result<()> {
    transact(store, (node_id, done_at_ms, blocked), |tx, env| {
        Box::pin(async move {
            let (node_id, done, blocked) = env;
            let cur = read_drain(tx, *node_id).await?;
            let Some(mut r) = cur else { return Ok(()) };
            let NodeLifecycle::Draining { since_ms, .. } = r.state else {
                return Ok(());
            };
            if let Some(at_ms) = done {
                r.state = NodeLifecycle::Decommissioned {
                    since_ms,
                    at_ms: *at_ms,
                };
                r.blocked = None;
            } else if r.blocked == *blocked {
                return Ok(());
            } else {
                r.blocked.clone_from(blocked);
            }
            write(tx, &keys::node_state(*node_id), &r)
        })
    })
    .await
}

/// Complete a drain only if the membership and rebuilds checked by the
/// controller still apply and the operator has not restarted the drain.
///
/// # Errors
///
/// Backend errors or malformed records.
pub async fn finish_drain<S: KvStore>(
    store: &S,
    expected: &NodeStateRecord,
    map_version: u64,
    now: u64,
) -> Result<bool> {
    transact(
        store,
        (expected, map_version, now),
        |tx, &(expected, version, now)| {
            Box::pin(async move {
                let NodeLifecycle::Draining { since_ms, .. } = expected.state else {
                    return Ok(false);
                };
                let id = expected.node_id;
                if read_drain(tx, id).await?.as_ref() != Some(expected)
                    || cluster::decode_map_version(tx.get(&keys::map_version()).await?.as_deref())?
                        != version
                {
                    return Ok(false);
                }
                write(
                    tx,
                    &keys::node_state(id),
                    &NodeStateRecord {
                        node_id: id,
                        state: NodeLifecycle::Decommissioned {
                            since_ms,
                            at_ms: now,
                        },
                        blocked: None,
                    },
                )?;
                Ok(true)
            })
        },
    )
    .await
}

/// Every node state record.
///
/// # Errors
///
/// Backend errors.
pub async fn node_states<S: KvStore>(store: &S) -> Result<Vec<NodeStateRecord>> {
    transact(store, (), |tx, ()| {
        Box::pin(async move {
            let mut out = Vec::new();
            for (key, v) in tx
                .get_range(&keys::node_states_range(), usize::MAX, false)
                .await?
            {
                out.push(checked_state(&key, &v)?);
            }
            Ok(out)
        })
    })
    .await
}

/// Request the replacement of member `index` of `group`. Idempotent for
/// the same index; refused while another request on the group is open.
///
/// # Errors
///
/// [`MetaError::InvalidArgument`] for an unknown group or index, or a
/// conflicting request.
pub async fn request_replace<S: KvStore>(
    store: &S,
    group: u64,
    index: u16,
    to_node: Option<u64>,
    by: &str,
    now_ms: u64,
) -> Result<ReplaceRequest> {
    transact(
        store,
        (group, index, to_node, by.to_string(), now_ms),
        |tx, env| {
            Box::pin(async move {
                let (group, index, to_node, by, now_ms) = env;
                let g = cluster::read_group(tx, *group).await.map_err(|e| match e {
                    MetaError::NoSuchGroup(_) => {
                        MetaError::InvalidArgument(format!("group {group} unknown"))
                    }
                    other => other,
                })?;
                let m = g.members.get(usize::from(*index)).ok_or_else(|| {
                    MetaError::InvalidArgument(format!("group {group} has no member {index}"))
                })?;
                if let Some(n) = to_node {
                    if g.members.iter().any(|x| x.node_id == *n) {
                        return Err(MetaError::InvalidArgument(format!(
                            "node {n} is already a member of group {group}"
                        )));
                    }
                    if cluster::read_node(tx, *n).await?.is_none() {
                        return Err(MetaError::InvalidArgument(format!("node {n} unknown")));
                    }
                }
                let cur = read_request(tx, *group).await?;
                if let Some(c) = cur {
                    if c.index == *index && c.to_node == *to_node {
                        return Ok(c);
                    }
                    return Err(MetaError::InvalidArgument(format!(
                        "group {group} already has a replacement request for member {}",
                        c.index
                    )));
                }
                let r = ReplaceRequest {
                    group: *group,
                    index: *index,
                    from_node: m.node_id,
                    to_node: *to_node,
                    requested_ms: *now_ms,
                    by: by.clone(),
                    last_error: None,
                };
                write(tx, &keys::replace_request(*group), &r)?;
                Ok(r)
            })
        },
    )
    .await
}

/// Every open replacement request.
///
/// # Errors
///
/// Backend errors.
pub async fn replace_requests<S: KvStore>(store: &S) -> Result<Vec<ReplaceRequest>> {
    transact(store, (), |tx, ()| {
        Box::pin(async move {
            let mut out = Vec::new();
            for (key, v) in tx
                .get_range(&keys::replace_requests_range(), usize::MAX, false)
                .await?
            {
                out.push(checked_request(&key, &v)?);
            }
            Ok(out)
        })
    })
    .await
}

/// Complete only the observed request, checking the current membership
/// in the same transaction. A stale controller pass defers to the next.
///
/// # Errors
///
/// Missing group, inconsistent records or backend errors.
pub async fn finish_replace<S: KvStore>(store: &S, expected: &ReplaceRequest) -> Result<bool> {
    transact(store, expected, |tx, expected| {
        Box::pin(async move {
            let group = expected.group;
            if read_request(tx, group).await?.as_ref() != Some(*expected)
                || !expected.satisfied_by(&cluster::read_group(tx, group).await?)
            {
                return Ok(false);
            }
            tx.clear(&keys::replace_request(group));
            Ok(true)
        })
    })
    .await
}

/// Cancel a request explicitly. Controllers use [`finish_replace`].
///
/// # Errors
///
/// Backend errors.
pub async fn clear_replace<S: KvStore>(store: &S, group: u64) -> Result<Option<ReplaceRequest>> {
    clear_matching(store, group, None).await
}

/// Withdraw the request named by `admin replace-member --cancel`.
///
/// # Errors
///
/// A different member or explicit destination, or backend errors.
pub async fn cancel_replace<S: KvStore>(
    store: &S,
    group: u64,
    index: u16,
    to_node: Option<u64>,
) -> Result<Option<ReplaceRequest>> {
    clear_matching(store, group, Some((index, to_node))).await
}

async fn clear_matching<S: KvStore>(
    store: &S,
    group: u64,
    expected: Option<(u16, Option<u64>)>,
) -> Result<Option<ReplaceRequest>> {
    transact(store, (group, expected), |tx, &(group, expected)| {
        Box::pin(async move {
            let Some(request) = read_request(tx, group).await? else {
                return Ok(None);
            };
            if let Some((index, target)) = expected
                && (index != request.index || (target.is_some() && target != request.to_node))
            {
                return Err(MetaError::InvalidArgument(format!(
                    "replacement request for group {group} does not match the member or target; check admin status"
                )));
            }
            tx.clear(&keys::replace_request(group));
            Ok(Some(request))
        })
    })
    .await
}

/// Note why a request cannot progress.
///
/// # Errors
///
/// Backend errors.
pub async fn note_replace_error<S: KvStore>(
    store: &S,
    group: u64,
    error: Option<String>,
) -> Result<()> {
    transact(store, (group, error), |tx, env| {
        Box::pin(async move {
            let (group, error) = env;
            let cur = read_request(tx, *group).await?;
            if let Some(mut r) = cur
                && r.last_error != *error
            {
                r.last_error.clone_from(error);
                write(tx, &keys::replace_request(*group), &r)?;
            }
            Ok(())
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mem::MemKv;

    #[test]
    fn cancellation_must_name_the_pending_member_and_any_supplied_target() {
        futures::executor::block_on(async {
            for (target, supplied) in [(None, None), (Some(4), None), (Some(4), Some(4))] {
                let store = MemKv::default();
                let request = ReplaceRequest {
                    group: 1,
                    index: 2,
                    from_node: 3,
                    to_node: target,
                    requested_ms: 1,
                    by: "op".into(),
                    last_error: None,
                };
                let mut tx = store.begin().await.unwrap();
                write(&mut tx, &keys::replace_request(1), &request).unwrap();
                tx.commit().await.unwrap();
                for (index, node) in [(1, None), (2, Some(5))] {
                    let result = cancel_replace(&store, 1, index, node).await;
                    assert!(
                        matches!(result, Err(MetaError::InvalidArgument(_))),
                        "{result:?}"
                    );
                    assert_eq!(
                        replace_requests(&store).await.unwrap(),
                        vec![request.clone()]
                    );
                }
                assert_eq!(
                    cancel_replace(&store, 1, 2, supplied).await.unwrap(),
                    Some(request)
                );
                assert_eq!(cancel_replace(&store, 1, 2, supplied).await.unwrap(), None);
            }
        });
    }

    #[test]
    fn a_misfiled_request_cannot_be_listed_edited_or_cancelled() {
        futures::executor::block_on(async {
            let store = MemKv::default();
            let key = keys::replace_request(1);
            let raw = crate::records::encode(&ReplaceRequest {
                group: 2,
                index: 0,
                from_node: 3,
                to_node: Some(4),
                requested_ms: 1,
                by: "test".into(),
                last_error: None,
            })
            .unwrap();
            let mut tx = store.begin().await.unwrap();
            tx.set(&key, &raw);
            tx.commit().await.unwrap();
            assert!(matches!(
                replace_requests(&store).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                note_replace_error(&store, 1, Some("test".into())).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                clear_replace(&store, 1).await,
                Err(MetaError::Codec(_))
            ));
            assert_eq!(
                store.begin().await.unwrap().get(&key).await.unwrap(),
                Some(raw)
            );
        });
    }
}
