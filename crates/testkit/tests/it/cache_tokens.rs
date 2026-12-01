//! Conditional deletes of cache copies (Phase 3.6, R-73): a cache copy's
//! shards are deleted by the tokens the nodes returned when it was
//! written, so that an eviction, an invalidation or a failed population's
//! cleanup never removes a newer copy written under the same key since.
//! Copies without tokens (recorded before, or on an older node) are not
//! deleted blindly but left to reconciliation, like those on a node that
//! restarted and refuses old tokens.

use std::collections::HashMap;

use arca_lake_common::chunk_id;
use arca_lake_metadata::ops::{cache as meta_cache, cluster};
use arca_lake_metadata::records::{CacheCopyTokens, GenId, GroupRecord, NodeRecord};
use arca_lake_protocol::client::ShardRef;
use arca_lake_testkit::s3::{self, PutOptions};
use arca_lake_testkit::{ClusterOptions, TestCluster, now_ms, random_bytes};
use arca_lake_tiering::cache::{self as tcache, PopulateOutcome};
use arca_lake_tiering::durable::{Coders, write_coded};
use bytes::Bytes;

const CHUNK: u64 = 256 << 10;
const BUCKET: &str = "ctok";

struct Setup {
    c: TestCluster,
    group: GroupRecord,
    generation: GenId,
    chunk: Bytes,
    nodes: HashMap<u64, NodeRecord>,
}

impl Setup {
    async fn new() -> Self {
        let c = TestCluster::start(ClusterOptions {
            groups: 1,
            cache_nodes: 1,
            ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
        })
        .await;
        s3::create_bucket(&c.backend, BUCKET).await.unwrap();
        let chunk = Bytes::from(random_bytes(usize::try_from(CHUNK).unwrap() - 5, 3));
        s3::put(
            &c.backend,
            BUCKET,
            "o",
            chunk.clone(),
            &PutOptions::default(),
        )
        .await
        .unwrap();
        let generation = c.manifest(BUCKET, "o").await.pointer.generation;
        let group = c
            .groups()
            .await
            .into_iter()
            .find(GroupRecord::is_cache)
            .unwrap();
        let nodes = Self::node_map(&c).await;
        Self {
            c,
            group,
            generation,
            chunk,
            nodes,
        }
    }

    async fn node_map(c: &TestCluster) -> HashMap<u64, NodeRecord> {
        cluster::list_nodes(c.meta.as_ref())
            .await
            .unwrap()
            .into_iter()
            .map(|n| (n.id, n))
            .collect()
    }

    fn addr(&self) -> String {
        self.nodes[&self.group.members[0].node_id].address.clone()
    }

    async fn populate(&self) -> PopulateOutcome {
        let addr_of = |id: u64| self.nodes.get(&id).map(|n| n.address.clone());
        tcache::populate(
            self.c.meta.as_ref(),
            &self.c.clients,
            &Coders::default(),
            &ClusterOptions::default_cache(),
            &self.group,
            &addr_of,
            &self.generation,
            0,
            self.chunk.clone(),
            now_ms(),
        )
        .await
        .unwrap()
    }

    async fn delete(&self, epoch: u64, tokens: &CacheCopyTokens) -> usize {
        let addr_of = |id: u64| self.nodes.get(&id).map(|n| n.address.clone());
        tcache::delete_copy(
            &self.c.clients,
            &self.group,
            &addr_of,
            chunk_id(&self.generation, 0),
            epoch,
            tokens,
        )
        .await
    }

    /// The copy on the cache node (its stored shard), if any.
    async fn copy(&self) -> Option<Bytes> {
        let shard = ShardRef {
            group_id: self.group.id,
            chunk_id: chunk_id(&self.generation, 0),
            shard_index: 0,
        };
        self.c
            .clients
            .get_shard(&self.addr(), shard, self.group.epoch, 0)
            .await
            .ok()
    }
}

#[tokio::test]
async fn an_eviction_does_not_delete_a_copy_populated_after_it_removed_the_record() {
    let s = Setup::new().await;
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    // Eviction, step 1: the record goes (with the copy's tokens).
    let (p, tokens) = meta_cache::remove_with_tokens(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tokens.shards.len(), 1, "{tokens:?}");
    // Meanwhile a read populates the chunk again under the same key.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    // Eviction, step 2: its delete names the old record and is refused.
    assert_eq!(s.delete(p.epoch, &tokens).await, 0);
    assert!(s.copy().await.is_some(), "the newer copy was deleted");
    assert!(
        meta_cache::get(s.c.meta.as_ref(), &s.generation, 0)
            .await
            .unwrap()
            .is_some()
    );
    // The newer copy's own eviction removes it.
    let (p, tokens) = meta_cache::remove_with_tokens(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.delete(p.epoch, &tokens).await, 0);
    assert_eq!(s.copy().await, None);
    s.c.shutdown().await;
}

#[tokio::test]
async fn a_failed_population_cleans_up_only_the_shards_it_wrote() {
    let s = Setup::new().await;
    let addr_of = |id: u64| s.nodes.get(&id).map(|n| n.address.clone());
    // Population A writes its copy, then loses (its insert would fail).
    let a = write_coded(
        &s.c.clients,
        &s.group,
        &addr_of,
        chunk_id(&s.generation, 0),
        std::slice::from_ref(&s.chunk),
        None,
    )
    .await
    .unwrap();
    let a_tokens = CacheCopyTokens {
        group_id: s.group.id,
        shards: a
            .iter()
            .map(|(_, sh, t)| arca_lake_metadata::records::CacheShardToken {
                index: sh.shard_index,
                store_epoch: t.store_epoch,
                sequence: t.sequence,
            })
            .collect(),
    };
    // Population B rewrites the key and records its copy.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    // A's cleanup: B's copy stays (before R-73 it was deleted here).
    assert_eq!(s.delete(s.group.epoch, &a_tokens).await, 0);
    assert!(s.copy().await.is_some());
    // A copy recorded without tokens (before this change) is not deleted
    // blindly: an unconditional delete could hit a newer copy. Once no
    // placement names it, reconciliation removes it.
    assert_eq!(
        s.delete(s.group.epoch, &CacheCopyTokens::default()).await,
        0
    );
    assert!(s.copy().await.is_some());
    meta_cache::remove(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.c.reconcile_cache().await, 1);
    assert_eq!(s.copy().await, None);
    s.c.shutdown().await;
}

#[tokio::test]
async fn repair_records_its_tokens_and_a_restarted_node_refuses_old_ones() {
    let mut s = Setup::new().await;
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    // A repair rewrites the copy: its tokens replace the old ones, so the
    // eviction deletes the rewritten shard (no orphan).
    let addr_of = |id: u64| s.nodes.get(&id).map(|n| n.address.clone());
    tcache::repair_shards(
        s.c.meta.as_ref(),
        &s.c.clients,
        &Coders::default(),
        &s.group,
        &addr_of,
        &s.generation,
        0,
        &s.chunk,
        &[0],
    )
    .await
    .unwrap();
    let (p, tokens) = meta_cache::remove_with_tokens(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.delete(p.epoch, &tokens).await, 0);
    assert_eq!(s.copy().await, None, "the repaired shard was left behind");

    // A copy whose node restarted: the node took a new store epoch and
    // refuses the old token; the copy is an orphan that reconciliation
    // (which lists fresh tokens) removes once no placement names it.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let i =
        s.c.nodes
            .iter()
            .position(|n| n.id == s.group.members[0].node_id)
            .unwrap();
    s.c.stop_node(i).await;
    s.c.start_node(i).await;
    let (p, tokens) = meta_cache::remove_with_tokens(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.delete(p.epoch, &tokens).await, 0);
    assert!(
        s.copy().await.is_some(),
        "kept: token of another store epoch"
    );
    s.nodes = Setup::node_map(&s.c).await;
    assert_eq!(s.c.reconcile_cache().await, 1);
    assert_eq!(s.copy().await, None);
    s.c.shutdown().await;
}

/// E3: a reader that found the copy it read bad invalidates it after that
/// copy's placement was removed and the chunk populated again (same key,
/// same group): the newer copy keeps its placement and its shards.
#[tokio::test]
async fn a_stale_invalidation_does_not_remove_or_delete_a_copy_populated_since() {
    let s = Setup::new().await;
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    // The reader reads this placement, then finds its copy bad.
    let read = meta_cache::get(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    // Meanwhile another reader invalidates it and a third populates again.
    meta_cache::remove(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    let addr_of = |id: u64| s.nodes.get(&id).map(|n| n.address.clone());
    let now = read.created_ms + 1;
    assert_eq!(
        tcache::populate(
            s.c.meta.as_ref(),
            &s.c.clients,
            &Coders::default(),
            &ClusterOptions::default_cache(),
            &s.group,
            &addr_of,
            &s.generation,
            0,
            s.chunk.clone(),
            now,
        )
        .await
        .unwrap(),
        PopulateOutcome::Inserted
    );
    s.c.sync_delete_fence().await;
    // The first reader's invalidation.
    let removed = tcache::invalidate(
        s.c.meta.as_ref(),
        &s.c.clients,
        Some(&s.group),
        &addr_of,
        &s.generation,
        0,
        &read,
    )
    .await
    .unwrap();
    assert!(!removed, "the newer placement was removed");
    assert!(
        meta_cache::get(s.c.meta.as_ref(), &s.generation, 0)
            .await
            .unwrap()
            .is_some_and(|p| p.created_ms == now)
    );
    assert!(s.copy().await.is_some(), "the newer copy was deleted");
    s.c.shutdown().await;
}

/// E3: the same key overwritten by a concurrent population (which then
/// found the placement present and recorded nothing) before an
/// invalidation: the invalidation removes the placement it read and its
/// delete, by the removed copy's tokens, leaves the newer bytes; that and
/// deletes refused or lost are counted and left to reconciliation, which
/// removes them.
#[tokio::test]
async fn invalidation_leftovers_are_counted_and_reconciled() {
    let mut s = Setup::new().await;
    s.c.sync_delete_fence().await;
    let addr_of_now = |s: &Setup| {
        let nodes = s.nodes.clone();
        move |id: u64| nodes.get(&id).map(|n| n.address.clone())
    };
    let invalidate = async |s: &Setup| {
        let read = meta_cache::get(s.c.meta.as_ref(), &s.generation, 0)
            .await
            .unwrap()
            .unwrap();
        let addr_of = addr_of_now(s);
        assert!(
            tcache::invalidate(
                s.c.meta.as_ref(),
                &s.c.clients,
                Some(&s.group),
                &addr_of,
                &s.generation,
                0,
                &read,
            )
            .await
            .unwrap()
        );
    };

    // 1. Overwritten under the same key since the copy was recorded.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let addr_of = addr_of_now(&s);
    write_coded(
        &s.c.clients,
        &s.group,
        &addr_of,
        chunk_id(&s.generation, 0),
        std::slice::from_ref(&s.chunk),
        None,
    )
    .await
    .unwrap();
    let before = s.c.clients.stats();
    invalidate(&s).await;
    let after = s.c.clients.stats();
    assert!(s.copy().await.is_some(), "the overwriting copy was deleted");
    assert_eq!(after.cleanup_left, before.cleanup_left + 1, "{after:?}");
    assert_eq!(s.c.reconcile_cache().await, 1);
    assert_eq!(s.copy().await, None);

    // 2. Refused: this process's delete fence is closed.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let fence = s.c.clients.delete_fence();
    s.c.clients.set_delete_fence(None);
    let before = s.c.clients.stats();
    invalidate(&s).await;
    let after = s.c.clients.stats();
    s.c.clients.set_delete_fence(fence);
    assert_eq!(
        after.cleanup_refused,
        before.cleanup_refused + 1,
        "{after:?}"
    );
    assert_eq!(after.cleanup_left, before.cleanup_left + 1, "{after:?}");
    assert!(s.copy().await.is_some());
    assert_eq!(s.c.reconcile_cache().await, 1);
    assert_eq!(s.copy().await, None);

    // 3. Failed: the node is down.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let i =
        s.c.nodes
            .iter()
            .position(|n| n.id == s.group.members[0].node_id)
            .unwrap();
    s.c.stop_node(i).await;
    let before = s.c.clients.stats();
    invalidate(&s).await;
    let after = s.c.clients.stats();
    assert_eq!(after.cleanup_failed, before.cleanup_failed + 1, "{after:?}");
    assert_eq!(after.cleanup_left, before.cleanup_left + 1, "{after:?}");
    s.c.start_node(i).await;
    s.nodes = Setup::node_map(&s.c).await;
    assert!(s.copy().await.is_some());
    assert_eq!(s.c.reconcile_cache().await, 1);
    assert_eq!(s.copy().await, None);

    // A delete that went through is not counted.
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let before = s.c.clients.stats();
    invalidate(&s).await;
    let after = s.c.clients.stats();
    assert_eq!(s.copy().await, None);
    assert_eq!(
        (
            after.cleanup_left,
            after.cleanup_refused,
            after.cleanup_failed
        ),
        (
            before.cleanup_left,
            before.cleanup_refused,
            before.cleanup_failed
        )
    );
    s.c.shutdown().await;
}

/// E3 review: an invalidation after a member replacement (the nodes at a
/// newer group epoch than the copy's) deletes at the group's current
/// epoch, as cache repair does; at the copy's epoch the node refused the
/// delete as stale and the copy was left to reconciliation.
#[tokio::test]
async fn an_invalidation_deletes_at_the_groups_current_epoch() {
    let s = Setup::new().await;
    s.c.sync_delete_fence().await;
    assert_eq!(s.populate().await, PopulateOutcome::Inserted);
    let read = meta_cache::get(s.c.meta.as_ref(), &s.generation, 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.epoch, s.group.epoch);
    // The group moves on (as after a member replacement): the node and the
    // gateway's group record are at the next epoch.
    let moved = GroupRecord {
        epoch: s.group.epoch + 1,
        ..s.group.clone()
    };
    s.c.clients
        .update_epoch(&s.addr(), moved.id, moved.epoch)
        .await
        .unwrap();
    let before = s.c.clients.stats();
    let addr_of = |id: u64| s.nodes.get(&id).map(|n| n.address.clone());
    assert!(
        tcache::invalidate(
            s.c.meta.as_ref(),
            &s.c.clients,
            Some(&moved),
            &addr_of,
            &s.generation,
            0,
            &read,
        )
        .await
        .unwrap()
    );
    let after = s.c.clients.stats();
    let shard = ShardRef {
        group_id: s.group.id,
        chunk_id: chunk_id(&s.generation, 0),
        shard_index: 0,
    };
    assert!(
        s.c.clients
            .get_shard(&s.addr(), shard, moved.epoch, 0)
            .await
            .is_err(),
        "the copy was left behind"
    );
    assert_eq!(
        (
            after.cleanup_left,
            after.cleanup_refused,
            after.cleanup_failed
        ),
        (
            before.cleanup_left,
            before.cleanup_refused,
            before.cleanup_failed
        ),
        "{after:?}"
    );
    s.c.shutdown().await;
}
