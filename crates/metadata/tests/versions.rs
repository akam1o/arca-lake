//! Versioning semantics exposed in Phase 3.1 (RFC-007 §5.4): version-
//! specific reads and deletes, null-version preservation when versioning
//! is enabled after writes, suspended-bucket null semantics,
//! ListObjectVersions ordering and pagination.

#![allow(clippy::too_many_lines, clippy::assert_is_empty)]

use std::future::Future;

use arca_lake_metadata::MetaError;
use arca_lake_metadata::mem::MemKv;
use arca_lake_metadata::ops::list::{self, ListVersionsRequest};
use arca_lake_metadata::ops::object::{
    self, CommitInfo, Found, ManifestFound, Precondition, begin_put, commit_put, delete_object,
    delete_version, get_generation, head_object, head_version,
};
use arca_lake_metadata::ops::{bucket, gc};
use arca_lake_metadata::records::{GenId, GenState, Versioning};

fn run<T>(f: impl Future<Output = T>) -> T {
    futures::executor::block_on(f)
}

const LEASE: u64 = 60_000;

#[test]
fn versioning_cannot_return_to_disabled() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        bucket::set_versioning(&kv, "b", Versioning::Disabled)
            .await
            .unwrap();
        for mode in [Versioning::Enabled, Versioning::Suspended] {
            bucket::set_versioning(&kv, "b", mode).await.unwrap();
            let result = bucket::set_versioning(&kv, "b", Versioning::Disabled).await;
            assert!(
                matches!(result, Err(MetaError::InvalidArgument(_))),
                "{result:?}"
            );
            assert_eq!(bucket::get_bucket(&kv, "b").await.unwrap().versioning, mode);
        }
    });
}

#[test]
fn deleting_current_rejects_a_restore_row_above_it() {
    use arca_lake_metadata::{KvStore, Txn, keys};
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        put(&kv, "k", "a", 2).await;
        let (middle, _) = put(&kv, "k", "b", 3).await;
        let (live, id) = put(&kv, "k", "c", 4).await;
        let (low, high) = (keys::version(b.id, "k", 0), keys::version(b.id, "k", 3));
        let current = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let row = tx.get(&low).await.unwrap().unwrap();
        let pointer = tx.get(&current).await.unwrap().unwrap();
        tx.clear(&low);
        tx.set(&high, &row);
        tx.commit().await.unwrap();
        let result = delete_version(&kv, "b", "k", &id, 5).await;
        assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
        let mut tx = kv.begin().await.unwrap();
        assert_eq!(tx.get(&current).await.unwrap(), Some(pointer));
        tx.clear(&high);
        tx.set(&low, &row);
        tx.commit().await.unwrap();
        assert_eq!(state(&kv, &live).await, GenState::Committed);
        assert!(gc::collectable(&kv, 100, 0, 10).await.unwrap().is_empty());
        assert_eq!(
            delete_version(&kv, "b", "k", &id, 6).await.unwrap().retired,
            Some(live)
        );
        assert!(
            matches!(head_version(&kv,"b","k",None).await.unwrap(),Found::Object(i) if i.pointer.generation==middle)
        );
    });
}

#[test]
fn publishing_cannot_retire_the_generation_it_publishes() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{CurrentPointer, VersionRecord, decode, encode},
    };
    run(async {
        for history in [false, true] {
            let kv = MemKv::default();
            let b = bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
                .await
                .unwrap();
            let (old, _) = put(&kv, "k", "old", 2).await;
            if history {
                bucket::set_versioning(&kv, "b", Versioning::Enabled)
                    .await
                    .unwrap();
                put(&kv, "k", "numbered", 3).await;
            }
            bucket::set_versioning(&kv, "b", Versioning::Suspended)
                .await
                .unwrap();
            let pending = begin_put(&kv, "b", "k", 4, LEASE).await.unwrap().generation;
            let key = if history {
                keys::version(b.id, "k", 0)
            } else {
                keys::object_current(b.id, "k")
            };
            let mut tx = kv.begin().await.unwrap();
            let original = tx.get(&key).await.unwrap().unwrap();
            let bad = if history {
                let mut row: VersionRecord = decode(&original).unwrap();
                row.generation = pending;
                encode(&row).unwrap()
            } else {
                let mut row: CurrentPointer = decode(&original).unwrap();
                row.generation = pending;
                encode(&row).unwrap()
            };
            tx.set(&key, &bad);
            tx.commit().await.unwrap();
            let info = CommitInfo {
                size: 1,
                etag: "new".into(),
                ..Default::default()
            };
            let pre = Precondition::default();
            let commit = || commit_put(&kv, &pending, &info, &pre, 5);
            let result = commit().await;
            assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
            assert!(matches!(
                state(&kv, &pending).await,
                GenState::Pending { .. }
            ));
            assert!(gc::collectable(&kv, 100, 0, 10).await.unwrap().is_empty());
            let mut tx = kv.begin().await.unwrap();
            assert_eq!(tx.get(&key).await.unwrap(), Some(bad));
            tx.set(&key, &original);
            tx.commit().await.unwrap();
            commit().await.unwrap();
            assert_eq!(state(&kv, &pending).await, GenState::Committed);
            assert!(matches!(state(&kv, &old).await, GenState::Retiring { .. }));
        }
    });
}

#[test]
fn deleting_current_cannot_restore_a_foreign_or_inconsistent_root() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{VersionRecord, decode, encode},
    };
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (foreign, _) = put(&kv, "other", "same", 2).await;
        let (old, _) = put(&kv, "k", "same", 3).await;
        let (live, id) = put(&kv, "k", "latest", 4).await;
        let history = keys::version(b.id, "k", 0);
        let current = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let original = tx.get(&history).await.unwrap().unwrap();
        let pointer = tx.get(&current).await.unwrap().unwrap();
        drop(tx);
        let row: VersionRecord = decode(&original).unwrap();
        for bad in [
            VersionRecord {
                generation: foreign,
                ..row.clone()
            },
            VersionRecord {
                size: 2,
                ..row.clone()
            },
            VersionRecord {
                etag: "wrong".into(),
                ..row
            },
        ] {
            let mut tx = kv.begin().await.unwrap();
            tx.set(&history, &encode(&bad).unwrap());
            tx.commit().await.unwrap();
            let result = delete_version(&kv, "b", "k", &id, 5).await;
            assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
            assert_eq!(
                kv.begin()
                    .await
                    .unwrap()
                    .get(&current)
                    .await
                    .unwrap()
                    .unwrap(),
                pointer
            );
            assert_eq!(state(&kv, &live).await, GenState::Committed);
            assert!(gc::collectable(&kv, 100, 0, 10).await.unwrap().is_empty());
        }
        let mut tx = kv.begin().await.unwrap();
        tx.set(&history, &original);
        tx.commit().await.unwrap();
        assert_eq!(
            delete_version(&kv, "b", "k", &id, 6).await.unwrap().retired,
            Some(live)
        );
        assert!(
            matches!(head_version(&kv,"b","k",None).await.unwrap(),Found::Object(i) if i.pointer.generation==old)
        );
        assert_eq!(state(&kv, &foreign).await, GenState::Committed);
    });
}

#[test]
fn retiring_a_version_must_not_take_another_versions_generation() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{VersionRecord, decode, encode},
    };
    run(async {
        for suspended in [false, true] {
            for victim_current in [false, true] {
                let kv = MemKv::default();
                let b = bucket::create_bucket(
                    &kv,
                    "b",
                    if suspended {
                        Versioning::Disabled
                    } else {
                        Versioning::Enabled
                    },
                    1,
                )
                .await
                .unwrap();
                let (old, id) = put(&kv, "k", "same", 2).await;
                if suspended {
                    bucket::set_versioning(&kv, "b", Versioning::Enabled)
                        .await
                        .unwrap();
                }
                let (victim, kept) = put(&kv, "k", "same", 3).await;
                if !victim_current {
                    put(&kv, "k", "latest", 4).await;
                }
                if suspended {
                    bucket::set_versioning(&kv, "b", Versioning::Suspended)
                        .await
                        .unwrap();
                }
                let key = keys::version(b.id, "k", 0);
                let mut tx = kv.begin().await.unwrap();
                let original = tx.get(&key).await.unwrap().unwrap();
                let mut row: VersionRecord = decode(&original).unwrap();
                row.generation = victim;
                let corrupt = encode(&row).unwrap();
                tx.set(&key, &corrupt);
                tx.commit().await.unwrap();
                if suspended {
                    let result = delete_object(&kv, "b", "k", 5).await;
                    assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
                }
                let result = delete_version(&kv, "b", "k", &id, 5).await;
                assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
                assert_eq!(state(&kv, &victim).await, GenState::Committed);
                assert!(gc::collectable(&kv, 100, 0, 10).await.unwrap().is_empty());
                let mut tx = kv.begin().await.unwrap();
                assert_eq!(tx.get(&key).await.unwrap(), Some(corrupt));
                tx.set(&key, &original);
                tx.commit().await.unwrap();
                assert_eq!(
                    delete_version(&kv, "b", "k", &id, 6).await.unwrap().retired,
                    Some(old)
                );
                assert!(
                    matches!(head_version(&kv,"b","k",Some(&kept)).await.unwrap(),Found::Object(i) if i.pointer.generation==victim)
                );
            }
        }
    });
}

#[test]
fn a_pointer_only_null_and_a_retained_version_cannot_share_data() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{CurrentPointer, decode, encode},
    };
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (kept, id) = put(&kv, "k", "same", 2).await;
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        let (null, _) = put(&kv, "k", "same", 3).await;
        let key = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let original = tx.get(&key).await.unwrap().unwrap();
        let mut pointer: CurrentPointer = decode(&original).unwrap();
        pointer.generation = kept;
        tx.set(&key, &encode(&pointer).unwrap());
        tx.commit().await.unwrap();
        for version in ["null", id.as_str()] {
            assert!(matches!(
                delete_version(&kv, "b", "k", version, 4).await,
                Err(MetaError::Codec(_))
            ));
        }
        assert!(matches!(
            delete_object(&kv, "b", "k", 4).await,
            Err(MetaError::Codec(_))
        ));
        assert_eq!(state(&kv, &kept).await, GenState::Committed);
        assert!(gc::collectable(&kv, 100, 0, 10).await.unwrap().is_empty());
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &original);
        tx.commit().await.unwrap();
        assert_eq!(
            delete_object(&kv, "b", "k", 5).await.unwrap().retired,
            Some(null)
        );
        assert_eq!(state(&kv, &kept).await, GenState::Committed);
    });
}

#[test]
fn integer_alias_cannot_redirect_a_version_delete() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{CurrentPointer, decode, encode},
    };
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (old, id) = put(&kv, "k", "old", 2).await;
        let (live, live_id) = put(&kv, "k", "live", 3).await;
        let source = keys::version(b.id, "k", 0);
        let second = keys::version(b.id, "k", 1);
        let canonical = keys::version(b.id, "k", u64::MAX - 1);
        let mut alias = keys::versions_range(b.id, "k").begin;
        // A positive two-byte tuple integer with a redundant leading zero.
        alias.extend([0x16, 0, 1]);
        let key = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let first = tx.get(&source).await.unwrap().unwrap();
        let latest = tx.get(&second).await.unwrap().unwrap();
        let mut c: CurrentPointer = decode(&tx.get(&key).await.unwrap().unwrap()).unwrap();
        c.next_ordinal = u64::MAX;
        tx.set(&key, &encode(&c).unwrap());
        tx.clear(&source);
        tx.clear(&second);
        tx.set(&canonical, &latest);
        tx.set(&alias, &first);
        tx.commit().await.unwrap();
        let deleted = delete_version(&kv, "b", "k", &id, 4).await;
        let mut tx = kv.begin().await.unwrap();
        assert_eq!(
            tx.get(&canonical).await.unwrap(),
            Some(latest),
            "{deleted:?}"
        );
        assert!(matches!(deleted, Err(MetaError::Codec(_))));
        assert_eq!(keys::version_ordinal_from(&alias), None);
        assert_eq!(keys::version_ordinal_from(&canonical), Some(u64::MAX - 1));
        assert!(matches!(
            list::list_versions(
                &kv,
                "b",
                &ListVersionsRequest {
                    max_keys: 10,
                    ..Default::default()
                }
            )
            .await,
            Err(MetaError::Codec(_))
        ));
        assert_eq!(state(&kv, &old).await, GenState::Committed);
        assert!(matches!(
            object::version_id_of(&kv, b.id, "k", &old).await,
            Err(MetaError::Codec(_))
        ));
        tx.clear(&alias);
        tx.set(&source, &first);
        tx.commit().await.unwrap();
        assert_eq!(
            object::version_id_of(&kv, b.id, "k", &old).await.unwrap(),
            Some(id.clone())
        );
        assert_eq!(
            delete_version(&kv, "b", "k", &id, 5).await.unwrap().retired,
            Some(old)
        );
        assert_eq!(
            object::version_id_of(&kv, b.id, "k", &live).await.unwrap(),
            Some(live_id)
        );
    });
}

#[test]
fn publication_never_reuses_or_wraps_a_history_ordinal() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{CurrentPointer, decode, encode},
    };
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (_, first) = put(&kv, "k", "first", 2).await;
        let (_, second) = put(&kv, "k", "second", 3).await;
        let key = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let original = tx.get(&key).await.unwrap().unwrap();
        let mut pointer: CurrentPointer = decode(&original).unwrap();
        let range = keys::versions_range(b.id, "k");
        let history = tx.get_range(&range, 10, false).await.unwrap();
        assert_eq!(history.len(), 2);
        for ordinal in [Some(1), Some(0), None, Some(u64::MAX)] {
            let mut tx = kv.begin().await.unwrap();
            let corrupt = ordinal.map(|n| {
                pointer.next_ordinal = n;
                encode(&pointer).unwrap()
            });
            if let Some(raw) = &corrupt {
                tx.set(&key, raw);
            } else {
                tx.clear(&key);
            }
            tx.commit().await.unwrap();
            let result = delete_object(&kv, "b", "k", 4).await;
            assert!(
                matches!(result, Err(MetaError::Codec(_))),
                "{ordinal:?}: {result:?}"
            );
            let mut tx = kv.begin().await.unwrap();
            assert_eq!(tx.get(&key).await.unwrap(), corrupt);
            assert_eq!(tx.get_range(&range, 10, false).await.unwrap(), history);
        }
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &original);
        tx.commit().await.unwrap();
        delete_object(&kv, "b", "k", 5).await.unwrap();
        let listed = versions(&kv, 10).await;
        assert_eq!(listed.len(), 3);
        assert_eq!(listed[1].1, second);
        assert_eq!(listed[2].1, first);
    });
}

#[test]
fn reenable_does_not_displace_history_with_a_rolled_back_null_pointer() {
    use arca_lake_metadata::{
        KvStore, Txn, keys,
        records::{CurrentPointer, decode, encode},
    };
    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (_, old) = put(&kv, "k", "old", 2).await;
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        let (null, _) = put(&kv, "k", "null", 3).await;
        let key = keys::object_current(b.id, "k");
        let mut tx = kv.begin().await.unwrap();
        let raw = tx.get(&key).await.unwrap().unwrap();
        let mut c: CurrentPointer = decode(&raw).unwrap();
        c.next_ordinal = 1;
        tx.set(&key, &encode(&c).unwrap());
        tx.commit().await.unwrap();
        bucket::set_versioning(&kv, "b", Versioning::Enabled)
            .await
            .unwrap();
        let pending = begin_put(&kv, "b", "k", 4, LEASE).await.unwrap();
        let info = CommitInfo::default();
        let pre = Precondition::default();
        let commit = || commit_put(&kv, &pending.generation, &info, &pre, 5);
        assert!(matches!(commit().await, Err(MetaError::Codec(_))));
        assert!(matches!(
            state(&kv, &pending.generation).await,
            GenState::Pending { .. }
        ));
        assert_eq!(state(&kv, &null).await, GenState::Committed);
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        let published = commit().await.unwrap();
        delete_version(&kv, "b", "k", &published.version_id, 6)
            .await
            .unwrap();
        put(&kv, "k", "last", 7).await;
        let rows = versions(&kv, 10).await;
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].1, "null");
        assert_eq!(rows[2].1, old);
    });
}

async fn put(kv: &MemKv, key: &str, etag: &str, now: u64) -> (GenId, String) {
    let p = begin_put(kv, "b", key, now, LEASE).await.unwrap();
    let c = commit_put(
        kv,
        &p.generation,
        &CommitInfo {
            size: 1,
            etag: etag.into(),
            ..Default::default()
        },
        &Precondition::default(),
        now,
    )
    .await
    .unwrap();
    (c.generation, c.version_id)
}

async fn versions(kv: &MemKv, max: usize) -> Vec<(String, String, bool, bool)> {
    list::list_versions(
        kv,
        "b",
        &ListVersionsRequest {
            max_keys: max,
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .versions
    .into_iter()
    .map(|v| (v.key, v.version_id, v.is_latest, v.delete_marker))
    .collect()
}

async fn state(kv: &MemKv, g: &GenId) -> GenState {
    get_generation(kv, g).await.unwrap().state
}

#[test]
fn enabling_versioning_keeps_the_null_version_as_a_version() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        let (g_null, v_null) = put(&kv, "k", "a", 2).await;
        assert_eq!(v_null, "null");
        bucket::set_versioning(&kv, "b", Versioning::Enabled)
            .await
            .unwrap();
        let (g2, v2) = put(&kv, "k", "b", 3).await;
        assert_ne!(v2, "null");
        // The null version is kept (AWS), not retired.
        assert_eq!(state(&kv, &g_null).await, GenState::Committed);
        assert_eq!(
            versions(&kv, 10).await,
            vec![
                ("k".into(), v2.clone(), true, false),
                ("k".into(), "null".into(), false, false),
            ]
        );
        // GET versionId=null reads the old generation.
        match object::read_manifest_version(&kv, "b", "k", Some("null"), None)
            .await
            .unwrap()
        {
            ManifestFound::Manifest(m) => {
                assert_eq!(m.pointer.generation, g_null);
                assert!(!m.is_latest);
                assert_eq!(m.header.etag, "a");
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            head_version(&kv, "b", "k", Some("nope")).await.unwrap(),
            Found::Missing
        ));
        // Delete the null version explicitly: retired, current unchanged.
        let d = delete_version(&kv, "b", "k", "null", 4).await.unwrap();
        assert!(d.existed && !d.was_delete_marker && d.retired == Some(g_null));
        assert!(matches!(
            state(&kv, &g_null).await,
            GenState::Retiring { .. }
        ));
        assert_eq!(
            versions(&kv, 10).await,
            vec![("k".into(), v2.clone(), true, false)]
        );
        // Idempotent: again is a no-op.
        let d = delete_version(&kv, "b", "k", "null", 5).await.unwrap();
        assert!(!d.existed);
        let _ = g2;
    });
}

#[test]
fn delete_marker_then_delete_of_marker_restores_and_version_delete_of_current() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (g1, v1) = put(&kv, "k", "a", 2).await;
        let (g2, v2) = put(&kv, "k", "b", 3).await;
        let d = delete_object(&kv, "b", "k", 4).await.unwrap();
        let marker = d.delete_marker_version.unwrap();
        assert!(matches!(
            head_version(&kv, "b", "k", None).await.unwrap(),
            Found::DeleteMarker { .. }
        ));
        assert!(matches!(
            head_version(&kv, "b", "k", Some(&marker)).await.unwrap(),
            Found::DeleteMarker { .. }
        ));
        // The old versions are still readable by id.
        assert!(matches!(
            head_version(&kv, "b", "k", Some(&v1)).await.unwrap(),
            Found::Object(i) if i.pointer.generation == g1
        ));
        assert_eq!(
            versions(&kv, 10).await,
            vec![
                ("k".into(), marker.clone(), true, true),
                ("k".into(), v2.clone(), false, false),
                ("k".into(), v1.clone(), false, false),
            ]
        );
        // Deleting the marker restores v2 as current.
        let d = delete_version(&kv, "b", "k", &marker, 5).await.unwrap();
        assert!(d.was_delete_marker && d.retired.is_none());
        let info = head_object(&kv, "b", "k").await.unwrap().unwrap();
        assert_eq!(info.pointer.generation, g2);
        assert_eq!(info.pointer.version_id, v2);
        assert_eq!(info.pointer.next_ordinal, 3, "ordinals keep increasing");
        // Deleting the current data version makes v1 current and retires g2.
        let d = delete_version(&kv, "b", "k", &v2, 6).await.unwrap();
        assert_eq!(d.retired, Some(g2));
        let info = head_object(&kv, "b", "k").await.unwrap().unwrap();
        assert_eq!(info.pointer.generation, g1);
        assert_eq!(
            versions(&kv, 10).await,
            vec![("k".into(), v1.clone(), true, false)]
        );
        // Deleting the last version removes the key entirely.
        delete_version(&kv, "b", "k", &v1, 7).await.unwrap();
        assert!(head_object(&kv, "b", "k").await.unwrap().is_none());
        assert!(versions(&kv, 10).await.is_empty());
        // Everything retired is collectable; nothing referenced remains.
        let collectable = gc::collectable(&kv, 1_000, 0, 100).await.unwrap();
        assert_eq!(collectable.len(), 2);
        bucket::delete_bucket(&kv, "b").await.unwrap();
    });
}

#[test]
fn damaged_references_cannot_retire_another_keys_generation() {
    use arca_lake_metadata::{KvStore, Txn, keys, records};
    run(async {
        for mode in [
            Versioning::Disabled,
            Versioning::Suspended,
            Versioning::Enabled,
        ] {
            let kv = MemKv::default();
            let b = bucket::create_bucket(&kv, "b", mode, 1).await.unwrap();
            let (victim, _) = put(&kv, "other", "same", 2).await;
            let (old, id) = put(&kv, "k", "same", 2).await;
            let history = mode != Versioning::Disabled;
            if history {
                bucket::set_versioning(&kv, "b", Versioning::Enabled)
                    .await
                    .unwrap();
                put(&kv, "k", "newer", 3).await;
                bucket::set_versioning(&kv, "b", mode).await.unwrap();
            }
            let key = if history {
                keys::version(b.id, "k", 0)
            } else {
                keys::object_current(b.id, "k")
            };
            let mut tx = kv.begin().await.unwrap();
            let saved = tx.get(&key).await.unwrap().unwrap();
            let bad = if history {
                let mut row: records::VersionRecord = records::decode(&saved).unwrap();
                row.generation = victim;
                records::encode(&row).unwrap()
            } else {
                let mut row: records::CurrentPointer = records::decode(&saved).unwrap();
                row.generation = victim;
                records::encode(&row).unwrap()
            };
            tx.set(&key, &bad);
            tx.commit().await.unwrap();
            let pending = begin_put(&kv, "b", "k", 4, LEASE).await.unwrap();
            let info = CommitInfo::default();
            let pre = Precondition::default();
            let publish = || commit_put(&kv, &pending.generation, &info, &pre, 5);
            if mode != Versioning::Enabled {
                assert!(matches!(publish().await, Err(MetaError::Codec(_))));
                assert!(matches!(
                    delete_object(&kv, "b", "k", 5).await,
                    Err(MetaError::Codec(_))
                ));
            }
            assert!(matches!(
                delete_version(&kv, "b", "k", &id, 5).await,
                Err(MetaError::Codec(_))
            ));
            let mut tx = kv.begin().await.unwrap();
            assert_eq!(tx.get(&key).await.unwrap(), Some(bad));
            tx.set(&key, &saved);
            tx.commit().await.unwrap();
            if mode == Versioning::Enabled {
                assert_eq!(
                    delete_version(&kv, "b", "k", &id, 6).await.unwrap().retired,
                    Some(old)
                );
                object::abort_put(&kv, &pending.generation, 6)
                    .await
                    .unwrap();
            } else {
                assert_eq!(publish().await.unwrap().retired, Some(old));
            }
            assert_eq!(state(&kv, &victim).await, GenState::Committed);
            assert_eq!(
                head_object(&kv, "b", "other")
                    .await
                    .unwrap()
                    .unwrap()
                    .pointer
                    .generation,
                victim
            );
        }
    });
}

#[test]
fn suspended_publish_rechecks_history_after_null_before_retiring_it() {
    use arca_lake_metadata::{KvStore, Txn, keys};

    run(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (old, id) = put(&kv, "k", "pinned", 2).await;
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        let (null, _) = put(&kv, "k", "displaced", 3).await;
        bucket::set_versioning(&kv, "b", Versioning::Enabled)
            .await
            .unwrap();
        let (latest, _) = put(&kv, "k", "current", 4).await;
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        let pending = begin_put(&kv, "b", "k", 5, LEASE).await.unwrap();
        let info = CommitInfo::default();
        let pre = Precondition::default();
        let publish = || commit_put(&kv, &pending.generation, &info, &pre, 6);
        // Newest first: the damaged row comes after the displaced null.
        let key = keys::version(b.id, "k", 0);
        let mut tx = kv.begin().await.unwrap();
        let saved = tx.get(&key).await.unwrap().unwrap();
        tx.set(&key, b"broken");
        tx.commit().await.unwrap();
        assert!(matches!(publish().await, Err(MetaError::Codec(_))));
        assert_eq!(state(&kv, &null).await, GenState::Committed);
        assert!(matches!(
            state(&kv, &pending.generation).await,
            GenState::Pending { .. }
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &saved);
        tx.commit().await.unwrap();
        assert_eq!(
            object::current_generation(&kv, "b", "k").await.unwrap(),
            Some(latest)
        );
        let committed = publish().await.unwrap();
        assert_eq!(committed.retired, Some(null));
        assert!(matches!(state(&kv, &null).await, GenState::Retiring { .. }));
        assert_eq!(state(&kv, &latest).await, GenState::Committed);
        assert!(matches!(
            object::read_get_manifest(&kv, "b", "k", Some(&id)).await.unwrap().0,
            ManifestFound::Manifest(m) if m.pointer.generation == old && !m.is_latest
        ));
    });
}

#[test]
fn suspended_bucket_overwrites_the_null_version_and_keeps_real_versions() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (g1, v1) = put(&kv, "k", "a", 2).await;
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        let (g_null1, v) = put(&kv, "k", "b", 3).await;
        assert_eq!(v, "null");
        assert_eq!(
            state(&kv, &g1).await,
            GenState::Committed,
            "real version kept"
        );
        let (g_null2, _) = put(&kv, "k", "c", 4).await;
        assert!(
            matches!(state(&kv, &g_null1).await, GenState::Retiring { .. }),
            "null overwritten"
        );
        assert_eq!(
            versions(&kv, 10).await,
            vec![
                ("k".into(), "null".into(), true, false),
                ("k".into(), v1.clone(), false, false),
            ]
        );
        // DELETE on a suspended bucket writes a null delete marker that
        // replaces the null version.
        let d = delete_object(&kv, "b", "k", 5).await.unwrap();
        assert_eq!(d.delete_marker_version.as_deref(), Some("null"));
        assert_eq!(d.retired, Some(g_null2));
        assert_eq!(
            versions(&kv, 10).await,
            vec![
                ("k".into(), "null".into(), true, true),
                ("k".into(), v1.clone(), false, false),
            ]
        );
        // Re-enable: a new PUT keeps the null marker as a version.
        bucket::set_versioning(&kv, "b", Versioning::Enabled)
            .await
            .unwrap();
        let (_, v3) = put(&kv, "k", "d", 6).await;
        assert_eq!(
            versions(&kv, 10).await,
            vec![
                ("k".into(), v3, true, false),
                ("k".into(), "null".into(), false, true),
                ("k".into(), v1, false, false),
            ]
        );
        // A non-current null version from before is overwritten when the
        // bucket is suspended again and written to.
        bucket::set_versioning(&kv, "b", Versioning::Suspended)
            .await
            .unwrap();
        put(&kv, "k", "e", 7).await;
        let vs = versions(&kv, 10).await;
        assert_eq!(vs.iter().filter(|v| v.1 == "null").count(), 1);
        assert!(vs[0].2 && vs[0].1 == "null");
    });
}

#[test]
fn list_versions_orders_paginates_and_groups_by_delimiter() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let (_, a1) = put(&kv, "a", "1", 2).await;
        let (_, a2) = put(&kv, "a", "2", 3).await;
        let (_, b1) = put(&kv, "b", "1", 4).await;
        put(&kv, "dir/x", "1", 5).await;
        put(&kv, "dir/y", "1", 6).await;
        delete_object(&kv, "b", "b", 7).await.unwrap();
        // Page of 2, then resume with the markers: newest first per key.
        let p1 = list::list_versions(
            &kv,
            "b",
            &ListVersionsRequest {
                max_keys: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert!(p1.is_truncated);
        assert_eq!(
            p1.versions
                .iter()
                .map(|v| v.version_id.clone())
                .collect::<Vec<_>>(),
            vec![a2.clone(), a1.clone()]
        );
        let (km, vm) = p1.next_markers.clone().unwrap();
        assert_eq!((km.as_str(), vm.as_str()), ("a", a1.as_str()));
        let p2 = list::list_versions(
            &kv,
            "b",
            &ListVersionsRequest {
                max_keys: 2,
                key_marker: Some(km),
                version_id_marker: Some(vm),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(p2.versions.len(), 2);
        assert_eq!(p2.versions[0].key, "b");
        assert!(p2.versions[0].delete_marker && p2.versions[0].is_latest);
        assert_eq!(p2.versions[1].version_id, b1);
        assert!(p2.is_truncated);
        // Key marker without a version marker skips the whole key.
        let p3 = list::list_versions(
            &kv,
            "b",
            &ListVersionsRequest {
                max_keys: 10,
                key_marker: Some("b".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            p3.versions
                .iter()
                .map(|v| v.key.clone())
                .collect::<Vec<_>>(),
            vec!["dir/x", "dir/y"]
        );
        assert!(!p3.is_truncated);
        // Delimiter groups the directory.
        let p4 = list::list_versions(
            &kv,
            "b",
            &ListVersionsRequest {
                max_keys: 10,
                delimiter: Some("/".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(p4.common_prefixes, vec!["dir/"]);
        assert_eq!(p4.versions.len(), 4);
        // Prefix.
        let p5 = list::list_versions(
            &kv,
            "b",
            &ListVersionsRequest {
                max_keys: 10,
                prefix: "dir/".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(p5.versions.len(), 2);
        assert_eq!(
            list::list_versions(&kv, "b", &ListVersionsRequest::default())
                .await
                .unwrap_err(),
            MetaError::InvalidArgument("max_keys must be >= 1".into())
        );
    });
}

#[test]
fn delete_with_if_match_is_evaluated_in_the_transaction() {
    run(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Disabled, 1)
            .await
            .unwrap();
        put(&kv, "k", "a", 2).await;
        let wrong = Precondition {
            if_match: Some("zzz".into()),
            ..Default::default()
        };
        assert_eq!(
            object::delete_object_if(&kv, "b", "k", &wrong, 3)
                .await
                .unwrap_err(),
            MetaError::PreconditionFailed
        );
        assert!(head_object(&kv, "b", "k").await.unwrap().is_some());
        let right = Precondition {
            if_match: Some("a".into()),
            ..Default::default()
        };
        object::delete_object_if(&kv, "b", "k", &right, 4)
            .await
            .unwrap();
        assert!(head_object(&kv, "b", "k").await.unwrap().is_none());
        assert_eq!(
            object::delete_object_if(&kv, "b", "k", &right, 5)
                .await
                .unwrap_err(),
            MetaError::NoSuchKey
        );
    });
}
