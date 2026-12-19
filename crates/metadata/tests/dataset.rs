//! Explicit-version planning across history, chunk and multipart pages.

use std::sync::atomic::{AtomicUsize, Ordering};

use arca_lake_metadata::kv::Limits;
use arca_lake_metadata::mem::MemKv;
use arca_lake_metadata::ops::dataset::{Lookup, resolve, resolve_many};
use arca_lake_metadata::ops::{bucket, cache, multipart, object};
use arca_lake_metadata::records::{
    CachePlacement, ChunkRecord, DurablePlacement, GenId, Versioning, encode, new_gen_id,
};
use arca_lake_metadata::{KvError, KvStore, MetaError, Txn, keys};
use futures::executor::block_on;

async fn append(kv: &MemKv, g: &GenId, count: u32) {
    let chunks: Vec<_> = (0..count)
        .map(|i| {
            (
                i,
                ChunkRecord {
                    chunk_id: arca_lake_common::chunk_id(g, i),
                    offset: u64::from(i),
                    len: 1,
                    scheme: "rs-gf8-v1".into(),
                    data_shards: 2,
                    parity_shards: 1,
                    crc32c: i,
                    placement: DurablePlacement {
                        group_id: 1,
                        epoch: 1,
                    },
                },
            )
        })
        .collect();
    object::append_chunks(kv, g, &chunks, 2).await.unwrap();
}

async fn put(kv: &MemKv, count: u32) -> object::Committed {
    let g = object::begin_put(kv, "b", "k", 1, 60_000)
        .await
        .unwrap()
        .generation;
    if count > 0 {
        append(kv, &g, count).await;
    }
    let info = object::CommitInfo {
        size: u64::from(count),
        chunk_count: count,
        ..Default::default()
    };
    object::commit_put(kv, &g, &info, &object::Precondition::default(), 3)
        .await
        .unwrap()
}

async fn seal_one(kv: &MemKv) -> arca_lake_metadata::records::UploadId {
    let uid = multipart::create_upload(kv, "b", "k", &multipart::UploadInfo::default(), 1)
        .await
        .unwrap()
        .upload_id;
    let g = multipart::begin_part(kv, "b", "k", &uid, 1, 2, 60_000)
        .await
        .unwrap()
        .generation;
    append(kv, &g, 1).await;
    let part = multipart::PartInfo {
        size: 1,
        etag: "one".into(),
        checksum: None,
        chunk_count: 1,
    };
    multipart::seal_part(kv, &g, &part, 3).await.unwrap();
    uid
}

#[test]
fn completed_retry_validates_retained_layout_after_overwrite() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let earlier = put(&kv, 1).await;
        let uid = seal_one(&kv).await;
        let parts = [multipart::CompletePart {
            part_number: 1,
            etag: "one".into(),
            checksum: None,
        }];
        let mut req = multipart::CompleteRequest {
            parts: &parts,
            root: new_gen_id(),
            pre: &object::Precondition::default(),
            min_part_size: 1,
            etag: "root",
            expected_checksum: None,
            derive_checksum: &|_, _, _| None,
        };
        let done = multipart::complete(&kv, "b", "k", &uid, &req, 4)
            .await
            .unwrap();
        req.root = new_gen_id();
        let retry = || multipart::complete(&kv, "b", "k", &uid, &req, 5);
        assert_eq!(retry().await.unwrap().version_id, done.version_id);
        let latest = put(&kv, 2).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &done.version_id).await.unwrap() else {
            panic!()
        };
        let key = keys::part_ref(&done.root, 1);
        let mut tx = kv.begin().await.unwrap();
        let raw = tx.get(&key).await.unwrap().unwrap();
        let wrong = keys::part_ref(&done.root, 2);
        tx.clear(&key);
        tx.set(&wrong, &raw);
        tx.commit().await.unwrap();
        assert!(matches!(retry().await, Err(MetaError::Codec(_))));
        assert!(matches!(
            bound.verify_preflight(&kv, 1).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.clear(&wrong);
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        // The earlier entry follows the match in descending history.
        // Neither a foreign root nor a damaged history tail is a success.
        let mut foreign = object::get_generation(&kv, &done.root).await.unwrap();
        foreign.kind = arca_lake_metadata::records::GenKind::MultipartRoot {
            upload_id: arca_lake_metadata::records::new_upload_id(),
            part_count: 1,
        };
        for (k, bad) in [
            (keys::gen_header(&done.root), encode(&foreign).unwrap()),
            (keys::version(b.id, "k", 0), b"broken".to_vec()),
        ] {
            let mut tx = kv.begin().await.unwrap();
            let saved = tx.get(&k).await.unwrap().unwrap();
            tx.set(&k, &bad);
            tx.commit().await.unwrap();
            assert!(matches!(retry().await, Err(MetaError::Codec(_))));
            let mut tx = kv.begin().await.unwrap();
            tx.set(&k, &saved);
            tx.commit().await.unwrap();
        }
        assert!(
            object::version_exists(&kv, "b", "k", &earlier.version_id)
                .await
                .unwrap()
        );
        let recovered = retry().await.unwrap();
        assert!(recovered.already_completed);
        assert_eq!(recovered.version_id, done.version_id);
        assert_eq!(recovered.root, done.root);
        assert_eq!(bound.verify_preflight(&kv, 1).await.unwrap(), Some(1));
        object::delete_version(&kv, "b", "k", &done.version_id, 6)
            .await
            .unwrap();
        assert!(matches!(retry().await, Err(MetaError::NoSuchUpload)));
        assert_eq!(
            object::read_manifest(&kv, "b", "k", None)
                .await
                .unwrap()
                .unwrap()
                .pointer
                .generation,
            latest.generation
        );
    });
}

#[test]
fn deleting_current_requires_unambiguous_history_and_restores_the_original_pin() {
    use arca_lake_metadata::records::{VersionRecord, decode};
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        put(&kv, 0).await;
        let old = put(&kv, 1).await;
        let pin = object::current_identity(&kv, "b", "k")
            .await
            .unwrap()
            .unwrap();
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &old.version_id).await.unwrap() else {
            panic!()
        };
        let current = put(&kv, 2).await;
        let delete = || object::delete_version(&kv, "b", "k", &current.version_id, 5);
        let key = keys::version(b.id, "k", 2);
        let extra = keys::version(b.id, "k", 3);
        let raw = kv.begin().await.unwrap().get(&key).await.unwrap().unwrap();
        let mut wrong: VersionRecord = decode(&raw).unwrap();
        wrong.generation = old.generation;
        for (k, value) in [
            (&key, None),
            (&key, Some(encode(&wrong).unwrap())),
            (&extra, Some(raw.clone())),
        ] {
            let mut tx = kv.begin().await.unwrap();
            if let Some(bytes) = value {
                tx.set(k, &bytes);
            } else {
                tx.clear(k);
            }
            tx.commit().await.unwrap();
            assert!(matches!(delete().await, Err(MetaError::Codec(_))));
            let mut tx = kv.begin().await.unwrap();
            tx.clear(&extra);
            tx.set(&key, &raw);
            tx.commit().await.unwrap();
            assert_eq!(
                object::current_generation(&kv, "b", "k").await.unwrap(),
                Some(current.generation)
            );
            assert_eq!(bound.verify_preflight(&kv, 1).await.unwrap(), Some(1));
        }
        let first = keys::version(b.id, "k", 0);
        let mut tx = kv.begin().await.unwrap();
        let original = tx.get(&first).await.unwrap().unwrap();
        drop(tx);
        let previous: VersionRecord = decode(&original).unwrap();
        for duplicate in [
            VersionRecord {
                version_id: old.version_id.clone(),
                ..previous.clone()
            },
            VersionRecord {
                generation: old.generation,
                ..previous
            },
        ] {
            let mut tx = kv.begin().await.unwrap();
            tx.set(&first, &encode(&duplicate).unwrap());
            tx.commit().await.unwrap();
            let result = delete().await;
            assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
        }
        let mut tx = kv.begin().await.unwrap();
        tx.set(&first, &original);
        tx.commit().await.unwrap();
        assert_eq!(delete().await.unwrap().retired, Some(current.generation));
        assert_eq!(
            object::current_identity(&kv, "b", "k").await.unwrap(),
            Some(pin)
        );
        assert_eq!(bound.verify_preflight(&kv, 1).await.unwrap(), Some(1));
    });
}

#[test]
fn historical_get_still_validates_rows_after_the_match() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        let wanted = put(&kv, 2).await;
        put(&kv, 3).await;
        let id = wanted.version_id.as_str();
        let get = || object::read_get_manifest(&kv, "b", "k", Some(id));
        assert!(
            matches!(get().await.unwrap().0, object::ManifestFound::Manifest(m)
            if !m.is_latest && m.pointer.generation == wanted.generation)
        );
        let mut tx = kv.begin().await.unwrap();
        let (key, raw) = tx
            .get_range(&keys::versions_range(b.id, "k"), 1, true)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let record =
            arca_lake_metadata::records::decode::<arca_lake_metadata::records::VersionRecord>(&raw)
                .unwrap();
        assert_eq!(record.generation, old.generation);
        tx.set(&key, b"broken");
        tx.commit().await.unwrap();
        assert!(matches!(
            object::delete_version(&kv, "b", "k", id, 5).await,
            Err(MetaError::Codec(_))
        ));
        assert!(matches!(get().await, Err(MetaError::Codec(_))));
        assert!(matches!(
            object::head_version(&kv, "b", "k", Some(id)).await,
            Err(MetaError::Codec(_))
        ));
        assert!(matches!(
            object::version_exists(&kv, "b", "k", id).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &raw);
        let mut invalid = key;
        invalid.push(0);
        tx.set(&invalid, &raw);
        tx.commit().await.unwrap();
        assert!(matches!(get().await, Err(MetaError::Codec(_))));
    });
}

#[test]
fn retained_range_keeps_generation_wide_cache_observations() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        for count in [1, 64, 65] {
            let old = put(&kv, count).await;
            let index = count - 1;
            let copy = CachePlacement {
                tier: "fast".into(),
                group_id: 2,
                epoch: 1,
                bytes: 2,
                last_access_ms: 4,
                created_ms: 4,
                pinned: false,
            };
            assert_eq!(
                cache::insert(&kv, &old.generation, index, &copy, 0)
                    .await
                    .unwrap(),
                cache::InsertOutcome::Inserted
            );
            put(&kv, 1).await;
            let object::ManifestFound::Manifest(m) = object::read_manifest_version(
                &kv,
                "b",
                "k",
                Some(&old.version_id),
                Some(0..index.min(1)),
            )
            .await
            .unwrap() else {
                panic!("missing retained version")
            };
            assert!(!m.is_latest);
            assert_eq!(m.pointer.generation, old.generation);
            assert_eq!(m.chunks.len(), usize::from(index != 0));
            assert_eq!(m.cache, vec![(index, copy)]);
            let latest = object::read_manifest(&kv, "b", "k", None)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(latest.cache, []);
            let mut tx = kv.begin().await.unwrap();
            tx.set(&keys::cache_placement(&old.generation, index), b"bad");
            tx.commit().await.unwrap();
            assert!(matches!(
                object::read_manifest_version(&kv, "b", "k", Some(&old.version_id), Some(0..0))
                    .await,
                Err(MetaError::Codec(_))
            ));
        }
    });
}

struct Counting(MemKv, AtomicUsize);
impl KvStore for Counting {
    type Tx = <MemKv as KvStore>::Tx;

    async fn begin(&self) -> Result<Self::Tx, KvError> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.begin().await
    }

    fn limits(&self) -> Limits {
        self.0.limits()
    }
}

#[test]
fn get_continues_after_exact_chunk_and_placement_keys() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let v = put(&kv, 128).await;
        let g = &v.generation;
        let mut tx = kv.begin().await.unwrap();
        let copy = encode(&CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            last_access_ms: 4,
            created_ms: 4,
            pinned: false,
        })
        .unwrap();
        for i in (0..64).chain([90, 127]) {
            tx.set(&keys::cache_placement(g, i), &copy);
        }
        tx.commit().await.unwrap();
        // Exercise both speculative continuations before overwriting.
        // The placement scan is sparse: its 65th row is not index 64.
        let hint = object::GetBucketHint::default();
        let pending = object::PendingGeneration {
            bucket_id: b.id,
            generation: *g,
            lease_until_ms: 0,
        };
        let mut alias = keys::cache_placement(g, 90);
        alias.push(0);
        for id in [None, Some(v.version_id.as_str())] {
            let mut tx = kv.begin().await.unwrap();
            tx.set(&alias, &copy);
            tx.commit().await.unwrap();
            hint.note_put("b", "k", pending, &v.version_id);
            assert!(matches!(
                hint.read_manifest(&kv, "b", "k", id).await,
                Err(MetaError::Codec(_))
            ));
            let mut tx = kv.begin().await.unwrap();
            tx.clear(&alias);
            tx.commit().await.unwrap();
            hint.note_put("b", "k", pending, &v.version_id);
            let (found, routing) = hint.read_manifest(&kv, "b", "k", id).await.unwrap();
            assert_eq!(routing, None);
            assert!(matches!(found, object::ManifestFound::Manifest(m)
                if m.is_latest && m.chunks.len() == 128 && m.cache.len() == 66
                    && m.cache[64].0 == 90 && m.cache[65].0 == 127));
        }
        put(&kv, 1).await;
        let id = Some(v.version_id.as_str());
        let get = || object::read_get_manifest(&kv, "b", "k", id);
        let expected = object::read_manifest_version(&kv, "b", "k", id, None)
            .await
            .unwrap();
        assert!(matches!(&expected, object::ManifestFound::Manifest(m)
            if m.chunks.len() == 128 && m.cache.len() == 66 && m.cache[65].0 == 127));
        for mut k in [keys::gen_chunk(g, 64), keys::cache_placement(g, 90)] {
            // First possible key after the 65th row, before the next index.
            k.push(0);
            let mut tx = kv.begin().await.unwrap();
            tx.set(&k, &copy);
            tx.commit().await.unwrap();
            assert!(matches!(get().await, Err(MetaError::Codec(_))));
            let mut tx = kv.begin().await.unwrap();
            tx.clear(&k);
            tx.commit().await.unwrap();
            let (found, routing) = get().await.unwrap();
            assert_eq!(found, expected);
            assert_eq!(routing, None);
        }
    });
}

#[test]
fn small_get_does_not_hide_records_past_either_scan_limit() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let g = put(&kv, 64).await.generation;
        let mut tx = kv.begin().await.unwrap();
        let copy = encode(&CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            last_access_ms: 4,
            created_ms: 4,
            pinned: false,
        })
        .unwrap();
        for i in 0..65 {
            tx.set(&keys::cache_placement(&g, i), &copy);
        }
        tx.set(&keys::cache_placement(&g, 900), b"bad");
        tx.commit().await.unwrap();
        assert!(matches!(
            object::read_get_manifest(&kv, "b", "k", None).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.clear(&keys::cache_placement(&g, 900));
        tx.clear(&keys::cache_placement(&g, 64));
        let valid = tx.get(&keys::gen_chunk(&g, 0)).await.unwrap().unwrap();
        tx.set(&keys::gen_chunk(&g, 64), &valid);
        tx.set(&keys::gen_chunk(&g, 900), b"bad");
        tx.commit().await.unwrap();
        assert!(matches!(
            object::read_get_manifest(&kv, "b", "k", None).await,
            Err(MetaError::Codec(_))
        ));
    });
}

#[test]
fn explicit_get_checks_version_before_decoding_a_matching_generation_guess() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        let latest = put(&kv, 2).await;
        let hint = object::GetBucketHint::default();
        let note = |generation, id: &str| {
            hint.note_put(
                "b",
                "k",
                object::PendingGeneration {
                    bucket_id: b.id,
                    generation,
                    lease_until_ms: 0,
                },
                id,
            );
        };
        let historical = || hint.read_manifest(&kv, "b", "k", Some(&old.version_id));
        let expected = object::read_get_manifest(&kv, "b", "k", Some(&old.version_id))
            .await
            .unwrap();
        // A real prediction can become stale after overwrite.
        note(old.generation, &old.version_id);
        assert_eq!(historical().await.unwrap(), expected);
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::gen_header(&latest.generation), b"broken");
        tx.commit().await.unwrap();
        // Simulate a version hash collision. The guessed generation is
        // current but not the requested version, so ignore its bad header.
        note(latest.generation, &old.version_id);
        assert_eq!(historical().await.unwrap(), expected);
        note(latest.generation, &latest.version_id);
        assert!(matches!(
            hint.read_manifest(&kv, "b", "k", Some(&latest.version_id))
                .await,
            Err(MetaError::Codec(_))
        ));
    });
}

#[test]
fn current_get_checks_the_generation_before_using_speculative_rows() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        let hint = object::GetBucketHint::default();
        let note = |generation, version: &str| {
            hint.note_put(
                "b",
                "k",
                object::PendingGeneration {
                    bucket_id: b.id,
                    generation,
                    lease_until_ms: 0,
                },
                version,
            );
        };
        let current = || hint.read_manifest(&kv, "b", "k", None);
        for count in [2, 64, 65] {
            let new = put(&kv, count).await;
            note(new.generation, &new.version_id);
            // History and other keys must not use the recent PUT's rows.
            for (key, version) in [
                ("k", Some(old.version_id.as_str())),
                ("other", None),
                ("k", None),
            ] {
                assert_eq!(
                    hint.read_manifest(&kv, "b", key, version).await.unwrap(),
                    object::read_get_manifest(&kv, "b", key, version)
                        .await
                        .unwrap()
                );
            }
        }
        let new = put(&kv, 2).await;
        // The previous writer can return after a later overwrite. A bad
        // header and damaged placement for its generation must be ignored.
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::gen_header(&old.generation), b"bad");
        tx.set(&keys::cache_placement(&old.generation, 0), b"bad");
        tx.set(&keys::map_version(), &91_u64.to_le_bytes());
        tx.commit().await.unwrap();
        note(old.generation, &old.version_id);
        let (found, version) = current().await.unwrap();
        assert_eq!(version, Some(91));
        assert!(matches!(found, object::ManifestFound::Manifest(m)
            if m.pointer.generation == new.generation && m.chunks.len() == 2));
        note(new.generation, &new.version_id);
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::cache_placement(&new.generation, 0), b"bad");
        tx.commit().await.unwrap();
        assert!(matches!(current().await, Err(MetaError::Codec(_))));
        note(new.generation, &new.version_id);
        object::delete_object(&kv, "b", "k", 7).await.unwrap();
        assert!(matches!(
            current().await.unwrap().0,
            object::ManifestFound::DeleteMarker { .. }
        ));
    });
}

#[test]
fn reads_reject_a_different_keys_generation_even_with_matching_size_and_etag() {
    use arca_lake_metadata::records::{CurrentPointer, VersionRecord, decode};
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        let latest = put(&kv, 1).await;
        let other = object::begin_put(&kv, "b", "other", 1, 60_000)
            .await
            .unwrap();
        append(&kv, &other.generation, 1).await;
        let info = object::CommitInfo {
            size: 1,
            chunk_count: 1,
            ..Default::default()
        };
        object::commit_put(
            &kv,
            &other.generation,
            &info,
            &object::Precondition::default(),
            3,
        )
        .await
        .unwrap();
        let current = keys::object_current(b.id, "k");
        let history = keys::version(b.id, "k", 0);
        let mut tx = kv.begin().await.unwrap();
        let saved = tx.get(&current).await.unwrap().unwrap();
        let earlier = tx.get(&history).await.unwrap().unwrap();
        let mut pointer: CurrentPointer = decode(&saved).unwrap();
        let mut version: VersionRecord = decode(&earlier).unwrap();
        pointer.generation = other.generation;
        version.generation = other.generation;
        tx.set(&current, &encode(&pointer).unwrap());
        tx.set(&history, &encode(&version).unwrap());
        tx.commit().await.unwrap();
        let hint = object::GetBucketHint::default();
        for id in [
            None,
            Some(latest.version_id.as_str()),
            Some(old.version_id.as_str()),
        ] {
            hint.note_put("b", "k", other, &latest.version_id);
            assert!(matches!(
                hint.read_manifest(&kv, "b", "k", id).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                object::read_get_manifest(&kv, "b", "k", id).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                object::head_version(&kv, "b", "k", id).await,
                Err(MetaError::Codec(_))
            ));
        }
        assert!(matches!(
            resolve(&kv, "b", "k", &old.version_id).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.set(&current, &saved);
        tx.set(&history, &earlier);
        tx.commit().await.unwrap();
        for v in [old, latest] {
            let id = Some(v.version_id.as_str());
            assert!(
                matches!(hint.read_manifest(&kv,"b","k",id).await.unwrap().0,
                object::ManifestFound::Manifest(m) if m.pointer.generation == v.generation)
            );
            assert!(
                matches!(object::head_version(&kv,"b","k",id).await.unwrap(),
                object::Found::Object(m) if m.pointer.generation == v.generation)
            );
            let Lookup::Object(bound) = resolve(&kv, "b", "k", &v.version_id).await.unwrap() else {
                panic!()
            };
            assert_eq!(bound.verify_preflight(&kv, 1).await.unwrap(), Some(1));
        }
    });
}

#[test]
fn get_hint_rechecks_bucket_identity_before_decoding_the_pointer() {
    block_on(async {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        let kv = &store.0;
        let first = bucket::create_bucket(kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(kv, 1).await;
        let hint = object::GetBucketHint::default();
        let current = || hint.read_manifest(&store, "b", "k", None);
        assert_eq!(
            current().await.unwrap(),
            object::read_get_manifest(kv, "b", "k", None).await.unwrap()
        );
        object::delete_version(kv, "b", "k", &old.version_id, 4)
            .await
            .unwrap();
        bucket::delete_bucket(kv, "b").await.unwrap();
        // Simulate a stale damaged row in the retired namespace.
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::object_current(first.id, "k"), b"broken");
        tx.commit().await.unwrap();
        assert!(matches!(current().await, Err(MetaError::NoSuchBucket)));
        let next = bucket::create_bucket(kv, "b", Versioning::Enabled, 5)
            .await
            .unwrap();
        assert_ne!(first.id, next.id);
        let new = put(kv, 2).await;
        hint.note_put(
            "b",
            "k",
            object::PendingGeneration {
                bucket_id: first.id,
                generation: old.generation,
                lease_until_ms: 0,
            },
            &old.version_id,
        );
        let before = store.1.load(Ordering::Relaxed);
        let (found, _) = current().await.unwrap();
        assert_eq!(store.1.load(Ordering::Relaxed), before + 1);
        assert!(matches!(found, object::ManifestFound::Manifest(m)
            if m.pointer.generation == new.generation && m.is_latest && m.chunks.len() == 2));
        object::delete_object(kv, "b", "k", 6).await.unwrap();
        for id in [
            None,
            Some(old.version_id.as_str()),
            Some(new.version_id.as_str()),
        ] {
            assert_eq!(
                hint.read_manifest(&store, "b", "k", id).await.unwrap(),
                object::read_get_manifest(kv, "b", "k", id).await.unwrap()
            );
        }
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::object_current(next.id, "k"), b"broken");
        tx.commit().await.unwrap();
        assert!(matches!(current().await, Err(MetaError::Codec(_))));
    });
}

#[test]
fn get_retry_discards_a_valid_pointer_from_a_rebound_bucket() {
    use arca_lake_metadata::fault::{CommitFault, FaultKv};
    for latest_first in [false, true] {
        block_on(async {
            let kv = MemKv::default();
            let mut bucket = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
                .await
                .unwrap();
            let old = put(&kv, 1).await;
            let store = FaultKv::new(kv.clone());
            let hint = object::GetBucketHint::default();
            hint.note_put(
                "b",
                "k",
                object::PendingGeneration {
                    bucket_id: bucket.id,
                    generation: old.generation,
                    lease_until_ms: 0,
                },
                &old.version_id,
            );
            store.inject(<[_]>::is_empty, CommitFault::Conflict, 1);
            store.interleave_next(move || {
                // Retain every row under the old ID, including a valid pointer.
                bucket.id += 1;
                std::thread::spawn(move || {
                    block_on(async {
                        let mut tx = kv.begin().await.unwrap();
                        tx.set(&keys::bucket_by_name("b"), &encode(&bucket).unwrap());
                        tx.commit().await.unwrap();
                    });
                })
                .join()
                .unwrap();
            });
            let mut versions = [None, Some(old.version_id.as_str())];
            if !latest_first {
                versions.reverse();
            }
            for id in versions {
                let result = hint.read_manifest(&store, "b", "k", id).await.unwrap();
                assert_eq!(result, (object::ManifestFound::Missing, None));
            }
            assert_eq!(store.fired(), vec![CommitFault::Conflict]);
        });
    }
}

#[test]
fn current_get_retry_uses_the_overwrite_and_new_routing_version() {
    use arca_lake_metadata::fault::{CommitFault, FaultKv};
    block_on(async {
        let kv = MemKv::default();
        let bucket = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let first = put(&kv, 1).await;
        let store = FaultKv::new(kv.clone());
        let hint = object::GetBucketHint::default();
        hint.note_put(
            "b",
            "k",
            object::PendingGeneration {
                bucket_id: bucket.id,
                generation: first.generation,
                lease_until_ms: 0,
            },
            &first.version_id,
        );
        store.inject(<[_]>::is_empty, CommitFault::Conflict, 1);
        let writer = kv.clone();
        store.interleave_next(move || {
            std::thread::spawn(move || {
                block_on(async {
                    put(&writer, 3).await;
                    let mut tx = writer.begin().await.unwrap();
                    tx.set(&keys::map_version(), &72_u64.to_le_bytes());
                    tx.commit().await.unwrap();
                });
            })
            .join()
            .unwrap();
        });
        let actual = hint.read_manifest(&store, "b", "k", None).await.unwrap();
        assert_eq!(store.fired(), vec![CommitFault::Conflict]);
        assert_eq!(
            actual,
            object::read_get_manifest(&kv, "b", "k", None)
                .await
                .unwrap()
        );
        assert_eq!(actual.1, Some(72));
        assert!(matches!(actual.0, object::ManifestFound::Manifest(m)
            if m.chunks.len() == 3 && m.pointer.generation != first.generation));
    });
}

#[test]
fn get_observes_routing_with_short_manifests_only() {
    block_on(async {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        let kv = &store.0;
        bucket::create_bucket(kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let empty = put(kv, 0).await;
        let (_, version) = object::read_get_manifest(&store, "b", "k", None)
            .await
            .unwrap();
        assert_eq!(version, Some(0));
        let short = put(kv, 64).await;
        put(kv, 65).await;
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::map_version(), &17_u64.to_le_bytes());
        tx.commit().await.unwrap();
        for (id, expected) in [
            (Some(empty.version_id.as_str()), Some(17)),
            (Some(short.version_id.as_str()), Some(17)),
            (None, None),
            (Some("missing"), None),
        ] {
            let ordinary = object::read_manifest_version(kv, "b", "k", id, None)
                .await
                .unwrap();
            let prior = store.1.load(Ordering::Relaxed);
            let (found, version) = object::read_get_manifest(&store, "b", "k", id)
                .await
                .unwrap();
            assert_eq!(store.1.load(Ordering::Relaxed), prior + 1);
            assert_eq!(found, ordinary);
            assert_eq!(version, expected);
        }
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::map_version(), b"bad");
        tx.commit().await.unwrap();
        // The current version is tiny but has 65 chunks. Its speculative
        // routing value is not part of the returned manifest.
        let (found, routing) = object::read_get_manifest(kv, "b", "k", None).await.unwrap();
        assert!(matches!(found, object::ManifestFound::Manifest(m) if m.chunks.len() == 65));
        assert_eq!(routing, None);
        let version = Some(short.version_id.as_str());
        assert!(matches!(
            object::read_get_manifest(kv, "b", "k", version).await,
            Err(MetaError::Codec(_))
        ));
        assert!(
            object::read_manifest_version(kv, "b", "k", version, None)
                .await
                .is_ok()
        );
    });
}

#[test]
fn gate_reads_track_both_the_bucket_range_and_control_keys() {
    use arca_lake_metadata::KvError;
    block_on(async {
        let store = MemKv::default();
        let key = keys::schema_write();
        let range = keys::buckets_range();
        let bucket = keys::bucket_by_name("first");
        for changed in [&bucket, &key] {
            let mut reader = store.begin().await.unwrap();
            let (values, present) = reader
                .get_many_with_presence(std::slice::from_ref(&key), &range)
                .await
                .unwrap();
            assert_eq!(values, [None]);
            assert_eq!(present, changed == &key);
            let mut writer = store.begin().await.unwrap();
            writer.set(changed, &5_u64.to_le_bytes());
            writer.commit().await.unwrap();
            reader.set(b"decision", b"stale");
            assert_eq!(reader.commit().await, Err(KvError::Conflict));
        }
        let mut tx = store.begin().await.unwrap();
        tx.clear(&bucket);
        tx.set(&key, &6_u64.to_le_bytes());
        assert_eq!(
            tx.get_many_with_presence(&[key], &range).await.unwrap(),
            (vec![Some(6_u64.to_le_bytes().to_vec())], false)
        );
    });
}

#[test]
fn restore_does_not_reset_a_malformed_incarnation_counter() {
    use arca_lake_metadata::ops::compat;
    block_on(async {
        let store = MemKv::default();
        let mut tx = store.begin().await.unwrap();
        tx.set(&keys::incarnation_seq(), b"short");
        tx.set(&keys::restore_marker(), b"paused");
        tx.set(&keys::restore_cursor(), b"progress");
        tx.commit().await.unwrap();
        let result = compat::mark_restoring_above(&store, None, None, "test", 1, 7).await;
        assert!(matches!(result, Err(MetaError::Codec(_))), "{result:?}");
        let mut tx = store.begin().await.unwrap();
        assert_eq!(
            tx.get(&keys::incarnation_seq()).await.unwrap().unwrap(),
            b"short"
        );
        assert_eq!(
            tx.get(&keys::restore_marker()).await.unwrap().unwrap(),
            b"paused"
        );
        assert_eq!(
            tx.get(&keys::restore_cursor()).await.unwrap().unwrap(),
            b"progress"
        );
        assert!(tx.get(&keys::cluster_state()).await.unwrap().is_none());
    });
}

#[test]
fn version_raise_does_not_stamp_over_bad_counters() {
    use arca_lake_common::compat::Target;
    use arca_lake_metadata::ops::compat::{self, VersionKey};
    use arca_lake_metadata::records::UpgradeStep;
    block_on(async {
        let store = MemKv::default();
        for (key, which) in [
            (keys::schema_version(), VersionKey::Schema),
            (keys::schema_write(), VersionKey::SchemaWrite),
            (keys::format_write(), VersionKey::FormatWrite),
        ] {
            let mut tx = store.begin().await.unwrap();
            tx.set(&key, &[1; 9]);
            tx.commit().await.unwrap();
            assert!(matches!(
                compat::raise_version(&store, which, 5).await,
                Err(MetaError::Codec(_))
            ));
            let mut tx = store.begin().await.unwrap();
            assert_eq!(tx.get(&key).await.unwrap().unwrap(), [1; 9]);
        }
        let target = Target {
            protocol: 1,
            schema: 5,
            format: 1,
        };
        compat::request_finalize(&store, target, vec![], "test", 1)
            .await
            .unwrap();
        assert!(
            compat::advance_upgrade(
                &store,
                UpgradeStep::Requested,
                UpgradeStep::Migrated,
                2,
                "test",
                2
            )
            .await
            .unwrap()
        );
        let before = compat::upgrade_cursor(&store).await.unwrap();
        assert!(matches!(
            compat::advance_upgrade_raising(
                &store,
                UpgradeStep::Migrated,
                UpgradeStep::SchemaWriteRaised,
                Some((VersionKey::SchemaWrite, 5)),
                2,
                "test",
                3
            )
            .await,
            Err(MetaError::Codec(_))
        ));
        assert_eq!(compat::upgrade_cursor(&store).await.unwrap(), before);
    });
}

#[test]
fn schema_refusal_at_the_counter_limit_does_not_wrap() {
    let error = arca_lake_metadata::ops::compat::GateError::Schema {
        schema: u64::MAX,
        min: 4,
        max: 5,
    };
    assert!(error.to_string().contains(&format!("[{0}, {0}]", u64::MAX)));
}

#[test]
fn staging_startup_keeps_missing_and_malformed_controls_distinct() {
    use arca_lake_metadata::ops::{admission, compat, delete_fence};

    block_on(async {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        let gate = compat::gate(&store.0).await.unwrap();
        assert!(!gate.has_data);
        assert_eq!(gate.incarnation_seq, 0);
        assert_eq!(
            admission::current_with_delete_fence(&store).await.unwrap(),
            (None, delete_fence::DeleteFenceRecord::default())
        );
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        let mut tx = store.begin().await.unwrap();
        tx.set(&keys::gen_header(&[1; 16]), b"present");
        for (key, n) in [
            (keys::schema_version(), 3_u64),
            (keys::schema_write(), 4),
            (keys::format_write(), 5),
            (keys::incarnation_seq(), 6),
        ] {
            tx.set(&key, &n.to_le_bytes());
        }
        let fence = delete_fence::DeleteFenceRecord {
            open: true,
            generation: 7,
            ..Default::default()
        };
        let record = admission::AdmissionRecord {
            generation: 8,
            ..Default::default()
        };
        tx.set(&keys::delete_fence(), &encode(&fence).unwrap());
        tx.set(&keys::admission(), &encode(&record).unwrap());
        tx.commit().await.unwrap();
        let gate = compat::gate(&store).await.unwrap();
        assert!(gate.has_data);
        assert_eq!(
            (
                gate.schema,
                gate.schema_write,
                gate.format_write,
                gate.incarnation_seq
            ),
            (Some(3), Some(4), Some(5), 6)
        );
        assert_eq!(
            admission::current_with_delete_fence(&store).await.unwrap(),
            (Some(record), fence)
        );
        for key in [
            keys::schema_version(),
            keys::schema_write(),
            keys::format_write(),
            keys::incarnation_seq(),
            keys::cluster_state(),
            keys::admission(),
            keys::delete_fence(),
        ] {
            let mut tx = store.begin().await.unwrap();
            let old = tx.get(&key).await.unwrap();
            tx.set(&key, b"");
            tx.commit().await.unwrap();
            if key == keys::admission() || key == keys::delete_fence() {
                assert!(matches!(
                    admission::current_with_delete_fence(&store).await,
                    Err(MetaError::Codec(_))
                ));
            } else {
                assert!(matches!(
                    compat::gate(&store).await,
                    Err(MetaError::Codec(_))
                ));
            }
            let mut tx = store.begin().await.unwrap();
            if let Some(value) = old {
                tx.set(&key, &value);
            } else {
                tx.clear(&key);
            }
            tx.commit().await.unwrap();
        }
    });
}

async fn reject_misdirected_node(store: &Counting, id: u64) {
    use arca_lake_metadata::ops::cluster;
    assert!(matches!(
        cluster::touch_node(store, id, 2).await,
        Err(MetaError::Codec(_))
    ));
    assert!(matches!(
        cluster::list_nodes(store).await,
        Err(MetaError::Codec(_))
    ));
}

async fn reject_misdirected_group(store: &Counting, id: u64) {
    use arca_lake_metadata::ops::cluster;
    assert!(matches!(
        cluster::list_groups(store).await,
        Err(MetaError::Codec(_))
    ));
    assert!(matches!(
        cluster::get_group(store, id).await,
        Err(MetaError::Codec(_))
    ));
    assert!(matches!(
        cluster::update_group(store, id, |_| panic!("misdirected update")).await,
        Err(MetaError::Codec(_))
    ));
}

#[test]
fn staging_map_keeps_routing_records_and_version_together() {
    use arca_lake_metadata::ops::cluster;
    use arca_lake_metadata::records::{GroupMember, GroupRecord, GroupRole, GroupState};

    block_on(async {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        assert_eq!(cluster::map_snapshot(&store.0).await.unwrap().version, 0);
        let node = cluster::register_node(&store.0, "node", vec![], vec![0], 1)
            .await
            .unwrap();
        let group = cluster::create_group(
            &store.0,
            GroupRecord {
                id: 0,
                profile: "cache".into(),
                tier: "fast".into(),
                scheme: "replica".into(),
                data_shards: 1,
                parity_shards: 0,
                members: vec![GroupMember {
                    node_id: node.id,
                    device_id: 0,
                }],
                epoch: 0,
                state: GroupState::Active,
                repair_cursor: None,
                role: GroupRole::Cache,
            },
        )
        .await
        .unwrap();
        let map = cluster::map_snapshot(&store).await.unwrap();
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        assert_eq!(map.version, 2);
        assert_eq!(map.nodes[&node.id], node);
        assert_eq!(map.groups[&group.id], group);
        let rename = cluster::update_group(&store, group.id, |g| {
            g.id += 1;
            true
        })
        .await;
        assert!(matches!(rename, Err(MetaError::InvalidArgument(_))));
        assert_eq!(cluster::map_version(&store).await.unwrap(), 2);
        assert_eq!(cluster::get_group(&store, group.id).await.unwrap(), group);

        for (key, value) in [
            (keys::node(node.id + 1), encode(&node).unwrap()),
            (keys::group(group.id + 1), encode(&group).unwrap()),
        ] {
            let mut tx = store.begin().await.unwrap();
            tx.set(&key, &value);
            tx.commit().await.unwrap();
            assert!(matches!(
                cluster::map_snapshot(&store).await,
                Err(MetaError::Codec(_))
            ));
            if key == keys::node(node.id + 1) {
                reject_misdirected_node(&store, node.id + 1).await;
            } else {
                reject_misdirected_group(&store, group.id + 1).await;
            }
            let mut tx = store.begin().await.unwrap();
            tx.clear(&key);
            tx.commit().await.unwrap();
        }
        for counter in [b"bad".to_vec(), u64::MAX.to_le_bytes().to_vec()] {
            let mut tx = store.begin().await.unwrap();
            tx.set(&keys::map_version(), &counter);
            tx.commit().await.unwrap();
            if counter.len() != 8 {
                assert!(matches!(
                    cluster::map_snapshot(&store).await,
                    Err(MetaError::Codec(_))
                ));
                assert!(matches!(
                    cluster::map_version(&store).await,
                    Err(MetaError::Codec(_))
                ));
            }
            let change = cluster::update_group(&store, group.id, |g| {
                g.state = GroupState::Sealed;
                true
            })
            .await;
            assert!(matches!(change, Err(MetaError::Codec(_))));
            assert_eq!(cluster::get_group(&store, group.id).await.unwrap(), group);
            assert_eq!(
                store
                    .begin()
                    .await
                    .unwrap()
                    .get(&keys::map_version())
                    .await
                    .unwrap(),
                Some(counter)
            );
        }
    });
}

#[test]
fn staging_rejects_a_malformed_history_alias_on_the_second_page() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        for _ in 0..64 {
            put(&kv, 0).await;
        }
        let mut tx = kv.begin().await.unwrap();
        let (key, raw) = tx
            .get_range(&keys::versions_range(b.id, "k"), 1, true)
            .await
            .unwrap()
            .pop()
            .unwrap();
        let mut alias = key.clone();
        alias.push(0);
        tx.clear(&key);
        tx.set(&alias, &raw);
        tx.commit().await.unwrap();
        let lookup = || resolve(&kv, "b", "k", &old.version_id);
        assert!(matches!(lookup().await, Err(MetaError::Codec(_))));
        let mut tx = kv.begin().await.unwrap();
        tx.clear(&alias);
        tx.commit().await.unwrap();
        assert!(matches!(lookup().await.unwrap(), Lookup::Missing));
        let mut tx = kv.begin().await.unwrap();
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        assert!(matches!(lookup().await.unwrap(), Lookup::Object(v)
            if v.version().generation == old.generation));
    });
}

#[test]
fn one_history_walk_serves_an_out_of_order_batch() {
    block_on(async {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        bucket::create_bucket(&store.0, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let mut versions = Vec::new();
        for i in 0..130 {
            versions.push(put(&store.0, i % 3).await);
        }
        let ids: Vec<_> = versions[..64]
            .iter()
            .map(|v| v.version_id.as_str())
            .collect();
        for invalid in [
            vec![],
            vec![ids[0]; 2],
            vec![ids[0], "null"],
            vec![ids[0]; 65],
        ] {
            assert!(resolve_many(&store, "b", "k", &invalid).await.is_err());
        }
        assert_eq!(store.1.load(Ordering::Relaxed), 0);
        for key in ["", &"é".repeat(513)] {
            assert!(matches!(
                resolve(&store, "b", key, ids[0]).await,
                Err(MetaError::InvalidArgument(_))
            ));
        }
        assert_eq!(store.1.load(Ordering::Relaxed), 0);
        for id in &ids {
            assert!(matches!(
                resolve(&store, "b", "k", id).await.unwrap(),
                Lookup::Object(_)
            ));
        }
        assert_eq!(store.1.swap(0, Ordering::Relaxed), 130);
        let results = resolve_many(&store, "b", "k", &ids).await.unwrap();
        assert_eq!(results.len(), ids.len());
        // Three pages including the bucket lookup and both header batches.
        assert_eq!(store.1.swap(0, Ordering::Relaxed), 3);
        for (result, expected) in results.iter().zip(&versions) {
            let Lookup::Object(bound) = result else {
                panic!("lost version")
            };
            assert_eq!(bound.version().generation, expected.generation);
        }
        let recent: Vec<_> = versions[66..]
            .iter()
            .map(|v| v.version_id.as_str())
            .collect();
        let results = resolve_many(&store, "b", "k", &recent).await.unwrap();
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        for (result, expected) in results.iter().zip(&versions[66..]) {
            let Lookup::Object(bound) = result else {
                panic!("lost recent version")
            };
            let chunks = bound.chunks(&store.0, 2).await.unwrap().unwrap();
            assert!(chunks.iter().all(|c| c.generation == expected.generation));
        }
    });
}

#[test]
fn retried_history_and_chunk_pages_publish_once_and_require_final_binding() {
    use arca_lake_metadata::fault::{CommitFault, FaultKv};
    use arca_lake_metadata::kv::MAX_ATTEMPTS;

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 65).await;
        for _ in 0..63 {
            put(&kv, 0).await;
        }
        let recent = put(&kv, 1).await;
        let before = kv.version();
        let store = FaultKv::new(Counting(kv.clone(), AtomicUsize::new(0)));
        // Fail the first commit of each page after it has computed its
        // result: two history pages, two chunk pages and a binding check.
        let commits = AtomicUsize::new(0);
        store.inject(
            move |writes| {
                assert_eq!(writes.len(), 0);
                commits.fetch_add(1, Ordering::Relaxed).is_multiple_of(2)
            },
            CommitFault::Conflict,
            5,
        );
        let ids = [old.version_id.as_str(), &"0".repeat(32), &recent.version_id];
        let results = resolve_many(&store, "b", "k", &ids).await.unwrap();
        let [Lookup::Object(first), Lookup::Missing, Lookup::Object(last)] = results.as_slice()
        else {
            panic!("retry lost a version or changed request order");
        };
        assert_eq!(first.version().generation, old.generation);
        assert_eq!(last.version().generation, recent.generation);
        let mut remaining = 65;
        let mut indices = Vec::new();
        assert!(
            first
                .visit_chunks(&store, &mut remaining, |chunk| indices.push(chunk.index))
                .await
                .unwrap()
        );
        assert_eq!(indices, (0..65).collect::<Vec<_>>());
        assert_eq!(remaining, 0);
        assert_eq!(store.fired(), vec![CommitFault::Conflict; 5]);
        assert_eq!(store.inner().1.load(Ordering::Relaxed), 10);

        // Exhaust only the final check. Even a fully observed version
        // must not produce a successful collection without that check.
        let blocked = FaultKv::new(kv.clone());
        let commits = AtomicUsize::new(0);
        blocked.inject(
            move |_| commits.fetch_add(1, Ordering::Relaxed) >= 2,
            CommitFault::Conflict,
            MAX_ATTEMPTS,
        );
        let mut remaining = 65;
        assert!(matches!(
            first.chunks_with_budget(&blocked, &mut remaining).await,
            Err(MetaError::TooManyRetries)
        ));
        assert_eq!(remaining, 0);
        assert_eq!(blocked.fired().len(), MAX_ATTEMPTS);
        assert_eq!(kv.version(), before);
    });
}

#[test]
fn a_nul_extended_key_has_an_independent_version_history() {
    use arca_lake_metadata::fault::{CommitFault, FaultKv};

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let original = put(&kv, 1).await;
        let key = "k\0other";
        let g = object::begin_put(&kv, "b", key, 1, 60_000)
            .await
            .unwrap()
            .generation;
        let other = object::commit_put(
            &kv,
            &g,
            &object::CommitInfo::default(),
            &object::Precondition::default(),
            3,
        )
        .await
        .unwrap();
        let ids = [other.version_id.as_str(), original.version_id.as_str()];
        assert!(matches!(
            object::head_version(&kv, "b", "k", Some(ids[0]))
                .await
                .unwrap(),
            object::Found::Missing
        ));
        assert!(matches!(
            object::head_version(&kv, "b", key, Some(ids[0]))
                .await
                .unwrap(),
            object::Found::Object(_)
        ));
        let results = resolve_many(&kv, "b", "k", &ids).await.unwrap();
        assert!(matches!(
            results.as_slice(),
            [Lookup::Missing, Lookup::Object(_)]
        ));
        let results = resolve_many(&kv, "b", key, &ids).await.unwrap();
        assert!(matches!(
            results.as_slice(),
            [Lookup::Object(_), Lookup::Missing]
        ));
        // An exact deletion between attempts invalidates the provisional
        // result, without touching the NUL-extended key.
        let store = FaultKv::new(kv.clone());
        store.inject(<[_]>::is_empty, CommitFault::Conflict, 1);
        let victim = original.version_id.clone();
        store.interleave_next(move || {
            std::thread::spawn(move || block_on(object::delete_version(&kv, "b", "k", &victim, 4)))
                .join()
                .unwrap()
                .unwrap();
        });
        let retried = resolve_many(&store, "b", "k", &ids).await.unwrap();
        assert_eq!(store.fired(), vec![CommitFault::Conflict]);
        assert!(matches!(
            retried.as_slice(),
            [Lookup::Missing, Lookup::Missing]
        ));
        assert!(matches!(
            resolve(&store, "b", key, ids[0]).await.unwrap(),
            Lookup::Object(bound) if bound.version().generation == g
        ));
    });
}

#[test]
fn retained_binding_accepts_compatible_rewrites_but_rechecks_record_changes() {
    use arca_lake_metadata::records::{RECORD_VERSION, RECORD_VERSION_MIN};
    block_on(async {
        for len in [32, 256] {
            let kv = MemKv::default();
            let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
                .await
                .unwrap();
            let g = object::begin_put(&kv, "b", "k", 1, 60_000)
                .await
                .unwrap()
                .generation;
            append(&kv, &g, 1).await;
            let info = object::CommitInfo {
                etag: "a".repeat(len),
                size: 1,
                chunk_count: 1,
                ..Default::default()
            };
            let v = object::commit_put(&kv, &g, &info, &object::Precondition::default(), 3)
                .await
                .unwrap();
            let Lookup::Object(bound) = resolve(&kv, "b", "k", &v.version_id).await.unwrap() else {
                panic!()
            };
            put(&kv, 2).await;
            let key = keys::version(b.id, "k", 0);
            let original = kv.begin().await.unwrap().get(&key).await.unwrap().unwrap();
            let mut compatible = original.clone();
            compatible[0] = if original[0] == RECORD_VERSION {
                RECORD_VERSION_MIN
            } else {
                RECORD_VERSION
            };
            let mut changed = bound.version().clone();
            changed.etag.replace_range(len - 1.., "b");
            let mut malformed = original.clone();
            malformed[0] = u8::MAX;
            for (raw, expected) in [
                (compatible, Some(true)),
                (encode(&changed).unwrap(), Some(false)),
                (malformed, None),
                (original, Some(true)),
            ] {
                let mut tx = kv.begin().await.unwrap();
                tx.set(&key, &raw);
                tx.commit().await.unwrap();
                let present = bound.still_present(&kv).await;
                let preflight = bound.verify_preflight(&kv, 1).await;
                let rows = bound.verification_records(&kv, 1).await;
                if let Some(valid) = expected {
                    assert_eq!(present.unwrap(), valid);
                    assert_eq!(preflight.unwrap(), valid.then_some(1));
                    assert_eq!(rows.unwrap().is_some(), valid);
                } else {
                    assert!(matches!(present, Err(MetaError::Codec(_))));
                    assert!(matches!(preflight, Err(MetaError::Codec(_))));
                    assert!(matches!(rows, Err(MetaError::Codec(_))));
                }
            }
        }
    });
}

#[test]
fn final_binding_rejects_bucket_name_reuse_even_with_the_old_version_intact() {
    block_on(async {
        let kv = MemKv::default();
        let mut bucket = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 1).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &old.version_id).await.unwrap() else {
            panic!("missing version");
        };
        assert!(bound.still_present(&kv).await.unwrap());
        // Simulate a new binding without clearing any old version or chunk.
        bucket.id += 1;
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::bucket_by_name("b"), &encode(&bucket).unwrap());
        tx.commit().await.unwrap();
        let before = kv.version();
        assert!(!bound.still_present(&kv).await.unwrap());
        let mut remaining = 1;
        assert!(
            bound
                .chunks_with_budget(&kv, &mut remaining)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(remaining, 0);
        assert_eq!(kv.version(), before);
    });
}

#[test]
fn historical_chunks_and_cache_are_read_only_and_bound_to_the_version() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 65).await;
        let placement = CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            pinned: false,
            last_access_ms: 3,
            created_ms: 3,
        };
        cache::insert(&kv, &old.generation, 64, &placement, 0)
            .await
            .unwrap();
        for _ in 0..65 {
            put(&kv, 0).await;
        }
        let marker = object::delete_object(&kv, "b", "k", 4)
            .await
            .unwrap()
            .delete_marker_version
            .unwrap();
        let snapshot = kv.dump_prefix(b"");
        assert!(matches!(
            resolve(&kv, "b", "k", &marker).await.unwrap(),
            Lookup::DeleteMarker
        ));
        assert!(matches!(
            resolve(&kv, "b", "other", &old.version_id).await.unwrap(),
            Lookup::Missing
        ));
        for bad in ["null", "", "latest"] {
            assert!(matches!(
                resolve(&kv, "b", "k", bad).await,
                Err(MetaError::InvalidArgument(_))
            ));
        }
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &old.version_id).await.unwrap() else {
            panic!("historical version missing");
        };
        assert!(bound.chunks(&kv, 64).await.is_err());
        let chunks = bound.chunks(&kv, 65).await.unwrap().unwrap();
        assert_eq!(chunks.len(), 65);
        assert_eq!(chunks[64].generation, old.generation);
        assert_eq!(chunks[64].placement.as_ref(), Some(&placement));
        assert_eq!(kv.dump_prefix(b""), snapshot);
        let empty = put(&kv, 0).await;
        let Lookup::Object(zero) = resolve(&kv, "b", "k", &empty.version_id).await.unwrap() else {
            panic!("empty object missing");
        };
        assert!(zero.chunks(&kv, 0).await.unwrap().unwrap().is_empty());
        assert!(bound.still_present(&kv).await.unwrap());
        object::delete_version(&kv, "b", "k", &old.version_id, 5)
            .await
            .unwrap();
        assert!(bound.chunks(&kv, 65).await.unwrap().is_none());
    });
}

#[test]
fn empty_readback_still_requires_a_readable_incarnation() {
    use arca_lake_metadata::ops::{compat, dataset::Readback};
    use arca_lake_metadata::records::ClusterPhase;
    block_on(async {
        let kv = MemKv::default();
        let caps = arca_lake_common::compat::Capabilities {
            protocol_min: 1,
            protocol_max: 1,
            schema_min: 1,
            schema_max: 1,
            format_min: 1,
            format_max: 1,
        };
        let state = compat::init(&kv, &caps, "fixture", 1).await.unwrap();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let empty = put(&kv, 0).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &empty.version_id).await.unwrap() else {
            panic!("empty version missing");
        };
        let check = |active| bound.confirm_readback(&kv, state.incarnation, active, None);
        assert_eq!(check(true).await.unwrap(), Readback::Confirmed);
        compat::set_phase(&kv, ClusterPhase::ReadOnly, "fixture", 4)
            .await
            .unwrap();
        assert_eq!(check(true).await.unwrap(), Readback::ClusterChanged);
        assert_eq!(check(false).await.unwrap(), Readback::Confirmed);
        let next = compat::mark_restoring(&kv, None, None, "fixture", 5)
            .await
            .unwrap();
        assert_eq!(
            bound
                .confirm_readback(&kv, next.incarnation, false, None)
                .await
                .unwrap(),
            Readback::ClusterChanged
        );
        compat::set_phase(&kv, ClusterPhase::Active, "fixture", 6)
            .await
            .unwrap();
        assert_eq!(check(false).await.unwrap(), Readback::ClusterChanged);
        assert_eq!(
            bound
                .confirm_readback(&kv, next.incarnation, false, None)
                .await
                .unwrap(),
            Readback::Confirmed
        );
    });
}

#[test]
fn hidden_tail_cannot_yield_a_plausible_partial_estimate() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        for advertised in [0, 1, 63, 64, 65, 128] {
            let g = object::begin_put(&kv, "b", "k", 1, 60_000)
                .await
                .unwrap()
                .generation;
            append(&kv, &g, advertised + 1).await;
            // Both the header and version agree with the truncated prefix.
            let info = object::CommitInfo {
                size: u64::from(advertised),
                chunk_count: advertised,
                ..Default::default()
            };
            let version = object::commit_put(&kv, &g, &info, &object::Precondition::default(), 3)
                .await
                .unwrap()
                .version_id;
            let Lookup::Object(bound) = resolve(&kv, "b", "k", &version).await.unwrap() else {
                panic!("missing version");
            };
            assert!(matches!(
                bound.chunks(&kv, advertised as usize).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                bound.verify_preflight(&kv, advertised as usize).await,
                Err(MetaError::Codec(_))
            ));
        }
    });
}

#[test]
fn verify_preflight_checks_budget_binding_and_sparse_tails() {
    block_on(async {
        for (count, reads) in [(0, 1), (1, 1), (63, 1), (64, 1), (65, 3)] {
            let kv = MemKv::default();
            bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
                .await
                .unwrap();
            let version = put(&kv, count).await;
            let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
            else {
                panic!("missing version");
            };
            let store = Counting(kv, AtomicUsize::new(0));
            let budget = count as usize;
            if budget > 0 {
                assert!(matches!(
                    bound.verify_preflight(&store, budget - 1).await,
                    Err(MetaError::InvalidArgument(_))
                ));
                assert!(matches!(
                    bound.fill_preflight(&store, budget - 1, "fast").await,
                    Err(MetaError::InvalidArgument(_))
                ));
                assert_eq!(store.1.load(Ordering::Relaxed), 0);
            }
            assert_eq!(
                bound.verify_preflight(&store, budget).await.unwrap(),
                Some(budget)
            );
            assert_eq!(store.1.load(Ordering::Relaxed), reads);
            let (records, _) = bound
                .verification_records(&store, budget)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(records.len(), budget);
            assert_eq!(store.1.load(Ordering::Relaxed), 2 * reads);
            let summary = bound
                .fill_preflight(&store, budget, "fast")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(summary.chunks, budget);
            assert_eq!(summary.largest_missing, u32::from(count > 0));
            assert!(!summary.other_tier);
            assert_eq!(store.1.load(Ordering::Relaxed), 3 * reads);
            let tail = keys::cache_placement(&version.generation, 900);
            let mut tx = store.0.begin().await.unwrap();
            tx.set(&tail, b"unexpected");
            tx.commit().await.unwrap();
            assert!(matches!(
                bound.verify_preflight(&store, budget).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                bound.fill_preflight(&store, budget, "fast").await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                bound.verification_records(&store, budget).await,
                Err(MetaError::Codec(_))
            ));
            let mut tx = store.0.begin().await.unwrap();
            tx.clear(&tail);
            tx.commit().await.unwrap();
            object::delete_version(&store.0, "b", "k", &version.version_id, 7)
                .await
                .unwrap();
            if count <= 64 {
                arca_lake_metadata::ops::gc::finish(&store.0, &version.generation)
                    .await
                    .unwrap();
            }
            assert_eq!(bound.verify_preflight(&store, budget).await.unwrap(), None);
            assert!(
                bound
                    .fill_preflight(&store, budget, "fast")
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                bound
                    .verification_records(&store, budget)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    });
}

#[test]
fn short_verification_reloads_the_target_after_preflight() {
    use arca_lake_metadata::ops::dataset::VerificationStart;

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 1).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing version");
        };
        assert_eq!(bound.verify_preflight(&kv, 1).await.unwrap(), Some(1));
        let copy = CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        };
        let mut tx = kv.begin().await.unwrap();
        tx.set(
            &keys::cache_placement(&version.generation, 0),
            &encode(&copy).unwrap(),
        );
        tx.set(&keys::map_version(), &42u64.to_le_bytes());
        tx.commit().await.unwrap();
        for tier in ["fast", "other"] {
            let summary = bound.fill_preflight(&kv, 1, tier).await.unwrap().unwrap();
            assert_eq!(summary.other_tier, tier != "fast");
            assert_eq!(summary.largest_missing, 0);
        }
        let store = Counting(kv, AtomicUsize::new(0));
        assert!(matches!(
            bound.verification_records(&store, 0).await,
            Err(MetaError::InvalidArgument(_))
        ));
        let (records, start) = bound
            .verification_records(&store, 1)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        assert_eq!(records[0].3.as_ref(), Some(&copy));
        assert!(matches!(start, VerificationStart::First(Some(target), 42) if target == copy));
        let mut tx = store.0.begin().await.unwrap();
        tx.set(&keys::map_version(), b"bad");
        tx.commit().await.unwrap();
        assert!(matches!(
            bound.verification_records(&store, 1).await,
            Err(MetaError::Codec(_))
        ));
    });
}

#[test]
fn nonminimal_index_cannot_substitute_for_a_point_read() {
    block_on(async {
        let kv = MemKv::default();
        let b = bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 2).await;
        let g = &version.generation;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing version")
        };
        let copy = CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        };
        cache::insert(&kv, g, 1, &copy, 0).await.unwrap();
        let get = || object::read_get_manifest(&kv, "b", "k", Some(&version.version_id));
        let hint = object::GetBucketHint::default();
        let recent = || {
            let pending = object::PendingGeneration {
                bucket_id: b.id,
                generation: *g,
                lease_until_ms: 0,
            };
            hint.note_put("b", "k", pending, &version.version_id);
            hint.read_manifest(&kv, "b", "k", Some(&version.version_id))
        };
        let expected = get().await.unwrap();
        for key in [keys::gen_chunk(g, 1), keys::cache_placement(g, 1)] {
            // Tuple integer 1 with a redundant leading zero. The tuple
            // decoder accepts this but point reads address only 15 01.
            let mut alias = key.strip_suffix(&[0x15, 1]).unwrap().to_vec();
            alias.extend_from_slice(&[0x16, 0, 1]);
            let mut tx = kv.begin().await.unwrap();
            let raw = tx.get(&key).await.unwrap().unwrap();
            tx.clear(&key);
            tx.set(&alias, &raw);
            tx.commit().await.unwrap();
            assert!(matches!(get().await, Err(MetaError::Codec(_))));
            assert!(matches!(recent().await, Err(MetaError::Codec(_))));
            assert!(matches!(
                bound.verify_preflight(&kv, 2).await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                bound.fill_preflight(&kv, 2, "fast").await,
                Err(MetaError::Codec(_))
            ));
            assert!(matches!(
                bound.verification_records(&kv, 2).await,
                Err(MetaError::Codec(_))
            ));
            let mut tx = kv.begin().await.unwrap();
            tx.clear(&alias);
            tx.set(&key, &raw);
            tx.commit().await.unwrap();
            assert_eq!(get().await.unwrap(), expected);
            assert_eq!(recent().await.unwrap(), expected);
            assert_eq!(bound.verify_preflight(&kv, 2).await.unwrap(), Some(2));
        }
    });
}

#[test]
fn sparse_copies_stay_at_their_indices_across_page_boundaries() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 128).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing version");
        };
        // Switch from seven sparse placements to eight on the next
        // page. GET sees both pages together; staging decodes each alone.
        let indices = [
            5, 10, 15, 20, 25, 30, 63, 64, 71, 81, 91, 101, 111, 121, 127,
        ];
        let mut tx = kv.begin().await.unwrap();
        for index in indices {
            let copy = CachePlacement {
                tier: "fast".into(),
                group_id: u64::from(index),
                epoch: 1,
                bytes: 2,
                pinned: false,
                last_access_ms: 4,
                created_ms: 4,
            };
            tx.set(
                &keys::cache_placement(&version.generation, index),
                &encode(&copy).unwrap(),
            );
        }
        tx.commit().await.unwrap();
        // A bad sparse key must not disappear while the cursor skips gaps.
        let key = keys::cache_placement(&version.generation, 127);
        let mut alias = key.clone();
        alias.push(0);
        let mut tx = kv.begin().await.unwrap();
        let raw = tx.get(&key).await.unwrap().unwrap();
        tx.clear(&key);
        tx.set(&alias, &raw);
        tx.commit().await.unwrap();
        let get = || object::read_get_manifest(&kv, "b", "k", Some(&version.version_id));
        assert!(matches!(get().await, Err(MetaError::Codec(_))));
        assert!(matches!(
            bound.verification_records(&kv, 128).await,
            Err(MetaError::Codec(_))
        ));
        let mut tx = kv.begin().await.unwrap();
        tx.clear(&alias);
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        let object::ManifestFound::Manifest(m) = get().await.unwrap().0 else {
            panic!("missing restored version");
        };
        assert_eq!(m.cache.iter().map(|(i, _)| *i).collect::<Vec<_>>(), indices);
        assert_eq!(
            m.cache,
            cache::placements_of(&kv, &version.generation)
                .await
                .unwrap()
        );
        let (records, _) = bound.verification_records(&kv, 128).await.unwrap().unwrap();
        assert_eq!(records.len(), 128);
        for (_, index, _, placement) in records {
            assert_eq!(
                placement.map(|p| p.group_id),
                indices.contains(&index).then_some(u64::from(index))
            );
        }
    });
}

#[test]
fn full_pages_reject_extra_rows_before_the_next_numeric_index() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let copy = encode(&CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        })
        .unwrap();
        // At 257 the last full page ends at 255 and the next page
        // starts with a wider tuple integer. Both use the same prefix.
        for count in [64, 65, 128, 257] {
            let version = put(&kv, count).await;
            let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
            else {
                panic!("missing version");
            };
            let g = &version.generation;
            let mut tx = kv.begin().await.unwrap();
            for i in 0..count {
                tx.set(&keys::cache_placement(g, i), &copy);
            }
            tx.commit().await.unwrap();
            let budget = count as usize;
            let last = count / 64 * 64 - 1;
            for mut alias in [keys::gen_chunk(g, last), keys::cache_placement(g, last)] {
                // An appended tuple element sorts after the last valid row
                // and before the next integer, outside the old tail probe.
                alias.push(0);
                let mut tx = kv.begin().await.unwrap();
                tx.set(&alias, b"bad");
                tx.commit().await.unwrap();
                assert!(matches!(
                    bound.chunks(&kv, budget).await,
                    Err(MetaError::Codec(_))
                ));
                assert!(matches!(
                    bound.verify_preflight(&kv, budget).await,
                    Err(MetaError::Codec(_))
                ));
                assert!(matches!(
                    bound.fill_preflight(&kv, budget, "fast").await,
                    Err(MetaError::Codec(_))
                ));
                assert!(matches!(
                    bound.verification_records(&kv, budget).await,
                    Err(MetaError::Codec(_))
                ));
                let mut tx = kv.begin().await.unwrap();
                tx.clear(&alias);
                tx.commit().await.unwrap();
                let (records, _) = bound
                    .verification_records(&kv, budget)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(records.len(), budget);
                assert!(records.iter().all(|r| r.3.is_some()));
                assert_eq!(records.last().unwrap().1, count - 1);
            }
        }
    });
}

#[test]
fn sparse_tails_after_an_exact_page_are_rejected_before_visiting() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 64).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing version");
        };
        let store = Counting(kv, AtomicUsize::new(0));
        assert_eq!(bound.chunks(&store, 64).await.unwrap().unwrap().len(), 64);
        assert_eq!(store.1.swap(0, Ordering::Relaxed), 2); // page + binding
        let placement = CachePlacement {
            tier: "fast".into(),
            group_id: 2,
            epoch: 1,
            bytes: 2,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        };
        cache::insert(&store.0, &version.generation, 900, &placement, 0)
            .await
            .unwrap();
        let mut seen = 0;
        let mut budget = 64;
        assert!(matches!(
            bound.visit_chunks(&store, &mut budget, |_| seen += 1).await,
            Err(MetaError::Codec(_))
        ));
        assert_eq!(seen, 0);
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        // Keep the declared row count, but move the final chunk beyond
        // the page. A count check alone would allow 63 callbacks.
        let mut tx = store.begin().await.unwrap();
        let g = &version.generation;
        tx.clear(&keys::cache_placement(g, 900));
        let last = keys::gen_chunk(g, 63);
        let raw = tx.get(&last).await.unwrap().unwrap();
        tx.clear(&last);
        tx.set(&keys::gen_chunk(g, 900), &raw);
        tx.commit().await.unwrap();
        let mut budget = 64;
        assert!(matches!(
            bound.visit_chunks(&store, &mut budget, |_| seen += 1).await,
            Err(MetaError::Codec(_))
        ));
        assert_eq!(seen, 0);
    });
}

#[test]
fn overwrites_ahead_of_the_cursor_do_not_extend_a_history_walk() {
    struct Churn(Counting);

    impl KvStore for Churn {
        type Tx = <MemKv as KvStore>::Tx;

        async fn begin(&self) -> Result<Self::Tx, KvError> {
            let Counting(kv, reads) = &self.0;
            // After the bucket and first history page, prepend a full page
            // before every transaction, including final binding checks.
            let n = reads.load(Ordering::Relaxed);
            assert!(n < 8, "history scan chased new versions");
            if n >= 1 {
                for _ in 0..64 {
                    put(kv, 0).await;
                }
            }
            self.0.begin().await
        }

        fn limits(&self) -> Limits {
            self.0.limits()
        }
    }

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 65).await;
        for _ in 0..128 {
            put(&kv, 0).await;
        }
        let recent = put(&kv, 1).await;
        let store = Churn(Counting(kv, AtomicUsize::new(0)));
        let missing = "0".repeat(32);
        let ids = [old.version_id.as_str(), &missing, &recent.version_id];
        let results = resolve_many(&store, "b", "k", &ids).await.unwrap();
        let [Lookup::Object(a), Lookup::Missing, Lookup::Object(b)] = results.as_slice() else {
            panic!("unexpected versions under overwrite");
        };
        let mut remaining = 66;
        for (bound, expected, count) in [(a, old.generation, 65), (b, recent.generation, 1)] {
            let chunks = bound
                .chunks_with_budget(&store, &mut remaining)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(chunks.len(), count);
            assert!(chunks.iter().all(|chunk| chunk.generation == expected));
        }
        assert_eq!(remaining, 0);
        // Three history pages including headers, three chunk pages, two checks.
        let Churn(Counting(_, reads)) = store;
        assert_eq!(reads.load(Ordering::Relaxed), 8);
    });
}

#[test]
fn observations_arrive_before_the_next_page_and_remain_provisional() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 129).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing version");
        };
        let store = Counting(kv, AtomicUsize::new(0));
        let mut budget = 129;
        let mut seen = 0;
        let present = bound
            .visit_chunks(&store, &mut budget, |chunk| {
                assert_eq!(chunk.index, seen);
                assert_eq!(store.1.load(Ordering::Relaxed), 1 + seen as usize / 64);
                seen += 1;
            })
            .await
            .unwrap();
        assert!(present);
        assert_eq!(seen, 129);
        assert_eq!(budget, 0);
        assert_eq!(store.1.load(Ordering::Relaxed), 4); // final binding check
    });
}

#[test]
fn verification_refreshes_the_first_target_after_all_visitors() {
    use arca_lake_metadata::ops::dataset::VerificationStart;

    struct Publish(Counting, GenId, CachePlacement);
    impl KvStore for Publish {
        type Tx = <MemKv as KvStore>::Tx;

        async fn begin(&self) -> Result<Self::Tx, KvError> {
            let Self(store, owner, placement) = self;
            if store.1.load(Ordering::Relaxed) == 2 {
                let mut tx = store.0.begin().await?;
                tx.set(
                    &keys::cache_placement(owner, 0),
                    &encode(placement).unwrap(),
                );
                tx.set(&keys::map_version(), &42u64.to_le_bytes());
                tx.commit().await?;
            }
            store.begin().await
        }

        fn limits(&self) -> Limits {
            self.0.limits()
        }
    }

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let version = put(&kv, 65).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &version.version_id).await.unwrap()
        else {
            panic!("missing retained version");
        };
        let store = Publish(
            Counting(kv, AtomicUsize::new(0)),
            version.generation,
            CachePlacement {
                tier: "fast".into(),
                group_id: 2,
                epoch: 1,
                bytes: 2,
                pinned: false,
                last_access_ms: 3,
                created_ms: 3,
            },
        );
        let mut seen = 0;
        let mut remaining = 65;
        let start = bound
            .visit_for_verification(&store, &mut remaining, |chunk, _| {
                assert_eq!(chunk.index, seen);
                assert!(chunk.placement.is_none());
                seen += 1;
            })
            .await
            .unwrap();
        assert_eq!((seen, remaining), (65, 0));
        assert!(matches!(start, Some(VerificationStart::First(Some(copy), 42)) if copy == store.2));
        let Publish(Counting(_, reads), _, _) = store;
        assert_eq!(reads.load(Ordering::Relaxed), 3);
    });
}

#[test]
fn version_removed_between_chunk_pages_discards_the_entire_entry() {
    // Interleave an explicit removal in MemKv before the second page,
    // leaving both the old chunk records and a newer current key readable.
    struct Race {
        kv: MemKv,
        version: String,
        reads: AtomicUsize,
    }

    impl KvStore for Race {
        type Tx = <MemKv as KvStore>::Tx;

        async fn begin(&self) -> Result<Self::Tx, KvError> {
            if self.reads.fetch_add(1, Ordering::Relaxed) == 1 {
                let removed = object::delete_version(&self.kv, "b", "k", &self.version, 7)
                    .await
                    .unwrap();
                assert!(removed.existed);
            }
            self.kv.begin().await
        }

        fn limits(&self) -> Limits {
            self.kv.limits()
        }
    }

    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let old = put(&kv, 65).await;
        let current = put(&kv, 1).await;
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &old.version_id).await.unwrap() else {
            panic!("historical version missing");
        };
        let race = Race {
            kv,
            version: old.version_id,
            reads: AtomicUsize::new(0),
        };
        let mut remaining = 65;
        assert!(
            bound
                .chunks_with_budget(&race, &mut remaining)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(remaining, 0);
        assert!(race.reads.load(Ordering::Relaxed) >= 3);
        let Lookup::Object(newer) = resolve(&race.kv, "b", "k", &current.version_id)
            .await
            .unwrap()
        else {
            panic!("newer version lost");
        };
        assert_eq!(newer.version().generation, current.generation);
        assert!(matches!(
            newer.chunks_with_budget(&race.kv, &mut remaining).await,
            Err(MetaError::InvalidArgument(_))
        ));
    });
}

async fn check_part_reference_damage(
    kv: &MemKv,
    bound: &arca_lake_metadata::ops::dataset::Retained,
) {
    use arca_lake_metadata::records::{PartRef, decode};
    let root = &bound.version().generation;
    let get = || object::read_get_manifest(kv, "b", "k", Some(&bound.version().version_id));
    let expected = get().await.unwrap();
    assert!(matches!(&expected.0, object::ManifestFound::Manifest(m) if m.parts.len() == 65));
    assert_eq!(expected.1, None);
    let key = keys::part_ref(root, 10_000);
    let mut tx = kv.begin().await.unwrap();
    let saved = tx.get(&key).await.unwrap().unwrap();
    tx.clear(&key);
    tx.commit().await.unwrap();
    let mut padded = key.strip_suffix(&[0x16, 0x27, 0x10]).unwrap().to_vec();
    padded.extend_from_slice(&[0x17, 0, 0x27, 0x10]);
    let part = decode::<PartRef>(&saved).unwrap();
    for (bad, value) in [
        (None, saved.clone()),
        (Some(padded), saved.clone()),
        (Some(keys::part_ref(root, 66)), saved.clone()),
        (
            Some(key.clone()),
            encode(&PartRef {
                offset: part.offset - 1,
                ..part.clone()
            })
            .unwrap(),
        ),
        (
            Some(key.clone()),
            encode(&PartRef {
                size: u64::MAX,
                ..part.clone()
            })
            .unwrap(),
        ),
        (
            Some(key.clone()),
            encode(&PartRef { size: 0, ..part }).unwrap(),
        ),
    ] {
        if let Some(k) = &bad {
            let mut tx = kv.begin().await.unwrap();
            tx.set(k, &value);
            tx.commit().await.unwrap();
        }
        assert!(matches!(get().await, Err(MetaError::Codec(_))));
        assert!(matches!(
            bound.verify_preflight(kv, 65).await,
            Err(MetaError::Codec(_))
        ));
        assert!(matches!(
            bound.fill_preflight(kv, 65, "fast").await,
            Err(MetaError::Codec(_))
        ));
        if let Some(k) = &bad {
            let mut tx = kv.begin().await.unwrap();
            tx.clear(k);
            tx.commit().await.unwrap();
        }
    }
    let mut tx = kv.begin().await.unwrap();
    tx.set(&key, &saved);
    tx.commit().await.unwrap();
    assert_eq!(get().await.unwrap(), expected);
    assert_eq!(
        object::read_get_manifest(kv, "b", "k", None).await.unwrap(),
        expected
    );
}

#[test]
fn multipart_chunks_belong_to_the_parts_across_page_boundaries() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        let upload = multipart::create_upload(&kv, "b", "k", &multipart::UploadInfo::default(), 1)
            .await
            .unwrap()
            .upload_id;
        let mut parts = Vec::new();
        let mut owners = Vec::new();
        // The last reference crosses a page and a legal part-number gap.
        for n in (1..=64).chain([10_000]) {
            let g = multipart::begin_part(&kv, "b", "k", &upload, n, 1, 60_000)
                .await
                .unwrap()
                .generation;
            append(&kv, &g, 1).await;
            let info = multipart::PartInfo {
                size: 1,
                etag: n.to_string(),
                checksum: None,
                chunk_count: 1,
            };
            multipart::seal_part(&kv, &g, &info, 3).await.unwrap();
            parts.push(multipart::CompletePart {
                part_number: n,
                etag: info.etag,
                checksum: None,
            });
            owners.push(g);
        }
        let req = multipart::CompleteRequest {
            parts: &parts,
            root: new_gen_id(),
            pre: &object::Precondition::default(),
            min_part_size: 1,
            etag: "root",
            expected_checksum: None,
            derive_checksum: &|_, _, _| None,
        };
        let done = multipart::complete(&kv, "b", "k", &upload, &req, 4)
            .await
            .unwrap();
        let Lookup::Object(bound) = resolve(&kv, "b", "k", &done.version_id).await.unwrap() else {
            panic!("multipart version missing");
        };
        check_part_reference_damage(&kv, &bound).await;
        let store = Counting(kv, AtomicUsize::new(0));
        let chunks = bound.chunks(&store, 65).await.unwrap().unwrap();
        // Two reference pages, 65 part reads and one final binding check.
        assert_eq!(store.1.load(Ordering::Relaxed), 68);
        assert_eq!(
            chunks.iter().map(|c| c.generation).collect::<Vec<_>>(),
            owners
        );
        assert!(chunks.iter().all(|c| c.index == 0));
        let summary = bound
            .fill_preflight(&store, 65, "fast")
            .await
            .unwrap()
            .unwrap();
        assert_eq!((summary.chunks, summary.largest_missing), (65, 1));
        assert_eq!(store.1.load(Ordering::Relaxed), 136);
        // A root with a valid part list but a sparse record in either
        // owner-only subspace must fail before any provisional charge.
        let root = bound.version().generation;
        for key in [
            keys::gen_chunk(&root, 900),
            keys::cache_placement(&root, 900),
        ] {
            let copy = MemKv::default();
            let mut tx = copy.begin().await.unwrap();
            for (k, v) in store.0.dump_prefix(b"") {
                tx.set(&k, &v);
            }
            tx.set(&key, b"unexpected");
            tx.commit().await.unwrap();
            let mut budget = 65;
            let result = bound
                .visit_chunks(&copy, &mut budget, |_| panic!("charged a part"))
                .await;
            assert!(matches!(result, Err(MetaError::Codec(_))));
            assert_eq!(budget, 65);
        }
        // The part on the second reference page has valid chunk records
        // and size, but a header belonging to a different object.
        let last = owners.last().unwrap();
        let mut header = object::get_generation(&store.0, last).await.unwrap();
        header.key = "other".into();
        let mut tx = store.0.begin().await.unwrap();
        tx.set(&keys::gen_header(last), &encode(&header).unwrap());
        tx.commit().await.unwrap();
        assert!(matches!(
            bound.chunks(&store, 65).await,
            Err(MetaError::Codec(_))
        ));
        assert!(matches!(
            bound.fill_preflight(&store, 65, "fast").await,
            Err(MetaError::Codec(_))
        ));
    });
}
