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
fn hidden_tail_cannot_yield_a_plausible_partial_estimate() {
    block_on(async {
        let kv = MemKv::default();
        bucket::create_bucket(&kv, "b", Versioning::Enabled, 1)
            .await
            .unwrap();
        for advertised in [0, 1, 64, 65, 128] {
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
        }
    });
}

#[test]
fn sparse_cache_tail_after_an_exact_page_is_not_ignored() {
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
        for n in 1..=65 {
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
        let store = Counting(kv, AtomicUsize::new(0));
        let chunks = bound.chunks(&store, 65).await.unwrap().unwrap();
        // Two reference pages, 65 part reads and one final binding check.
        assert_eq!(store.1.load(Ordering::Relaxed), 68);
        assert_eq!(
            chunks.iter().map(|c| c.generation).collect::<Vec<_>>(),
            owners
        );
        assert!(chunks.iter().all(|c| c.index == 0));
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
    });
}
