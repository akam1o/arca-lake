use arca_lake_metadata::ops::cache::{self, InsertOutcome};
use arca_lake_metadata::records::{CacheCopyTokens, CachePlacement, CacheShardToken, GenId};
use arca_lake_metadata::{KvStore, Txn, keys};

pub async fn corrupt_then_restore<S: KvStore>(store: &S, generation: &GenId, tier: &str) {
    let key = keys::cache_usage(tier);
    let copy = CachePlacement {
        tier: tier.into(),
        group_id: 1,
        epoch: 1,
        bytes: 8,
        pinned: false,
        last_access_ms: 1,
        created_ms: 1,
    };
    assert_eq!(cache::usage(store, tier).await.unwrap(), 0);
    for raw in [
        vec![1; 7],
        vec![0; 9],
        (-1i64).to_le_bytes().to_vec(),
        i64::MAX.to_le_bytes().to_vec(),
    ] {
        let mut tx = store.begin().await.unwrap();
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        if raw != i64::MAX.to_le_bytes() {
            assert!(cache::usage(store, tier).await.is_err());
        }
        for limit in [0, u64::MAX] {
            assert_eq!(
                cache::insert(store, generation, 0, &copy, limit)
                    .await
                    .unwrap(),
                if raw == i64::MAX.to_le_bytes() {
                    InsertOutcome::OverCapacity
                } else {
                    InsertOutcome::InvalidUsage
                }
            );
        }
        assert!(cache::get(store, generation, 0).await.unwrap().is_none());
        assert_eq!(cache::lru_candidates(store, tier, 0, 1).await.unwrap(), []);
        assert_eq!(
            store.begin().await.unwrap().get(&key).await.unwrap(),
            Some(raw)
        );
    }
    let mut tx = store.begin().await.unwrap();
    tx.set(&key, &0i64.to_le_bytes());
    tx.commit().await.unwrap();
    check_removal(store, generation, tier, copy).await;
}

async fn check_removal<S: KvStore>(
    store: &S,
    generation: &GenId,
    tier: &str,
    copy: CachePlacement,
) {
    let key = keys::cache_usage(tier);
    let tokens = CacheCopyTokens {
        group_id: copy.group_id,
        shards: vec![CacheShardToken {
            index: 0,
            store_epoch: 1,
            sequence: 2,
        }],
    };
    let token_key = keys::cache_tokens(generation, 0);
    assert_eq!(
        cache::insert_with_tokens(store, generation, 0, &copy, &tokens, 8)
            .await
            .unwrap(),
        InsertOutcome::Inserted
    );
    let recorded = store
        .begin()
        .await
        .unwrap()
        .get(&token_key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cache::usage(store, tier).await.unwrap(), 8);
    for raw in [None, Some(vec![0; 7]), Some(7i64.to_le_bytes().to_vec())] {
        let mut tx = store.begin().await.unwrap();
        if let Some(v) = &raw {
            tx.set(&key, v);
        } else {
            tx.clear(&key);
        }
        tx.commit().await.unwrap();
        assert!(matches!(
            cache::evict_candidate(store, generation, 0, &copy).await,
            Err(arca_lake_metadata::MetaError::Codec(_))
        ));
        assert_eq!(store.begin().await.unwrap().get(&key).await.unwrap(), raw);
        assert_eq!(
            store
                .begin()
                .await
                .unwrap()
                .get(&token_key)
                .await
                .unwrap()
                .unwrap(),
            recorded
        );
        assert_eq!(
            cache::lru_candidates(store, tier, 0, 1).await.unwrap(),
            [(*generation, 0, copy.clone())]
        );
    }
    let mut tx = store.begin().await.unwrap();
    tx.set(&key, &8i64.to_le_bytes());
    tx.commit().await.unwrap();
    assert_eq!(
        cache::finish_cache(store, generation).await.unwrap(),
        [(0, copy)]
    );
    assert_eq!(
        store.begin().await.unwrap().get(&token_key).await.unwrap(),
        None
    );
    assert_eq!(cache::usage(store, tier).await.unwrap(), 0);
}
