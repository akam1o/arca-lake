//! Operator-only dataset planning and bounded cache staging.

mod stage;
pub(super) use stage::{StageArgs, stage};

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

use arca_lake_metadata::ops::dataset;
use arca_lake_metadata::records::GenId;
use arca_lake_metadata::{KvStore, MetaError};
use arca_lake_tiering::{cache, durable::Coders};
use serde::{Deserialize, Serialize};

const MAX_BYTES: usize = 4 << 20;
const MAX_ENTRIES: usize = 10_000;
const MAX_CHUNKS: usize = 1_000_000;
const LOOKUP_WINDOW: usize = 8;

#[derive(Debug, clap::Args)]
pub(super) struct Args {
    /// Local format-1 JSON file (at most 4 MiB).
    #[arg(long)]
    manifest: PathBuf,
    /// Target cache tier.
    #[arg(long)]
    cache_tier: String,
    /// Operator-approved bucket, repeated for each permitted bucket.
    #[arg(long = "allow-bucket", required = true)]
    allowed: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u32,
    #[serde(deserialize_with = "read_entries")]
    entries: Vec<Entry>,
}

#[derive(Deserialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
struct Entry {
    bucket: String,
    key: String,
    version_id: String,
}

// Derived structs also accept positional arrays. Restrict both levels
// to maps while retaining Serde's duplicate and unknown field checks.
struct Named<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Named<T> {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Object<T>(std::marker::PhantomData<T>);

        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Object<T> {
            type Value = Named<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(Named)
            }
        }

        de.deserialize_map(Object(std::marker::PhantomData))
    }
}

fn read_entries<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<Entry>, D::Error> {
    struct Entries;

    impl<'de> serde::de::Visitor<'de> for Entries {
        type Value = Vec<Entry>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded array of dataset entries")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut entries = Vec::new();
            while let Some(Named(entry)) = seq.next_element::<Named<Entry>>()? {
                if entries.len() == MAX_ENTRIES {
                    return Err(serde::de::Error::custom("dataset entry limit exceeded"));
                }
                entries.push(entry);
            }
            Ok(entries)
        }
    }

    de.deserialize_seq(Entries)
}

fn parse(input: &[u8]) -> Result<Manifest, &'static str> {
    if input.len() > MAX_BYTES {
        return Err("manifest exceeds 4 MiB");
    }
    let Named(manifest): Named<Manifest> = serde_json::from_slice(input)
        .map_err(|_| "invalid manifest JSON, fields or entry count (maximum 10000)")?;
    if manifest.format != 1 || manifest.entries.is_empty() {
        return Err("expected format 1 with 1 to 10000 entries");
    }
    for entry in &manifest.entries {
        arca_lake_metadata::ops::object::validate_key(&entry.key)
            .map_err(|_| "expected an object key of 1 to 1024 UTF-8 bytes")?;
        if entry.bucket.is_empty() || !dataset::valid_version(&entry.version_id) {
            return Err("expected bucket, key and explicit retained version_id");
        }
    }
    Ok(manifest)
}

#[derive(Serialize)]
struct Unresolved {
    index: usize,
    reason: &'static str,
}

#[derive(Default, Serialize)]
struct Report {
    format: u32,
    tier: String,
    entries: usize,
    duplicates: usize,
    unique_chunks: usize,
    recorded_chunks: usize,
    recorded_bytes: u64,
    additional_bytes: u64,
    protected_bytes: u64,
    unresolved: Vec<Unresolved>,
}

#[derive(Default)]
struct Estimate {
    report: Report,
    // Metadata validates contiguous indices from zero for every owner.
    // Store the exclusive end of each charged prefix, including shared parts.
    charged: HashMap<GenId, u32>,
    coders: std::sync::Arc<Coders>,
}

impl Estimate {
    fn include(
        &mut self,
        chunks: impl IntoIterator<Item = dataset::DatasetChunk>,
        selector: &cache::GroupSelector<'_>,
    ) -> Result<(), &'static str> {
        let report = &mut self.report;
        for chunk in chunks {
            let next = self.charged.entry(chunk.generation).or_default();
            if chunk.index < *next {
                continue;
            }
            if chunk.index != *next {
                return Err("noncontiguous dataset chunks");
            }
            *next = next.checked_add(1).ok_or("dataset chunk index overflow")?;
            report.unique_chunks += 1;
            let bytes = if let Some(copy) = chunk.placement {
                report.recorded_chunks += 1;
                report.recorded_bytes = report
                    .recorded_bytes
                    .checked_add(copy.bytes)
                    .ok_or("cache charge overflow")?;
                copy.bytes
            } else {
                let id = arca_lake_common::chunk_id(&chunk.generation, chunk.index);
                let group = selector.choose(&id).ok_or("no active cache group")?;
                let bytes = cache::protected_bytes(&self.coders, group, chunk.len)
                    .map_err(|_| "invalid cache protection")?;
                report.additional_bytes = report
                    .additional_bytes
                    .checked_add(bytes)
                    .ok_or("cache charge overflow")?;
                bytes
            };
            report.protected_bytes = report
                .protected_bytes
                .checked_add(bytes)
                .ok_or("cache charge overflow")?;
        }
        Ok(())
    }

    async fn include_version<S: KvStore>(
        &mut self,
        store: &S,
        bound: &dataset::Retained,
        remaining: &mut usize,
        selector: &cache::GroupSelector<'_>,
    ) -> Result<Option<&'static str>, &'static str> {
        // Stage only this entry's new owners and counters until the final
        // binding check. Never clone the plan-wide deduplication table.
        let mut pending = Self {
            coders: self.coders.clone(),
            ..Self::default()
        };
        let mut conflict = false;
        let mut charge = Ok(());
        let present = bound
            .visit_chunks(store, remaining, |chunk| {
                conflict |= chunk
                    .placement
                    .as_ref()
                    .is_some_and(|p| p.tier != self.report.tier);
                if !conflict && charge.is_ok() && !self.charged.contains_key(&chunk.generation) {
                    charge = pending.include([chunk], selector);
                }
            })
            .await
            .map_err(|_| "cannot read dataset chunks or limit exceeded")?;
        if !present {
            return Ok(Some("removed"));
        }
        if conflict {
            return Ok(Some("other_cache_tier"));
        }
        charge?;
        let report = &mut self.report;
        report.protected_bytes = report
            .protected_bytes
            .checked_add(pending.report.protected_bytes)
            .ok_or("cache charge overflow")?;
        // Both subtotals are nonnegative and bounded by the checked total.
        report.recorded_bytes += pending.report.recorded_bytes;
        report.additional_bytes += pending.report.additional_bytes;
        report.unique_chunks += pending.report.unique_chunks;
        report.recorded_chunks += pending.report.recorded_chunks;
        self.charged.extend(pending.charged);
        Ok(None)
    }
}

async fn context<S: KvStore>(store: &S) -> Result<dataset::Context, &'static str> {
    let gate = dataset::context(store)
        .await
        .map_err(|_| "cannot read planning context or cluster not readable")?;
    checked_context(gate)
}

fn checked_context(gate: dataset::Context) -> Result<dataset::Context, &'static str> {
    let caps = arca_lake_controller::capabilities();
    if !caps.reads_schema(gate.schema) || !caps.reads_schema(gate.schema_write) {
        return Err("uninitialized or incompatible metadata schema");
    }
    Ok(gate)
}

async fn estimate<S: KvStore>(
    store: &S,
    args: &Args,
    manifest: Manifest,
) -> Result<Report, &'static str> {
    estimate_window::<LOOKUP_WINDOW, _>(store, args, manifest).await
}

// A vanished bucket makes every requested version missing. Keep those
// results in the same ordering path as missing versions of a live key.
async fn lookup_versions<S: KvStore>(
    store: &S,
    bucket: &str,
    key: &str,
    requests: &[(usize, &str)],
) -> Result<Vec<dataset::Lookup>, MetaError> {
    let ids;
    let versions = if let [(_, id)] = requests {
        std::slice::from_ref(id)
    } else {
        ids = requests.iter().map(|&(_, id)| id).collect::<Vec<_>>();
        &ids
    };
    match dataset::resolve_many(store, bucket, key, versions).await {
        Ok(results) if results.len() == requests.len() => Ok(results),
        Err(MetaError::NoSuchBucket) => {
            Ok(requests.iter().map(|_| dataset::Lookup::Missing).collect())
        }
        Ok(_) => Err(MetaError::Codec("incomplete dataset lookup".into())),
        Err(error) => Err(error),
    }
}

async fn estimate_window<const WINDOW: usize, S: KvStore>(
    store: &S,
    args: &Args,
    manifest: Manifest,
) -> Result<Report, &'static str> {
    const { assert!(WINDOW > 0 && WINDOW <= dataset::VERSION_BATCH) };
    let mut plan = Estimate::default();
    plan.report.format = 1;
    plan.report.tier.clone_from(&args.cache_tier);
    plan.report.entries = manifest.entries.len();
    let mut entries = HashSet::new();
    let allowed: HashSet<_> = args.allowed.iter().collect();
    let (start, groups) = if manifest.entries.iter().any(|e| allowed.contains(&e.bucket)) {
        let start = context(store).await?;
        let groups = dataset::cache_groups(store, &args.cache_tier)
            .await
            .map_err(|_| "cannot read cache groups")?;
        (Some(start), groups)
    } else {
        (None, Vec::new())
    };
    let selector = cache::GroupSelector::new(&groups, &args.cache_tier);
    let mut remaining = MAX_CHUNKS;
    let mut by_key = BTreeMap::new();
    for (index, entry) in manifest.entries.iter().enumerate() {
        if !entries.insert(entry) {
            plan.report.duplicates += 1;
            continue;
        }
        let issue = |reason| Unresolved { index, reason };
        if !allowed.contains(&entry.bucket) {
            plan.report.unresolved.push(issue("denied"));
            continue;
        }
        by_key
            .entry((&entry.bucket, &entry.key))
            .or_insert_with(Vec::new)
            .push((index, entry.version_id.as_str()));
    }
    // Overlap independent shard lookups, but keep multi-version walks
    // alone so a window never retains more than VERSION_BATCH headers.
    let mut batches = by_key
        .iter()
        .flat_map(|(&(bucket, key), requests)| {
            requests
                .chunks(dataset::VERSION_BATCH)
                .map(move |batch| (bucket, key, batch))
        })
        .peekable();
    while let Some(first) = batches.next() {
        let mut window = vec![first];
        if first.2.len() == 1 {
            while window.len() < WINDOW {
                let Some(next) = batches.next_if(|(_, _, batch)| batch.len() == 1) else {
                    break;
                };
                window.push(next);
            }
        }
        let lookups = window.into_iter().map(|(bucket, key, batch)| async move {
            lookup_versions(store, bucket, key, batch)
                .await
                .map_err(|_| "cannot resolve dataset version")
                .map(|results| (batch, results))
        });
        // Join in key order. Traversal, the observation budget and the
        // final binding check remain serial and outside the lookup window.
        for (batch, results) in futures::future::try_join_all(lookups).await? {
            for (&(index, _), result) in batch.iter().zip(results) {
                let issue = |reason| Unresolved { index, reason };
                let bound = match result {
                    dataset::Lookup::Object(bound) => bound,
                    dataset::Lookup::Missing => {
                        plan.report.unresolved.push(issue("missing"));
                        continue;
                    }
                    dataset::Lookup::DeleteMarker => {
                        plan.report.unresolved.push(issue("delete_marker"));
                        continue;
                    }
                };
                if let Some(reason) = plan
                    .include_version(store, &bound, &mut remaining, &selector)
                    .await?
                {
                    plan.report.unresolved.push(issue(reason));
                }
            }
        }
    }
    plan.report
        .unresolved
        .sort_unstable_by_key(|issue| issue.index);
    if let Some(before) = start
        && before != context(store).await?
    {
        return Err("schema, cluster incarnation or topology changed during planning");
    }
    Ok(plan.report)
}

fn read_manifest(args: &Args) -> Result<Manifest, String> {
    if args.cache_tier.is_empty() || args.allowed.iter().any(String::is_empty) {
        return Err("cache tier and bucket scope cannot be empty".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(&args.manifest)
        .and_then(|file| file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes))
        .map_err(|e| e.to_string())?;
    parse(&bytes).map_err(str::to_owned)
}

pub(super) async fn run<S: KvStore>(store: &S, args: &Args) -> ExitCode {
    let manifest = match read_manifest(args) {
        Ok(m) => m,
        Err(e) => return super::fail(e),
    };
    let report = match estimate(store, args, manifest).await {
        Ok(r) => r,
        Err(e) => return super::fail(e),
    };
    match serde_json::to_string(&report) {
        Ok(json) => println!("{json}"),
        Err(e) => return super::fail(e),
    }
    if report.unresolved.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arca_lake_metadata::KvError;
    use arca_lake_metadata::fault::{CommitFault, FaultKv};
    use arca_lake_metadata::kv::Limits;
    use arca_lake_metadata::mem::MemKv;
    use arca_lake_metadata::ops::{bucket, cluster, compat, object};
    use arca_lake_metadata::records::{
        CachePlacement, ChunkRecord, DurablePlacement, GroupMember, GroupRecord, GroupRole,
        GroupState, Versioning,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn group(scheme: &str, k: u16, m: u16) -> GroupRecord {
        GroupRecord {
            id: 1,
            profile: "cache".into(),
            tier: "fast".into(),
            scheme: scheme.into(),
            data_shards: k,
            parity_shards: m,
            epoch: 1,
            state: GroupState::Active,
            members: (1..=k + m)
                .map(|i| GroupMember {
                    node_id: u64::from(i),
                    device_id: 0,
                })
                .collect(),
            repair_cursor: None,
            role: GroupRole::Cache,
        }
    }

    fn args() -> Args {
        Args {
            manifest: PathBuf::new(),
            cache_tier: "fast".into(),
            allowed: vec!["inputs".into()],
        }
    }

    fn entry(version: &str) -> Entry {
        Entry {
            bucket: "inputs".into(),
            key: "a/b".into(),
            version_id: version.into(),
        }
    }

    #[test]
    fn named_manifest_stops_at_entry_limit_before_building_a_second_tree() {
        let item =
            r#"{"bucket":"inputs","key":"a\/b","version_id":"01940427ab0070008000000000000001"}"#;
        let list = |count| {
            format!(
                r#"{{"format":1,"entries":[{}]}}"#,
                vec![item; count].join(",")
            )
        };
        let accepted = parse(list(MAX_ENTRIES).as_bytes()).unwrap();
        assert_eq!(accepted.entries.len(), MAX_ENTRIES);
        assert_eq!(accepted.entries[0].key, "a/b");
        let too_many = list(MAX_ENTRIES + 1);
        assert!(too_many.len() < MAX_BYTES);
        assert!(parse(too_many.as_bytes()).is_err());
        for invalid in [
            format!("[1,[{item}]]"),
            format!(r#"{{"format":1,"format":1,"entries":[{item}]}}"#),
            list(1).replace(r#""key":"#, r#""key":"other","key":"#),
        ] {
            assert!(parse(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn key_limit_counts_decoded_utf8_bytes_without_path_normalization() {
        let input = |key: &str| {
            format!(
                r#"{{"format":1,"entries":[{{"bucket":"inputs","key":"{key}","version_id":"01940427ab0070008000000000000001"}}]}}"#
            )
        };
        // 4 ASCII bytes plus 340 three-byte characters after JSON decoding.
        let key = format!("../%{}", r"\u6c34".repeat(340));
        let manifest = parse(input(&key).as_bytes()).unwrap();
        assert_eq!(manifest.entries[0].key, format!("../%{}", "水".repeat(340)));
        assert!(parse(input(&format!("{key}x")).as_bytes()).is_err());
        assert!(parse(input("").as_bytes()).is_err());
    }

    #[test]
    fn reject_mutable_malformed_or_oversized_manifests() {
        for body in [
            r#"{"format":1,"entries":[]}"#,
            r#"{"format":1,"entries":[{"bucket":"b","key":"k"}]}"#,
            r#"{"format":1,"entries":[{"bucket":"b","key":"k","version_id":"null"}]}"#,
            r#"{"format":1,"entries":[["b","k","01940427ab0070008000000000000001"]]}"#,
            r#"{"format":1,"entries":[{"bucket":"b","key":"k","version_id":"01940427ab0070008000000000000001","latest":true}]}"#,
        ] {
            assert!(parse(body.as_bytes()).is_err());
        }
        assert!(parse(&vec![b' '; MAX_BYTES + 1]).is_err());
    }

    #[tokio::test]
    async fn planning_boundary_only_reads_global_keys_in_one_transaction() {
        use arca_lake_metadata::kv::KeyRange;
        use arca_lake_metadata::{Txn, keys};

        struct Global(MemKv, AtomicUsize);
        struct Restricted(<MemKv as KvStore>::Tx);
        impl KvStore for Global {
            type Tx = Restricted;
            async fn begin(&self) -> Result<Restricted, KvError> {
                self.1.fetch_add(1, Ordering::Relaxed);
                Ok(Restricted(self.0.begin().await?))
            }
            fn limits(&self) -> Limits {
                self.0.limits()
            }
        }
        impl Txn for Restricted {
            async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
                assert!(
                    [
                        keys::schema_version(),
                        keys::schema_write(),
                        keys::cluster_state(),
                        keys::map_version()
                    ]
                    .iter()
                    .any(|k| k == key)
                );
                self.0.get(key).await
            }
            fn get_range(
                &mut self,
                _: &KeyRange,
                _: usize,
                _: bool,
            ) -> impl Future<Output = Result<Vec<(Vec<u8>, Vec<u8>)>, KvError>> + Send {
                std::future::ready(Err(KvError::Backend("unexpected range scan".into())))
            }
            fn set(&mut self, _: &[u8], _: &[u8]) {
                panic!("unexpected write")
            }
            fn clear(&mut self, _: &[u8]) {
                panic!("unexpected clear")
            }
            fn clear_range(&mut self, _: &KeyRange) {
                panic!("unexpected range clear")
            }
            async fn commit(self) -> Result<u64, KvError> {
                self.0.commit().await
            }
        }
        let store = Global(MemKv::default(), AtomicUsize::new(0));
        compat::init(&store.0, &arca_lake_controller::capabilities(), "test", 1)
            .await
            .unwrap();
        bucket::create_bucket(&store.0, "private", Versioning::Enabled, 1)
            .await
            .unwrap();
        let before = context(&store).await.unwrap();
        assert_eq!(store.1.load(Ordering::Relaxed), 1);
        cluster::create_group(&store.0, group(cache::CACHE_SCHEME, 1, 0))
            .await
            .unwrap();
        assert_ne!(context(&store).await.unwrap(), before);
        let mut tx = store.0.begin().await.unwrap();
        tx.set(&keys::map_version(), &[1, 2]);
        tx.commit().await.unwrap();
        assert!(context(&store).await.is_err());
    }

    #[tokio::test]
    async fn cache_group_pages_bind_ids_and_limit_only_the_selected_tier() {
        use arca_lake_metadata::{Txn, keys, records::encode};

        let kv = MemKv::default();
        let mut tx = kv.begin().await.unwrap();
        let mut raw = group(cache::CACHE_SCHEME, 1, 0);
        for id in 1..=4096 {
            raw.id = id;
            tx.set(&keys::group(id), &encode(&raw).unwrap());
        }
        let mut extra = group("replication-v1", 1, 1);
        extra.id = 4097;
        extra.tier = "other".into();
        tx.set(&keys::group(4097), &encode(&extra).unwrap());
        tx.commit().await.unwrap();
        let before = kv.version();
        let groups = dataset::cache_groups(&kv, "fast").await.unwrap();
        assert_eq!(groups.len(), 4096);
        assert_eq!(kv.version(), before);

        extra.tier = "fast".into();
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::group(4097), &encode(&extra).unwrap());
        tx.commit().await.unwrap();
        assert!(matches!(
            dataset::cache_groups(&kv, "fast").await,
            Err(MetaError::InvalidArgument(_))
        ));

        // The first row on page two aliases the last raw group on page
        // one, but claims replicated protection for that same ID.
        extra.id = 64;
        let mut tx = kv.begin().await.unwrap();
        tx.set(&keys::group(65), &encode(&extra).unwrap());
        extra.id = 4097;
        extra.tier = "other".into();
        tx.set(&keys::group(4097), &encode(&extra).unwrap());
        tx.commit().await.unwrap();
        assert!(matches!(
            dataset::cache_groups(&kv, "fast").await,
            Err(MetaError::Codec(_))
        ));
    }

    pub(super) struct Counting<S = MemKv>(pub(super) S, pub(super) AtomicUsize);
    impl<S: KvStore> KvStore for Counting<S> {
        type Tx = S::Tx;
        async fn begin(&self) -> Result<Self::Tx, KvError> {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.begin().await
        }
        fn limits(&self) -> Limits {
            self.0.limits()
        }
    }

    async fn init_manifest_store<S: KvStore>(kv: &S) {
        compat::init(kv, &arca_lake_controller::capabilities(), "test", 1)
            .await
            .unwrap();
        bucket::create_bucket(kv, "inputs", Versioning::Enabled, 1)
            .await
            .unwrap();
    }

    async fn manifest_store() -> Counting {
        let store = Counting(MemKv::default(), AtomicUsize::new(0));
        init_manifest_store(&store.0).await;
        store
    }

    async fn check_staging_history<S: KvStore>(kv: S) {
        use futures::{StreamExt, TryStreamExt, stream};
        let mut entries = Vec::new();
        for i in 0..4 * dataset::VERSION_BATCH {
            let key = if i % 2 == 0 { "z" } else { "a" };
            let pending = object::begin_put(&kv, "inputs", key, 1, 60_000)
                .await
                .unwrap();
            let version = object::commit_put(
                &kv,
                &pending.generation,
                &object::CommitInfo::default(),
                &object::Precondition::default(),
                2,
            )
            .await
            .unwrap();
            entries.push(Entry {
                key: key.into(),
                ..entry(&version.version_id)
            });
        }
        // Repeat the first entry across the window boundary.
        entries.insert(
            dataset::VERSION_BATCH,
            Entry {
                key: "z".into(),
                ..entry(&entries[0].version_id)
            },
        );
        let manifest = Manifest { format: 1, entries };
        let store = Counting(kv, AtomicUsize::new(0));
        let mut baseline = 0;
        for grouped in [false, true, true, false] {
            store.1.store(0, Ordering::Relaxed);
            let start = std::time::Instant::now();
            let rows = if grouped {
                stage::bind(&store, &manifest).await.unwrap()
            } else {
                let mut seen = HashSet::new();
                let unique = manifest
                    .entries
                    .iter()
                    .enumerate()
                    .filter(|(_, e)| seen.insert(*e));
                let kv = &store;
                stream::iter(unique)
                    .map(|(index, e)| async move {
                        let dataset::Lookup::Object(binding) =
                            dataset::resolve(kv, &e.bucket, &e.key, &e.version_id).await?
                        else {
                            panic!("expected retained version")
                        };
                        Ok::<_, MetaError>((index, *binding))
                    })
                    .buffered(LOOKUP_WINDOW)
                    .try_collect()
                    .await
                    .unwrap()
            };
            let elapsed = start.elapsed();
            let reads = store.1.load(Ordering::Relaxed);
            eprintln!("staging history grouped={grouped} transactions={reads} elapsed={elapsed:?}");
            assert_eq!(rows.len(), 4 * dataset::VERSION_BATCH);
            for (position, (index, binding)) in rows.iter().enumerate() {
                assert_eq!(
                    *index,
                    position + usize::from(position >= dataset::VERSION_BATCH)
                );
                assert_eq!(
                    binding.version().version_id,
                    manifest.entries[*index].version_id
                );
            }
            if grouped {
                assert!(reads * 10 < baseline);
            } else {
                baseline = reads;
            }
        }
        check_distinct_staging_keys(&store).await;
        check_lookup_failures(store, manifest).await;
    }

    async fn check_distinct_staging_keys<S: KvStore>(store: &Counting<S>) {
        use arca_lake_metadata::{Txn, keys};
        let (json, _) = retained_shards(&store.0, 24).await;
        let mut manifest = parse(json.as_bytes()).unwrap();
        // A newer marker must not hide the requested data version.
        let marker = object::delete_object(store, "inputs", &manifest.entries[0].key, 4)
            .await
            .unwrap()
            .delete_marker_version
            .unwrap();
        for cap in [1, 3, 8] {
            store.1.store(0, Ordering::Relaxed);
            let rows = stage::bind_with_limit(store, &manifest, cap).await.unwrap();
            assert_eq!(store.1.load(Ordering::Relaxed), 24);
            assert_eq!(rows.len(), 24);
            for (i, (index, bound)) in rows.iter().enumerate() {
                assert_eq!(*index, i);
                assert_eq!(bound.version().version_id, manifest.entries[i].version_id);
            }
        }
        let rows = stage::bind(store, &manifest).await.unwrap();
        let damaged = keys::gen_header(&rows[2].1.version().generation);
        let mut tx = store.begin().await.unwrap();
        let saved = tx.get(&damaged).await.unwrap().unwrap();
        tx.set(&damaged, b"bad");
        tx.commit().await.unwrap();
        let original = std::mem::replace(&mut manifest.entries[0].version_id, marker);
        assert_eq!(
            stage::bind(store, &manifest).await.err().as_deref(),
            Some("entry 0: delete marker")
        );
        manifest.entries[0].version_id = "a".repeat(32);
        assert_eq!(
            stage::bind(store, &manifest).await.err().as_deref(),
            Some("entry 0: missing version")
        );
        manifest.entries[0].version_id = original;
        assert_eq!(
            stage::bind(store, &manifest).await.err().as_deref(),
            Some("cannot resolve version batch starting at entry 2")
        );
        let mut tx = store.begin().await.unwrap();
        tx.set(&damaged, &saved);
        tx.commit().await.unwrap();
        assert_eq!(stage::bind(store, &manifest).await.unwrap().len(), 24);
    }

    async fn check_lookup_failures<S: KvStore>(store: S, mut manifest: Manifest) {
        use arca_lake_metadata::{Txn, keys};

        // A later failure on key "a" must not hide an earlier one on "z".
        manifest.entries[67].version_id = "a".repeat(32);
        manifest.entries[68].version_id = "b".repeat(32);
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("entry 67: missing version")
        );
        manifest.entries[68].bucket = "absent".into();
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("entry 67: missing version")
        );
        manifest.entries[65].bucket = "absent".into();
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("entry 65: missing version")
        );
        // A malformed bucket record sorts before both other buckets.
        // Its lookup failure must not mask a prior missing version.
        let key = keys::bucket_by_name("aaa-broken");
        let mut tx = store.begin().await.unwrap();
        assert!(tx.get(&key).await.unwrap().is_none());
        tx.set(&key, &[0xff]);
        tx.commit().await.unwrap();
        manifest.entries[68].bucket = "aaa-broken".into();
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("entry 65: missing version")
        );
        manifest.entries[65].bucket = "aaa-broken".into();
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("cannot resolve version batch starting at entry 65")
        );
        let mut tx = store.begin().await.unwrap();
        tx.clear(&key);
        tx.commit().await.unwrap();
        assert_eq!(
            stage::bind(&store, &manifest).await.err().as_deref(),
            Some("entry 65: missing version")
        );
    }

    #[tokio::test]
    async fn malformed_marker_key_fails_planning_and_staging_before_recovery() {
        use arca_lake_metadata::{Txn, keys};
        let store = manifest_store().await;
        let pending = object::begin_put(&store, "inputs", "a/b", 1, 60_000)
            .await
            .unwrap();
        object::commit_put(
            &store,
            &pending.generation,
            &object::CommitInfo::default(),
            &object::Precondition::default(),
            2,
        )
        .await
        .unwrap();
        let marker = object::delete_object(&store, "inputs", "a/b", 3)
            .await
            .unwrap()
            .delete_marker_version
            .unwrap();
        let manifest = || Manifest {
            format: 1,
            entries: vec![entry(&marker)],
        };
        let mut tx = store.begin().await.unwrap();
        let range = keys::versions_range(pending.bucket_id, "a/b");
        let (key, raw) = tx.get_range(&range, 1, false).await.unwrap().pop().unwrap();
        let mut alias = key.clone();
        alias.push(0);
        tx.clear(&key);
        tx.set(&alias, &raw);
        tx.commit().await.unwrap();
        assert_eq!(
            stage::bind(&store, &manifest()).await.err().as_deref(),
            Some("cannot resolve version batch starting at entry 0")
        );
        assert_eq!(
            estimate(&store, &args(), manifest()).await.err(),
            Some("cannot resolve dataset version")
        );
        let mut tx = store.begin().await.unwrap();
        tx.clear(&alias);
        tx.set(&key, &raw);
        tx.commit().await.unwrap();
        assert_eq!(
            stage::bind(&store, &manifest()).await.err().as_deref(),
            Some("entry 0: delete marker")
        );
        assert!(estimate(&store, &args(), manifest()).await.is_ok());
    }

    #[tokio::test]
    async fn staging_history_preserves_manifest_order() {
        check_staging_history(manifest_store().await.0).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn staging_history_on_private_fdb() {
        check_staging_history(empty_private_store().await).await;
    }

    // Diagnostic control: no gateway, controller, storage nodes or staging
    // commands. Keep all slots, including late ones, and print after the run.
    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn staging_commit_cadence_fdb() {
        use std::time::{Duration, Instant};

        let store = Counting(empty_private_store().await, AtomicUsize::new(0));
        let info = object::CommitInfo {
            size: 4096,
            chunk_count: 1,
            ..Default::default()
        };
        let mut samples = Vec::with_capacity(480);
        let origin = Instant::now();
        let mut due = Duration::ZERO;
        for (phase, period) in [125, 100, 100, 125].into_iter().enumerate() {
            for slot in 0..120 {
                // The FDB network has its own thread. Sleep to an absolute
                // deadline without adding a runtime timer tick to each slot.
                std::thread::sleep(due.saturating_sub(origin.elapsed()));
                let before = store.1.load(Ordering::Relaxed);
                let start = origin.elapsed();
                let (pending, commit) =
                    object::begin_put_timed(&store, "inputs", "foreground", 1, 60_000).await;
                let pending = pending.unwrap();
                let opened = origin.elapsed();
                append_fixture(&store, &pending.generation, 1).await;
                let appended = origin.elapsed();
                object::commit_pending_put(
                    &store,
                    &pending,
                    "foreground",
                    &info,
                    &object::Precondition::default(),
                    3,
                    None,
                )
                .await
                .unwrap();
                let end = origin.elapsed();
                let attempts = store.1.load(Ordering::Relaxed) - before;
                assert!(commit <= opened.checked_sub(start).unwrap() && attempts >= 3);
                samples.push([
                    phase as u128,
                    slot,
                    due.as_nanos(),
                    start.as_nanos(),
                    opened.as_nanos(),
                    appended.as_nanos(),
                    end.as_nanos(),
                    commit.as_nanos(),
                    attempts as u128,
                ]);
                due += Duration::from_millis(period);
            }
        }
        println!(
            "commit_cadence_ns={}",
            serde_json::to_string(&samples).unwrap()
        );
    }

    async fn fixture_copy<S: KvStore>(kv: &S) -> CachePlacement {
        let cache_group = cluster::create_group(kv, group("replication-v1", 1, 1))
            .await
            .unwrap();
        CachePlacement {
            tier: "fast".into(),
            group_id: cache_group.id,
            epoch: 1,
            bytes: 8192,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        }
    }

    async fn append_fixture<S: KvStore>(kv: &S, generation: &GenId, count: u32) {
        for start in (0..count).step_by(64) {
            let rows: Vec<_> = (start..count.min(start + 64))
                .map(|i| {
                    (
                        i,
                        ChunkRecord {
                            chunk_id: arca_lake_common::chunk_id(generation, i),
                            offset: u64::from(i) * 4096,
                            len: 4096,
                            scheme: "replication-v1".into(),
                            data_shards: 1,
                            parity_shards: 1,
                            crc32c: 0,
                            placement: DurablePlacement {
                                group_id: 10,
                                epoch: 1,
                            },
                        },
                    )
                })
                .collect();
            object::append_chunks(kv, generation, &rows, 2)
                .await
                .unwrap();
        }
    }

    async fn retained_shards<S: KvStore>(kv: &S, count: usize) -> (String, u64) {
        let copy = fixture_copy(kv).await;
        let info = object::CommitInfo {
            size: 4096,
            chunk_count: 1,
            ..Default::default()
        };
        let mut entries = Vec::with_capacity(count);
        for i in (0..count).rev() {
            let key = format!("shard-{i}");
            let generation = object::begin_put(kv, "inputs", &key, 1, 60_000)
                .await
                .unwrap()
                .generation;
            append_fixture(kv, &generation, 1).await;
            let id =
                object::commit_put(kv, &generation, &info, &object::Precondition::default(), 3)
                    .await
                    .unwrap()
                    .version_id;
            if i % 2 == 0 {
                arca_lake_metadata::ops::cache::insert(kv, &generation, 0, &copy, 0)
                    .await
                    .unwrap();
            }
            entries.push(format!(
                r#"{{"bucket":"inputs","key":"{key}","version_id":"{id}"}}"#
            ));
        }
        let json = format!(r#"{{"format":1,"entries":[{}]}}"#, entries.join(","));
        let usage = arca_lake_metadata::ops::cache::usage(kv, "fast")
            .await
            .unwrap();
        (json, usage)
    }

    async fn check_shards<const WINDOW: usize, S: KvStore>(
        store: &S,
        json: &str,
        usage: u64,
        count: usize,
    ) -> std::time::Duration {
        let start = std::time::Instant::now();
        let report = estimate_window::<WINDOW, _>(store, &args(), parse(json.as_bytes()).unwrap())
            .await
            .unwrap();
        let elapsed = start.elapsed();
        eprintln!("populated manifest parse and estimate (window {WINDOW}): {elapsed:?}");
        assert_eq!(report.entries, count);
        assert_eq!(report.duplicates, 0);
        assert_eq!(report.unresolved.len(), 0);
        assert_eq!(report.unique_chunks, count);
        assert_eq!(report.recorded_chunks, count / 2);
        assert_eq!(report.recorded_bytes, usage);
        assert_eq!(report.additional_bytes, usage);
        assert_eq!(report.protected_bytes, count as u64 * 8192);
        elapsed
    }

    #[tokio::test]
    async fn full_manifest_of_retained_shards_accounts_for_partial_cache() {
        let store = manifest_store().await;
        let (json, usage) = retained_shards(&store.0, MAX_ENTRIES).await;
        let before = store.0.version();
        check_shards::<LOOKUP_WINDOW, _>(&store, &json, usage, MAX_ENTRIES).await;
        assert_eq!(store.0.version(), before);
        // Per key: history with header, chunk with placement, final binding.
        assert_eq!(store.1.load(Ordering::Relaxed), MAX_ENTRIES * 3 + 3);
    }

    async fn overwrite_shard<S: KvStore>(kv: &S, index: usize) {
        let key = format!("shard-{index}");
        let pending = object::begin_put(kv, "inputs", &key, 5, 60_000)
            .await
            .unwrap();
        object::commit_put(
            kv,
            &pending.generation,
            &object::CommitInfo::default(),
            &object::Precondition::default(),
            6,
        )
        .await
        .unwrap();
    }

    // The first eight keys have no prior overwrites. Push each original
    // past the first history page, then keep writing through four plans.
    async fn sustained_history<S: KvStore<Tx: 'static>>(
        store: &Counting<FaultKv<S>>,
        json: &str,
        usage: u64,
        count: usize,
        paced: bool,
    ) {
        use tokio::time::{Duration, Instant, sleep_until};

        const HOT: usize = 8;
        const PAGE: usize = dataset::VERSION_BATCH;
        const LIMIT: usize = 2048;
        const PERIOD: Duration = Duration::from_millis(100);
        let kv = store.0.inner();
        for i in 0..HOT * PAGE {
            overwrite_shard(kv, i % HOT).await;
        }
        // Round-robin overwrites: each complete page before an original
        // adds a transaction. Include commits finishing just after a plan.
        let minimum = |commits: usize| {
            let pages: usize = (0..HOT)
                .map(|i| ((commits + HOT - 1 - i) / HOT) / PAGE)
                .sum();
            count * 3 + 3 + HOT + pages
        };
        let mut commits = 0;
        for pass in 1..=4 {
            let completed = AtomicUsize::new(0);
            let done = std::sync::atomic::AtomicBool::new(false);
            let origin = Instant::now();
            let writer = async {
                let mut next = origin;
                let mut skipped = 0;
                let mut max_lag = Duration::ZERO;
                for i in 0..LIMIT {
                    if paced && next > Instant::now() {
                        sleep_until(next).await;
                    }
                    if done.load(Ordering::Relaxed) {
                        break;
                    }
                    if paced {
                        // No catch-up burst: at most one dispatch per slot.
                        let now = Instant::now();
                        while next + PERIOD <= now {
                            next += PERIOD;
                            skipped += 1;
                        }
                        max_lag = max_lag.max(now.duration_since(next));
                        next += PERIOD;
                    }
                    overwrite_shard(kv, (commits + i) % HOT).await;
                    completed.fetch_add(1, Ordering::Relaxed);
                }
                (skipped, max_lag)
            };
            let reader = async {
                let elapsed = check_shards::<LOOKUP_WINDOW, _>(store, json, usage, count).await;
                done.store(true, Ordering::Relaxed);
                (elapsed, completed.load(Ordering::Relaxed), origin.elapsed())
            };
            // Finish a pending commit instead of dropping the writer.
            let ((elapsed, overlap, span), (skipped, max_lag)) =
                tokio::join!(biased; reader, writer);
            let attempts = store.1.swap(0, Ordering::Relaxed);
            let written = completed.load(Ordering::Relaxed);
            eprintln!(
                "history pass={pass} seconds={:.6} attempts={attempts} overlap={overlap} written={written}",
                elapsed.as_secs_f64()
            );
            assert!((1..LIMIT).contains(&overlap), "writer did not span plan");
            if paced {
                // Count trailing missed slots too, including a writer still
                // waiting for a commit at the instant the reader finishes.
                let slots = span.as_nanos().div_ceil(PERIOD.as_nanos());
                let missed = slots - written as u128;
                assert!(missed >= skipped);
                eprintln!(
                    "paced pass={pass} slots={slots} missed={missed} max_lag_us={}",
                    max_lag.as_micros()
                );
            }
            assert!(attempts >= minimum(commits));
            commits += written;
        }
        check_shards::<LOOKUP_WINDOW, _>(store, json, usage, count).await;
        let attempts = store.1.swap(0, Ordering::Relaxed);
        eprintln!(
            "history settled commits={commits} attempts={attempts} minimum={}",
            minimum(commits)
        );
        assert!(attempts >= minimum(commits));
        assert_eq!(store.0.fired().len(), 0);
    }

    #[tokio::test]
    async fn retained_shards_during_sustained_history_growth() {
        const COUNT: usize = 32;
        let kv = manifest_store().await.0;
        let (json, usage) = retained_shards(&kv, COUNT).await;
        let guard = FaultKv::new(kv);
        guard.inject(|writes| !writes.is_empty(), CommitFault::Unavailable, 1);
        let store = Counting(guard, AtomicUsize::new(0));
        sustained_history(&store, &json, usage, COUNT, false).await;
    }

    #[cfg(feature = "fdb")]
    pub(super) async fn open_empty_private_store() -> arca_lake_metadata::fdb::FdbKv {
        use arca_lake_metadata::Txn;
        use arca_lake_metadata::fdb::FdbKv;
        use arca_lake_metadata::kv::KeyRange;

        let path = std::env::var("ARCA_DATASET_TEST_CLUSTER_FILE").unwrap();
        assert_ne!(path.trim(), "");
        let kv = FdbKv::open(Some(&path)).unwrap();
        let user_keys = KeyRange::new(vec![], vec![0xff]);
        let rows = kv
            .begin()
            .await
            .unwrap()
            .get_range(&user_keys, 1, false)
            .await
            .unwrap();
        assert_eq!(rows.len(), 0, "fixture requires an empty database");
        kv
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn pinned_get_lookup_fdb() {
        let store = empty_private_store().await;
        let pending = object::begin_put(&store, "inputs", "item", 1, 60_000)
            .await
            .unwrap();
        append_fixture(&store, &pending.generation, 1).await;
        let version = object::commit_put(
            &store,
            &pending.generation,
            &object::CommitInfo {
                size: 4096,
                chunk_count: 1,
                ..Default::default()
            },
            &object::Precondition::default(),
            3,
        )
        .await
        .unwrap();
        let hint = object::GetBucketHint::default();
        let id = Some(version.version_id.as_str());
        // Keep the bucket hint warm for both paths. Each matching read
        // consumes the generation prediction, leaving the bucket alone.
        let expected = hint
            .read_manifest(&store, "inputs", "item", id)
            .await
            .unwrap();
        assert!(matches!(&expected.0, object::ManifestFound::Manifest(m)
            if m.pointer.generation == pending.generation && m.is_latest && m.chunks.len() == 1));
        for pair in 0..110 {
            let mut ns = [0; 2];
            for i in [pair % 2, 1 - pair % 2] {
                if i == 1 {
                    hint.note_put("inputs", "item", pending, &version.version_id);
                }
                let start = std::time::Instant::now();
                let actual = hint
                    .read_manifest(&store, "inputs", "item", id)
                    .await
                    .unwrap();
                ns[i] = start.elapsed().as_nanos();
                assert_eq!(actual, expected);
            }
            if pair >= 10 {
                eprintln!("pinned_ns serial={} parallel={}", ns[0], ns[1]);
            }
        }
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn staging_gate_reads_fdb() {
        use arca_lake_metadata::{Txn, keys};
        use std::time::Instant;

        let store = open_empty_private_store().await;
        let points = [
            keys::schema_version(),
            keys::schema_write(),
            keys::format_write(),
            keys::cluster_state(),
            keys::incarnation_seq(),
        ];
        let range = keys::buckets_range();
        // A writer relying on an empty range must conflict with the first
        // bucket, even when none of the compatibility keys changed.
        compat::init(&store, &arca_lake_controller::capabilities(), "test", 1)
            .await
            .unwrap();
        let mut pending = store.begin().await.unwrap();
        let (expected, present) = pending
            .get_many_with_presence(&points, &range)
            .await
            .unwrap();
        assert!(!present);
        bucket::create_bucket(&store, "inputs", Versioning::Enabled, 1)
            .await
            .unwrap();
        pending.set(b"probe", b"stale");
        assert_eq!(pending.commit().await, Err(KvError::Conflict));
        assert!(compat::gate(&store).await.unwrap().has_data);

        // Alternate request order and compare the same five point keys
        // and one bounded range, including transaction creation and commit.
        for pair in 0..110 {
            let mut ns = [0; 2];
            for i in [pair % 2, 1 - pair % 2] {
                let start = Instant::now();
                let mut tx = store.begin().await.unwrap();
                let (values, found) = if i == 0 {
                    let values = tx.get_many(&points).await.unwrap();
                    (
                        values,
                        !tx.get_range(&range, 1, false).await.unwrap().is_empty(),
                    )
                } else {
                    tx.get_many_with_presence(&points, &range).await.unwrap()
                };
                tx.commit().await.unwrap();
                ns[i] = start.elapsed().as_nanos();
                assert_eq!(values, expected);
                assert!(found);
            }
            if pair >= 10 {
                eprintln!("gate_ns serial={} parallel={}", ns[0], ns[1]);
            }
        }
    }

    #[cfg(feature = "fdb")]
    async fn empty_private_store() -> arca_lake_metadata::fdb::FdbKv {
        let kv = open_empty_private_store().await;
        init_manifest_store(&kv).await;
        kv
    }

    #[cfg(feature = "fdb")]
    async fn private_fixture(
        count: usize,
    ) -> (
        Counting<FaultKv<arca_lake_metadata::fdb::FdbKv>>,
        String,
        u64,
    ) {
        let kv = empty_private_store().await;
        let (json, usage) = retained_shards(&kv, count).await;
        let guard = FaultKv::new(kv);
        guard.inject(|writes| !writes.is_empty(), CommitFault::Unavailable, 1);
        let store = Counting(guard, AtomicUsize::new(0));
        (store, json, usage)
    }

    // Both the part-reference list and each part spill onto a second page.
    const SIDE: u32 = 65;
    const CHUNKS: u32 = SIDE * SIDE;

    async fn multipart_fixture<S: KvStore>(kv: &S, copy: &CachePlacement) -> String {
        use arca_lake_metadata::ops::{cache, multipart};
        let upload =
            multipart::create_upload(kv, "inputs", "parts", &multipart::UploadInfo::default(), 1)
                .await
                .unwrap()
                .upload_id;
        let mut parts = Vec::new();
        let mut owners = Vec::new();
        for n in 1..=SIDE {
            let g = multipart::begin_part(kv, "inputs", "parts", &upload, n, 1, 60_000)
                .await
                .unwrap()
                .generation;
            append_fixture(kv, &g, SIDE).await;
            let info = multipart::PartInfo {
                size: u64::from(SIDE) * 4096,
                chunk_count: SIDE,
                etag: n.to_string(),
                checksum: None,
            };
            multipart::seal_part(kv, &g, &info, 3).await.unwrap();
            owners.push(g);
            parts.push(multipart::CompletePart {
                part_number: n,
                etag: info.etag,
                checksum: None,
            });
        }
        let request = multipart::CompleteRequest {
            parts: &parts,
            root: arca_lake_metadata::records::new_gen_id(),
            pre: &object::Precondition::default(),
            min_part_size: 1,
            etag: "root",
            expected_checksum: None,
            derive_checksum: &|_, _, _| None,
        };
        let done = multipart::complete(kv, "inputs", "parts", &upload, &request, 4)
            .await
            .unwrap();
        for owner in owners {
            cache::insert(kv, &owner, SIDE - 1, copy, 0).await.unwrap();
        }
        done.version_id
    }

    async fn compare_layouts<S: KvStore<Tx: 'static>>(kv: S) {
        let copy = fixture_copy(&kv).await;
        let g = object::begin_put(&kv, "inputs", "flat", 1, 60_000)
            .await
            .unwrap()
            .generation;
        append_fixture(&kv, &g, CHUNKS).await;
        let info = object::CommitInfo {
            size: u64::from(CHUNKS) * 4096,
            chunk_count: CHUNKS,
            ..Default::default()
        };
        let flat = object::commit_put(&kv, &g, &info, &object::Precondition::default(), 3)
            .await
            .unwrap();
        for i in 1..=SIDE {
            arca_lake_metadata::ops::cache::insert(&kv, &g, i * SIDE - 1, &copy, 0)
                .await
                .unwrap();
        }
        let parts = multipart_fixture(&kv, &copy).await;
        let guard = FaultKv::new(kv);
        guard.inject(|writes| !writes.is_empty(), CommitFault::Unavailable, 1);
        let store = Counting(guard, AtomicUsize::new(0));
        // Three global reads, one history lookup and one final binding check,
        // then 67 flat pages or 2 reference pages and 130 part pages.
        let layouts = [("flat", flat.version_id, 72), ("parts", parts, 137)];
        for i in [0, 1, 1, 0] {
            let (key, version, minimum) = &layouts[i];
            let json = format!(
                r#"{{"format":1,"entries":[{{"bucket":"inputs","key":"{key}","version_id":"{version}"}}]}}"#
            );
            let start = std::time::Instant::now();
            let report = estimate(&store, &args(), parse(json.as_bytes()).unwrap())
                .await
                .unwrap();
            let elapsed = start.elapsed();
            let attempts = store.1.swap(0, Ordering::Relaxed);
            eprintln!(
                "layout={key} seconds={:.6} attempts={attempts} chunks={} recorded={} additional={}",
                elapsed.as_secs_f64(),
                report.unique_chunks,
                report.recorded_bytes,
                report.additional_bytes
            );
            assert!(attempts >= *minimum);
            assert_eq!(report.unresolved.len(), 0);
            assert_eq!(report.unique_chunks, CHUNKS as usize);
            assert_eq!(report.recorded_chunks, SIDE as usize);
            assert_eq!(report.recorded_bytes, u64::from(SIDE) * 8192);
            assert_eq!(report.additional_bytes, u64::from(CHUNKS - SIDE) * 8192);
            assert_eq!(report.protected_bytes, u64::from(CHUNKS) * 8192);
        }
        assert_eq!(store.0.fired().len(), 0);
    }

    #[tokio::test]
    async fn equal_layout_charges_across_chunk_and_part_pages() {
        compare_layouts(manifest_store().await.0).await;
    }

    #[tokio::test]
    async fn estimated_additional_bytes_match_version_bound_cache_fills() {
        use arca_lake_controller::groups::CacheProtection;
        for protection in [
            CacheProtection::None,
            CacheProtection::Replication { replicas: 2 },
            CacheProtection::ErasureCoding {
                scheme: "rs-gf8-v1".into(),
                data_shards: 2,
                parity_shards: 1,
            },
        ] {
            check_cache_charges(protection).await;
        }
    }

    async fn check_cache_charges(cache_protection: arca_lake_controller::groups::CacheProtection) {
        use arca_lake_metadata::ops::cache;
        use arca_lake_testkit::{CACHE_TIER, ClusterOptions, TestCluster, s3};
        use std::sync::Arc;

        const CHUNK: u64 = 256 << 10;
        let kv = Arc::new(MemKv::default());
        init_manifest_store(kv.as_ref()).await;
        let cluster = TestCluster::start_with(
            kv.clone(),
            ClusterOptions {
                groups: 1,
                cache_nodes: 3,
                cache_protection,
                ..ClusterOptions::rs(3, 2, 1, CHUNK, 0)
            },
        )
        .await;
        let backend = &cluster.backend;
        let mut versions = Vec::new();
        for size in [CHUNK + 3, 2 * CHUNK + 5] {
            s3::put(
                backend,
                "inputs",
                "a/b",
                vec![7; usize::try_from(size).unwrap()].into(),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            versions.push(cluster.manifest("inputs", "a/b").await.pointer.version_id);
        }
        let plan = || Manifest {
            format: 1,
            entries: vec![
                entry(&versions[0]),
                entry(&versions[1]),
                entry(&versions[0]),
            ],
        };
        let mut estimates = Vec::new();
        for i in 0..=versions.len() {
            let before = cache::usage(kv.as_ref(), CACHE_TIER).await.unwrap();
            let report = estimate(kv.as_ref(), &args(), plan()).await.unwrap();
            assert_eq!(report.unresolved.len(), 0);
            assert_eq!(report.duplicates, 1);
            assert_eq!(report.unique_chunks, 5);
            assert_eq!(report.recorded_bytes, before);
            assert_eq!(report.recorded_chunks, [0, 2, 5][i]);
            estimates.push(report);
            assert_eq!(cache::usage(kv.as_ref(), CACHE_TIER).await.unwrap(), before);
            if let Some(version) = versions.get(i) {
                backend
                    .prefetch_version("inputs", "a/b", version, 3, 3 * CHUNK)
                    .await
                    .unwrap();
            }
        }
        let total = cache::usage(kv.as_ref(), CACHE_TIER).await.unwrap();
        assert!(total >= 3 * CHUNK + 8);
        for report in estimates {
            assert_eq!(report.additional_bytes, total - report.recorded_bytes);
            assert_eq!(report.protected_bytes, total);
        }
        cluster.shutdown().await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn equal_layouts_on_private_fdb() {
        compare_layouts(empty_private_store().await).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn paced_history_on_private_fdb() {
        paced_fixture(4096).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn full_manifest_paced_on_private_fdb() {
        paced_fixture(MAX_ENTRIES).await;
    }

    #[cfg(feature = "fdb")]
    async fn paced_fixture(count: usize) {
        let (store, json, usage) = private_fixture(count).await;
        check_shards::<LOOKUP_WINDOW, _>(&store, &json, usage, count).await;
        let attempts = store.1.swap(0, Ordering::Relaxed);
        eprintln!("baseline entries={count} attempts={attempts} recorded_bytes={usage}");
        assert!(attempts >= count * 3 + 3);
        sustained_history(&store, &json, usage, count, true).await;
    }

    #[cfg(feature = "fdb")]
    #[tokio::test]
    #[ignore = "requires a dedicated empty FoundationDB database for fixture creation"]
    async fn retained_shards_on_private_fdb() {
        const COUNT: usize = 1024;
        let (store, json, usage) = private_fixture(COUNT).await;
        // Alternate the first arm; both use the same fixture, guard and
        // join machinery. Time only parsing and planning, never assert speed.
        for order in [[1, LOOKUP_WINDOW], [LOOKUP_WINDOW, 1]].repeat(2) {
            let mut times = [0.0; 2];
            for window in order {
                let elapsed = if window == LOOKUP_WINDOW {
                    check_shards::<LOOKUP_WINDOW, _>(&store, &json, usage, COUNT).await
                } else {
                    check_shards::<1, _>(&store, &json, usage, COUNT).await
                };
                times[usize::from(window != 1)] = elapsed.as_secs_f64();
                let attempts = store.1.swap(0, Ordering::Relaxed);
                eprintln!("transaction attempts: {attempts}");
                assert!(attempts >= COUNT * 3 + 3);
            }
            eprintln!(
                "order={order:?}, window {LOOKUP_WINDOW}/1: {:.6}",
                times[1] / times[0]
            );
        }
        // Replace current keys with empty versions, alternating cached
        // and uncached originals. Only the writer bypasses the write guard
        // and attempt counter. Keep the manifest bound to the old versions.
        let completed = AtomicUsize::new(0);
        let writer = async {
            let kv = store.0.inner();
            for i in 0..128 {
                overwrite_shard(kv, COUNT - 1 - i).await;
                completed.fetch_add(1, Ordering::Relaxed);
            }
        };
        let reader = async {
            check_shards::<LOOKUP_WINDOW, _>(&store, &json, usage, COUNT).await;
            completed.load(Ordering::Relaxed)
        };
        let (overlap, ()) = tokio::join!(biased; reader, writer);
        let attempts = store.1.swap(0, Ordering::Relaxed);
        eprintln!("overwrites completed during plan: {overlap}; transaction attempts: {attempts}");
        assert!(overlap > 0);
        assert!(attempts >= COUNT * 3 + 3);
        // Even if some keys were visited before their overwrite, the
        // second pass must now find all 128 originals in history.
        check_shards::<LOOKUP_WINDOW, _>(&store, &json, usage, COUNT).await;
        eprintln!(
            "post-overwrite transaction attempts: {}",
            store.1.swap(0, Ordering::Relaxed)
        );
        assert_eq!(store.0.fired().len(), 0);
        sustained_history(&store, &json, usage, COUNT, false).await;
    }

    #[derive(Default)]
    pub(super) struct Yielding {
        kv: MemKv,
        active: AtomicUsize,
        pub(super) peak: AtomicUsize,
    }
    impl KvStore for Yielding {
        type Tx = <MemKv as KvStore>::Tx;
        async fn begin(&self) -> Result<Self::Tx, KvError> {
            let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.peak.fetch_max(active, Ordering::Relaxed);
            tokio::task::yield_now().await;
            self.active.fetch_sub(1, Ordering::Relaxed);
            self.kv.begin().await
        }
        fn limits(&self) -> Limits {
            self.kv.limits()
        }
    }
    #[tokio::test]
    async fn lookup_window_bounds_outstanding_reads_and_isolates_version_batches() {
        let store = Yielding {
            kv: manifest_store().await.0,
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        };
        for (keys, expected) in [(LOOKUP_WINDOW * 2 + 1, LOOKUP_WINDOW), (1, 1)] {
            let mut entries: Vec<_> = (0..keys)
                .map(|i| {
                    let mut e = entry(&format!("{i:032x}"));
                    e.key = format!("shard-{i}");
                    e
                })
                .collect();
            entries.extend((0..dataset::VERSION_BATCH).map(|i| entry(&format!("{i:032x}"))));
            let manifest = Manifest { format: 1, entries };
            for cap in [1, 3, LOOKUP_WINDOW] {
                assert_eq!(
                    stage::bind_with_limit(&store, &manifest, cap)
                        .await
                        .err()
                        .as_deref(),
                    Some("entry 0: missing version")
                );
                assert_eq!(store.peak.swap(0, Ordering::Relaxed), cap.min(keys + 1));
            }
            let report = estimate(&store, &args(), manifest).await.unwrap();
            assert_eq!(store.peak.swap(0, Ordering::Relaxed), expected);
            assert_eq!(report.unresolved.len(), keys + dataset::VERSION_BATCH);
            assert!(
                report
                    .unresolved
                    .iter()
                    .enumerate()
                    .all(|(i, issue)| issue.index == i)
            );
        }
    }

    #[tokio::test]
    async fn full_manifest_of_absent_keys_needs_one_lookup_per_key() {
        let store = manifest_store().await;
        let before = store.0.version();
        let entries = (0..MAX_ENTRIES)
            .rev()
            .map(|i| format!(r#"{{"bucket":"inputs","key":"shard-{i}","version_id":"{i:032x}"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let json = format!(r#"{{"format":1,"entries":[{entries}]}}"#);
        let report = estimate(&store, &args(), parse(json.as_bytes()).unwrap())
            .await
            .unwrap();
        assert_eq!(report.unresolved.len(), MAX_ENTRIES);
        assert!(
            report
                .unresolved
                .iter()
                .enumerate()
                .all(|(i, issue)| issue.index == i && issue.reason == "missing")
        );
        assert_eq!(report.protected_bytes, 0);
        assert_eq!(store.0.version(), before);
        // Two context checks, one group page and no generation header reads.
        assert_eq!(store.1.load(Ordering::Relaxed), MAX_ENTRIES + 3);
    }

    #[tokio::test]
    async fn denied_without_even_an_initialized_store() {
        let manifest = parse(br#"{"format":1,"entries":[{"bucket":"other","key":"private","version_id":"01940427ab0070008000000000000001"}]}"#).unwrap();
        let kv = Counting(MemKv::default(), AtomicUsize::new(0));
        let report = estimate(&kv, &args(), manifest).await.unwrap();
        assert_eq!(report.unresolved[0].reason, "denied");
        assert!(!serde_json::to_string(&report).unwrap().contains("private"));
        assert_eq!(kv.1.load(Ordering::Relaxed), 0);
        assert!(kv.0.is_empty());
    }

    #[tokio::test]
    async fn plan_retained_data_under_a_delete_marker_without_touching_cache() {
        let kv = MemKv::default();
        compat::init(&kv, &arca_lake_controller::capabilities(), "test", 1)
            .await
            .unwrap();
        bucket::create_bucket(&kv, "inputs", Versioning::Enabled, 1)
            .await
            .unwrap();
        let g = object::begin_put(&kv, "inputs", "a/b", 1, 60_000)
            .await
            .unwrap()
            .generation;
        let chunks = [0, 1].map(|i| {
            (
                i,
                ChunkRecord {
                    chunk_id: arca_lake_common::chunk_id(&g, i),
                    offset: u64::from(i) * 5,
                    len: 5,
                    scheme: "rs-gf8-v1".into(),
                    data_shards: 2,
                    parity_shards: 1,
                    crc32c: 0,
                    placement: DurablePlacement {
                        group_id: 10,
                        epoch: 1,
                    },
                },
            )
        });
        object::append_chunks(&kv, &g, &chunks, 2).await.unwrap();
        let info = object::CommitInfo {
            size: 10,
            chunk_count: 2,
            ..Default::default()
        };
        let v = object::commit_put(&kv, &g, &info, &object::Precondition::default(), 3)
            .await
            .unwrap()
            .version_id;
        let marker = object::delete_object(&kv, "inputs", "a/b", 4)
            .await
            .unwrap()
            .delete_marker_version
            .unwrap();
        let make = || Manifest {
            format: 1,
            entries: vec![entry(&v), entry(&v), entry(&marker), entry(&"0".repeat(32))],
        };
        assert!(estimate(&kv, &args(), make()).await.is_err());
        let group = cluster::create_group(&kv, group("replication-v1", 1, 1))
            .await
            .unwrap();
        let placement = CachePlacement {
            tier: "fast".into(),
            group_id: group.id,
            epoch: 1,
            bytes: 10,
            pinned: false,
            last_access_ms: 4,
            created_ms: 4,
        };
        arca_lake_metadata::ops::cache::insert(&kv, &g, 1, &placement, 0)
            .await
            .unwrap();
        let before = kv.dump_prefix(b"");
        let report = estimate(&kv, &args(), make()).await.unwrap();
        assert_eq!(report.duplicates, 1);
        assert_eq!(report.unique_chunks, 2);
        assert_eq!(report.recorded_chunks, 1);
        assert_eq!(report.recorded_bytes, 10);
        assert_eq!(report.additional_bytes, 10);
        assert_eq!(report.protected_bytes, 20);
        assert_eq!(report.unresolved[0].reason, "delete_marker");
        assert_eq!(report.unresolved[1].reason, "missing");
        check_batched_issues(&kv, make(), &v).await;
        check_provisional_charges(&kv, &v, group).await;
        assert_eq!(kv.dump_prefix(b""), before);
    }

    async fn check_provisional_charges(kv: &MemKv, version: &str, group: GroupRecord) {
        let dataset::Lookup::Object(bound) = dataset::resolve(kv, "inputs", "a/b", version)
            .await
            .unwrap()
        else {
            panic!("missing retained version");
        };
        let mut plan = Estimate::default();
        let mut remaining = 6;
        // The first chunk can be charged, but the second already has a
        // placement on another tier. No prefix may leak into a later entry.
        let mut other = group.clone();
        other.tier = "other".into();
        plan.report.tier = other.tier.clone();
        let groups = [other];
        let selector = cache::GroupSelector::new(&groups, "other");
        assert_eq!(
            plan.include_version(kv, &bound, &mut remaining, &selector)
                .await
                .unwrap(),
            Some("other_cache_tier")
        );
        assert!(plan.charged.is_empty());
        assert_eq!(plan.report.protected_bytes, 0);
        assert_eq!(plan.report.unique_chunks, 0);
        plan.report.tier = group.tier.clone();
        let groups = [group];
        let selector = cache::GroupSelector::new(&groups, "fast");
        for _ in 0..2 {
            assert_eq!(
                plan.include_version(kv, &bound, &mut remaining, &selector)
                    .await
                    .unwrap(),
                None
            );
        }
        assert_eq!(remaining, 0);
        assert_eq!(plan.report.unique_chunks, 2);
        assert_eq!(plan.report.recorded_bytes, 10);
        assert_eq!(plan.report.additional_bytes, 10);
    }

    async fn check_batched_issues(kv: &MemKv, mut mixed: Manifest, v: &str) {
        mixed.entries.insert(
            0,
            Entry {
                key: "z".into(),
                ..entry(v)
            },
        );
        mixed.entries.push(Entry {
            bucket: "outside".into(),
            ..entry(v)
        });
        for i in 1..=64 {
            mixed.entries.push(entry(&format!("{i:032x}")));
        }
        let report = estimate(kv, &args(), mixed).await.unwrap();
        assert_eq!(report.protected_bytes, 20);
        assert_eq!(report.duplicates, 1);
        assert_eq!(report.unresolved.len(), 68);
        assert_eq!(report.unresolved[0].index, 0);
        assert_eq!(report.unresolved[1].reason, "delete_marker");
        assert_eq!(report.unresolved[3].reason, "denied");
        assert!(
            report
                .unresolved
                .windows(2)
                .all(|p| p[0].index < p[1].index)
        );
    }

    #[test]
    fn mixed_cache_protection_uses_only_active_groups_in_stable_order() {
        let raw = group(cache::CACHE_SCHEME, 1, 0);
        let mut repl = group("replication-v1", 1, 1);
        repl.id = 9;
        let mut sealed = raw.clone();
        sealed.id = 2;
        sealed.state = GroupState::Sealed;
        let mut other = raw.clone();
        other.id = 3;
        other.tier = "other".into();
        let groups = [repl, other, sealed, raw];
        let selector = cache::GroupSelector::new(&groups, "fast");
        let mut plan = Estimate::default();
        let mut expected = 0;
        for index in 0..128 {
            let generation = [5; 16];
            let id = arca_lake_common::chunk_id(&generation, index);
            let target =
                cache::choose_group([&groups[3], &groups[0]].into_iter(), "fast", &id).unwrap();
            assert_eq!(selector.choose(&id).unwrap().id, target.id);
            expected += if target.id == 1 { 17 } else { 34 };
            plan.include(
                vec![dataset::DatasetChunk {
                    generation,
                    index,
                    len: 17,
                    placement: None,
                }],
                &selector,
            )
            .unwrap();
        }
        assert!(expected > 128 * 17 && expected < 128 * 34);
        assert_eq!(plan.report.additional_bytes, expected);
    }

    #[test]
    fn raw_copy_charges_exact_length_and_total_cannot_wrap() {
        let mut plan = Estimate::default();
        plan.report.tier = "fast".into();
        let groups = [group(cache::CACHE_SCHEME, 1, 0)];
        let selector = cache::GroupSelector::new(&groups, "fast");
        let raw = |index| dataset::DatasetChunk {
            generation: [1; 16],
            index,
            len: 13,
            placement: None,
        };
        plan.include(vec![raw(0)], &selector).unwrap();
        assert_eq!(plan.report.additional_bytes, 13);
        plan.report.protected_bytes = u64::MAX - 12;
        assert!(plan.include(vec![raw(1)], &selector).is_err());
    }

    #[test]
    fn overlapping_prefixes_charge_only_new_chunks_and_reject_gaps() {
        let groups = [group(cache::CACHE_SCHEME, 1, 0)];
        let selector = cache::GroupSelector::new(&groups, "fast");
        let mut plan = Estimate::default();
        let chunk = |owner, index| dataset::DatasetChunk {
            generation: [owner; 16],
            index,
            len: index + 1,
            placement: None,
        };
        plan.include(vec![chunk(1, 0), chunk(1, 1), chunk(2, 0)], &selector)
            .unwrap();
        plan.include(
            vec![chunk(2, 0), chunk(1, 0), chunk(1, 1), chunk(1, 2)],
            &selector,
        )
        .unwrap();
        assert_eq!(plan.report.unique_chunks, 4);
        assert_eq!(plan.report.protected_bytes, 7);
        assert!(plan.include(vec![chunk(2, 2)], &selector).is_err());
    }

    #[test]
    fn shared_part_is_charged_once_and_coded_charge_matches_encoding() {
        let mut plan = Estimate::default();
        plan.report.tier = "fast".into();
        let groups = [group("rs-gf8-v1", 2, 1)];
        let selector = cache::GroupSelector::new(&groups, "fast");
        let coder = plan.coders.for_group(&groups[0]).unwrap();
        let (_, shards) =
            arca_lake_tiering::durable::encode_chunk(coder.as_ref(), 2, &[0; 129]).unwrap();
        for _ in 0..2 {
            plan.include(
                vec![dataset::DatasetChunk {
                    generation: [1; 16],
                    index: 0,
                    len: 129,
                    placement: None,
                }],
                &selector,
            )
            .unwrap();
        }
        assert_eq!(plan.report.unique_chunks, 1);
        assert_eq!(
            plan.report.protected_bytes,
            shards.iter().map(|s| s.len() as u64).sum::<u64>()
        );
    }
}
