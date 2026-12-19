//! Read-through cache cases on the in-memory backend.

arca_lake_testkit::cache_suite!(Some(arca_lake_testkit::mem_starter()));

// One cold partial epoch of the T2 stride trace. Each arm starts with a
// fresh cluster. Include preflight and the initial fill in job elapsed time.
#[cfg(feature = "fdb")]
mod trace {
    use arca_lake_metadata::{
        ops::{bucket, dataset},
        records::Versioning,
    };
    use arca_lake_testkit::{ClusterOptions, fdb, random_bytes, s3};

    const SIZE: u64 = 256 << 10;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Workload {
        Joined,
        Follow,
        Audio,
        WarmAudio,
        RepeatAudio,
        PressureAudio,
        ComputeAudio,
        BoundedAudio,
        RecordedAudio,
        RecordedForeground,
        RecordedDrift,
        RecordedStaggered,
        RecordedExtended,
        ForegroundAudio,
        DriftAudio,
    }

    impl Workload {
        fn pressure(self) -> bool {
            self == Self::PressureAudio || self.after_get()
        }

        fn after_get(self) -> bool {
            self == Self::ComputeAudio || self.bounded()
        }

        fn bounded(self) -> bool {
            matches!(
                self,
                Self::BoundedAudio | Self::ForegroundAudio | Self::DriftAudio
            ) || self.recorded()
        }

        fn recorded(self) -> bool {
            matches!(
                self,
                Self::RecordedAudio
                    | Self::RecordedForeground
                    | Self::RecordedDrift
                    | Self::RecordedStaggered
                    | Self::RecordedExtended
            )
        }

        fn drift(self) -> bool {
            matches!(
                self,
                Self::DriftAudio
                    | Self::RecordedDrift
                    | Self::RecordedStaggered
                    | Self::RecordedExtended
            )
        }

        fn depth(self) -> usize {
            if self.after_get() { 1 } else { 2 }
        }
    }

    // Synthetic mono PCM16LE, 16 kHz. Accumulate spectral energy from
    // 0 through 4 kHz in 512-sample Hann windows with 50% overlap.
    fn spectrum(body: &[u8]) -> Vec<f64> {
        const FRAME: usize = 512;
        let samples: Vec<_> = body
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&b| f64::from(i16::from_le_bytes(b)) / 32768.0)
            .collect();
        (0..=FRAME / 4)
            .map(|bin| {
                let weights: Vec<_> = (0..FRAME)
                    .map(|n| {
                        let phase =
                            std::f64::consts::TAU * f64::from(u32::try_from(n).unwrap()) / 512.0;
                        let hann = 0.5 * (1.0 - phase.cos());
                        let (s, c) = (phase * f64::from(u32::try_from(bin).unwrap())).sin_cos();
                        (hann * c, hann * s)
                    })
                    .collect();
                samples
                    .windows(FRAME)
                    .step_by(FRAME / 2)
                    .map(|frame| {
                        let (mut re, mut im) = (0., 0.);
                        for (x, (c, s)) in frame.iter().zip(&weights) {
                            re += x * c;
                            im -= x * s;
                        }
                        re * re + im * im
                    })
                    .sum()
            })
            .collect()
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_audio_pairs() {
        stride_pairs::<33, 24>(Workload::Audio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_long_audio_pairs() {
        stride_pairs::<257, 240>(Workload::Audio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_warm_audio_pairs() {
        stride_pairs::<257, 240>(Workload::WarmAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_repeat_audio_pairs() {
        stride_pairs::<257, 240>(Workload::RepeatAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_pressure_audio_pairs() {
        stride_pairs::<97, 96>(Workload::PressureAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_compute_audio_pairs() {
        stride_pairs::<97, 96>(Workload::ComputeAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_bounded_audio_pairs() {
        stride_pairs::<97, 96>(Workload::BoundedAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_recorded_audio_pairs() {
        stride_pairs::<97, 96>(Workload::RecordedAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_recorded_foreground_audio_pairs() {
        stride_pairs::<97, 96>(Workload::RecordedForeground).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_recorded_drift_audio_pairs() {
        stride_pairs::<97, 96>(Workload::RecordedDrift).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_recorded_staggered_audio_pairs() {
        stride_pairs::<97, 96>(Workload::RecordedStaggered).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_recorded_extended_audio_pairs() {
        stride_pairs::<97, 96>(Workload::RecordedExtended).await;
    }

    fn recorded_orders() -> [Vec<usize>; 2] {
        let path = std::env::var_os("ARCA_READER_ORDERS").expect("set ARCA_READER_ORDERS");
        let mut orders: [Vec<usize>; 2] =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        for order in &mut orders {
            assert_eq!(order.len(), 96);
            let mut seen = [false; 97];
            for &index in order.iter() {
                assert!(!std::mem::replace(&mut seen[index], true));
            }
            // reshuffle requires a full permutation. The dropped item is
            // beyond the known end for both consumption and speculation.
            order.push(seen.iter().position(|&used| !used).unwrap());
        }
        assert_ne!(orders[0], orders[1]);
        orders
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_foreground_audio_pairs() {
        stride_pairs::<97, 96>(Workload::ForegroundAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_drift_audio_pairs() {
        stride_pairs::<97, 96>(Workload::DriftAudio).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_fan_in() {
        fan_in(false).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_multipart_fan_in() {
        fan_in(true).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn staging_admission_burst() {
        use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
        use arca_lake_metadata::kv::measure_transactions;
        use futures::future::join_all;

        assert_ne!(std::env::var("ARCA_FDB_CLUSTER_FILE").unwrap().trim(), "");
        let start = fdb::starter().expect("set ARCA_FDB_TESTS");
        let c = start(ClusterOptions {
            groups: 1,
            cache_nodes: 2,
            cache: Some(pressure_config()),
            ..ClusterOptions::rs(3, 2, 1, SIZE, 0)
        })
        .await;
        s3::create_bucket(&c.backend, "trace").await.unwrap();
        bucket::set_versioning(c.meta.as_ref(), "trace", Versioning::Enabled)
            .await
            .unwrap();
        let inputs = trace_inputs::<97, _>(&c, "burst-").await;
        let bindings: Vec<_> = inputs.iter().map(|x| x.2.as_ref()).collect();
        let pool = StagingPool::new(&c.backend, 4, 97, 97 * SIZE);
        for width in [4, 16, 64, 64, 16, 4] {
            let begin = std::time::Instant::now();
            let results = join_all(
                (0..width).map(|_| measure_transactions(pool.admit(&bindings, StagingMode::Fill))),
            )
            .await;
            let elapsed = begin.elapsed().as_micros();
            let mut attempts = 0;
            let mut refused = 0;
            for (job, stats) in &results {
                if let Err(error) = job {
                    assert_eq!(error.message(), Some("staging job limit reached"));
                    assert_eq!(stats.attempts, 0);
                    refused += 1;
                } else {
                    assert!(stats.attempts >= 97);
                    attempts += stats.attempts;
                }
            }
            assert_eq!(refused, width - 4);
            assert_eq!(pool.pending(), 0);
            assert_eq!(
                pool.usage(),
                StagingUsage {
                    jobs: 4,
                    generations: 97,
                    chunks: 97,
                    bytes: 97 * SIZE
                }
            );
            drop(results);
            assert_eq!(pool.usage(), StagingUsage::default());
            eprintln!(
                "burst width={width} admitted=4 refused={refused} admitted_attempts={attempts} refused_attempts=0 elapsed_us={elapsed}"
            );
        }
        c.shutdown().await;
    }

    async fn partial_inputs<S: arca_lake_metadata::KvStore + 'static>(
        c: &arca_lake_testkit::TestCluster<S>,
    ) -> Vec<(String, bytes::Bytes, Box<dataset::Retained>)> {
        use arca_lake_testkit::suite_cache::two_part_input;
        let mut inputs = Vec::new();
        for i in 0..40_u64 {
            let key = format!("partial-{i}");
            let split = usize::try_from(2 * SIZE - 7).unwrap();
            let bodies = [
                random_bytes(split, 4 * i + 1).into(),
                random_bytes(usize::try_from(SIZE + 11).unwrap(), 4 * i + 3).into(),
            ];
            let (version, body) = two_part_input(c, "trace", &key, bodies).await;
            let before = c.backend.cache_stats().populated;
            let range = s3::get_range(&c.backend, "trace", &key, split as u64 - 1, split as u64)
                .await
                .unwrap();
            assert_eq!(range, body.slice(split - 1..=split));
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while c.backend.cache_stats().populated < before + 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            })
            .await
            .unwrap();
            let manifest = c.manifest("trace", &key).await;
            assert_eq!(manifest.parts.len(), 2);
            for (part, index) in manifest.parts.iter().zip([1, 0]) {
                let copies = arca_lake_metadata::ops::cache::placements_of(
                    c.meta.as_ref(),
                    &part.generation,
                )
                .await
                .unwrap();
                assert_eq!(copies.len(), 1);
                assert_eq!(copies[0].0, index);
            }
            s3::put(
                &c.backend,
                "trace",
                &key,
                bytes::Bytes::from_static(b"replacement"),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            let dataset::Lookup::Object(binding) =
                dataset::resolve(c.meta.as_ref(), "trace", &key, &version)
                    .await
                    .unwrap()
            else {
                panic!("missing old multipart version")
            };
            inputs.push((key, body, binding));
        }
        inputs
    }

    async fn fan_in(multipart: bool) {
        use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
        use futures::future::join_all;
        use std::time::Instant;

        assert_ne!(std::env::var("ARCA_FDB_CLUSTER_FILE").unwrap().trim(), "");
        let start = fdb::starter().expect("set ARCA_FDB_TESTS");
        let (chunks, size, missing) = if multipart {
            (4, 3 * SIZE + 4, SIZE + 11)
        } else {
            (1, SIZE, SIZE)
        };
        let c = start(ClusterOptions {
            groups: 1,
            cache_nodes: 2,
            cache: Some(arca_lake_tiering::cache::CacheTierConfig {
                capacity_bytes: 40 * size,
                ..ClusterOptions::default_cache()
            }),
            ..ClusterOptions::rs(3, 2, 1, SIZE, 0)
        })
        .await;
        s3::create_bucket(&c.backend, "trace").await.unwrap();
        bucket::set_versioning(c.meta.as_ref(), "trace", Versioning::Enabled)
            .await
            .unwrap();
        let inputs = if multipart {
            partial_inputs(&c).await
        } else {
            trace_inputs::<40, _>(&c, "shared-").await
        };
        let pool = StagingPool::new(&c.backend, 16, chunks, size);
        for (index, input) in inputs.iter().enumerate() {
            let round = index / 5;
            let width = 1 << ((index % 5 + round) % 5);
            let mut modes = [if multipart { "partial" } else { "cold" }, "warm", "verify"];
            if round % 2 == 1 {
                modes.swap(1, 2);
            }
            for mode in modes {
                let action = if mode == "verify" {
                    StagingMode::Verify
                } else {
                    StagingMode::Fill
                };
                let bindings = [input.2.as_ref()];
                let readers = join_all((0..width).map(|_| pool.admit(&bindings, action))).await;
                assert_eq!(pool.usage().jobs, width);
                assert_eq!(pool.usage().bytes, size);
                assert_eq!(pool.usage().chunks, chunks);
                let readers: Vec<_> = readers
                    .into_iter()
                    .map(|r| r.unwrap().reader(0, 1, size))
                    .collect();
                let start = Instant::now();
                let samples = join_all(readers.into_iter().map(|mut reader| async move {
                    let step = Box::pin(reader.advance(0, 0));
                    let (step, txns) = arca_lake_metadata::kv::measure_transactions(step).await;
                    assert_eq!(step.unwrap(), Some(0));
                    let elapsed = start.elapsed().as_micros();
                    assert!(reader.acknowledge(0, 1).unwrap());
                    let stats = reader.finish();
                    [
                        elapsed,
                        stats.fill_wait.as_micros(),
                        stats.acknowledged_bytes,
                        u128::from(txns.attempts),
                        u128::from(txns.conflicts),
                        u128::from(txns.unknown_retries),
                    ]
                }))
                .await;
                let inserted: u128 = samples.iter().map(|s| s[2]).sum();
                assert_eq!(
                    inserted,
                    if matches!(mode, "cold" | "partial") {
                        u128::from(missing)
                    } else {
                        0
                    }
                );
                assert_eq!(pool.usage(), StagingUsage::default());
                eprintln!("fanin round={round} width={width} mode={mode} samples={samples:?}");
            }
            let hits = c.backend.cache_stats().hits;
            read_input(&c, input).await;
            assert_eq!(c.backend.cache_stats().hits, hits + chunks as u64);
        }
        assert_eq!(
            arca_lake_metadata::ops::cache::usage(c.meta.as_ref(), arca_lake_testkit::CACHE_TIER)
                .await
                .unwrap(),
            40 * size
        );
        c.shutdown().await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_resident_audio_pairs() {
        use arca_lake_metadata::ops::cache;
        use arca_lake_testkit::CACHE_TIER;
        assert_ne!(std::env::var("ARCA_FDB_CLUSTER_FILE").unwrap().trim(), "");
        let start = fdb::starter().expect("set ARCA_FDB_TESTS");
        let mut reference = None;
        for pair in 1..=4 {
            let c = start(ClusterOptions {
                groups: 1,
                cache_nodes: 2,
                cache: Some(pressure_config()),
                ..ClusterOptions::rs(3, 2, 1, SIZE, 0)
            })
            .await;
            s3::create_bucket(&c.backend, "trace").await.unwrap();
            let store = c.meta.as_ref();
            bucket::set_versioning(store, "trace", Versioning::Enabled)
                .await
                .unwrap();
            for position in 1..=2 {
                let inputs = trace_inputs::<97, _>(&c, &format!("{position}-")).await;
                assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 0);
                let before = c.backend.cache_stats();
                eprintln!("drift arm={pair} position={position}");
                for epoch in 1..=2 {
                    let reader = Box::pin(run_arm::<97, 96, _>(
                        &c,
                        &inputs,
                        pair,
                        false,
                        Workload::DriftAudio,
                        epoch,
                        None,
                    ));
                    let features =
                        Box::pin(with_foreground(&c, pair, false, epoch, position, 0, reader))
                            .await;
                    if let Some(expected) = &reference {
                        assert_eq!(&features, expected);
                    } else {
                        reference = Some(features);
                    }
                }
                // Every hit or completed population accounts for one request.
                // Do not let an outstanding fill repopulate the next window.
                let after = c.backend.cache_stats();
                let populated = after.populated - before.populated;
                assert_eq!(populated + (after.hits - before.hits), 192);
                let map = c.backend.map();
                let addr = |id| map.node_addr(id).map(str::to_string);
                let cfg = arca_lake_tiering::cache::CacheTierConfig {
                    high_watermark: 0.0,
                    low_watermark: 0.0,
                    ..pressure_config()
                };
                let reset = arca_lake_tiering::cache::evict_tier(
                    store,
                    &c.clients,
                    &cfg,
                    &map.groups,
                    &addr,
                )
                .await
                .unwrap();
                assert!(!reset.fenced && !reset.stopped && !reset.over_watermark);
                assert_eq!(reset.delete_failures, 0);
                let remaining = cache::usage(store, CACHE_TIER).await.unwrap();
                assert_eq!(remaining, 0);
                eprintln!(
                    "reset arm={pair} position={position} populated={populated} evicted={} remaining={remaining}",
                    reset.evicted
                );
            }
            c.shutdown().await;
        }
    }

    // Each independent stream is paced against absolute deadlines. Include
    // queueing behind a late request in the measured latency; never skip slots.
    async fn with_foreground<S: arca_lake_metadata::KvStore + 'static, T>(
        c: &arca_lake_testkit::TestCluster<S>,
        pair: usize,
        ahead: bool,
        epoch: usize,
        position: usize,
        get_offset_us: u64,
        reader: impl Future<Output = T>,
    ) -> T {
        use tokio::time::{Duration, Instant, sleep_until};
        let fg = c.uncached_backend().await.unwrap();
        let data = bytes::Bytes::from(random_bytes(65536, 12345));
        let opts = s3::PutOptions::default();
        let bucket = format!("load-{position}-{epoch}");
        s3::create_bucket(&fg, &bucket).await.unwrap();
        s3::put(&fg, &bucket, "source", data.clone(), &opts)
            .await
            .unwrap();
        let writes: Vec<_> = (0..120_u64)
            .map(|i| {
                (
                    format!("output-{i}"),
                    bytes::Bytes::from(random_bytes(65536, 2 * i + 1)),
                )
            })
            .collect();
        // The foreground backend has exactly one serial PUT stream. Snapshot
        // deltas therefore belong to individual requests, excluding setup.
        let initial = fg.put_stats();
        let unix_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros();
        let start = Instant::now();
        let stream =
            async |put: bool| {
                let mut samples = Vec::with_capacity(writes.len());
                let mut lags = Vec::with_capacity(writes.len());
                let mut phases = Vec::with_capacity(writes.len());
                let mut txns = Vec::with_capacity(writes.len());
                let mut previous = initial;
                for (i, (key, body)) in writes.iter().enumerate() {
                    let offset = if put { 0 } else { get_offset_us };
                    let due = start + Duration::from_micros(25_000 * i as u64 + offset);
                    sleep_until(due).await;
                    lags.push(due.elapsed().as_micros());
                    if put {
                        let (result, stats) = arca_lake_metadata::kv::measure_transactions(
                            s3::put(&fg, &bucket, key, body.clone(), &opts),
                        )
                        .await;
                        result.unwrap();
                        txns.push([
                            stats.attempts,
                            stats.conflicts,
                            stats.unknown_retries,
                            stats.exhausted,
                        ]);
                    } else {
                        assert_eq!(s3::get(&fg, &bucket, "source").await.unwrap().0, data);
                    }
                    samples.push(due.elapsed().as_micros());
                    if put {
                        let current = fg.put_stats();
                        assert_eq!(current.total.count - previous.total.count, 1);
                        assert_eq!(current.begin_put.count - previous.begin_put.count, 1);
                        phases.push([
                            (current.total.sum_ns - previous.total.sum_ns) / 1000,
                            (current.shard_write.sum_ns - previous.shard_write.sum_ns) / 1000,
                            (current.append.sum_ns - previous.append.sum_ns) / 1000,
                            (current.commit.sum_ns - previous.commit.sum_ns) / 1000,
                            (current.begin_put.sum_ns - previous.begin_put.sum_ns) / 1000,
                        ]);
                        previous = current;
                    }
                }
                (start.elapsed(), lags, samples, phases, txns)
            };
        let ((result, elapsed), gets, puts) = tokio::join!(
            async { (reader.await, start.elapsed()) },
            stream(false),
            stream(true)
        );
        eprintln!(
            "window arm={pair} position={position} epoch={epoch} unix_us={unix_us} put_us={} get_offset_us={get_offset_us}",
            puts.0.as_micros()
        );
        // Keep both streams, including the slow one, when the overlap
        // check fails. The summary tool rejects failed runs.
        let get_done = gets.0;
        let put_done = puts.0;
        for (op, (_, lags, samples, phases, txns)) in [("get", gets), ("put", puts)] {
            let lag = lags.iter().max().unwrap();
            eprintln!(
                "foreground arm={pair} ahead={ahead} epoch={epoch} op={op} max_lag_us={lag} samples_us={samples:?} lag_us={lags:?} phases_us={phases:?} txns={txns:?}"
            );
        }
        assert!(
            get_done <= elapsed && put_done <= elapsed,
            "foreground outlasted reader: reader={elapsed:?} get={get_done:?} put={put_done:?}"
        );
        for (key, body) in writes {
            assert_eq!(s3::get(&fg, &bucket, &key).await.unwrap().0, body);
        }
        fg.shutdown().await;
        result
    }

    fn pressure_config() -> arca_lake_tiering::cache::CacheTierConfig {
        arca_lake_tiering::cache::CacheTierConfig {
            capacity_bytes: 32 * SIZE,
            high_watermark: 0.625,
            low_watermark: 0.375,
            ..ClusterOptions::default_cache()
        }
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_stride_pairs() {
        stride_pairs::<33, 24>(Workload::Joined).await;
    }

    #[tokio::test]
    #[ignore = "clears the arca-lake keyspace; requires dedicated FoundationDB"]
    async fn reader_follow_pairs() {
        stride_pairs::<33, 24>(Workload::Follow).await;
    }

    async fn stride_pairs<const N: usize, const READS: usize>(workload: Workload) {
        const { assert!(READS > 0 && READS < N && !N.is_multiple_of(17)) };
        let orders = workload.recorded().then(recorded_orders);
        if let Some(orders) = &orders {
            eprintln!("recorded orders={orders:?}");
        }
        assert_ne!(std::env::var("ARCA_FDB_CLUSTER_FILE").unwrap().trim(), "");
        let start = fdb::starter().expect("set ARCA_FDB_TESTS");
        let mut references = [None, None];
        for pair in 1..=4 {
            for (position, candidate) in [pair % 2 == 0, pair % 2 != 0].into_iter().enumerate() {
                let ahead = candidate && !workload.drift();
                if workload.drift() {
                    eprintln!("drift arm={pair} position={}", position + 1);
                }
                let c = start(ClusterOptions {
                    groups: 1,
                    cache_nodes: 2,
                    cache: Some(if workload.pressure() {
                        pressure_config()
                    } else {
                        arca_lake_tiering::cache::CacheTierConfig {
                            capacity_bytes: N as u64 * SIZE,
                            ..ClusterOptions::default_cache()
                        }
                    }),
                    ..ClusterOptions::rs(3, 2, 1, SIZE, 0)
                })
                .await;
                s3::create_bucket(&c.backend, "trace").await.unwrap();
                let store = c.meta.as_ref();
                bucket::set_versioning(store, "trace", Versioning::Enabled)
                    .await
                    .unwrap();
                let inputs = trace_inputs::<N, _>(&c, "").await;
                let epochs = match workload {
                    Workload::RepeatAudio => 3,
                    Workload::RecordedExtended => 8,
                    _ if workload.pressure() => 2,
                    _ => 1,
                };
                for epoch in 1..=epochs {
                    let order_index = (epoch - 1) % 2;
                    let reader = Box::pin(run_arm::<N, READS, _>(
                        &c,
                        &inputs,
                        pair,
                        ahead,
                        workload,
                        epoch,
                        orders.as_ref().map(|o| o[order_index].as_slice()),
                    ));
                    let features = if workload.drift()
                        || matches!(
                            workload,
                            Workload::ForegroundAudio | Workload::RecordedForeground
                        ) {
                        let slot = if orders.is_some() { position + 1 } else { 0 };
                        let offset = if workload == Workload::RecordedStaggered {
                            12_500
                        } else {
                            0
                        };
                        Box::pin(with_foreground(
                            &c, pair, ahead, epoch, slot, offset, reader,
                        ))
                        .await
                    } else {
                        reader.await
                    };
                    let reference = &mut references[if orders.is_some() { order_index } else { 0 }];
                    if let Some(expected) = reference {
                        assert_eq!(&features, expected);
                    } else {
                        *reference = Some(features);
                    }
                }
                c.shutdown().await;
            }
        }
    }

    async fn trace_inputs<const N: usize, S: arca_lake_metadata::KvStore + 'static>(
        c: &arca_lake_testkit::TestCluster<S>,
        prefix: &str,
    ) -> Vec<(String, bytes::Bytes, Box<dataset::Retained>)> {
        let store = c.meta.as_ref();
        let mut inputs = Vec::new();
        for i in 0..N {
            let key = format!("{prefix}{i}");
            let data = bytes::Bytes::from(random_bytes(
                usize::try_from(SIZE).unwrap(),
                // Keep historical short fixtures. random_bytes sets
                // the low bit, so use distinct odd seeds for long runs.
                if N == 33 {
                    i as u64 + 1
                } else {
                    2 * i as u64 + 1
                },
            ));
            s3::put(
                &c.backend,
                "trace",
                &key,
                data.clone(),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            let version = c.manifest("trace", &key).await.pointer.version_id;
            let dataset::Lookup::Object(binding) = dataset::resolve(store, "trace", &key, &version)
                .await
                .unwrap()
            else {
                panic!("missing input")
            };
            inputs.push((key, data, binding));
        }
        inputs
    }

    async fn read_input<S: arca_lake_metadata::KvStore + 'static>(
        c: &arca_lake_testkit::TestCluster<S>,
        (key, data, binding): &(String, bytes::Bytes, Box<dataset::Retained>),
    ) -> (u128, bytes::Bytes) {
        use s3s::{S3, dto::GetObjectInput};
        let now = std::time::Instant::now();
        let out = c
            .backend
            .get_object(s3::request(GetObjectInput {
                bucket: "trace".into(),
                key: key.clone(),
                version_id: Some(binding.version().version_id.clone()),
                ..Default::default()
            }))
            .await
            .unwrap()
            .output;
        let actual = s3::collect(out.body).await.unwrap();
        let elapsed = now.elapsed().as_micros();
        assert_eq!(&actual, data);
        (elapsed, actual)
    }

    async fn prewarm<S: arca_lake_metadata::KvStore + 'static>(
        pool: &arca_lake_gateway::cluster::StagingPool<'_, S>,
        bindings: &[&dataset::Retained],
        order: &[usize],
    ) -> (u128, u64) {
        let selected: Vec<_> = order.iter().map(|&i| bindings[i]).collect();
        let start = std::time::Instant::now();
        let mut batch = pool
            .admit(&selected, arca_lake_gateway::cluster::StagingMode::Fill)
            .await
            .unwrap();
        let admit_us = start.elapsed().as_micros();
        while batch.advance().await.unwrap() {}
        let progress = batch.progress();
        assert_eq!(progress.checked, order.len());
        assert_eq!(progress.inserted_bytes, order.len() as u64 * SIZE);
        (admit_us, progress.inserted_bytes)
    }

    #[derive(Default)]
    struct Consumption {
        waits: Vec<u128>,
        features: Vec<Vec<f64>>,
        compute_us: u128,
        eviction_us: u128,
        evicted: usize,
        peak: u64,
    }

    impl Consumption {
        fn report_pressure(&self, pair: usize, ahead: bool, epoch: usize, rejected: u64) {
            assert!(self.evicted > 0);
            eprintln!(
                "pressure arm={pair} ahead={ahead} epoch={epoch} evicted={} eviction_us={} peak_sample={} rejected={rejected}",
                self.evicted, self.eviction_us, self.peak
            );
        }

        async fn consume<S: arca_lake_metadata::KvStore + 'static>(
            &mut self,
            c: &arca_lake_testkit::TestCluster<S>,
            input: &(String, bytes::Bytes, Box<dataset::Retained>),
            workload: Workload,
            sender: &tokio::sync::watch::Sender<usize>,
        ) {
            let (wait, body) = read_input(c, input).await;
            self.waits.push(wait);
            if workload.after_get() {
                // Body ownership has passed to the consumer. Release one
                // slot before CPU work, not at the next foreground GET.
                // An exited follower must not interrupt foreground reads.
                // The join above the consumer still reports staging errors.
                let _ = sender.send(self.waits.len());
            }
            if workload == Workload::Follow {
                let _ = sender.send(self.waits.len());
                return;
            }
            let now = std::time::Instant::now();
            let bins = tokio::task::spawn_blocking(move || spectrum(&body))
                .await
                .unwrap();
            self.compute_us += now.elapsed().as_micros();
            assert!(bins.iter().all(|x| x.is_finite() && *x > 0.0));
            self.features.push(bins);
            if workload.pressure() && self.waits.len().is_multiple_of(8) {
                let now = std::time::Instant::now();
                let map = c.backend.map();
                let addr = |id| map.node_addr(id).map(str::to_string);
                let cfg = pressure_config();
                let report = arca_lake_tiering::cache::evict_tier(
                    c.meta.as_ref(),
                    &c.clients,
                    &cfg,
                    &map.groups,
                    &addr,
                )
                .await
                .unwrap();
                self.eviction_us += now.elapsed().as_micros();
                assert!(
                    !report.fenced && !report.stopped && !report.over_watermark,
                    "eviction after read {} (low={}, high={}): {report:?}",
                    self.waits.len(),
                    cfg.low_bytes(),
                    cfg.high_bytes()
                );
                assert_eq!(report.delete_failures, 0, "{report:?}");
                assert!(
                    report.usage_before <= cfg.capacity_bytes,
                    "capacity after read {} (previous peak={}, evicted={}, limit={}): {report:?}; cache={:?}",
                    self.waits.len(),
                    self.peak,
                    self.evicted,
                    cfg.capacity_bytes,
                    c.backend.cache_stats()
                );
                self.evicted += report.evicted;
                self.peak = self.peak.max(report.usage_before);
            }
            if !workload.after_get() {
                let _ = sender.send(self.waits.len());
            }
        }
    }

    async fn run_arm<
        const N: usize,
        const READS: usize,
        S: arca_lake_metadata::KvStore + 'static,
    >(
        c: &arca_lake_testkit::TestCluster<S>,
        inputs: &[(String, bytes::Bytes, Box<dataset::Retained>)],
        pair: usize,
        ahead: bool,
        workload: Workload,
        epoch: usize,
        recorded: Option<&[usize]>,
    ) -> Vec<Vec<f64>> {
        use arca_lake_gateway::cluster::{StagingMode, StagingPool, StagingUsage};
        use std::time::Instant;
        let follow = workload != Workload::Joined;
        let order: Vec<_> =
            recorded.map_or_else(|| (0..N).map(|i| i * 17 % N).collect(), <[usize]>::to_vec);
        let bindings: Vec<_> = inputs.iter().map(|x| x.2.as_ref()).collect();
        let pool = StagingPool::new(&c.backend, 1, N, N as u64 * SIZE);
        let before = c.backend.cache_stats();
        let begin = Instant::now();
        let (mut admit_us, mut staged) = (0, 0);
        let warm = matches!(workload, Workload::WarmAudio | Workload::RepeatAudio);
        let mut window = if warm && ahead && epoch == 1 {
            (admit_us, staged) = prewarm(&pool, &bindings, &order[..READS]).await;
            None
        } else if ahead && !warm {
            let batch = pool.admit(&bindings, StagingMode::Fill).await.unwrap();
            admit_us = begin.elapsed().as_micros();
            let depth = workload.depth();
            let mut reader = batch.reader(0, depth, depth as u64 * SIZE);
            assert!(reader.reshuffle(1, &order).unwrap());
            if !workload.bounded() {
                assert_eq!(reader.advance(1, 0).await.unwrap(), Some(order[0]));
            }
            Some(reader)
        } else {
            None
        };
        let setup = if ahead && (epoch == 1 || !warm) {
            begin.elapsed()
        } else {
            std::time::Duration::ZERO
        };
        let mut consumption = Consumption::default();
        let stats = if follow {
            let (sender, prefixes) = tokio::sync::watch::channel(0);
            let consumer = async {
                for &i in order.iter().take(READS) {
                    consumption.consume(c, &inputs[i], workload, &sender).await;
                }
                drop(sender);
            };
            if let Some(reader) = window {
                if workload.bounded() {
                    let ((), result) =
                        tokio::join!(consumer, reader.follow_after_first(prefixes, READS));
                    result.unwrap()
                } else {
                    let ((), result) = tokio::join!(consumer, reader.follow(prefixes));
                    result.unwrap()
                }
            } else {
                consumer.await;
                arca_lake_gateway::cluster::ReaderStats::default()
            }
        } else {
            for pos in 0..READS {
                let hint = async {
                    if let Some(r) = &mut window {
                        assert_eq!(r.advance(1, pos).await.unwrap(), Some(order[pos + 1]));
                    }
                };
                let ((elapsed, _), ()) = tokio::join!(read_input(c, &inputs[order[pos]]), hint);
                consumption.waits.push(elapsed);
            }
            window
                .map(|mut r| {
                    assert!(r.acknowledge(1, READS).unwrap());
                    r.finish()
                })
                .unwrap_or_default()
        };
        let elapsed = begin.elapsed();
        let after = c.backend.cache_stats();
        let hits = after.hits - before.hits;
        if workload.pressure() {
            let rejected = after.admission_rejected_capacity - before.admission_rejected_capacity;
            consumption.report_pressure(pair, ahead, epoch, rejected);
        }
        let Consumption {
            mut waits,
            features,
            compute_us,
            ..
        } = consumption;
        assert_eq!(pool.usage(), StagingUsage::default());
        check_stats::<READS>(workload, ahead, epoch, hits, stats);
        waits.sort_unstable();
        eprintln!(
            "pair={pair} ahead={ahead} setup_us={} get_sum_us={} get_p95_us={} job_us={} hits={hits} abandoned={} acknowledged={} follow={} compute_us={compute_us} admit_us={admit_us} entries={N} reads={READS} staged={staged} epoch={epoch}",
            setup.as_micros(),
            waits.iter().sum::<u128>(),
            waits[(READS * 95).div_ceil(100) - 1],
            elapsed.as_micros(),
            stats.abandoned_bytes,
            stats.acknowledged_bytes,
            follow && !warm
        );
        features
    }

    fn check_stats<const READS: usize>(
        workload: Workload,
        ahead: bool,
        epoch: usize,
        hits: u64,
        stats: arca_lake_gateway::cluster::ReaderStats,
    ) {
        assert_eq!(stats.pending_bytes, 0);
        if epoch > 1 && !ahead {
            assert!(hits <= READS as u64);
            assert_eq!(stats, arca_lake_gateway::cluster::ReaderStats::default());
        } else if !ahead || matches!(workload, Workload::WarmAudio | Workload::RepeatAudio) {
            assert_eq!(hits, if ahead { READS as u64 } else { 0 });
            assert_eq!(stats, arca_lake_gateway::cluster::ReaderStats::default());
        } else if workload.bounded() {
            assert!(hits <= READS as u64);
            assert_eq!(stats.abandoned_bytes, 0);
            assert!(stats.acknowledged_bytes <= u128::from(SIZE) * (READS - 1) as u128);
        } else if workload == Workload::Joined {
            assert_eq!(hits, READS as u64);
            assert_eq!(stats.abandoned_bytes, u128::from(SIZE));
            assert_eq!(stats.acknowledged_bytes, u128::from(SIZE) * READS as u128);
        } else {
            assert!((1..=READS as u64).contains(&hits));
            assert!(
                (u128::from(SIZE)..=u128::from(SIZE) * READS as u128)
                    .contains(&stats.acknowledged_bytes)
            );
            assert!(stats.abandoned_bytes <= u128::from(SIZE));
        }
    }
}

mod staging {
    use std::sync::{Arc, Mutex};

    use arca_lake_gateway::cluster::{StagingBatch, StagingFailure, StagingMode};
    use arca_lake_metadata::kv::{Key, KeyRange, Limits, Value};
    use arca_lake_metadata::mem::MemKv;
    use arca_lake_metadata::ops::{bucket, cache, dataset};
    use arca_lake_metadata::records::{GenId, Versioning};
    use arca_lake_metadata::{KvError, KvStore, Txn, keys};
    use arca_lake_testkit::{ClusterOptions, TestCluster, s3};

    type Resume = tokio::sync::oneshot::Sender<()>;
    type InsertBarrier = tokio::sync::oneshot::Sender<Resume>;

    // Interpose after the verifier's placement lookup commits, leaving
    // physical bytes readable until after the verifier has returned.
    #[derive(Clone, Default)]
    struct Evict {
        store: Arc<MemKv>,
        armed: Arc<Mutex<Option<GenId>>>,
        watch_range: Arc<Mutex<bool>>,
        pause: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        before_insert: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        before_commit: Arc<Mutex<Option<InsertBarrier>>>,
        after_insert: Arc<Mutex<Option<InsertBarrier>>>,
        before_begin: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        after_scan: Arc<Mutex<Option<InsertBarrier>>>,
        binding_read: Arc<Mutex<Option<Resume>>>,
    }

    struct EvictTx {
        tx: <MemKv as KvStore>::Tx,
        hook: Evict,
        observed: Option<GenId>,
        binding_read: Option<Resume>,
        inserting: bool,
    }

    impl KvStore for Evict {
        type Tx = EvictTx;

        async fn begin(&self) -> Result<EvictTx, KvError> {
            let pause = self.before_begin.lock().unwrap().take();
            if let Some(signal) = pause {
                signal.send(()).unwrap();
                std::future::pending::<()>().await;
            }
            Ok(EvictTx {
                tx: self.store.begin().await?,
                hook: self.clone(),
                observed: None,
                binding_read: None,
                inserting: false,
            })
        }

        fn limits(&self) -> Limits {
            self.store.limits()
        }
    }

    impl Txn for EvictTx {
        // Do not introduce read conflicts through the trait defaults:
        // only staging's explicit counter read should fence publication.
        async fn get_snapshot(&mut self, key: &[u8]) -> Result<Option<Value>, KvError> {
            self.tx.get_snapshot(key).await
        }

        async fn atomic_add(&mut self, key: &[u8], delta: i64) -> Result<(), KvError> {
            self.tx.atomic_add(key, delta).await
        }

        async fn get(&mut self, key: &[u8]) -> Result<Option<Value>, KvError> {
            let value = self.tx.get(key).await?;
            if key == keys::bucket_by_name("cache") {
                self.binding_read = self.hook.binding_read.lock().unwrap().take();
            }
            if let Some(g) = *self.hook.armed.lock().unwrap()
                && key == keys::cache_placement(&g, 0)
                && value.is_some()
            {
                self.observed = Some(g);
            }
            Ok(value)
        }

        async fn get_range(
            &mut self,
            range: &KeyRange,
            limit: usize,
            reverse: bool,
        ) -> Result<Vec<(Key, Value)>, KvError> {
            let rows = self.tx.get_range(range, limit, reverse).await?;
            if *self.hook.watch_range.lock().unwrap()
                && let Some(g) = *self.hook.armed.lock().unwrap()
                && rows
                    .first()
                    .is_some_and(|(k, _)| *k == keys::cache_placement(&g, 0))
            {
                self.observed = Some(g);
            }
            Ok(rows)
        }

        fn set(&mut self, key: &[u8], value: &[u8]) {
            if let Some(g) = *self.hook.armed.lock().unwrap()
                && key == keys::cache_placement(&g, 0)
            {
                self.inserting = true;
            }
            self.tx.set(key, value);
        }

        fn clear(&mut self, key: &[u8]) {
            self.tx.clear(key);
        }

        fn clear_range(&mut self, range: &KeyRange) {
            self.tx.clear_range(range);
        }

        async fn commit(self) -> Result<u64, KvError> {
            if self.inserting {
                let step = self.hook.before_commit.lock().unwrap().take();
                if let Some(signal) = step {
                    self.hook.armed.lock().unwrap().take();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    signal.send(resume).unwrap();
                    wait.await.unwrap();
                }
                let pause = self.hook.before_insert.lock().unwrap().take();
                if let Some(signal) = pause {
                    self.hook.armed.lock().unwrap().take();
                    signal.send(()).unwrap();
                    std::future::pending::<()>().await;
                }
            }
            let version = self.tx.commit().await?;
            let step = self.hook.after_scan.lock().unwrap().take();
            if let Some(signal) = step {
                let (resume, wait) = tokio::sync::oneshot::channel();
                signal.send(resume).unwrap();
                wait.await.unwrap();
            }
            if let Some(signal) = self.binding_read {
                signal.send(()).unwrap();
            }
            if self.inserting {
                let step = self.hook.after_insert.lock().unwrap().take();
                if let Some(signal) = step {
                    self.hook.armed.lock().unwrap().take();
                    let (resume, wait) = tokio::sync::oneshot::channel();
                    signal.send(resume).unwrap();
                    wait.await.unwrap();
                }
            }
            if let Some(g) = self.observed {
                assert_eq!(self.hook.armed.lock().unwrap().take(), Some(g));
                let pause = self.hook.pause.lock().unwrap().take();
                if let Some(signal) = pause {
                    signal.send(()).unwrap();
                    std::future::pending::<()>().await;
                }
                cache::remove(self.hook.store.as_ref(), &g, 0)
                    .await
                    .unwrap()
                    .unwrap();
            }
            Ok(version)
        }
    }

    async fn fixture() -> TestCluster<Evict> {
        with_capacity(0).await
    }

    async fn with_capacity(capacity_bytes: u64) -> TestCluster<Evict> {
        let c = TestCluster::start_with(
            Arc::new(Evict::default()),
            ClusterOptions {
                groups: 1,
                cache_nodes: 2,
                cache: Some(arca_lake_tiering::cache::CacheTierConfig {
                    capacity_bytes,
                    ..ClusterOptions::default_cache()
                }),
                ..ClusterOptions::rs(3, 2, 1, 256 << 10, 0)
            },
        )
        .await;
        let store = c.meta.as_ref();
        s3::create_bucket(&c.backend, "cache").await.unwrap();
        bucket::set_versioning(store, "cache", Versioning::Enabled)
            .await
            .unwrap();
        s3::put(
            &c.backend,
            "cache",
            "input",
            bytes::Bytes::from_static(b"abc"),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        c
    }

    #[tokio::test]
    async fn cancelled_preflight_returns_only_its_job_slot() {
        use arca_lake_gateway::cluster::{StagingPool, StagingUsage};
        let c = fixture().await;
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(c.meta.as_ref(), "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let inputs = [binding.as_ref()];
        let pool = StagingPool::new(&c.backend, 2, 1, 3);
        let first = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
        let usage = pool.usage();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *c.meta.before_begin.lock().unwrap() = Some(tx);
        let mut pending = Box::pin(pool.admit(&inputs, StagingMode::Verify));
        tokio::select! {
            _ = &mut pending => panic!("expected paused preflight"),
            signal = rx => signal.unwrap(),
        }
        assert_eq!(pool.pending(), 1);
        assert_eq!(pool.usage(), usage);
        assert!(pool.admit(&inputs, StagingMode::Fill).await.is_err());
        drop(pending);
        assert_eq!(pool.pending(), 0);
        assert!(pool.admit(&[], StagingMode::Fill).await.is_err());
        assert_eq!(pool.pending(), 0);
        let next = pool.admit(&inputs, StagingMode::Fill).await.unwrap();
        assert_eq!(pool.usage(), StagingUsage { jobs: 2, ..usage });
        drop((first, next));
        assert_eq!(pool.usage(), StagingUsage::default());
        c.shutdown().await;
    }

    #[tokio::test]
    async fn closing_reader_interrupts_pending_verification() {
        use arca_lake_gateway::cluster::{ReaderStats, StagingPool, StagingUsage};
        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let pool = StagingPool::new(&c.backend, 1, 1, 3);
        let batch = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.pause.lock().unwrap() = Some(tx);
        *store.armed.lock().unwrap() = Some(pointer.generation);
        let (sender, prefixes) = tokio::sync::watch::channel(0);
        let consumer = async move {
            rx.await.unwrap();
            sender.send(1).unwrap();
            drop(sender);
        };
        let ((), result) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(consumer, batch.reader(0, 1, 3).follow(prefixes))
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap(), ReaderStats::default());
        assert_eq!(pool.usage(), StagingUsage::default());
        assert_eq!(
            cache::usage(store, arca_lake_testkit::CACHE_TIER)
                .await
                .unwrap(),
            3
        );
        c.shutdown().await;
    }

    #[tokio::test]
    async fn pooled_fill_refreshes_after_peer_cancelled_between_scan_and_lock() {
        use arca_lake_gateway::cluster::StagingPool;
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::{Duration, timeout};

        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input");
        };
        let pool = StagingPool::new(&c.backend, 2, 1, 3);
        let mut first = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let mut peer = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let (scanned, paused) = tokio::sync::oneshot::channel();
        *store.after_scan.lock().unwrap() = Some(scanned);
        let mut cold = Box::pin(first.advance());
        let resume = tokio::select! {
            result = &mut cold => panic!("expected stalled scan: {result:?}"),
            signal = paused => signal.unwrap(),
        };
        // The peer publishes but never receives the commit response. It
        // releases the writer lock without publishing a completion signal.
        let (inserted, committed) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(pointer.generation);
        *store.after_insert.lock().unwrap() = Some(inserted);
        tokio::select! {
            result = peer.advance() => panic!("expected paused insert: {result:?}"),
            signal = timeout(Duration::from_secs(5), committed) => drop(signal.unwrap().unwrap()),
        }
        assert_eq!(peer.progress().checked, 0);
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = reads.clone();
        c.backend
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                assert_ne!(ctx.rpc, Rpc::PutShard);
                if ctx.rpc == Rpc::GetShard {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                FaultAction::None
            })));
        resume.send(()).unwrap();
        assert!(
            timeout(Duration::from_secs(5), cold)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(first.progress().inserted_bytes, 0);
        assert_eq!(reads.load(Ordering::Relaxed), 1, "cache read-back only");
        c.backend.node_clients().set_fault_hook(None);
        drop((first, peer));
        c.shutdown().await;
    }

    #[tokio::test]
    async fn queued_fill_can_stop_before_owner_commits_then_retry() {
        use arca_lake_gateway::cluster::{StagingPool, StagingUsage};
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::time::{Duration, timeout};

        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input");
        };
        let pool = StagingPool::new(&c.backend, 2, 1, 3);
        let mut owner = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let mut peer = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let usage = pool.usage();
        let (signal, paused) = tokio::sync::oneshot::channel();
        *store.before_commit.lock().unwrap() = Some(signal);
        *store.armed.lock().unwrap() = Some(pointer.generation);
        let mut filling = Box::pin(owner.advance());
        let resume = tokio::select! {
            result = &mut filling => panic!("expected pending commit: {result:?}"),
            signal = paused => signal.unwrap(),
        };
        let stop = AtomicBool::new(false);
        let (signal, reached) = tokio::sync::oneshot::channel();
        *store.binding_read.lock().unwrap() = Some(signal);
        let mut waiting = Box::pin(peer.advance_interruptible(|| stop.load(Ordering::Relaxed)));
        tokio::select! {
            result = &mut waiting => panic!("expected queued writer: {result:?}"),
            signal = reached => signal.unwrap(),
        }
        stop.store(true, Ordering::Relaxed);
        let err = timeout(Duration::from_secs(2), waiting)
            .await
            .expect("stop must not depend on owner progress")
            .unwrap_err();
        assert_eq!(err.code().as_str(), "OperationAborted");
        assert_eq!(peer.progress().checked, 0);
        assert_eq!(pool.usage(), usage);
        resume.send(()).unwrap();
        assert!(filling.await.unwrap());
        assert_eq!(owner.progress().inserted_bytes, 3);
        assert!(peer.advance().await.unwrap());
        assert_eq!(peer.progress().bytes, 3);
        assert_eq!(peer.progress().inserted_bytes, 0);
        drop((owner, peer));
        assert_eq!(pool.usage(), StagingUsage::default());
        c.shutdown().await;
    }

    #[tokio::test]
    async fn shared_reader_wakes_after_interrupted_batch_fill() {
        check_shared_interruption(true).await;
    }

    #[tokio::test]
    async fn warm_reader_bypasses_paused_verification() {
        check_shared_interruption(false).await;
    }

    async fn check_shared_interruption(before_insert: bool) {
        use arca_lake_gateway::cluster::{StagingPool, StagingUsage};
        use tokio::time::{Duration, timeout};

        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input");
        };
        let pool = StagingPool::new(&c.backend, 3, 1, 3);
        let mut owner = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let mut reader = pool
            .admit(&[&binding], StagingMode::Fill)
            .await
            .unwrap()
            .reader(1, 1, 3);
        let mut verify = pool.admit(&[&binding], StagingMode::Verify).await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        if before_insert {
            *store.before_insert.lock().unwrap() = Some(tx);
        } else {
            *store.pause.lock().unwrap() = Some(tx);
        }
        *store.armed.lock().unwrap() = Some(pointer.generation);
        let mut filling = Box::pin(owner.advance());
        tokio::select! {
            result = &mut filling => panic!("expected paused fill, got {result:?}"),
            signal = rx => signal.unwrap(),
        }
        let mut paused = Some(filling);
        let mut waiting = Box::pin(reader.advance(1, 0));
        if before_insert {
            // The reader reaches the writer lock in the same poll as
            // its binding commit. Do not use the verifier's transaction
            // count to give the reader a head start.
            let (signal, reached) = tokio::sync::oneshot::channel();
            *store.binding_read.lock().unwrap() = Some(signal);
            tokio::select! {
                result = &mut waiting => panic!("second fill bypassed owner: {result:?}"),
                result = timeout(Duration::from_secs(5), reached) => result.unwrap().unwrap(),
            }
            tokio::select! {
                biased;
                result = &mut waiting => panic!("second fill bypassed owner: {result:?}"),
                result = timeout(Duration::from_secs(5), verify.advance()) => assert!(result.unwrap().is_err()),
            }
            drop(paused.take());
        } else {
            // Both paths can read a published copy while the writer is paused.
            assert!(
                timeout(Duration::from_secs(5), verify.advance())
                    .await
                    .unwrap()
                    .unwrap()
            );
        }
        assert_eq!(
            timeout(Duration::from_secs(5), waiting)
                .await
                .unwrap()
                .unwrap(),
            Some(0)
        );
        drop(paused);
        assert_eq!(
            reader.stats().pending_bytes,
            if before_insert { 3 } else { 0 }
        );
        assert_eq!(reader.stats().fill_wait.is_zero(), !before_insert);
        assert_eq!(owner.progress().checked, 0);
        assert_eq!(pool.usage().jobs, 3);
        drop((owner, reader, verify));
        assert_eq!(pool.usage(), StagingUsage::default());
        c.shutdown().await;
    }

    #[tokio::test]
    async fn admission_closes_between_chunks_and_retry_only_fills_the_tail() {
        use arca_lake_gateway::cluster::admission::{NORMAL, THROTTLED, staging_reason};
        use arca_lake_metadata::ops::admission::{AdmissionRecord, TierAdmission};
        const CHUNK: usize = 256 << 10;
        let c = fixture().await;
        let store = c.meta.as_ref();
        s3::put(
            &c.backend,
            "cache",
            "large",
            vec![42; CHUNK + 11].into(),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        let pointer = c.manifest("cache", "large").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "large", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let mut batch = StagingBatch::new(
            &c.backend,
            &[&binding],
            2,
            CHUNK as u64 + 11,
            StagingMode::AdmittedFill,
        )
        .await
        .unwrap();
        let update = |generation, state, cache_state| {
            let watch = c.backend.cluster();
            watch.admission.observe(
                Some(AdmissionRecord {
                    incarnation: watch.incarnation,
                    generation,
                    computed_ms: arca_lake_testkit::now_ms(),
                    ttl_ms: 30_000,
                    tiers: [
                        ("default", state),
                        (arca_lake_testkit::CACHE_TIER, cache_state),
                    ]
                    .map(|(tier, state)| TierAdmission {
                        tier: tier.into(),
                        state,
                        ..TierAdmission::default()
                    })
                    .into(),
                    ..AdmissionRecord::default()
                }),
                std::time::Instant::now(),
            );
        };
        update(1, NORMAL, NORMAL);
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(pointer.generation);
        *store.after_insert.lock().unwrap() = Some(tx);
        let (result, ()) = tokio::join!(batch.advance(), async {
            let resume = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap();
            update(2, THROTTLED, NORMAL);
            resume.send(()).unwrap();
        });
        let refusal = result.unwrap_err();
        assert_eq!(refusal.code().as_str(), "SlowDown");
        assert_eq!(batch.progress().checked, 0);
        let partial = batch.timings();
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            cache::get(store, &pointer.generation, 1)
                .await
                .unwrap()
                .is_none()
        );
        update(3, NORMAL, THROTTLED);
        // Reporting must retain the decision even after the next refresh.
        assert_eq!(staging_reason(&refusal), Some("throttled"));
        let blocked = batch.advance().await.unwrap_err();
        assert_eq!(staging_reason(&blocked), Some("cache_throttled"));
        assert!(
            cache::get(store, &pointer.generation, 1)
                .await
                .unwrap()
                .is_none()
        );
        update(4, NORMAL, NORMAL);
        assert!(batch.advance().await.unwrap());
        assert_eq!(batch.progress().inserted_bytes, 11);
        assert_eq!(batch.progress().bytes, CHUNK as u64 + 11);
        check_retry_timings(&mut batch, partial).await;
        drop(batch);
        c.shutdown().await;
    }

    async fn check_retry_timings<S: KvStore + 'static>(
        batch: &mut StagingBatch<'_, S>,
        partial: arca_lake_gateway::cluster::StagingTimings,
    ) {
        assert!(!partial.fill.is_zero());
        assert!(partial.readback.is_zero());
        assert!(batch.timings().fill > partial.fill);
        assert!(!batch.timings().readback.is_zero());
        batch.restart(StagingMode::Verify).await.unwrap();
        assert!(batch.timings().fill.is_zero() && batch.timings().readback.is_zero());
        assert!(batch.advance().await.unwrap());
        assert!(batch.timings().fill.is_zero());
        assert!(!batch.timings().records.is_zero());
        assert!(!batch.timings().verification_checks.is_zero());
        assert!(!batch.timings().readback.is_zero());
    }

    #[tokio::test]
    async fn staging_rechecks_capacity_after_a_concurrent_population_without_rewriting_shards() {
        Box::pin(check_capacity_race(StagingMode::AdmittedFill)).await;
    }

    #[tokio::test]
    async fn retained_reader_fill_cannot_spend_space_claimed_before_its_commit() {
        Box::pin(check_capacity_race(StagingMode::Fill)).await;
    }

    async fn check_capacity_race(mode: StagingMode) {
        use arca_lake_metadata::ops::admission::{AdmissionRecord, TierAdmission};
        use arca_lake_protocol::client::{FaultAction, Rpc};
        use arca_lake_testkit::CACHE_TIER;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let c = with_capacity(3).await;
        let store = c.meta.as_ref();
        s3::put(
            &c.backend,
            "cache",
            "winner",
            bytes::Bytes::from_static(b"xyz"),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let watch = c.backend.cluster();
        watch.admission.observe(
            Some(AdmissionRecord {
                incarnation: watch.incarnation,
                generation: 1,
                computed_ms: arca_lake_testkit::now_ms(),
                ttl_ms: 30_000,
                tiers: ["default", CACHE_TIER]
                    .map(|tier| TierAdmission {
                        tier: tier.into(),
                        ..TierAdmission::default()
                    })
                    .into(),
                ..AdmissionRecord::default()
            }),
            std::time::Instant::now(),
        );
        let mut batch = StagingBatch::new(&c.backend, &[&binding], 1, 3, mode)
            .await
            .unwrap();
        let writes = Arc::new(AtomicUsize::new(0));
        let observed = writes.clone();
        let cid = arca_lake_common::chunk_id(&pointer.generation, 0);
        c.backend
            .node_clients()
            .set_fault_hook(Some(Arc::new(move |ctx| {
                if ctx.rpc == Rpc::PutShard && ctx.shard.is_some_and(|s| s.chunk_id == cid) {
                    observed.fetch_add(1, Ordering::Relaxed);
                }
                FaultAction::None
            })));
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(pointer.generation);
        *store.before_commit.lock().unwrap() = Some(tx);
        let (result, ()) = tokio::join!(batch.advance(), async {
            let resume = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap();
            c.backend.prefetch("cache", "winner").await.unwrap();
            resume.send(()).unwrap();
        });
        assert_eq!(
            StagingFailure::from_error(&result.unwrap_err()),
            Some(StagingFailure::Capacity)
        );
        assert_eq!(writes.load(Ordering::Relaxed), 1);
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 3);
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(c.cache_placements("cache", "winner").await.len(), 1);
        c.backend.node_clients().set_fault_hook(None);
        drop(batch);
        c.shutdown().await;
    }

    #[tokio::test]
    async fn sealed_target_rejects_inflight_placement_before_charging_usage() {
        use arca_lake_metadata::ops::cluster::update_group;
        use arca_lake_metadata::records::GroupState;
        use arca_lake_testkit::CACHE_TIER;

        let c = with_capacity(3).await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let map = c.backend.map();
        let target = arca_lake_tiering::cache::choose_group(
            map.groups.values(),
            CACHE_TIER,
            &arca_lake_common::chunk_id(&pointer.generation, 0),
        )
        .unwrap();
        let mut batch = StagingBatch::new(&c.backend, &[&binding], 1, 3, StagingMode::Fill)
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(pointer.generation);
        *store.before_commit.lock().unwrap() = Some(tx);
        let (result, ()) = tokio::join!(batch.advance(), async {
            let resume = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
                .await
                .unwrap()
                .unwrap();
            update_group(store, target.id, |g| {
                g.state = GroupState::Sealed;
                true
            })
            .await
            .unwrap();
            resume.send(()).unwrap();
        });
        let err = result.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::TargetChanged)
        );
        assert_eq!(
            err.message(),
            Some("cache admission rejected: cache group changed")
        );
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 0);
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_none()
        );
        update_group(store, target.id, |g| {
            g.state = GroupState::Active;
            true
        })
        .await
        .unwrap();
        assert!(batch.advance().await.unwrap());
        assert_eq!(batch.progress().inserted_bytes, 3);
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 3);
        drop(batch);
        c.shutdown().await;
    }

    #[tokio::test]
    async fn staging_follows_repaired_membership_between_chunks() {
        const CHUNK: usize = 256 << 10;
        let mut c = fixture().await;
        let data = bytes::Bytes::from(arca_lake_testkit::random_bytes(2 * CHUNK + 11, 42));
        s3::put(
            &c.backend,
            "cache",
            "repair",
            data.clone(),
            &s3::PutOptions::default(),
        )
        .await
        .unwrap();
        let manifest = c.manifest("cache", "repair").await;
        let group_id = manifest.chunks[0].1.placement.group_id;
        let group = c
            .groups()
            .await
            .into_iter()
            .find(|g| g.id == group_id)
            .unwrap();
        let lost = c.node_index(&group.members[0]).unwrap();
        let second = c.node_index(&group.members[1]).unwrap();
        let backend = c.extra_backend().await.unwrap();
        let store = c.meta.clone();
        let dataset::Lookup::Object(binding) = dataset::resolve(
            store.as_ref(),
            "cache",
            "repair",
            &manifest.pointer.version_id,
        )
        .await
        .unwrap() else {
            panic!("missing retained input")
        };
        let mut batch = StagingBatch::new(
            &backend,
            &[&binding],
            3,
            data.len() as u64,
            StagingMode::Fill,
        )
        .await
        .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(manifest.pointer.generation);
        *store.after_insert.lock().unwrap() = Some(tx);
        let repair = async {
            let resume = rx.await.unwrap();
            c.stop_node(lost).await;
            let replacement = c.add_node().await;
            let report = c.repair(group_id, 0, replacement).await;
            assert!(report.complete && report.reconstructed >= 3, "{report:?}");
            // The old map now has only one surviving member of the 2+1 group.
            c.stop_node(second).await;
            let uncached = c.uncached_backend().await.unwrap();
            assert_eq!(s3::get(&uncached, "cache", "repair").await.unwrap().0, data);
            uncached.shutdown().await;
            resume.send(()).unwrap();
        };
        let (result, work) = tokio::join!(
            batch.advance(),
            tokio::time::timeout(std::time::Duration::from_secs(30), repair)
        );
        work.unwrap();
        assert!(result.unwrap());
        assert_eq!(backend.integrity_stats().unreadable_reads, 0);
        assert_eq!(batch.progress().chunks, 3);
        assert_eq!(batch.progress().inserted_bytes, data.len() as u64);
        assert_eq!(s3::get(&backend, "cache", "repair").await.unwrap().0, data);
        assert_eq!(backend.cache_stats().get_cache_bytes, data.len() as u64);
        drop(batch);
        backend.shutdown().await;
        c.shutdown().await;
    }

    #[tokio::test]
    async fn overwrite_and_eviction_progress_while_fill_waits_for_readback() {
        use arca_lake_tiering::cache::{CacheTierConfig, evict_tier};
        use s3s::{S3, dto::GetObjectInput};

        let c = with_capacity(3).await;
        let foreground = c.uncached_backend().await.unwrap();
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        let mut batch = StagingBatch::new(&c.backend, &[&binding], 1, 3, StagingMode::Fill)
            .await
            .unwrap();
        let initial = batch.progress();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.armed.lock().unwrap() = Some(pointer.generation);
        *store.after_insert.lock().unwrap() = Some(tx);
        let competing_work = async {
            let resume = rx.await.unwrap();
            s3::put(
                &foreground,
                "cache",
                "input",
                bytes::Bytes::from_static(b"new"),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                s3::get(&foreground, "cache", "input")
                    .await
                    .unwrap()
                    .0
                    .as_ref(),
                b"new"
            );
            let map = c.backend.map();
            let cfg = CacheTierConfig {
                capacity_bytes: 3,
                high_watermark: 0.8,
                low_watermark: 0.0,
                ..ClusterOptions::default_cache()
            };
            let addr = |id| map.node_addr(id).map(str::to_string);
            let report = evict_tier(store, &c.clients, &cfg, &map.groups, &addr)
                .await
                .unwrap();
            assert_eq!((report.evicted, report.usage_after), (1, 0));
            resume.send(()).unwrap();
        };
        let (result, work) = tokio::join!(
            batch.advance(),
            tokio::time::timeout(std::time::Duration::from_secs(10), competing_work)
        );
        work.unwrap();
        assert!(result.is_err());
        assert_eq!(batch.progress(), initial);
        assert!(batch.advance().await.unwrap());
        assert_eq!(batch.progress().inserted_bytes, 3);
        let response = c
            .backend
            .get_object(s3::request(GetObjectInput {
                bucket: "cache".into(),
                key: "input".into(),
                version_id: Some(pointer.version_id),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(
            s3::collect(response.output.body).await.unwrap().as_ref(),
            b"abc"
        );
        assert_eq!(c.backend.cache_stats().get_cache_bytes, 3);
        drop(batch);
        foreground.shutdown().await;
        c.shutdown().await;
    }

    #[tokio::test]
    async fn interrupted_after_fill_retries_without_double_charging() {
        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input");
        };
        let mut batch = StagingBatch::new(&c.backend, &[&binding], 1, 3, StagingMode::Fill)
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.pause.lock().unwrap() = Some(tx);
        *store.armed.lock().unwrap() = Some(pointer.generation);
        tokio::select! {
            result = batch.advance() => panic!("expected interruption, got {result:?}"),
            signal = rx => signal.unwrap(),
        }
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(batch.progress().last_checked_ms, None);
        let usage = cache::usage(store, arca_lake_testkit::CACHE_TIER)
            .await
            .unwrap();
        assert!(usage > 0);
        assert!(batch.advance().await.unwrap());
        assert_eq!(batch.progress().checked, 1);
        assert_eq!(
            cache::usage(store, arca_lake_testkit::CACHE_TIER)
                .await
                .unwrap(),
            usage
        );
        drop(batch);
        c.shutdown().await;
    }

    #[tokio::test]
    async fn cancel_retry_after_capacity_refusal_preserves_other_owner_and_pin() {
        use arca_lake_gateway::cluster::{StagingPool, StagingUsage};
        use arca_lake_testkit::CACHE_TIER;
        use arca_lake_tiering::cache::{CacheTierConfig, evict_tier};
        use s3s::{S3, dto::GetObjectInput};

        let c = with_capacity(6).await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input")
        };
        // Replace the current key and fill both slots with unrelated copies.
        for key in ["input", "manual", "temporary"] {
            s3::put(
                &c.backend,
                "cache",
                key,
                bytes::Bytes::from_static(b"new"),
                &s3::PutOptions::default(),
            )
            .await
            .unwrap();
        }
        c.backend.pin("cache", "manual").await.unwrap();
        c.backend.prefetch("cache", "temporary").await.unwrap();
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 6);
        let pool = StagingPool::new(&c.backend, 2, 1, 3);
        let mut survivor = pool.admit(&[&binding], StagingMode::Verify).await.unwrap();
        let shared = pool.usage();
        let mut job = pool.admit(&[&binding], StagingMode::Fill).await.unwrap();
        let initial = job.progress();
        let err = job.advance().await.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::Capacity)
        );
        assert_eq!(job.progress(), initial);
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_none()
        );

        let map = c.backend.map();
        let cfg = CacheTierConfig {
            capacity_bytes: 6,
            high_watermark: 0.8,
            low_watermark: 0.0,
            ..ClusterOptions::default_cache()
        };
        let addr = |id| map.node_addr(id).map(str::to_string);
        let evicted = evict_tier(store, &c.clients, &cfg, &map.groups, &addr)
            .await
            .unwrap();
        assert_eq!(evicted.usage_after, 3);
        assert_eq!(evicted.evicted, 1);

        // Interrupt the retry after the new copy commits, before read-back.
        let (tx, rx) = tokio::sync::oneshot::channel();
        *store.pause.lock().unwrap() = Some(tx);
        *store.armed.lock().unwrap() = Some(pointer.generation);
        tokio::select! {
            result = job.advance() => panic!("expected interruption, got {result:?}"),
            signal = rx => signal.unwrap(),
        }
        assert_eq!(job.progress(), initial);
        drop(job);
        assert_eq!(pool.usage(), shared);
        assert!(survivor.advance().await.unwrap());
        assert_eq!(survivor.progress().inserted_bytes, 0);
        drop(survivor);
        assert_eq!(pool.usage(), StagingUsage::default());
        assert_eq!(cache::usage(store, CACHE_TIER).await.unwrap(), 6);
        let response = c
            .backend
            .get_object(s3::request(GetObjectInput {
                bucket: "cache".into(),
                key: "input".into(),
                version_id: Some(pointer.version_id),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(
            s3::collect(response.output.body).await.unwrap().as_ref(),
            b"abc"
        );
        let evicted = evict_tier(store, &c.clients, &cfg, &map.groups, &addr)
            .await
            .unwrap();
        assert_eq!(evicted.usage_after, 3);
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_none()
        );
        assert!(c.cache_placements("cache", "manual").await[0].1.pinned);
        c.shutdown().await;
    }

    #[tokio::test]
    async fn verify_rechecks_a_copy_evicted_after_the_short_page() {
        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        c.backend.prefetch("cache", "input").await.unwrap();
        let dataset::Lookup::Object(binding) =
            dataset::resolve(store, "cache", "input", &pointer.version_id)
                .await
                .unwrap()
        else {
            panic!("missing retained input");
        };
        let mut batch = StagingBatch::new(&c.backend, &[&binding], 1, 3, StagingMode::Verify)
            .await
            .unwrap();
        *store.watch_range.lock().unwrap() = true;
        *store.armed.lock().unwrap() = Some(pointer.generation);
        let err = batch.advance().await.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::TargetChanged)
        );
        assert!(!batch.timings().readback.is_zero());
        assert_eq!(batch.progress().checked, 0);
        let retry = batch.advance().await.unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&retry),
            Some(StagingFailure::MissingCopy)
        );
        assert_eq!(batch.progress().checked, 0);
        assert_eq!(
            cache::usage(store, arca_lake_testkit::CACHE_TIER)
                .await
                .unwrap(),
            0
        );
        drop(batch);
        c.shutdown().await;
    }

    #[tokio::test]
    async fn eviction_during_readback_invalidates_verified_coverage() {
        let c = fixture().await;
        let store = c.meta.as_ref();
        let pointer = c.manifest("cache", "input").await.pointer;
        c.backend.prefetch("cache", "input").await.unwrap();
        *store.watch_range.lock().unwrap() = true;
        *store.armed.lock().unwrap() = Some(pointer.generation);
        let err = c
            .backend
            .prefetch_version("cache", "input", &pointer.version_id, 1, 3)
            .await
            .unwrap_err();
        assert_eq!(
            StagingFailure::from_error(&err),
            Some(StagingFailure::TargetChanged)
        );
        assert_eq!(
            err.message(),
            Some("cache copy changed during verification")
        );
        assert!(store.armed.lock().unwrap().is_none());
        assert!(
            cache::get(store, &pointer.generation, 0)
                .await
                .unwrap()
                .is_none()
        );
        c.shutdown().await;
    }
}
