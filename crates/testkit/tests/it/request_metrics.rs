//! S3 request metrics name the operation on a gateway without an
//! authorizer (Phase 3.4 soak: every request was counted as
//! `op="unknown"`), and such a gateway still refuses unsigned requests.

use std::sync::Arc;

use arca_lake_gateway::requests::S3Stats;
use arca_lake_gateway::{GatewayConfig, memory::MemoryBackend, serve};
use aws_credential_types::Credentials;
use aws_sdk_s3::Client;
use aws_sdk_s3::config::Region;
use aws_sdk_s3::primitives::ByteStream;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

#[tokio::test]
async fn transaction_scope_counts_retries_without_sibling_activity() {
    use arca_lake_metadata::{
        fault::{CommitFault, FaultKv},
        kv::measure_transactions,
        mem::MemKv,
        ops::object,
    };
    use arca_lake_testkit::{ClusterOptions, TestCluster, s3};

    let store = Arc::new(FaultKv::new(MemKv::default()));
    let c = TestCluster::start_with(
        Arc::clone(&store),
        ClusterOptions::rs(3, 2, 1, 256 << 10, 0),
    )
    .await;
    s3::create_bucket(&c.backend, "scope").await.unwrap();
    store.inject(|keys| !keys.is_empty(), CommitFault::Conflict, 2);
    store.inject(|keys| !keys.is_empty(), CommitFault::UnknownAfterApply, 1);
    let ((result, stats), (other, sibling)) = tokio::join!(
        biased;
        measure_transactions(async {
            tokio::task::yield_now().await;
            object::begin_put(store.as_ref(), "scope", "k", 1, 1000).await
        }),
        measure_transactions(object::begin_put(store.as_ref(), "missing", "k", 1, 1000))
    );
    result.unwrap();
    assert!(other.is_err());
    assert_eq!(sibling.attempts, 1);
    assert_eq!(sibling.conflicts + sibling.unknown_retries, 0);
    assert_eq!(stats.attempts, 4);
    assert_eq!(stats.conflicts, 2);
    assert_eq!(stats.unknown_retries, 1);
    assert_eq!(stats.exhausted, 0);
    c.shutdown().await;
}

#[tokio::test]
async fn begin_put_counts_metadata_errors_before_streaming() {
    use arca_lake_testkit::{ClusterOptions, mem_starter, s3};

    let c = mem_starter()(ClusterOptions::rs(3, 2, 1, 256 << 10, 0)).await;
    let opts = s3::PutOptions::default();
    let data = bytes::Bytes::from_static(b"payload");
    let err = s3::put(&c.backend, "missing", "k", data.clone(), &opts)
        .await
        .unwrap_err();
    assert_eq!(err.code().as_str(), "NoSuchBucket");
    let failed = c.backend.put_stats();
    assert_eq!(failed.begin_put.count, 1);
    assert_eq!(failed.begin_commit.count, 1);
    assert_eq!(failed.begin_commit.sum_ns, 0);
    assert_eq!(failed.shard_write.count, 0);
    assert_eq!(failed.append_commit.count, 0);
    assert_eq!(failed.in_flight, 0);
    s3::create_bucket(&c.backend, "missing").await.unwrap();
    s3::put(&c.backend, "missing", "k", data, &opts)
        .await
        .unwrap();
    let completed = c.backend.put_stats();
    assert_eq!(completed.begin_put.count, 2);
    assert_eq!(completed.begin_commit.count, 2);
    assert!(completed.begin_commit.sum_ns <= completed.begin_put.sum_ns - failed.begin_put.sum_ns);
    assert_eq!(completed.commit.count, 1);
    assert_eq!(completed.append_commit.count, 1);
    assert!(completed.append_commit.sum_ns <= completed.append.sum_ns);
    c.shutdown().await;
}

#[tokio::test]
async fn anonymous_dispatch_names_operations_without_an_access_hook() {
    let stats = Arc::new(S3Stats::default());
    let gw = serve(
        GatewayConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            credentials: None,
            store: None,
            audit: false,
            stats: Some(Arc::clone(&stats)),
        },
        MemoryBackend::new(),
    )
    .await
    .unwrap();
    for (method, path, status) in [
        ("PUT", "/metrics-bkt", "200"),
        ("PUT", "/metrics-bkt/k", "200"),
        ("GET", "/metrics-bkt/k", "200"),
        ("GET", "/metrics-bkt/missing", "404"),
    ] {
        let mut s = tokio::net::TcpStream::connect(gw.local_addr).await.unwrap();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        s.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        s.read_to_string(&mut response).await.unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{response}"
        );
    }
    let mut text = String::new();
    stats.render(&mut text);
    for (op, class) in [
        ("CreateBucket", "2xx"),
        ("PutObject", "2xx"),
        ("GetObject", "2xx"),
        ("GetObject", "4xx"),
    ] {
        let series = format!("arca_gateway_s3_requests_total{{op=\"{op}\",status=\"{class}\"}} 1");
        assert!(text.lines().any(|line| line == series), "{text}");
    }
    gw.shutdown().await;
}

#[tokio::test]
async fn requests_are_counted_by_operation_and_unsigned_ones_refused() {
    let stats = Arc::new(S3Stats::default());
    let cfg = GatewayConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        credentials: Some(("metrics-ak".into(), "metrics-secret-key-0000".into())),
        store: None,
        audit: false,
        stats: Some(Arc::clone(&stats)),
    };
    let gw = serve(cfg, MemoryBackend::new()).await.unwrap();
    let addr = gw.local_addr;
    let c = Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .endpoint_url(format!("http://{addr}"))
            .force_path_style(true)
            .credentials_provider(Credentials::new(
                "metrics-ak",
                "metrics-secret-key-0000",
                None,
                None,
                "test",
            ))
            .build(),
    );
    c.create_bucket()
        .bucket("metrics-bkt")
        .send()
        .await
        .unwrap();
    c.put_object()
        .bucket("metrics-bkt")
        .key("k")
        .body(ByteStream::from_static(b"hello"))
        .send()
        .await
        .unwrap();
    c.get_object()
        .bucket("metrics-bkt")
        .key("k")
        .send()
        .await
        .unwrap();
    assert!(
        c.get_object()
            .bucket("metrics-bkt")
            .key("missing")
            .send()
            .await
            .is_err()
    );

    // An unsigned request is refused, as without an access hook.
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /metrics-bkt/k HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    let out = String::from_utf8_lossy(&out);
    assert!(out.starts_with("HTTP/1.1 403"), "{out}");

    let mut text = String::new();
    stats.render(&mut text);
    for series in [
        "op=\"CreateBucket\",status=\"2xx\"} 1",
        "op=\"PutObject\",status=\"2xx\"} 1",
        "op=\"GetObject\",status=\"2xx\"} 1",
        "op=\"GetObject\",status=\"4xx\"} 2",
    ] {
        assert!(
            text.contains(&format!("arca_gateway_s3_requests_total{{{series}")),
            "{series} missing in:\n{text}"
        );
    }
    assert!(!text.contains("op=\"unknown\""), "{text}");
    gw.shutdown().await;
}
