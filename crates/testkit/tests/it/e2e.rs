//! The end-to-end suite on the in-memory metadata backend.

arca_lake_testkit::e2e_suite!(Some(arca_lake_testkit::mem_starter()));

#[tokio::test]
async fn put_length_hint_does_not_change_chunk_boundaries() {
    use arca_lake_testkit::{ClusterOptions, TestCluster, s3};
    use bytes::Bytes;
    use s3s::S3;
    use s3s::dto::{PutObjectInput, StreamingBlob};

    const CHUNK: usize = 256 << 10;
    let c = TestCluster::start(ClusterOptions::rs(3, 2, 1, CHUNK as u64, 0)).await;
    s3::create_bucket(&c.backend, "length").await.unwrap();
    for n in [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK + 17] {
        let data = Bytes::from(arca_lake_testkit::random_bytes(n, 42));
        let frames = data
            .chunks(8191)
            .map(Bytes::copy_from_slice)
            .collect::<Vec<_>>();
        let stream = futures::stream::iter(frames.into_iter().map(Ok::<_, std::io::Error>));
        // The middle frame can end one chunk, supply complete chunks
        // by itself, and start the tail. Empty frames are not EOF.
        let start = n.min(13);
        let end = n.saturating_sub(3).max(start);
        let mixed = [
            data.slice(..start),
            Bytes::new(),
            data.slice(start..end),
            data.slice(end..),
            Bytes::new(),
        ];
        let mixed = futures::stream::iter(mixed.into_iter().map(Ok::<_, std::io::Error>));
        for (key, body) in [
            ("known", StreamingBlob::from_bytes(data.clone())),
            ("unknown", StreamingBlob::wrap(stream)),
            ("mixed", StreamingBlob::wrap(mixed)),
        ] {
            c.backend
                .put_object(s3::request(PutObjectInput {
                    bucket: "length".into(),
                    key: key.into(),
                    body: Some(body),
                    ..Default::default()
                }))
                .await
                .unwrap();
            assert_eq!(s3::get(&c.backend, "length", key).await.unwrap().0, data);
            assert_eq!(
                c.manifest("length", key).await.chunks.len(),
                n.div_ceil(CHUNK).max(1)
            );
        }
    }
    // A late body fault after whole chunks and a buffered tail must
    // not publish a prefix or replace the previous object.
    let original = s3::get(&c.backend, "length", "mixed").await.unwrap().0;
    let broken = futures::stream::iter([
        Ok(Bytes::from(vec![23; 2 * CHUNK + 1])),
        Ok(Bytes::new()),
        Err(std::io::Error::other("interrupted body")),
    ]);
    assert!(
        c.backend
            .put_object(s3::request(PutObjectInput {
                bucket: "length".into(),
                key: "mixed".into(),
                body: Some(StreamingBlob::wrap(broken)),
                ..Default::default()
            }))
            .await
            .is_err()
    );
    assert_eq!(
        s3::get(&c.backend, "length", "mixed").await.unwrap().0,
        original
    );
    c.shutdown().await;
}
