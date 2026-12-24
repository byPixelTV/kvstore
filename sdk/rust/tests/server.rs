use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bypixel_kvstore::{
    BatchWriteOperation, Client, ClientOptions, Code, Cursor, ReadConsistency, TransactionCheck,
    TransactionRequest, transaction_check::Expected,
};

#[tokio::test]
#[ignore = "requires the authenticated KVStore fixture from scripts/test-sdks.sh"]
async fn authenticated_server() -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(Duration::from_secs(15), exercise_server()).await?
}

async fn exercise_server() -> Result<(), Box<dyn std::error::Error>> {
    let target = format!("http://{}", std::env::var("KVSTORE_SDK_TEST_TARGET")?);
    let anonymous = Client::connect(&target, ClientOptions::default()).await?;
    let rejected = anonymous.get("players", "alice").await.unwrap_err();
    assert_eq!(rejected.code(), Code::Unauthenticated);

    let client = Client::connect(
        &target,
        ClientOptions {
            api_key: Some(std::env::var("KVSTORE_SDK_TEST_KEY")?),
            ..ClientOptions::default()
        },
    )
    .await?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let namespace = format!("sdk-rust-{}", now.as_nanos());
    let expiry = now.as_millis() as i64 + 60_000;
    let head = client.head().await?;
    let initial_cursor = Cursor::from_head(&head);
    assert!(head.supports_expiration);
    assert_eq!(client.get_json::<u32>(&namespace, "alice").await?, None);

    let set = client.set_json(&namespace, "alice", &42, expiry).await?;
    let read = client
        .read(&namespace, "alice", ReadConsistency::Eventual)
        .await?;
    assert!(read.found);
    assert_eq!(read.value, b"42");
    assert_eq!(read.expires_at_unix_ms, expiry);
    assert_eq!(client.get_json::<u32>(&namespace, "alice").await?, Some(42));

    let mut scan = client.scan(&namespace).await?;
    let mut snapshot = None;
    let mut saw_record = false;
    while let Some(frame) = scan.message().await? {
        if let Some(cursor) = Cursor::from_scan(&frame) {
            snapshot = Some(cursor);
        } else if frame.key == "alice" {
            assert_eq!(frame.revision, set.revision);
            saw_record = true;
        }
    }
    assert!(saw_record);
    let snapshot = snapshot.expect("scan did not send a checkpoint");

    let transaction = TransactionRequest {
        request_id: format!("{}-tx", namespace),
        checks: vec![TransactionCheck {
            namespace: namespace.clone(),
            key: "alice".into(),
            expected: Some(Expected::Revision(set.revision)),
        }],
        operations: vec![BatchWriteOperation {
            namespace: namespace.clone(),
            key: "alice".into(),
            value: b"43".to_vec(),
            ..BatchWriteOperation::default()
        }],
    };
    assert!(client.transact(transaction.clone()).await?.committed);
    assert!(client.transact(transaction).await?.committed);

    let results = client
        .batch_write(vec![BatchWriteOperation {
            namespace: namespace.clone(),
            key: "bob".into(),
            value: vec![0, 255],
            ..BatchWriteOperation::default()
        }])
        .await?;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].grpc_code, 0);
    assert_eq!(client.get(&namespace, "bob").await?.value, [0, 255]);
    assert!(client.delete(&namespace, "alice").await?.deleted);

    let mut replay = client
        .watch(&namespace, "alice", Some(initial_cursor))
        .await?;
    for (deleted, value) in [(false, &b"42"[..]), (false, &b"43"[..]), (true, &b""[..])] {
        loop {
            let frame = replay.message().await?.expect("watch closed during replay");
            if !frame.checkpoint {
                assert_eq!(frame.deleted, deleted);
                assert_eq!(frame.value, value);
                break;
            }
        }
    }
    let mut resumed = client.watch(&namespace, "alice", Some(snapshot)).await?;
    loop {
        let frame = resumed.message().await?.expect("watch closed after scan");
        if !frame.checkpoint {
            assert_eq!(frame.value, b"43");
            assert_eq!(
                Cursor::from_change(&frame),
                Cursor::Revision(frame.revision)
            );
            break;
        }
    }
    Ok(())
}
