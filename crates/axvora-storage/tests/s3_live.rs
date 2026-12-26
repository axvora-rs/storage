#![cfg(feature = "s3")]

use std::time::{SystemTime, UNIX_EPOCH};

use axvora_integration::sigv4::SigningKey;
use axvora_storage::{
    ObjectKey, ObjectStore, StorageError, TenantObjectStore, bytes_stream,
    s3::{S3Config, S3Store, build_request},
};
use axvora_tenancy::TenantId;
use futures_util::StreamExt as _;
use jiff::Timestamp;

const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn test_port() -> Result<u16, Box<dyn std::error::Error>> {
    Ok(std::env::var("AXVORA_TEST_S3_PORT")
        .unwrap_or_else(|_| "9000".to_owned())
        .parse()?)
}

fn test_access_key() -> Result<String, std::env::VarError> {
    std::env::var("AXVORA_TEST_S3_ACCESS_KEY")
}

fn test_secret_key() -> Result<String, std::env::VarError> {
    std::env::var("AXVORA_TEST_S3_SECRET_KEY")
}

#[tokio::test]
#[ignore = "requires a disposable S3-compatible server with bucket creation"]
async fn s3_store_round_trips_against_minio() -> Result<(), Box<dyn std::error::Error>> {
    let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let bucket = format!("axvora-test-{}-{suffix}", std::process::id());
    let config = S3Config::new(
        format!("http://127.0.0.1:{}", test_port()?),
        "us-east-1",
        bucket,
        SigningKey::new(test_access_key()?, test_secret_key()?)?,
    )?
    .with_insecure_endpoint();

    let create_bucket = build_request(
        &config,
        "PUT",
        "",
        &[],
        None,
        EMPTY_SHA256,
        Timestamp::now(),
    )?;
    let mut request = reqwest::Client::new().put(&create_bucket.url);
    for (name, value) in &create_bucket.headers {
        request = request.header(name, value);
    }
    let response = request.send().await?;
    assert!(response.status().is_success(), "bucket creation failed");

    let store = S3Store::new(config)?;
    let small_key = ObjectKey::new("live-provider-small.txt")?;
    let small_payload = b"synthetic AXVORA live-provider probe";
    let small_meta = store
        .put(
            &small_key,
            Some("text/plain"),
            bytes_stream(small_payload.as_slice()),
        )
        .await
        .map_err(|error| format!("small object upload failed: {error}"))?;
    assert_eq!(small_meta.size, small_payload.len() as u64);

    let multipart_key = ObjectKey::new("live-provider-multipart.bin")?;
    let multipart_payload = vec![0x5a; 10 * 1024 * 1024 + 17];
    let multipart_meta = store
        .put(
            &multipart_key,
            Some("application/octet-stream"),
            bytes_stream(multipart_payload.clone()),
        )
        .await
        .map_err(|error| format!("multipart object upload failed: {error}"))?;
    assert_eq!(multipart_meta.size, multipart_payload.len() as u64);

    let (meta, mut body) = store.get(&multipart_key).await?;
    assert_eq!(meta.size, multipart_payload.len() as u64);
    assert_eq!(
        meta.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let mut downloaded = Vec::new();
    while let Some(chunk) = body.next().await {
        downloaded.extend_from_slice(&chunk?);
    }
    assert_eq!(downloaded, multipart_payload);

    let head = store.head(&multipart_key).await?;
    assert_eq!(head.size, multipart_payload.len() as u64);
    let listed = store.list(Some("live-provider")).await?;
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().any(|entry| entry.key == small_key.as_str()));
    assert!(
        listed
            .iter()
            .any(|entry| entry.key == multipart_key.as_str())
    );

    store.delete(&small_key).await?;
    store.delete(&multipart_key).await?;
    assert!(matches!(
        store.get(&small_key).await,
        Err(axvora_storage::StorageError::NotFound(_))
    ));
    assert!(matches!(
        store.get(&multipart_key).await,
        Err(axvora_storage::StorageError::NotFound(_))
    ));
    Ok(())
}

async fn read_all(
    store: &impl ObjectStore,
    key: &ObjectKey,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let (_, mut body) = store.get(key).await?;
    let mut output = Vec::new();
    while let Some(chunk) = body.next().await {
        output.extend_from_slice(&chunk?);
    }
    Ok(output)
}

#[tokio::test]
#[ignore = "requires a disposable S3-compatible server with bucket creation"]
async fn tenant_views_are_isolated_against_minio() -> Result<(), Box<dyn std::error::Error>> {
    let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let bucket = format!("axvora-tenant-{}-{suffix}", std::process::id());
    let config = S3Config::new(
        format!("http://127.0.0.1:{}", test_port()?),
        "us-east-1",
        bucket,
        SigningKey::new(test_access_key()?, test_secret_key()?)?,
    )?
    .with_insecure_endpoint();

    let create_bucket = build_request(
        &config,
        "PUT",
        "",
        &[],
        None,
        EMPTY_SHA256,
        Timestamp::now(),
    )?;
    let mut request = reqwest::Client::new().put(&create_bucket.url);
    for (name, value) in &create_bucket.headers {
        request = request.header(name, value);
    }
    let response = request.send().await?;
    assert!(response.status().is_success(), "bucket creation failed");

    let globex_config = S3Config::new(
        config.endpoint.clone(),
        config.region.clone(),
        config.bucket.clone(),
        config.credentials.clone(),
    )?
    .with_insecure_endpoint();
    let acme = TenantObjectStore::new(S3Store::new(config)?, TenantId::new("acme")?);
    let globex = TenantObjectStore::new(S3Store::new(globex_config)?, TenantId::new("globex")?);
    let key = ObjectKey::new("shared/report.txt")?;

    acme.put(
        &key,
        Some("text/plain"),
        bytes_stream(b"acme-report".as_slice()),
    )
    .await?;
    globex
        .put(
            &key,
            Some("text/plain"),
            bytes_stream(b"globex-report".as_slice()),
        )
        .await?;

    assert_eq!(read_all(&acme, &key).await?, b"acme-report");
    assert_eq!(read_all(&globex, &key).await?, b"globex-report");
    let listed = acme.list(None).await?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, key.as_str());

    acme.delete(&key).await?;
    assert!(matches!(
        acme.get(&key).await,
        Err(StorageError::NotFound(_))
    ));
    assert_eq!(read_all(&globex, &key).await?, b"globex-report");
    Ok(())
}
