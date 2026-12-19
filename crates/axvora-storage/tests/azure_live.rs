//! Live conformance against a disposable, loopback-only Azurite instance.
//!
//! Create the container separately with the official Azure SDK before running.
//! Set `AXVORA_TEST_AZURE_PORT` and `AXVORA_TEST_AZURE_CONTAINER`, then run
//! `cargo test -p axvora-storage --features azure --test azure_live -- --ignored`.
//! The key below is the public Azurite development key, never a production key.

#![cfg(feature = "azure")]

use std::time::{SystemTime, UNIX_EPOCH};

use axvora_storage::{
    ObjectKey, ObjectStore, StorageError,
    azure::{AzureBlobConfig, AzureBlobStore, base64_encode},
    bytes_stream,
};
use futures_util::StreamExt as _;

const AZURITE_ACCOUNT: &str = "devstoreaccount1";
const AZURITE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

#[tokio::test]
#[ignore = "requires a disposable Azurite container and explicit loopback port"]
async fn azure_store_round_trips_against_azurite() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("AXVORA_TEST_AZURE_PORT")?.parse()?;
    if port < 1024 {
        return Err("Azurite test requires an explicit unprivileged loopback port".into());
    }
    let container = std::env::var("AXVORA_TEST_AZURE_CONTAINER")?;
    if !container.starts_with("axvora-live-") {
        return Err("Azurite test container must use the axvora-live- prefix".into());
    }
    let endpoint = format!("http://127.0.0.1:{port}/{AZURITE_ACCOUNT}");
    let config = AzureBlobConfig::new(&endpoint, AZURITE_ACCOUNT, &container, AZURITE_KEY)?
        .with_insecure_endpoint()
        .with_block_size(1024);
    let store = AzureBlobStore::new(config)?;
    let suffix = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let prefix = format!("axvora-live-{}-{suffix}", std::process::id());
    let small = ObjectKey::new(format!("{prefix}/small.txt"))?;
    let large = ObjectKey::new(format!("{prefix}/blocks.bin"))?;
    let payload: Vec<u8> = (0..2500).map(|index| (index % 251) as u8).collect();

    store
        .put(
            &small,
            Some("text/plain"),
            bytes_stream(b"probe".as_slice()),
        )
        .await?;
    let uploaded = store
        .put(
            &large,
            Some("application/octet-stream"),
            bytes_stream(payload.clone()),
        )
        .await?;
    assert_eq!(uploaded.size, payload.len() as u64);

    let (meta, mut body) = store.get(&large).await?;
    assert_eq!(meta.size, payload.len() as u64);
    assert_eq!(
        meta.content_type.as_deref(),
        Some("application/octet-stream")
    );
    let mut downloaded = Vec::new();
    while let Some(chunk) = body.next().await {
        downloaded.extend_from_slice(&chunk?);
    }
    assert_eq!(downloaded, payload);
    assert_eq!(store.head(&small).await?.size, 5);
    let listed = store.list(Some(&prefix)).await?;
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().any(|entry| entry.key == small.as_str()));
    assert!(listed.iter().any(|entry| entry.key == large.as_str()));

    let wrong_key = base64_encode(b"invalid-azurite-account-key");
    let unauthorized = AzureBlobStore::new(
        AzureBlobConfig::new(endpoint, AZURITE_ACCOUNT, container, &wrong_key)?
            .with_insecure_endpoint(),
    )?;
    assert!(matches!(
        unauthorized.head(&small).await,
        Err(StorageError::Io { operation: "azure request", source })
            if source.to_string() == "Azure Blob access denied"
    ));

    store.delete(&small).await?;
    store.delete(&large).await?;
    assert!(matches!(
        store.head(&small).await,
        Err(StorageError::NotFound(_))
    ));
    assert!(matches!(
        store.get(&large).await,
        Err(StorageError::NotFound(_))
    ));
    Ok(())
}
