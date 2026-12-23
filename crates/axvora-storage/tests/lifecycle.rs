//! End-to-end lifecycle checks against the local filesystem provider.

use std::time::{Duration, SystemTime};

use axvora_storage::{
    LocalFileStore, ObjectKey, ObjectStore, TenantObjectStore, bytes_stream,
    lifecycle::{
        DeletionPolicy, ExportLimits, NoopAudit, RetentionPolicy, enforce_retention, export_prefix,
    },
};
use axvora_tenancy::TenantId;
use futures_util::StreamExt as _;
use jiff::{SignedDuration, Timestamp};

async fn read_all(store: &impl ObjectStore, key: &ObjectKey) -> Vec<u8> {
    let (_, mut body) = store
        .get(key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut bytes = Vec::new();
    while let Some(chunk) = body.next().await {
        bytes.extend_from_slice(&chunk.unwrap_or_else(|error| panic!("{error}")));
    }
    bytes
}

#[tokio::test]
async fn retention_and_export_stay_inside_one_tenant() {
    let root = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let archive_root = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(root.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let archive = LocalFileStore::open(archive_root.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let acme = TenantObjectStore::new(
        store.clone(),
        TenantId::new("acme").unwrap_or_else(|error| panic!("{error}")),
    );
    let globex = TenantObjectStore::new(
        store,
        TenantId::new("globex").unwrap_or_else(|error| panic!("{error}")),
    );
    let old = ObjectKey::new("reports/old.txt").unwrap_or_else(|error| panic!("{error}"));
    let new = ObjectKey::new("reports/new.txt").unwrap_or_else(|error| panic!("{error}"));
    acme.put(&old, Some("text/plain"), bytes_stream("old"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    acme.put(&new, Some("text/plain"), bytes_stream("new"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    globex
        .put(&old, Some("text/plain"), bytes_stream("globex"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    // Age acme's object so the retention cutoff applies to it.
    let aged = root.path().join("tenants/acme/reports/old.txt");
    let file = std::fs::File::options()
        .write(true)
        .open(&aged)
        .unwrap_or_else(|error| panic!("{error}"));
    file.set_times(
        std::fs::FileTimes::new()
            .set_modified(SystemTime::now() - Duration::from_secs(2 * 60 * 60)),
    )
    .unwrap_or_else(|error| panic!("{error}"));

    let policy = RetentionPolicy::new(SignedDuration::from_hours(1), 1);
    let report = enforce_retention(
        &acme,
        Some("reports/"),
        &policy,
        Timestamp::now(),
        &DeletionPolicy::default(),
        false,
        &NoopAudit,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.deletion.deleted, 1);
    assert!(acme.head(&old).await.is_err());
    assert!(acme.head(&new).await.is_ok());
    // The same relative key in another tenant is untouched.
    assert_eq!(read_all(&globex, &old).await, b"globex");

    let exported = export_prefix(&acme, &archive, Some("reports/"), &ExportLimits::default())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(exported.objects, 1);
    assert_eq!(exported.keys, ["reports/new.txt"]);
    assert_eq!(read_all(&archive, &new).await, b"new");
}
