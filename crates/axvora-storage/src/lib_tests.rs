use super::*;

#[tokio::test]
async fn local_list_rejects_object_budget_overflow() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    for index in 0..=local_list::MAX_LOCAL_LIST_OBJECTS {
        let key =
            ObjectKey::new(format!("object-{index}")).unwrap_or_else(|error| panic!("{error}"));
        store
            .put(&key, None, bytes_stream("data"))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let error = match store.list(None).await {
        Err(error) => error,
        Ok(_) => panic!("list must fail closed once the object budget is exceeded"),
    };
    assert!(
        matches!(
            error,
            StorageError::Io {
                operation: "list objects",
                ..
            }
        ),
        "expected list budget Io error, got {error:?}"
    );
}

#[tokio::test]
async fn staging_does_not_shadow_valid_object_keys() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let key = ObjectKey::new(".axvora-staging").unwrap_or_else(|error| panic!("{error}"));
    store
        .put(&key, None, bytes_stream("data"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let listed = store
        .list(None)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, key.as_str());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_public_staging_directory() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let staging = dir.path().join(local_write::STAGING_NAME);
    std::fs::create_dir(&staging).unwrap_or_else(|error| panic!("{error}"));
    std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o777))
        .unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let key = ObjectKey::new("object").unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.put(&key, None, bytes_stream("data")).await,
        Err(StorageError::Io { .. })
    ));
    assert!(!dir.path().join(key.as_str()).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_symlink_staging_directory() {
    let root = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let outside = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    std::os::unix::fs::symlink(outside.path(), root.path().join(local_write::STAGING_NAME))
        .unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(root.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let key = ObjectKey::new("object").unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.put(&key, None, bytes_stream("data")).await,
        Err(StorageError::Io { .. })
    ));
    let entries = std::fs::read_dir(outside.path()).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(entries.count(), 0);
}

#[tokio::test]
async fn failed_and_cancelled_uploads_preserve_the_previous_object() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let key = ObjectKey::new("tenant/object").unwrap_or_else(|error| panic!("{error}"));
    store
        .put(&key, None, bytes_stream("original"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let failed = Box::pin(futures_util::stream::iter([
        Ok(Bytes::from_static(b"partial")),
        Err(StorageError::Cancelled),
    ]));
    assert!(matches!(
        store.put(&key, None, failed).await,
        Err(StorageError::Cancelled)
    ));

    let (ready, waiting) = tokio::sync::oneshot::channel();
    let pending = futures_util::stream::once(async { Ok(Bytes::from_static(b"partial")) }).chain(
        futures_util::stream::once(async move {
            let _ = ready.send(());
            std::future::pending::<Result<Bytes, StorageError>>().await
        }),
    );
    let upload_store = store.clone();
    let upload_key = key.clone();
    let upload =
        tokio::spawn(async move { upload_store.put(&upload_key, None, Box::pin(pending)).await });
    waiting.await.unwrap_or_else(|error| panic!("{error}"));
    let listed = store
        .list(None)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, key.as_str());
    upload.abort();
    let _ = upload.await;
    let contents =
        std::fs::read(dir.path().join(key.as_str())).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(contents, b"original");
    let entries = std::fs::read_dir(dir.path().join("tenant").join(local_write::STAGING_NAME))
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(entries.count(), 0, "staging directories must be removed");
}

#[tokio::test]
async fn round_trips_streamed_objects() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let key = ObjectKey::new("tenant/acme/report.txt").unwrap_or_else(|error| panic!("{error}"));
    let meta = store
        .put(
            &key,
            Some("text/plain"),
            bytes_stream(Bytes::from_static(b"hello world")),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.size, 11);

    let (meta, mut stream) = store
        .get(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.key, "tenant/acme/report.txt");
    let mut collected = Vec::new();
    while let Some(chunk) = stream.next().await {
        collected.extend_from_slice(&chunk.unwrap_or_else(|error| panic!("{error}")));
    }
    assert_eq!(collected, b"hello world");

    let listed = store
        .list(Some("tenant/"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, "tenant/acme/report.txt");
    store
        .delete(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let err = store
        .head(&key)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected not found"));
    assert!(matches!(err, StorageError::NotFound(k) if k == "tenant/acme/report.txt"));
}

#[tokio::test]
async fn tenant_scoped_store_isolates_keys_and_listing() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let inner = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let acme = TenantObjectStore::new(
        inner.clone(),
        axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}")),
    );
    let globex = TenantObjectStore::new(
        inner,
        axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}")),
    );
    let key = ObjectKey::new("reports/annual.txt").unwrap_or_else(|error| panic!("{error}"));
    acme.put(&key, None, bytes_stream("acme"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    globex
        .put(&key, None, bytes_stream("globex"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let (meta, mut body) = acme
        .get(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(meta.key, "reports/annual.txt");
    let mut bytes = Vec::new();
    while let Some(chunk) = body.next().await {
        bytes.extend_from_slice(&chunk.unwrap_or_else(|error| panic!("{error}")));
    }
    assert_eq!(bytes, b"acme");
    assert_eq!(acme.list(None).await.unwrap_or_default().len(), 1);
    assert_eq!(globex.list(None).await.unwrap_or_default().len(), 1);
    let err = acme
        .head(
            &ObjectKey::new("tenants/globex/reports/annual.txt")
                .unwrap_or_else(|error| panic!("{error}")),
        )
        .await
        .err()
        .unwrap_or_else(|| panic!("expected not found"));
    assert!(matches!(err, StorageError::NotFound(k) if k == "tenants/globex/reports/annual.txt"));
    acme.delete(&key)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(globex.head(&key).await.is_ok());
}

#[cfg(unix)]
#[tokio::test]
async fn local_store_rejects_symlink_escapes_for_object_operations() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let outside = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let protected = outside.path().join("protected.txt");
    std::fs::write(&protected, b"keep me").unwrap_or_else(|error| panic!("{error}"));
    symlink(outside.path(), root.path().join("linked-dir"))
        .unwrap_or_else(|error| panic!("{error}"));
    symlink(&protected, root.path().join("linked-file.txt"))
        .unwrap_or_else(|error| panic!("{error}"));

    let store = LocalFileStore::open(root.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let through_parent =
        ObjectKey::new("linked-dir/protected.txt").unwrap_or_else(|error| panic!("{error}"));
    let through_file = ObjectKey::new("linked-file.txt").unwrap_or_else(|error| panic!("{error}"));

    assert!(
        store
            .put(&through_parent, None, bytes_stream("overwrite"))
            .await
            .is_err()
    );
    assert!(store.get(&through_parent).await.is_err());
    assert!(store.head(&through_parent).await.is_err());
    assert!(
        store
            .put(&through_file, None, bytes_stream("overwrite"))
            .await
            .is_err()
    );
    assert!(store.get(&through_file).await.is_err());
    assert!(store.head(&through_file).await.is_err());
    assert_eq!(
        std::fs::read(&protected).unwrap_or_else(|error| panic!("{error}")),
        b"keep me"
    );
}

#[test]
fn storage_error_display_is_bounded_and_debug_does_not_leak_source_message() {
    let err = StorageError::protocol("read response body", "secret=token://user:pass@example");
    let display = err.to_string();
    assert_eq!(display, "storage I/O failed during read response body");
    let debug = format!("{err:?}");
    assert!(debug.contains("read response body"));
    assert!(!display.contains("secret=token"));
    assert!(!debug.contains("secret=token"));
    assert_eq!(
        std::error::Error::source(&err)
            .map(ToString::to_string)
            .as_deref(),
        Some("secret=token://user:pass@example")
    );
    for err in [
        StorageError::InvalidKey("secret=token".to_owned()),
        StorageError::InvalidRoot("secret=token".to_owned()),
        StorageError::NotFound("secret=token".to_owned()),
    ] {
        assert!(!format!("{err} {err:?}").contains("secret=token"));
    }
}

#[test]
fn keys_reject_traversal_and_absolute_paths() {
    assert!(ObjectKey::new("ok/key.txt").is_ok());
    assert!(ObjectKey::new("../escape").is_err());
    assert!(ObjectKey::new("a/../../b").is_err());
    assert!(ObjectKey::new("/absolute").is_err());
    assert!(ObjectKey::new("UPPER").is_err());
    assert!(ObjectKey::new("a//b").is_err());
}

#[tokio::test]
#[ignore = "informational timing"]
async fn timing_local_list_prefix() {
    use std::time::Instant;
    // Stay under the test-cfg list budget (`MAX_LOCAL_LIST_OBJECTS` = 3 in tests).
    let object_count = 3usize;
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let store = LocalFileStore::open(dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    for index in 0..object_count {
        let key = ObjectKey::new(format!("obj-{index}")).unwrap_or_else(|error| panic!("{error}"));
        store
            .put(&key, None, bytes_stream("data"))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    let iterations = 100usize;
    let started = Instant::now();
    for _ in 0..iterations {
        let listed = store
            .list(Some("obj-"))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(listed.len(), object_count);
    }
    let elapsed = started.elapsed();
    let per = elapsed / iterations as u32;
    eprintln!(
        "timing_local_list_prefix: objects={object_count} iterations={iterations} total={elapsed:?} per_iter={per:?}"
    );
}
