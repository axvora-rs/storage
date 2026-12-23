use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use futures_util::StreamExt;
use jiff::{SignedDuration, Timestamp};

use crate::{
    ByteStream, LocalFileStore, ObjectKey, ObjectMeta, ObjectStore, StorageError,
    TenantObjectStore, bytes_stream,
};

use super::*;

#[derive(Clone)]
struct Stored {
    bytes: Vec<u8>,
    modified: Option<Timestamp>,
    content_type: Option<String>,
}

#[derive(Clone, Default)]
struct MemoryStore {
    objects: Arc<Mutex<BTreeMap<String, Stored>>>,
    fail_deletes: Arc<Mutex<HashSet<String>>>,
    fail_gets: Arc<Mutex<HashSet<String>>>,
}

impl MemoryStore {
    fn insert(&self, key: &str, bytes: &[u8], modified: Option<Timestamp>) {
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .insert(
                key.to_owned(),
                Stored {
                    bytes: bytes.to_vec(),
                    modified,
                    content_type: Some("application/octet-stream".to_owned()),
                },
            );
    }

    fn fail_delete(&self, key: &str) {
        self.fail_deletes
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .insert(key.to_owned());
    }

    fn fail_get(&self, key: &str) {
        self.fail_gets
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .insert(key.to_owned());
    }

    fn keys(&self) -> Vec<String> {
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .keys()
            .cloned()
            .collect()
    }

    fn contents(&self, key: &str) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .get(key)
            .map(|stored| stored.bytes.clone())
    }

    fn meta(&self, key: &str) -> Option<ObjectMeta> {
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .get(key)
            .map(|stored| ObjectMeta {
                key: key.to_owned(),
                size: stored.bytes.len() as u64,
                modified: stored.modified,
                content_type: stored.content_type.clone(),
            })
    }
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        mut stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            bytes.extend_from_slice(&chunk?);
        }
        let modified = Some(Timestamp::now());
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .insert(
                key.to_string(),
                Stored {
                    bytes: bytes.clone(),
                    modified,
                    content_type: content_type.map(str::to_owned),
                },
            );
        Ok(ObjectMeta {
            key: key.to_string(),
            size: bytes.len() as u64,
            modified,
            content_type: content_type.map(str::to_owned),
        })
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        if self
            .fail_gets
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .contains(key.as_str())
        {
            return Err(StorageError::io(
                "read object",
                std::io::Error::other("injected read failure"),
            ));
        }
        let stored = self
            .objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .get(key.as_str())
            .cloned()
            .ok_or_else(|| StorageError::NotFound(key.to_string()))?;
        let meta = ObjectMeta {
            key: key.to_string(),
            size: stored.bytes.len() as u64,
            modified: stored.modified,
            content_type: stored.content_type,
        };
        Ok((meta, bytes_stream(stored.bytes)))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        self.meta(key.as_str())
            .ok_or_else(|| StorageError::NotFound(key.to_string()))
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        if self
            .fail_deletes
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .contains(key.as_str())
        {
            return Err(StorageError::io(
                "delete object",
                std::io::Error::other("injected delete failure"),
            ));
        }
        self.objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .remove(key.as_str())
            .map(|_| ())
            .ok_or_else(|| StorageError::NotFound(key.to_string()))
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        let objects = self
            .objects
            .lock()
            .unwrap_or_else(|error| panic!("{error}"));
        Ok(objects
            .iter()
            .filter(|(key, _)| prefix.is_none_or(|prefix| key.starts_with(prefix)))
            .map(|(key, stored)| ObjectMeta {
                key: key.clone(),
                size: stored.bytes.len() as u64,
                modified: stored.modified,
                content_type: stored.content_type.clone(),
            })
            .collect())
    }
}

#[derive(Default)]
struct RecordingAudit {
    events: Mutex<Vec<(String, &'static str)>>,
}

impl DeletionAudit for RecordingAudit {
    fn record(&self, event: DeletionEvent<'_>) {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .push((event.key.to_owned(), event.outcome.as_str()));
    }
}

impl RecordingAudit {
    fn outcomes(&self) -> Vec<(String, &'static str)> {
        self.events
            .lock()
            .unwrap_or_else(|error| panic!("{error}"))
            .clone()
    }

    fn outcome_count(&self, outcome: &str) -> usize {
        self.outcomes()
            .into_iter()
            .filter(|(_, recorded)| *recorded == outcome)
            .count()
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::from_second(seconds).unwrap_or_else(|error| panic!("{error}"))
}

fn object(key: &str, size: u64, modified: Option<Timestamp>) -> ObjectMeta {
    ObjectMeta {
        key: key.to_owned(),
        size,
        modified,
        content_type: None,
    }
}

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

#[test]
fn retention_plan_expires_by_age_and_respects_floor_and_protection() {
    let policy = RetentionPolicy::new(SignedDuration::from_secs(100), 1).protect("legal/");
    let objects = [
        object("a", 10, Some(at(800))),
        object("b", 20, Some(at(850))),
        object("c", 30, Some(at(990))),
        object("legal/keep", 40, Some(at(700))),
        object("unknown", 50, None),
    ];

    let plan = RetentionPlan::build(&objects, &policy, at(1_000));

    let expired: Vec<&str> = plan.expire.iter().map(|meta| meta.key.as_str()).collect();
    assert_eq!(expired, ["a", "b"]);
    assert_eq!(plan.expire_bytes(), 30);
    assert_eq!(plan.retained, 3);
    assert_eq!(plan.unknown_age, 1);
}

#[tokio::test]
async fn retention_enforcement_deletes_expired_objects_idempotently() {
    let store = MemoryStore::default();
    store.insert("old/a", b"aa", Some(at(800)));
    store.insert("old/b", b"bbb", Some(at(850)));
    store.insert("old/new", b"cccc", Some(at(990)));
    let policy = RetentionPolicy::new(SignedDuration::from_secs(100), 1);
    let audit = RecordingAudit::default();

    let report = enforce_retention(
        &store,
        Some("old/"),
        &policy,
        at(1_000),
        &DeletionPolicy::default(),
        false,
        &audit,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.retained, 1);
    assert_eq!(report.deletion.deleted, 2);
    assert_eq!(store.keys(), ["old/new"]);
    assert_eq!(audit.outcome_count("deleted"), 2);

    let second = enforce_retention(
        &store,
        Some("old/"),
        &policy,
        at(1_000),
        &DeletionPolicy::default(),
        false,
        &audit,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(second.deletion.deleted, 0);
    assert_eq!(store.keys(), ["old/new"]);
}

#[tokio::test]
async fn retention_bounds_block_before_any_deletion() {
    let store = MemoryStore::default();
    store.insert("old/a", b"aa", Some(at(800)));
    store.insert("old/b", b"bb", Some(at(801)));
    let policy = RetentionPolicy::new(SignedDuration::from_secs(100), 0);
    let audit = RecordingAudit::default();

    let error = enforce_retention(
        &store,
        Some("old/"),
        &policy,
        at(1_000),
        &DeletionPolicy::new(1, 1 << 20),
        false,
        &audit,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected a limit error"));

    assert!(matches!(
        error,
        LifecycleError::LimitExceeded {
            operation: "delete objects",
            limit: "objects"
        }
    ));
    assert_eq!(store.keys(), ["old/a", "old/b"]);
    assert_eq!(audit.outcome_count("deleted"), 0);
}

#[tokio::test]
async fn deletion_requires_matching_confirmation() {
    let store = MemoryStore::default();
    store.insert("tenants/acme/report", b"data", Some(at(1)));
    let audit = RecordingAudit::default();

    let error = delete_prefix(
        &store,
        &DeletionRequest::new("tenants/acme/", "tenants/acme"),
        &DeletionPolicy::default(),
        &audit,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected a confirmation error"));

    assert!(matches!(error, LifecycleError::ConfirmationRequired));
    assert_eq!(store.keys(), ["tenants/acme/report"]);
    assert!(audit.outcomes().is_empty());
}

#[tokio::test]
async fn deletion_dry_run_reports_without_deleting() {
    let store = MemoryStore::default();
    store.insert("tenants/acme/a", b"a", Some(at(1)));
    store.insert("tenants/acme/b", b"b", Some(at(2)));
    let audit = RecordingAudit::default();

    let report = delete_prefix(
        &store,
        &DeletionRequest::new("tenants/acme/", "tenants/acme/").dry_run(),
        &DeletionPolicy::default(),
        &audit,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.planned, 2);
    assert_eq!(report.deleted, 0);
    assert_eq!(store.keys(), ["tenants/acme/a", "tenants/acme/b"]);
    assert_eq!(audit.outcome_count("planned"), 2);
}

#[tokio::test]
async fn deletion_skips_protected_prefixes_and_retries_are_idempotent() {
    let store = MemoryStore::default();
    store.insert("tenants/acme/a", b"a", Some(at(1)));
    store.insert("tenants/acme/legal/hold", b"h", Some(at(2)));
    let policy = DeletionPolicy::default().protect("tenants/acme/legal/");
    let audit = RecordingAudit::default();

    let report = delete_prefix(
        &store,
        &DeletionRequest::new("tenants/acme/", "tenants/acme/"),
        &policy,
        &audit,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.deleted, 1);
    assert_eq!(report.protected, 1);
    assert_eq!(store.keys(), ["tenants/acme/legal/hold"]);
    assert_eq!(audit.outcome_count("protected"), 1);

    // A retry with stale metadata proves absence instead of failing.
    let stale = object("tenants/acme/a", 1, Some(at(1)));
    let retry = delete_objects(&store, &[stale], &policy, false, &audit)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(retry.already_absent, 1);
    assert_eq!(retry.deleted, 0);
}

#[tokio::test]
async fn deletion_surfaces_provider_errors() {
    let store = MemoryStore::default();
    store.insert("tenants/acme/a", b"a", Some(at(1)));
    store.insert("tenants/acme/b", b"b", Some(at(2)));
    store.fail_delete("tenants/acme/b");
    let audit = RecordingAudit::default();

    let error = delete_prefix(
        &store,
        &DeletionRequest::new("tenants/acme/", "tenants/acme/"),
        &DeletionPolicy::default(),
        &audit,
    )
    .await
    .err()
    .unwrap_or_else(|| panic!("expected a provider error"));

    assert!(matches!(
        error,
        LifecycleError::Storage(StorageError::Io {
            operation: "delete object",
            ..
        })
    ));
    assert_eq!(store.keys(), ["tenants/acme/b"]);
    assert_eq!(audit.outcome_count("deleted"), 1);
}

#[tokio::test]
async fn export_copies_every_object_and_preserves_metadata() {
    let source = MemoryStore::default();
    source.insert("reports/b", b"bee", Some(at(2)));
    source.insert("reports/a", b"ay", Some(at(1)));
    source.insert("notes/c", b"see", Some(at(3)));
    let destination = MemoryStore::default();

    let report = export_prefix(&source, &destination, None, &ExportLimits::default())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.objects, 3);
    assert_eq!(report.bytes, 8);
    assert_eq!(report.keys, ["notes/c", "reports/a", "reports/b"]);
    assert_eq!(
        destination.contents("reports/a").as_deref(),
        Some(&b"ay"[..])
    );
    assert_eq!(
        destination.contents("reports/b").as_deref(),
        Some(&b"bee"[..])
    );
    assert_eq!(
        destination.contents("notes/c").as_deref(),
        Some(&b"see"[..])
    );
    assert_eq!(
        destination
            .meta("reports/a")
            .and_then(|meta| meta.content_type),
        Some("application/octet-stream".to_owned())
    );
}

#[tokio::test]
async fn export_rejects_oversized_selection_before_copying() {
    let source = MemoryStore::default();
    source.insert("reports/a", b"aa", Some(at(1)));
    source.insert("reports/b", b"bb", Some(at(2)));
    let destination = MemoryStore::default();

    let error = export_prefix(&source, &destination, None, &ExportLimits::new(1, 1 << 20))
        .await
        .err()
        .unwrap_or_else(|| panic!("expected a limit error"));

    assert!(matches!(
        error,
        LifecycleError::LimitExceeded {
            operation: "export prefix",
            limit: "objects"
        }
    ));
    assert!(destination.keys().is_empty());
}

#[tokio::test]
async fn export_aborts_on_read_failure() {
    let source = MemoryStore::default();
    source.insert("reports/a", b"aa", Some(at(1)));
    source.insert("reports/b", b"bb", Some(at(2)));
    source.fail_get("reports/b");
    let destination = MemoryStore::default();

    let error = export_prefix(&source, &destination, None, &ExportLimits::default())
        .await
        .err()
        .unwrap_or_else(|| panic!("expected a read error"));

    assert!(matches!(
        error,
        LifecycleError::Storage(StorageError::Io {
            operation: "read object",
            ..
        })
    ));
    assert_eq!(destination.keys(), ["reports/a"]);
}

#[tokio::test]
async fn tenant_scoped_export_only_moves_the_requested_tenant() {
    let source_dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let archive_dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let source = LocalFileStore::open(source_dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let archive = LocalFileStore::open(archive_dir.path())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let acme = TenantObjectStore::new(
        source.clone(),
        TenantId::new("acme").unwrap_or_else(|error| panic!("{error}")),
    );
    let globex = TenantObjectStore::new(
        source.clone(),
        TenantId::new("globex").unwrap_or_else(|error| panic!("{error}")),
    );
    let key = ObjectKey::new("reports/annual.txt").unwrap_or_else(|error| panic!("{error}"));
    acme.put(&key, Some("text/plain"), bytes_stream("acme"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    globex
        .put(&key, Some("text/plain"), bytes_stream("globex"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let report = export_prefix(&acme, &archive, None, &ExportLimits::default())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(report.objects, 1);
    assert_eq!(report.keys, ["reports/annual.txt"]);
    assert_eq!(read_all(&archive, &key).await, b"acme");
    assert_eq!(read_all(&globex, &key).await, b"globex");
}
