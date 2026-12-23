use crate::{ObjectKey, ObjectMeta, ObjectStore, StorageError};

use super::LifecycleError;
use super::matches_prefix;

/// Bounds and protected prefixes applied to every deletion run.
///
/// A run that would exceed `max_objects` or `max_bytes` is rejected before any
/// object is deleted. Keys under `protected_prefixes` are never deleted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeletionPolicy {
    pub max_objects: usize,
    pub max_bytes: u64,
    pub protected_prefixes: Vec<String>,
}

impl Default for DeletionPolicy {
    fn default() -> Self {
        Self {
            max_objects: 1_000,
            max_bytes: 1 << 30,
            protected_prefixes: Vec::new(),
        }
    }
}

impl DeletionPolicy {
    pub fn new(max_objects: usize, max_bytes: u64) -> Self {
        Self {
            max_objects,
            max_bytes,
            ..Self::default()
        }
    }

    /// Protects every key under `prefix` from deletion.
    pub fn protect(mut self, prefix: impl Into<String>) -> Self {
        self.protected_prefixes.push(prefix.into());
        self
    }

    pub fn protects(&self, key: &str) -> bool {
        matches_prefix(key, &self.protected_prefixes)
    }
}

/// What happened to one object during a deletion run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeleteOutcome {
    /// The provider confirmed the object was removed.
    Deleted,
    /// The object was already gone; treated as success for idempotent retries.
    AlreadyAbsent,
    /// A protected prefix matched, so the object was left in place.
    Protected,
    /// The run was a dry run and the object would have been deleted.
    Planned,
}

impl DeleteOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Deleted => "deleted",
            Self::AlreadyAbsent => "already-absent",
            Self::Protected => "protected",
            Self::Planned => "planned",
        }
    }
}

/// One auditable deletion decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeletionEvent<'a> {
    pub key: &'a str,
    pub outcome: DeleteOutcome,
}

/// Receives one event per object considered by a deletion run.
pub trait DeletionAudit: Send + Sync {
    fn record(&self, event: DeletionEvent<'_>);
}

/// Audit sink that discards events.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopAudit;

impl DeletionAudit for NoopAudit {
    fn record(&self, _: DeletionEvent<'_>) {}
}

/// Tally of one deletion run.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DeletionReport {
    pub deleted: usize,
    pub already_absent: usize,
    pub protected: usize,
    pub planned: usize,
}

impl DeletionReport {
    /// Objects removed or proven absent.
    pub fn removed(&self) -> usize {
        self.deleted + self.already_absent
    }
}

/// A prefix deletion request. `confirmation` must equal `prefix` exactly, so a
/// caller cannot delete a scope it did not explicitly name.
#[derive(Clone, Copy, Debug)]
pub struct DeletionRequest<'a> {
    pub prefix: &'a str,
    pub confirmation: &'a str,
    pub dry_run: bool,
}

impl<'a> DeletionRequest<'a> {
    pub fn new(prefix: &'a str, confirmation: &'a str) -> Self {
        Self {
            prefix,
            confirmation,
            dry_run: false,
        }
    }

    pub fn dry_run(mut self) -> Self {
        self.dry_run = true;
        self
    }
}

/// Deletes every object under the requested prefix after checking the
/// confirmation token and the configured bounds.
pub async fn delete_prefix<S: ObjectStore>(
    store: &S,
    request: &DeletionRequest<'_>,
    policy: &DeletionPolicy,
    audit: &dyn DeletionAudit,
) -> Result<DeletionReport, LifecycleError> {
    if request.prefix.is_empty() || request.confirmation != request.prefix {
        return Err(LifecycleError::ConfirmationRequired);
    }
    // Reject traversal or malformed prefixes before touching the store.
    ObjectKey::new(request.prefix.trim_end_matches('/').to_owned())?;
    let objects = store.list(Some(request.prefix)).await?;
    let objects: Vec<ObjectMeta> = objects
        .into_iter()
        .filter(|meta| meta.key.starts_with(request.prefix))
        .collect();
    delete_objects(store, &objects, policy, request.dry_run, audit).await
}

/// Deletes a known set of objects, applying protection, bounds, audit and
/// idempotency. The whole set is validated before the first deletion.
pub async fn delete_objects<S: ObjectStore>(
    store: &S,
    objects: &[ObjectMeta],
    policy: &DeletionPolicy,
    dry_run: bool,
    audit: &dyn DeletionAudit,
) -> Result<DeletionReport, LifecycleError> {
    let mut report = DeletionReport::default();
    let mut selected = Vec::new();
    let mut bytes = 0u64;
    for object in objects {
        if policy.protects(&object.key) {
            report.protected += 1;
            audit.record(DeletionEvent {
                key: &object.key,
                outcome: DeleteOutcome::Protected,
            });
            continue;
        }
        bytes = bytes.saturating_add(object.size);
        selected.push(object);
    }
    if selected.len() > policy.max_objects {
        return Err(LifecycleError::LimitExceeded {
            operation: "delete objects",
            limit: "objects",
        });
    }
    if bytes > policy.max_bytes {
        return Err(LifecycleError::LimitExceeded {
            operation: "delete objects",
            limit: "bytes",
        });
    }
    let keys: Vec<ObjectKey> = selected
        .iter()
        .map(|object| ObjectKey::new(object.key.clone()))
        .collect::<Result<_, _>>()?;
    for (object, key) in selected.iter().zip(keys.iter()) {
        if dry_run {
            report.planned += 1;
            audit.record(DeletionEvent {
                key: &object.key,
                outcome: DeleteOutcome::Planned,
            });
            continue;
        }
        let outcome = match store.delete(key).await {
            Ok(()) => {
                report.deleted += 1;
                DeleteOutcome::Deleted
            }
            Err(StorageError::NotFound(_)) => {
                report.already_absent += 1;
                DeleteOutcome::AlreadyAbsent
            }
            Err(error) => return Err(LifecycleError::Storage(error)),
        };
        audit.record(DeletionEvent {
            key: &object.key,
            outcome,
        });
    }
    Ok(report)
}
