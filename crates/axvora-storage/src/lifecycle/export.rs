use crate::{ObjectKey, ObjectStore};

use super::LifecycleError;

/// Bounds for one export. The selection is validated before anything is
/// copied, so an oversized export never starts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExportLimits {
    pub max_objects: usize,
    pub max_bytes: u64,
}

impl Default for ExportLimits {
    fn default() -> Self {
        Self {
            max_objects: 10_000,
            max_bytes: 1 << 40,
        }
    }
}

impl ExportLimits {
    pub fn new(max_objects: usize, max_bytes: u64) -> Self {
        Self {
            max_objects,
            max_bytes,
        }
    }
}

/// Evidence of a completed export: every listed key was copied.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ExportReport {
    pub objects: usize,
    pub bytes: u64,
    pub keys: Vec<String>,
}

/// Copies every object under `prefix` from `source` to `destination`.
///
/// Object bodies are streamed directly between providers and never buffered
/// whole. The listing is bounds-checked before the first copy. A provider
/// error aborts the export (the destination may then hold a partial copy;
/// re-running is safe because keys are overwritten idempotently).
pub async fn export_prefix<S: ObjectStore, D: ObjectStore>(
    source: &S,
    destination: &D,
    prefix: Option<&str>,
    limits: &ExportLimits,
) -> Result<ExportReport, LifecycleError> {
    let mut objects = source.list(prefix).await?;
    if let Some(prefix) = prefix {
        objects.retain(|object| object.key.starts_with(prefix));
    }
    objects.sort_by(|left, right| left.key.cmp(&right.key));
    let bytes = objects
        .iter()
        .fold(0u64, |total, object| total.saturating_add(object.size));
    if objects.len() > limits.max_objects {
        return Err(LifecycleError::LimitExceeded {
            operation: "export prefix",
            limit: "objects",
        });
    }
    if bytes > limits.max_bytes {
        return Err(LifecycleError::LimitExceeded {
            operation: "export prefix",
            limit: "bytes",
        });
    }
    let mut report = ExportReport::default();
    for object in objects {
        let key = ObjectKey::new(object.key)?;
        let (meta, body) = source.get(&key).await?;
        let written = destination
            .put(&key, meta.content_type.as_deref(), body)
            .await?;
        report.objects += 1;
        report.bytes = report.bytes.saturating_add(written.size);
        report.keys.push(key.as_str().to_owned());
    }
    Ok(report)
}
