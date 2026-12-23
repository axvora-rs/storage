//! Data-lifecycle primitives: retention, tenant-scoped export and controlled
//! deletion.
//!
//! Every operation is bounded and fails closed: a selection that exceeds its
//! configured object or byte budget is rejected before anything is deleted or
//! copied, and a provider error aborts the run instead of being swallowed.
//! Metadata without a modification time is never expired automatically.

mod deletion;
mod error;
mod export;
mod retention;

pub use deletion::{
    DeleteOutcome, DeletionAudit, DeletionEvent, DeletionPolicy, DeletionReport, DeletionRequest,
    NoopAudit, delete_objects, delete_prefix,
};
pub use error::LifecycleError;
pub use export::{ExportLimits, ExportReport, export_prefix};
pub use retention::{RetentionPlan, RetentionPolicy, RetentionReport, enforce_retention};

/// Returns whether `key` starts with any of the protected prefixes.
pub(crate) fn matches_prefix(key: &str, prefixes: &[String]) -> bool {
    prefixes
        .iter()
        .any(|prefix| key.starts_with(prefix.as_str()))
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
