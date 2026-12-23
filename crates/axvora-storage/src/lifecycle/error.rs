use std::fmt;

use thiserror::Error;

use crate::StorageError;

/// Failures from data-lifecycle operations (retention, export, deletion).
///
/// Lifecycle-specific variants live here so [`StorageError`] stays SemVer-
/// compatible with 0.2.0. Underlying store failures are carried via
/// [`LifecycleError::Storage`].
#[derive(Clone, Error)]
pub enum LifecycleError {
    #[error("storage {operation} exceeded its {limit} limit")]
    LimitExceeded {
        operation: &'static str,
        limit: &'static str,
    },
    #[error("deletion confirmation does not match the requested scope")]
    ConfirmationRequired,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl fmt::Debug for LifecycleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitExceeded { operation, limit } => formatter
                .debug_struct("LimitExceeded")
                .field("operation", operation)
                .field("limit", limit)
                .finish(),
            Self::ConfirmationRequired => formatter.write_str("ConfirmationRequired"),
            Self::Storage(error) => formatter.debug_tuple("Storage").field(error).finish(),
        }
    }
}
