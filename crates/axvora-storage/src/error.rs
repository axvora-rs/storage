use std::fmt;
use std::sync::Arc;

use thiserror::Error;

#[derive(Debug, Error)]
#[error("{message}")]
struct StorageMessageError {
    message: String,
}

/// Storage failures. Display and Debug omit keys, paths and provider errors;
/// callers can inspect the typed fields or error source when appropriate.
#[derive(Clone, Error)]
pub enum StorageError {
    #[error("invalid object key")]
    InvalidKey(String),
    #[error("invalid storage root")]
    InvalidRoot(String),
    #[error("object was not found")]
    NotFound(String),
    #[error("storage I/O failed during {operation}")]
    Io {
        operation: &'static str,
        #[source]
        source: Arc<dyn std::error::Error + Send + Sync>,
    },
    #[error("storage operation was cancelled")]
    Cancelled,
    #[error("storage store is shutting down")]
    ShuttingDown,
    #[error("storage {operation} exceeded its {limit} limit")]
    LimitExceeded {
        operation: &'static str,
        limit: &'static str,
    },
    #[error("deletion confirmation does not match the requested scope")]
    ConfirmationRequired,
    #[error("{operation}; multipart cleanup also failed: {cleanup}")]
    CleanupFailed {
        #[source]
        operation: Box<StorageError>,
        cleanup: Box<StorageError>,
    },
}

impl fmt::Debug for StorageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKey(_) => formatter.write_str("InvalidKey([redacted])"),
            Self::InvalidRoot(_) => formatter.write_str("InvalidRoot([redacted])"),
            Self::NotFound(_) => formatter.write_str("NotFound([redacted])"),
            Self::Io { operation, .. } => formatter
                .debug_struct("Io")
                .field("operation", operation)
                .finish_non_exhaustive(),
            Self::Cancelled => formatter.write_str("Cancelled"),
            Self::ShuttingDown => formatter.write_str("ShuttingDown"),
            Self::LimitExceeded { operation, limit } => formatter
                .debug_struct("LimitExceeded")
                .field("operation", operation)
                .field("limit", limit)
                .finish(),
            Self::ConfirmationRequired => formatter.write_str("ConfirmationRequired"),
            Self::CleanupFailed { operation, cleanup } => formatter
                .debug_struct("CleanupFailed")
                .field("operation", operation)
                .field("cleanup", cleanup)
                .finish(),
        }
    }
}

impl StorageError {
    pub(crate) fn io(
        operation: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Io {
            operation,
            source: Arc::new(source),
        }
    }

    pub(crate) fn protocol(operation: &'static str, message: impl Into<String>) -> Self {
        Self::io(
            operation,
            StorageMessageError {
                message: message.into(),
            },
        )
    }
}
