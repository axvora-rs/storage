//! Streaming object storage with a local filesystem provider.
//!
//! Large objects must never be buffered entirely in memory. [`ObjectStore`]
//! therefore exchanges [`ByteStream`] values for reads and writes, and callers
//! are expected to stream uploads and downloads end to end. Keys are validated
//! to prevent path traversal; a key can never escape the configured root.

use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use jiff::Timestamp;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;

#[cfg(feature = "azure")]
pub mod azure;
#[cfg(feature = "s3")]
pub mod s3;

/// A stream of object bytes. Errors are surfaced per chunk.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>;

/// Metadata describing a stored object.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    pub modified: Option<Timestamp>,
    pub content_type: Option<String>,
}

/// An object key proven safe for filesystem and URL use.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// Accepts slash-separated, lowercase, relative keys. Segments may contain
    /// letters, digits, `.`, `_`, and `-`, but never `.` or `..` alone.
    pub fn new(value: impl Into<String>) -> Result<Self, StorageError> {
        let value = value.into();
        if value.is_empty() || value.len() > 1024 || value.starts_with('/') {
            return Err(StorageError::InvalidKey(value));
        }
        for segment in value.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(StorageError::InvalidKey(value.clone()));
            }
            if !segment.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            }) {
                return Err(StorageError::InvalidKey(value.clone()));
            }
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn to_relative_path(&self) -> PathBuf {
        // Every segment was validated above, so joining cannot escape the root.
        self.0.split('/').collect()
    }
}

impl std::fmt::Display for ObjectKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Storage operations shared by every provider.
#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Streams an object into storage. Implementations must not collect the
    /// whole stream first.
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError>;

    /// Opens an object for streaming reads.
    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError>;

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError>;

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError>;

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError>;
}

/// Object-store view that confines every operation to one tenant prefix.
///
/// The wrapped store must be private to trusted application code: callers
/// that can access it directly can bypass this view.
pub struct TenantObjectStore<S> {
    inner: S,
    prefix: String,
}

impl<S> TenantObjectStore<S> {
    pub fn new(inner: S, tenant: TenantId) -> Self {
        Self {
            inner,
            prefix: format!("tenants/{tenant}/"),
        }
    }

    fn scoped_key(&self, key: &ObjectKey) -> Result<ObjectKey, StorageError> {
        ObjectKey::new(format!("{}{key}", self.prefix))
    }

    fn scoped_meta(&self, mut meta: ObjectMeta) -> Result<ObjectMeta, StorageError> {
        let Some(key) = meta.key.strip_prefix(&self.prefix) else {
            return Err(StorageError::InvalidKey(meta.key));
        };
        meta.key = key.to_owned();
        Ok(meta)
    }

    fn unscoped_error(&self, error: StorageError, key: &ObjectKey) -> StorageError {
        match error {
            StorageError::NotFound(_) => StorageError::NotFound(key.to_string()),
            error => error,
        }
    }
}

#[async_trait]
impl<S: ObjectStore> ObjectStore for TenantObjectStore<S> {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        let scoped = self.scoped_key(key)?;
        self.inner
            .put(&scoped, content_type, stream)
            .await
            .map_err(|error| self.unscoped_error(error, key))
            .and_then(|meta| self.scoped_meta(meta))
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let scoped = self.scoped_key(key)?;
        let (meta, stream) = self
            .inner
            .get(&scoped)
            .await
            .map_err(|error| self.unscoped_error(error, key))?;
        Ok((self.scoped_meta(meta)?, stream))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let scoped = self.scoped_key(key)?;
        self.inner
            .head(&scoped)
            .await
            .map_err(|error| self.unscoped_error(error, key))
            .and_then(|meta| self.scoped_meta(meta))
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let scoped = self.scoped_key(key)?;
        self.inner
            .delete(&scoped)
            .await
            .map_err(|error| self.unscoped_error(error, key))
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        let suffix = prefix.unwrap_or_default();
        let normalized_suffix = suffix.trim_end_matches('/');
        if !normalized_suffix.is_empty() {
            ObjectKey::new(normalized_suffix.to_owned())?;
        }
        let store_prefix = format!("{}{normalized_suffix}", self.prefix);
        self.inner
            .list(Some(&store_prefix))
            .await?
            .into_iter()
            .filter(|meta| meta.key.starts_with(&self.prefix))
            .map(|meta| self.scoped_meta(meta))
            .collect()
    }
}

/// A local filesystem provider. Suitable for development, tests, and
/// single-node embedded deployments. Remote object stores implement the same
/// trait behind their own crates.
#[derive(Clone, Debug)]
pub struct LocalFileStore {
    root: PathBuf,
}

impl LocalFileStore {
    /// Creates a store rooted at `root`, creating the directory if needed.
    pub async fn open(root: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let root = root.into();
        if root
            .components()
            .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(StorageError::InvalidRoot(root.display().to_string()));
        }
        tokio::fs::create_dir_all(&root)
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        let root = tokio::fs::canonicalize(&root)
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn absolute(&self, key: &ObjectKey) -> PathBuf {
        self.root.join(key.to_relative_path())
    }
}

#[async_trait]
impl ObjectStore for LocalFileStore {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        mut stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        let path = self.absolute(key);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|error| StorageError::Io(error.to_string()))?;
        }
        let mut file = tokio::fs::File::create(&path)
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size += chunk.len() as u64;
            file.write_all(&chunk)
                .await
                .map_err(|error| StorageError::Io(error.to_string()))?;
        }
        file.flush()
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            modified: Some(Timestamp::now()),
            content_type: content_type.map(str::to_owned),
        })
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let meta = self.head(key).await?;
        let file = tokio::fs::File::open(self.absolute(key))
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        let stream = ReaderStream::new(file)
            .map(|chunk| chunk.map_err(|error| StorageError::Io(error.to_string())));
        Ok((meta, Box::pin(stream)))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let path = self.absolute(key);
        let metadata = tokio::fs::metadata(&path)
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => StorageError::NotFound(key.to_string()),
                _ => StorageError::Io(error.to_string()),
            })?;
        let modified = metadata
            .modified()
            .ok()
            .and_then(|modified| Timestamp::try_from(modified).ok());
        Ok(ObjectMeta {
            key: key.to_string(),
            size: metadata.len(),
            modified,
            content_type: None,
        })
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        tokio::fs::remove_file(self.absolute(key))
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => StorageError::NotFound(key.to_string()),
                _ => StorageError::Io(error.to_string()),
            })
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        if let Some(prefix) = prefix {
            // Validate the prefix with the same rules as a key; a prefix may
            // omit trailing content but must not contain traversal segments.
            for segment in prefix.split('/').filter(|segment| !segment.is_empty()) {
                if segment == "." || segment == ".." {
                    return Err(StorageError::InvalidKey(prefix.to_owned()));
                }
            }
        }
        let mut objects = Vec::new();
        let root = self.root.clone();
        let dir = self.root.clone();
        collect(&dir, &root, &mut objects).await?;
        if let Some(prefix) = prefix {
            objects.retain(|object| object.key.starts_with(prefix));
        }
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(objects)
    }
}

fn collect<'a>(
    dir: &'a Path,
    root: &'a Path,
    objects: &'a mut Vec<ObjectMeta>,
) -> Pin<Box<dyn Future<Output = Result<(), StorageError>> + Send + 'a>> {
    Box::pin(async move {
        let mut entries = tokio::fs::read_dir(dir)
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?
        {
            let path = entry.path();
            let file_type = entry
                .file_type()
                .await
                .map_err(|error| StorageError::Io(error.to_string()))?;
            if file_type.is_dir() {
                collect(&path, root, objects).await?;
            } else if file_type.is_file() {
                let relative = path
                    .strip_prefix(root)
                    .map_err(|error| StorageError::Io(error.to_string()))?;
                let key = relative
                    .components()
                    .filter_map(|component| match component {
                        Component::Normal(value) => value.to_str(),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                let metadata = entry
                    .metadata()
                    .await
                    .map_err(|error| StorageError::Io(error.to_string()))?;
                objects.push(ObjectMeta {
                    key,
                    size: metadata.len(),
                    modified: metadata
                        .modified()
                        .ok()
                        .and_then(|modified| Timestamp::try_from(modified).ok()),
                    content_type: None,
                });
            }
        }
        Ok(())
    })
}

/// Storage failures.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum StorageError {
    #[error("invalid object key `{0}`")]
    InvalidKey(String),
    #[error("invalid storage root `{0}`")]
    InvalidRoot(String),
    #[error("object `{0}` was not found")]
    NotFound(String),
    #[error("storage I/O failed: {0}")]
    Io(String),
}

/// Streams an in-memory byte slice as a single-chunk [`ByteStream`].
pub fn bytes_stream(bytes: impl Into<Bytes>) -> ByteStream {
    let bytes = bytes.into();
    Box::pin(futures_util::stream::once(async move { Ok(bytes) }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trips_streamed_objects() {
        let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
        let store = LocalFileStore::open(dir.path())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let key =
            ObjectKey::new("tenant/acme/report.txt").unwrap_or_else(|error| panic!("{error}"));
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
        assert_eq!(
            store.head(&key).await,
            Err(StorageError::NotFound("tenant/acme/report.txt".to_owned()))
        );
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
        assert_eq!(
            acme.head(
                &ObjectKey::new("tenants/globex/reports/annual.txt")
                    .unwrap_or_else(|error| panic!("{error}"))
            )
            .await,
            Err(StorageError::NotFound(
                "tenants/globex/reports/annual.txt".to_owned()
            ))
        );
        acme.delete(&key)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(globex.head(&key).await.is_ok());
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
}
