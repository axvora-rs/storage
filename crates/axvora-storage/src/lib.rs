//! Streaming object storage with a local filesystem provider.
//!
//! Large objects must never be buffered entirely in memory. [`ObjectStore`]
//! therefore exchanges [`ByteStream`] values for reads and writes, and callers
//! are expected to stream uploads and downloads end to end. Keys are validated
//! to prevent path traversal; a key can never escape the configured root.
//!
//! S3 and Azure limit XML responses to 16 MiB each. Listings exceeding
//! 128 MiB of XML or 1,024 pages return [`StorageError::Io`] without partial
//! results. Use a narrower prefix for large listings. Object downloads stream
//! independently of these limits.

use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use jiff::Timestamp;
use tokio_util::io::ReaderStream;

mod error;
pub mod lifecycle;
mod local_write;
pub use error::StorageError;

#[cfg(feature = "azure")]
pub mod azure;
#[cfg(any(feature = "s3", feature = "azure"))]
mod response;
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
            .filter(|meta| meta.key.starts_with(&store_prefix))
            .map(|meta| self.scoped_meta(meta))
            .collect()
    }
}

/// A local filesystem provider. Suitable for development, tests, and
/// single-node embedded deployments. Remote object stores implement the same
/// trait behind their own crates.
///
/// Uploads become visible by renaming a staged file after the stream completes.
/// Cancellation during the final rename may still commit the object. A flush
/// does not guarantee crash durability; replacement preserves permission bits
/// but may change ownership, ACLs and extended attributes. After a process crash,
/// unused files may remain in the `.AXVORA STAGING` directory. On Unix its
/// ownership and mode are checked. On other platforms the caller must secure
/// the root and its inherited ACLs against other users. The root must be
/// controlled by the application; external writers can change objects.
#[derive(Clone, Debug)]
pub struct LocalFileStore {
    root: PathBuf,
    directory: Arc<cap_std::fs::Dir>,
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
            .map_err(|error| StorageError::io("create root", error))?;
        let root = tokio::fs::canonicalize(&root)
            .await
            .map_err(|error| StorageError::io("canonicalize root", error))?;
        let directory_path = root.clone();
        let directory = tokio::task::spawn_blocking(move || {
            cap_std::fs::Dir::open_ambient_dir(directory_path, cap_std::ambient_authority())
        })
        .await
        .map_err(|error| StorageError::io("open root dir", error))?
        .map_err(|error| StorageError::io("open root dir", error))?;
        Ok(Self {
            root,
            directory: Arc::new(directory),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn relative(key: &ObjectKey) -> PathBuf {
        key.to_relative_path()
    }
}

#[async_trait]
impl ObjectStore for LocalFileStore {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        let size =
            local_write::write(Arc::clone(&self.directory), Self::relative(key), stream).await?;
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            modified: Some(Timestamp::now()),
            content_type: content_type.map(str::to_owned),
        })
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let directory = Arc::clone(&self.directory);
        let path = Self::relative(key);
        let file = tokio::task::spawn_blocking(move || directory.open(path))
            .await
            .map_err(|error| StorageError::io("read object", error))?
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => StorageError::NotFound(key.to_string()),
                _ => StorageError::io("read object", error),
            })?;
        let file = tokio::fs::File::from_std(file.into_std());
        let metadata = file
            .metadata()
            .await
            .map_err(|error| StorageError::io("read object metadata", error))?;
        let modified = metadata
            .modified()
            .ok()
            .and_then(|modified| Timestamp::try_from(modified).ok());
        let meta = ObjectMeta {
            key: key.to_string(),
            size: metadata.len(),
            modified,
            content_type: None,
        };
        let stream = ReaderStream::new(file)
            .map(|chunk| chunk.map_err(|error| StorageError::io("read object stream", error)));
        Ok((meta, Box::pin(stream)))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let directory = Arc::clone(&self.directory);
        let path = Self::relative(key);
        let file = tokio::task::spawn_blocking(move || directory.open(path))
            .await
            .map_err(|error| StorageError::io("stat object", error))?
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => StorageError::NotFound(key.to_string()),
                _ => StorageError::io("stat object", error),
            })?;
        let metadata = file
            .metadata()
            .map_err(|error| StorageError::io("stat object metadata", error))?;
        let modified = metadata
            .modified()
            .ok()
            .and_then(|modified| Timestamp::try_from(modified.into_std()).ok());
        Ok(ObjectMeta {
            key: key.to_string(),
            size: metadata.len(),
            modified,
            content_type: None,
        })
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let directory = Arc::clone(&self.directory);
        let path = Self::relative(key);
        tokio::task::spawn_blocking(move || directory.remove_file(path))
            .await
            .map_err(|error| StorageError::io("delete object", error))?
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => StorageError::NotFound(key.to_string()),
                _ => StorageError::io("delete object", error),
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
        let directory = Arc::clone(&self.directory);
        let mut objects = tokio::task::spawn_blocking(move || {
            let mut objects = Vec::new();
            collect(&directory, &mut String::new(), &mut objects)?;
            Ok::<_, std::io::Error>(objects)
        })
        .await
        .map_err(|error| StorageError::io("list objects", error))?
        .map_err(|error| StorageError::io("list objects", error))?;
        if let Some(prefix) = prefix {
            objects.retain(|object| object.key.starts_with(prefix));
        }
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(objects)
    }
}

fn collect(
    directory: &cap_std::fs::Dir,
    prefix: &mut String,
    objects: &mut Vec<ObjectMeta>,
) -> std::io::Result<()> {
    for entry in directory.entries()? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.eq_ignore_ascii_case(local_write::STAGING_NAME) {
            continue;
        }
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            let child = directory.open_dir(name)?;
            let original_len = prefix.len();
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(name);
            collect(&child, prefix, objects)?;
            prefix.truncate(original_len);
        } else if file_type.is_file() {
            let file = directory.open(name)?;
            let metadata = file.metadata()?;
            let key = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            objects.push(ObjectMeta {
                key,
                size: metadata.len(),
                modified: metadata
                    .modified()
                    .ok()
                    .and_then(|modified| Timestamp::try_from(modified.into_std()).ok()),
                content_type: None,
            });
        }
    }
    Ok(())
}

/// Streams an in-memory byte slice as a single-chunk [`ByteStream`].
pub fn bytes_stream(bytes: impl Into<Bytes>) -> ByteStream {
    let bytes = bytes.into();
    Box::pin(futures_util::stream::once(async move { Ok(bytes) }))
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
