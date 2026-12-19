//! Stage local uploads before replacing the destination in the same directory.

use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cap_std::fs::{Dir, OpenOptions};
use cap_tempfile::TempDir;
use futures_util::StreamExt;
use tokio::io::AsyncWriteExt;

use crate::{ByteStream, StorageError};

// Spaces cannot occur in an ObjectKey, including on case insensitive filesystems.
pub(super) const STAGING_NAME: &str = ".AXVORA STAGING";

fn staging_directory(parent: &Dir) -> io::Result<Dir> {
    #[cfg(unix)]
    let created = {
        use cap_std::fs::{DirBuilder, DirBuilderExt};
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        parent.create_dir_with(STAGING_NAME, &builder)
    };
    #[cfg(not(unix))]
    let created = parent.create_dir(STAGING_NAME);
    match created {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    let metadata = parent.symlink_metadata(STAGING_NAME)?;
    if !metadata.is_dir() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "invalid staging directory",
        ));
    }
    #[cfg(unix)]
    {
        use cap_std::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "staging directory is not private",
            ));
        }
    }
    let staging = parent.open_dir(STAGING_NAME)?;
    #[cfg(unix)]
    {
        use cap_std::fs::{MetadataExt, PermissionsExt};
        let opened = staging.dir_metadata()?;
        if opened.permissions().mode() & 0o077 != 0
            || opened.uid() != rustix::process::geteuid().as_raw()
            || opened.dev() != metadata.dev()
            || opened.ino() != metadata.ino()
        {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "staging directory is not private or changed",
            ));
        }
    }
    Ok(staging)
}

fn stage(directory: &Dir, path: &Path) -> io::Result<(Dir, TempDir, PathBuf, cap_std::fs::File)> {
    let name = path
        .file_name()
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "missing object name"))?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty());
    let parent = match parent {
        Some(parent) => {
            directory.create_dir_all(parent)?;
            directory.open_dir(parent)?
        }
        None => directory.try_clone()?,
    };
    let permissions = match parent.symlink_metadata(&name) {
        Ok(metadata) if metadata.is_file() => {
            // Rename checks directory permissions; retain the old write access
            // check before replacing an existing object.
            let mut options = OpenOptions::new();
            options.write(true);
            drop(parent.open_with(&name, &options)?);
            Some(metadata.permissions())
        }
        Ok(_) => {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "not a regular object",
            ));
        }
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    let temporary = TempDir::new_in(&staging_directory(&parent)?)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    let file = temporary.open_with("object", &options)?;
    if let Some(permissions) = permissions {
        file.set_permissions(permissions)?;
    }
    Ok((parent, temporary, name, file))
}

pub(super) async fn write(
    directory: Arc<Dir>,
    path: PathBuf,
    mut stream: ByteStream,
) -> Result<u64, StorageError> {
    let (parent, temporary, name, file) =
        tokio::task::spawn_blocking(move || stage(&directory, &path))
            .await
            .map_err(|error| StorageError::io("stage object", error))?
            .map_err(|error| StorageError::io("stage object", error))?;
    let mut file = tokio::fs::File::from_std(file.into_std());
    let mut size = 0u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        size = size.checked_add(chunk.len() as u64).ok_or_else(|| {
            StorageError::protocol("write object", "local object size overflowed")
        })?;
        file.write_all(&chunk)
            .await
            .map_err(|error| StorageError::io("write object", error))?;
    }
    file.flush()
        .await
        .map_err(|error| StorageError::io("flush object", error))?;
    drop(file);
    tokio::task::spawn_blocking(move || temporary.rename("object", &parent, name))
        .await
        .map_err(|error| StorageError::io("replace object", error))?
        .map_err(|error| StorageError::io("replace object", error))?;
    Ok(size)
}
