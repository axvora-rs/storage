use jiff::Timestamp;

use crate::local_write;
use crate::{ObjectMeta, StorageError};

/// Fail-closed ceiling for local object listings (aligned with remote page caps).
#[cfg(not(test))]
pub(crate) const MAX_LOCAL_LIST_OBJECTS: usize = 100_000;
/// Tight budget in unit tests so the fail-closed path is exercised quickly.
#[cfg(test)]
pub(crate) const MAX_LOCAL_LIST_OBJECTS: usize = 3;

enum CollectError {
    Budget,
    Io(std::io::Error),
}

impl From<std::io::Error> for CollectError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

pub(crate) fn list_objects(
    directory: &cap_std::fs::Dir,
    filter_prefix: Option<&str>,
) -> Result<Vec<ObjectMeta>, StorageError> {
    let mut objects = Vec::new();
    collect(directory, &mut String::new(), filter_prefix, &mut objects).map_err(
        |error| match error {
            CollectError::Budget => StorageError::protocol(
                "list objects",
                format!("object list exceeds budget of {MAX_LOCAL_LIST_OBJECTS}"),
            ),
            CollectError::Io(error) => StorageError::io("list objects", error),
        },
    )?;
    objects.sort_by(|left, right| left.key.cmp(&right.key));
    Ok(objects)
}

fn collect(
    directory: &cap_std::fs::Dir,
    prefix: &mut String,
    filter_prefix: Option<&str>,
    objects: &mut Vec<ObjectMeta>,
) -> Result<(), CollectError> {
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
            // Skip subtrees that cannot match the requested key prefix.
            if filter_prefix.is_none_or(|wanted| {
                prefix.starts_with(wanted) || wanted.starts_with(prefix.as_str())
            }) {
                collect(&child, prefix, filter_prefix, objects)?;
            }
            prefix.truncate(original_len);
        } else if file_type.is_file() {
            let key = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if filter_prefix.is_some_and(|wanted| !key.starts_with(wanted)) {
                continue;
            }
            if objects.len() >= MAX_LOCAL_LIST_OBJECTS {
                return Err(CollectError::Budget);
            }
            let file = directory.open(name)?;
            let metadata = file.metadata()?;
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
