//! Multipart upload helpers for [`super::S3Transport`].

use bytes::Bytes;
use tokio::sync::watch;

use crate::{ObjectKey, StorageError};

use super::{S3Transport, UploadedPart};

impl S3Transport {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn flush_full_part(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        upload_id: &mut Option<String>,
        buffer: &mut Vec<u8>,
        parts: &mut Vec<UploadedPart>,
        part_size: usize,
        max_parts: usize,
        cancellation: &watch::Receiver<bool>,
    ) -> Result<(), StorageError> {
        let active_upload = match upload_id {
            Some(upload_id) => upload_id.clone(),
            None => {
                let new_upload = self.create_multipart_upload(key, content_type).await?;
                *upload_id = Some(new_upload.clone());
                if *cancellation.borrow() {
                    return Err(StorageError::Cancelled);
                }
                new_upload
            }
        };
        if parts.len() == max_parts {
            return Err(StorageError::protocol(
                "storage operation",
                format!("S3 multipart upload exceeded {max_parts} parts"),
            ));
        }
        let number = parts.len() + 1;
        let etag = self
            .upload_multipart_part(
                key,
                &active_upload,
                number,
                Bytes::from(std::mem::take(buffer)),
            )
            .await?;
        if *cancellation.borrow() {
            return Err(StorageError::Cancelled);
        }
        parts.push(UploadedPart { number, etag });
        *buffer = Vec::with_capacity(part_size);
        Ok(())
    }

    pub(super) async fn finish_multipart(
        &self,
        key: &ObjectKey,
        upload_id: &mut Option<String>,
        buffer: Vec<u8>,
        parts: &mut Vec<UploadedPart>,
        max_parts: usize,
        cancellation: &watch::Receiver<bool>,
    ) -> Result<(), StorageError> {
        let Some(upload_id) = upload_id.as_deref() else {
            return Ok(());
        };
        if parts.len() == max_parts {
            return Err(StorageError::protocol(
                "storage operation",
                format!("S3 multipart upload exceeded {max_parts} parts"),
            ));
        }
        let number = parts.len() + 1;
        let etag = self
            .upload_multipart_part(key, upload_id, number, Bytes::from(buffer))
            .await?;
        if *cancellation.borrow() {
            return Err(StorageError::Cancelled);
        }
        parts.push(UploadedPart { number, etag });
        if *cancellation.borrow() {
            return Err(StorageError::Cancelled);
        }
        self.complete_multipart_upload(key, upload_id, parts).await
    }
}
