//! S3-compatible object storage (AWS S3, MinIO, and similar).
//!
//! Requests are signed with AWS Signature Version 4 and sent over HTTPS by
//! default. Path-style addressing is the default because it works with MinIO
//! and local endpoints; virtual-hosted style can be enabled for AWS.
//!
//! Uploads use bounded buffering: small objects use `PutObject`, while larger
//! streams use S3 multipart upload. Upload bodies are signed with their SHA-256
//! hash. Read, head, delete, and list requests sign the empty-payload hash.
//!
//! No S3 server is required at compile time. The request builder and list
//! response parser are unit-tested, and the full request/response flow is
//! exercised against an in-process mock HTTP server.
//!
//! Returned upload failures and caller cancellation trigger an abort request.
//! The store owns a bounded number of upload workers
//! ([`S3Config::max_active_uploads`], four by default); call
//! [`S3Store::shutdown`] to cancel and join them before dropping the store. A
//! process crash or abrupt drop can still leave incomplete multipart uploads,
//! so configure an S3 lifecycle rule as a final recovery measure.

use std::sync::Arc;

use async_trait::async_trait;
use axvora_integration::sigv4::uri_encode;
use bytes::Bytes;
use futures_util::StreamExt as _;
use jiff::Timestamp;
mod object_store;
use tokio::sync::{Mutex, Semaphore, oneshot, watch};

use crate::{ByteStream, ObjectKey, ObjectMeta, ObjectStore, StorageError};

mod request;

#[cfg(test)]
use request::{
    DEFAULT_MAX_ACTIVE_UPLOADS, DEFAULT_MULTIPART_PART_SIZE, MIN_MULTIPART_PART_SIZE,
    S3_MAX_MULTIPART_PARTS,
};
pub use request::{EMPTY_SHA256, S3Config, S3Request, build_request};

#[derive(Clone)]
pub struct S3Store {
    transport: Arc<S3Transport>,
    uploads: Arc<UploadTaskGroup>,
}

#[derive(Clone, Debug)]
struct S3Transport {
    config: S3Config,
    client: reqwest::Client,
}

#[derive(Debug)]
struct UploadTaskGroup {
    permits: Arc<Semaphore>,
    state: Mutex<UploadTaskState>,
    shutdown_lock: Mutex<()>,
}

#[derive(Debug, Default)]
struct UploadTaskState {
    shutting_down: bool,
    shutdown_complete: bool,
    shutdown_error: Option<StorageError>,
    workers: Vec<UploadWorker>,
}

#[derive(Debug)]
struct UploadWorker {
    cancellation: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<Option<StorageError>>,
    joined: bool,
}

struct CallerCancellationGuard {
    cancellation: watch::Sender<bool>,
    armed: bool,
}

impl Drop for CallerCancellationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.cancellation.send_replace(true);
        }
    }
}

impl Drop for UploadTaskGroup {
    fn drop(&mut self) {
        self.permits.close();
        for worker in self.state.get_mut().workers.drain(..) {
            worker.cancellation.send_replace(true);
            worker.handle.abort();
        }
    }
}

struct UploadedPart {
    number: usize,
    etag: String,
}

impl S3Store {
    pub fn new(config: S3Config) -> Result<Self, StorageError> {
        config.validate_endpoint()?;
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|error| StorageError::io("build s3 client", error))?;
        let max_active_uploads = config.max_active_uploads;
        Ok(Self {
            transport: Arc::new(S3Transport { config, client }),
            uploads: Arc::new(UploadTaskGroup {
                permits: Arc::new(Semaphore::new(max_active_uploads)),
                state: Mutex::new(UploadTaskState::default()),
                shutdown_lock: Mutex::new(()),
            }),
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.transport.config
    }

    /// Cancels and joins active uploads, aborting initiated multipart uploads.
    /// New writes fail after shutdown begins. Call this before dropping the store.
    pub async fn shutdown(&self) -> Result<(), StorageError> {
        let _shutdown_guard = self.uploads.shutdown_lock.lock().await;
        let mut state = self.uploads.state.lock().await;
        if state.shutdown_complete {
            return state.shutdown_error.clone().map_or(Ok(()), Err);
        }
        state.shutting_down = true;
        self.uploads.permits.close();
        for worker in &state.workers {
            worker.cancellation.send_replace(true);
        }

        // Keep handles in owner state while joining. If this shutdown future is
        // cancelled, another call can resume draining without detaching tasks.
        for index in 0..state.workers.len() {
            if state.workers[index].joined {
                continue;
            }
            let result = (&mut state.workers[index].handle).await;
            state.workers[index].joined = true;
            match result {
                Ok(Some(error)) => {
                    state.shutdown_error.get_or_insert(error);
                }
                Ok(None) => {}
                Err(error) => {
                    state.shutdown_error.get_or_insert_with(|| {
                        StorageError::protocol(
                            "put s3 object",
                            format!("S3 upload worker failed: {error}"),
                        )
                    });
                }
            }
        }

        state.workers.clear();
        state.shutdown_complete = true;
        state.shutdown_error.clone().map_or(Ok(()), Err)
    }

    async fn reap_completed_uploads(&self) -> Result<(), StorageError> {
        let completed = {
            let mut state = self.uploads.state.lock().await;
            if let Some(error) = &state.shutdown_error {
                return Err(error.clone());
            }
            let mut completed = Vec::new();
            let mut index = 0;
            while index < state.workers.len() {
                if state.workers[index].handle.is_finished() {
                    completed.push(state.workers.swap_remove(index));
                } else {
                    index += 1;
                }
            }
            completed
        };

        let mut failure = None;
        for worker in completed {
            match worker.handle.await {
                Ok(Some(error)) => {
                    failure.get_or_insert(error);
                }
                Ok(None) => {}
                Err(error) => {
                    failure.get_or_insert_with(|| {
                        StorageError::protocol(
                            "put s3 object",
                            format!("S3 upload worker failed: {error}"),
                        )
                    });
                }
            }
        }
        if let Some(error) = failure {
            let mut state = self.uploads.state.lock().await;
            state.shutdown_error = Some(error.clone());
            return Err(error);
        }
        Ok(())
    }

    async fn put_stream(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        self.reap_completed_uploads().await?;
        let permit = Arc::clone(&self.uploads.permits)
            .acquire_owned()
            .await
            .map_err(|_| StorageError::ShuttingDown)?;
        let (cancellation, cancellation_rx) = watch::channel(false);
        let (result_tx, result_rx) = oneshot::channel();
        let transport = Arc::clone(&self.transport);
        let worker_key = key.clone();
        let content_type = content_type.map(str::to_owned);
        let worker_cancellation = cancellation_rx.clone();

        {
            let mut state = self.uploads.state.lock().await;
            if state.shutting_down {
                return Err(StorageError::ShuttingDown);
            }
            if let Some(error) = &state.shutdown_error {
                return Err(error.clone());
            }
            let handle = tokio::spawn(async move {
                let _permit = permit;
                let result = transport
                    .put_stream(
                        &worker_key,
                        content_type.as_deref(),
                        stream,
                        worker_cancellation,
                    )
                    .await;
                let cleanup_error = match &result {
                    Err(error @ StorageError::CleanupFailed { .. }) => Some(error.clone()),
                    _ => None,
                };
                let _ = result_tx.send(result);
                cleanup_error
            });
            state.workers.push(UploadWorker {
                cancellation: cancellation.clone(),
                handle,
                joined: false,
            });
        }

        let mut cancellation_guard = CallerCancellationGuard {
            cancellation,
            armed: true,
        };
        let caller_result = result_rx.await.map_err(|error| {
            StorageError::protocol(
                "storage operation",
                format!("S3 upload worker stopped before returning a result: {error}"),
            )
        });
        cancellation_guard.armed = false;
        caller_result?
    }
}

impl S3Transport {
    fn object_path(key: &ObjectKey) -> String {
        uri_encode(key.as_str(), true)
    }

    async fn send(
        &self,
        request: S3Request,
        body: Option<reqwest::Body>,
    ) -> Result<reqwest::Response, StorageError> {
        let method = reqwest::Method::from_bytes(request.method.as_bytes())
            .map_err(|error| StorageError::io("build s3 request method", error))?;
        let mut builder = self.client.request(method, &request.url);
        for (name, value) in &request.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        if let Some(body) = body {
            builder = builder.body(body);
        }
        let response = builder
            .send()
            .await
            .map_err(|error| StorageError::io("send s3 request", error.without_url()))?;
        match response.status().as_u16() {
            200..=299 => Ok(response),
            404 => Err(StorageError::NotFound("S3 object".to_owned())),
            403 => Err(StorageError::protocol("s3 request", "S3 access denied")),
            status => Err(StorageError::protocol(
                "s3 request",
                format!("S3 returned HTTP {status}"),
            )),
        }
    }

    async fn create_multipart_upload(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
    ) -> Result<String, StorageError> {
        let query = [("uploads".to_owned(), String::new())];
        let request = build_request(
            &self.config,
            "POST",
            &Self::object_path(key),
            &query,
            content_type,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.send(request, None).await?;
        let body = crate::response::XmlBudget::default().read(response).await?;
        parse_upload_id(&body)
    }

    async fn upload_multipart_part(
        &self,
        key: &ObjectKey,
        upload_id: &str,
        number: usize,
        data: Bytes,
    ) -> Result<String, StorageError> {
        let query = [
            ("partNumber".to_owned(), number.to_string()),
            ("uploadId".to_owned(), upload_id.to_owned()),
        ];
        let request = build_request(
            &self.config,
            "PUT",
            &Self::object_path(key),
            &query,
            Some("application/octet-stream"),
            &sha256_hex(&data),
            Timestamp::now(),
        )?;
        let response = self.send(request, Some(reqwest::Body::from(data))).await?;
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .ok_or_else(|| {
                StorageError::protocol(
                    "complete multipart upload",
                    "S3 multipart response omitted ETag",
                )
            })?
            .to_str()
            .map_err(|_| {
                StorageError::protocol("complete multipart upload", "S3 multipart ETag was invalid")
            })?;
        Ok(etag.to_owned())
    }

    async fn complete_multipart_upload(
        &self,
        key: &ObjectKey,
        upload_id: &str,
        parts: &[UploadedPart],
    ) -> Result<(), StorageError> {
        let query = [("uploadId".to_owned(), upload_id.to_owned())];
        let body = multipart_completion_xml(parts);
        let payload_hash = sha256_hex(body.as_bytes());
        let request = build_request(
            &self.config,
            "POST",
            &Self::object_path(key),
            &query,
            Some("application/xml"),
            &payload_hash,
            Timestamp::now(),
        )?;
        let response = self.send(request, Some(reqwest::Body::from(body))).await?;
        let body = crate::response::XmlBudget::default().read(response).await?;
        validate_completion(&body)
    }

    async fn abort_multipart_upload(
        &self,
        key: &ObjectKey,
        upload_id: &str,
    ) -> Result<(), StorageError> {
        let query = [("uploadId".to_owned(), upload_id.to_owned())];
        let request = build_request(
            &self.config,
            "DELETE",
            &Self::object_path(key),
            &query,
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        self.send(request, None).await.map(|_| ())
    }

    async fn put_stream(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
        cancellation: watch::Receiver<bool>,
    ) -> Result<ObjectMeta, StorageError> {
        let mut upload_id = None;
        let result = self
            .put_stream_inner(key, content_type, stream, &mut upload_id, cancellation)
            .await;
        match result {
            Ok(meta) => Ok(meta),
            Err(operation) => {
                if let Some(upload_id) = upload_id
                    && let Err(cleanup) = self.abort_multipart_upload(key, &upload_id).await
                {
                    return Err(StorageError::CleanupFailed {
                        operation: Box::new(operation),
                        cleanup: Box::new(cleanup),
                    });
                }
                Err(operation)
            }
        }
    }

    async fn put_stream_inner(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        mut stream: ByteStream,
        upload_id: &mut Option<String>,
        mut cancellation: watch::Receiver<bool>,
    ) -> Result<ObjectMeta, StorageError> {
        let part_size = self.config.part_size;
        let max_parts = self.config.max_parts;
        let mut buffer = Vec::with_capacity(part_size);
        let mut parts = Vec::new();
        let mut size = 0u64;

        loop {
            let next_chunk = tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    return Err(StorageError::Cancelled);
                }
                next_chunk = stream.next() => next_chunk,
            };
            let Some(chunk) = next_chunk else {
                break;
            };
            let chunk = chunk?;
            size = size.checked_add(chunk.len() as u64).ok_or_else(|| {
                StorageError::protocol("put s3 object", "S3 object size overflowed")
            })?;
            let mut remaining = chunk.as_ref();
            while !remaining.is_empty() {
                if buffer.len() == part_size {
                    let active_upload = match upload_id {
                        Some(upload_id) => upload_id.clone(),
                        None => {
                            let new_upload =
                                self.create_multipart_upload(key, content_type).await?;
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
                            Bytes::from(std::mem::take(&mut buffer)),
                        )
                        .await?;
                    if *cancellation.borrow() {
                        return Err(StorageError::Cancelled);
                    }
                    parts.push(UploadedPart { number, etag });
                    buffer = Vec::with_capacity(part_size);
                }

                let count = (part_size - buffer.len()).min(remaining.len());
                buffer.extend_from_slice(&remaining[..count]);
                remaining = &remaining[count..];
            }
        }

        if let Some(upload_id) = upload_id.as_deref() {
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
            self.complete_multipart_upload(key, upload_id, &parts)
                .await?;
        } else {
            if *cancellation.borrow() {
                return Err(StorageError::Cancelled);
            }
            let request = build_request(
                &self.config,
                "PUT",
                &Self::object_path(key),
                &[],
                content_type,
                &sha256_hex(&buffer),
                Timestamp::now(),
            )?;
            self.send(request, Some(reqwest::Body::from(buffer)))
                .await?;
        }

        Ok(ObjectMeta {
            key: key.as_str().to_owned(),
            size,
            modified: Some(Timestamp::now()),
            content_type: content_type.map(str::to_owned),
        })
    }
}

mod xml;
pub use xml::parse_list_objects;
use xml::{
    multipart_completion_xml, object_meta, parse_upload_id, sha256_hex, validate_completion,
};

#[cfg(test)]
mod tests;
