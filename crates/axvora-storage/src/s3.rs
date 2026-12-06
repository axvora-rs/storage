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

use std::collections::BTreeMap;

use async_trait::async_trait;
use axvora_integration::sigv4::{SignableRequest, SignedHeaders, SigningKey, sign, uri_encode};
use bytes::Bytes;
use futures_util::StreamExt as _;
use jiff::Timestamp;
use quick_xml::Reader;
use quick_xml::events::Event;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;

use crate::{ByteStream, ObjectKey, ObjectMeta, ObjectStore, StorageError};

/// Empty-payload SHA-256.
pub const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const MULTIPART_PART_SIZE: usize = 8 * 1024 * 1024;
const MAX_MULTIPART_PARTS: usize = 10_000;

/// S3 connection and credential settings.
#[derive(Clone, Debug)]
pub struct S3Config {
    /// Base endpoint such as `https://s3.eu-central-1.amazonaws.com` or
    /// `http://127.0.0.1:9000` for MinIO.
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub credentials: SigningKey,
    /// Use `bucket.host` instead of `host/bucket` addressing.
    pub virtual_hosted: bool,
    /// Allow a plain-HTTP endpoint. Only honored for loopback hosts.
    pub allow_insecure_endpoint: bool,
    pub timeout: std::time::Duration,
}

impl S3Config {
    pub fn new(
        endpoint: impl Into<String>,
        region: impl Into<String>,
        bucket: impl Into<String>,
        credentials: SigningKey,
    ) -> Result<Self, StorageError> {
        let bucket = bucket.into();
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
        {
            return Err(StorageError::InvalidRoot(format!("bucket `{bucket}`")));
        }
        Ok(Self {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            region: region.into(),
            bucket,
            credentials,
            virtual_hosted: false,
            allow_insecure_endpoint: false,
            timeout: std::time::Duration::from_secs(30),
        })
    }

    pub fn with_virtual_hosted(mut self, enabled: bool) -> Self {
        self.virtual_hosted = enabled;
        self
    }

    pub fn with_insecure_endpoint(mut self) -> Self {
        self.allow_insecure_endpoint = true;
        self
    }

    fn validate_endpoint(&self) -> Result<url::Url, StorageError> {
        let url = url::Url::parse(&self.endpoint)
            .map_err(|_| StorageError::InvalidRoot("S3 endpoint is not a URL".to_owned()))?;
        let loopback = matches!(url.host_str(), Some("127.0.0.1" | "::1" | "localhost"));
        match url.scheme() {
            "https" => {}
            "http" if loopback && self.allow_insecure_endpoint => {}
            "http" => {
                return Err(StorageError::InvalidRoot(
                    "plain-HTTP S3 endpoints require an explicit loopback opt-in".to_owned(),
                ));
            }
            _ => {
                return Err(StorageError::InvalidRoot(
                    "S3 endpoint must use http or https".to_owned(),
                ));
            }
        }
        Ok(url)
    }
}

/// One signed S3 request, ready for an HTTP client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct S3Request {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
}

/// Builds a signed request without sending it.
///
/// `path` is the raw object path (without the bucket) and `query` holds raw
/// query parameters. `payload_hash` is the SHA-256 of the body, or
/// `UNSIGNED-PAYLOAD` for streaming uploads.
pub fn build_request(
    config: &S3Config,
    method: &str,
    path: &str,
    query: &[(String, String)],
    content_type: Option<&str>,
    payload_hash: &str,
    now: Timestamp,
) -> Result<S3Request, StorageError> {
    let endpoint = config.validate_endpoint()?;
    let host = endpoint
        .host_str()
        .ok_or_else(|| StorageError::InvalidRoot("S3 endpoint has no host".to_owned()))?;
    let port = endpoint.port();
    let authority = match port {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    let (host_header, canonical_path) = if config.virtual_hosted {
        (
            format!("{}.{authority}", config.bucket),
            format!("/{}", path.trim_start_matches('/')),
        )
    } else {
        (
            authority.clone(),
            format!("/{}/{}", config.bucket, path.trim_start_matches('/')),
        )
    };
    let mut url = format!("{}://{}{}", endpoint.scheme(), host_header, canonical_path);
    if !query.is_empty() {
        url.push('?');
        url.push_str(&axvora_integration::sigv4::canonical_query(query));
    }
    let amz_date = now.strftime("%Y%m%dT%H%M%SZ").to_string();
    let mut request = SignableRequest::new(method, canonical_path)
        .header("host", host_header)
        .header("x-amz-content-sha256", payload_hash);
    request.payload_hash = payload_hash.to_owned();
    for (name, value) in query {
        request = request.query(name.clone(), value.clone());
    }
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let SignedHeaders {
        authorization,
        amz_date,
        content_sha256,
        security_token,
        ..
    } = sign(
        &config.credentials,
        &request,
        &config.region,
        "s3",
        &amz_date,
    )
    .map_err(|error| StorageError::Io(error.to_string()))?;
    let mut headers = BTreeMap::from([
        ("authorization".to_owned(), authorization),
        ("x-amz-date".to_owned(), amz_date),
        ("x-amz-content-sha256".to_owned(), content_sha256),
    ]);
    if let Some(token) = security_token {
        headers.insert("x-amz-security-token".to_owned(), token);
    }
    if let Some(content_type) = content_type {
        headers.insert("content-type".to_owned(), content_type.to_owned());
    }
    Ok(S3Request {
        method: method.to_ascii_uppercase(),
        url,
        headers,
    })
}

/// S3-compatible object store.
#[derive(Clone, Debug)]
pub struct S3Store {
    config: S3Config,
    client: reqwest::Client,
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
            .map_err(|error| StorageError::Io(error.to_string()))?;
        Ok(Self { config, client })
    }

    pub fn config(&self) -> &S3Config {
        &self.config
    }

    fn object_path(key: &ObjectKey) -> String {
        uri_encode(key.as_str(), true)
    }

    async fn send(
        &self,
        request: S3Request,
        body: Option<reqwest::Body>,
    ) -> Result<reqwest::Response, StorageError> {
        let method = reqwest::Method::from_bytes(request.method.as_bytes())
            .map_err(|error| StorageError::Io(error.to_string()))?;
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
            .map_err(|error| StorageError::Io(error.to_string()))?;
        match response.status().as_u16() {
            200..=299 => Ok(response),
            404 => Err(StorageError::NotFound(request.url)),
            403 => Err(StorageError::Io("S3 access denied".to_owned())),
            status => Err(StorageError::Io(format!("S3 returned HTTP {status}"))),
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
        let body = response
            .bytes()
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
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
            .ok_or_else(|| StorageError::Io("S3 multipart response omitted ETag".to_owned()))?
            .to_str()
            .map_err(|_| StorageError::Io("S3 multipart ETag was invalid".to_owned()))?;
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
        let body = response
            .bytes()
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        if multipart_response_has_error(&body)? {
            return Err(StorageError::Io(
                "S3 multipart completion returned an error".to_owned(),
            ));
        }
        Ok(())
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
    ) -> Result<ObjectMeta, StorageError> {
        let mut upload_id = None;
        let result = self
            .put_stream_inner(key, content_type, stream, &mut upload_id)
            .await;
        if result.is_err()
            && let Some(upload_id) = upload_id
        {
            let _ = self.abort_multipart_upload(key, &upload_id).await;
        }
        result
    }

    async fn put_stream_inner(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        mut stream: ByteStream,
        upload_id: &mut Option<String>,
    ) -> Result<ObjectMeta, StorageError> {
        let mut buffer = Vec::with_capacity(MULTIPART_PART_SIZE);
        let mut parts = Vec::new();
        let mut size = 0u64;

        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size = size
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| StorageError::Io("S3 object size overflowed".to_owned()))?;
            let mut remaining = chunk.as_ref();
            while !remaining.is_empty() {
                if buffer.len() == MULTIPART_PART_SIZE {
                    let active_upload = match upload_id {
                        Some(upload_id) => upload_id.clone(),
                        None => {
                            let new_upload =
                                self.create_multipart_upload(key, content_type).await?;
                            *upload_id = Some(new_upload.clone());
                            new_upload
                        }
                    };
                    if parts.len() == MAX_MULTIPART_PARTS {
                        return Err(StorageError::Io(
                            "S3 multipart upload exceeded 10,000 parts".to_owned(),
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
                    parts.push(UploadedPart { number, etag });
                    buffer = Vec::with_capacity(MULTIPART_PART_SIZE);
                }

                let count = (MULTIPART_PART_SIZE - buffer.len()).min(remaining.len());
                buffer.extend_from_slice(&remaining[..count]);
                remaining = &remaining[count..];
            }
        }

        if let Some(upload_id) = upload_id.as_deref() {
            if parts.len() == MAX_MULTIPART_PARTS {
                return Err(StorageError::Io(
                    "S3 multipart upload exceeded 10,000 parts".to_owned(),
                ));
            }
            let number = parts.len() + 1;
            let etag = self
                .upload_multipart_part(key, upload_id, number, Bytes::from(buffer))
                .await?;
            parts.push(UploadedPart { number, etag });
            self.complete_multipart_upload(key, upload_id, &parts)
                .await?;
        } else {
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

fn object_meta(key: &ObjectKey, response: &reqwest::Response) -> ObjectMeta {
    ObjectMeta {
        key: key.as_str().to_owned(),
        size: response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .unwrap_or_default(),
        modified: response
            .headers()
            .get(reqwest::header::LAST_MODIFIED)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<Timestamp>().ok()),
        content_type: response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        self.put_stream(key, content_type, stream).await
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let request = build_request(
            &self.config,
            "GET",
            &Self::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.send(request, None).await?;
        let meta = object_meta(key, &response);
        let (sender, receiver) = mpsc::channel::<Result<Bytes, StorageError>>(8);
        tokio::spawn(async move {
            let mut body = response.bytes_stream();
            while let Some(chunk) = body.next().await {
                let item = chunk.map_err(|error| StorageError::Io(error.to_string()));
                if sender.send(item).await.is_err() {
                    break;
                }
            }
        });
        let stream: ByteStream = Box::pin(futures_util::stream::unfold(
            receiver,
            |mut receiver| async move { receiver.recv().await.map(|item| (item, receiver)) },
        ));
        Ok((meta, stream))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let request = build_request(
            &self.config,
            "HEAD",
            &Self::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.send(request, None).await?;
        Ok(object_meta(key, &response))
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let request = build_request(
            &self.config,
            "DELETE",
            &Self::object_path(key),
            &[],
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        self.send(request, None).await.map(|_| ())
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        let mut query = vec![("list-type".to_owned(), "2".to_owned())];
        if let Some(prefix) = prefix {
            query.push(("prefix".to_owned(), prefix.to_owned()));
        }
        let request = build_request(
            &self.config,
            "GET",
            "",
            &query,
            None,
            EMPTY_SHA256,
            Timestamp::now(),
        )?;
        let response = self.send(request, None).await?;
        let body = response
            .bytes()
            .await
            .map_err(|error| StorageError::Io(error.to_string()))?;
        parse_list_objects(&body)
    }
}

fn parse_upload_id(xml: &[u8]) -> Result<String, StorageError> {
    let mut reader = Reader::from_reader(xml);
    let mut reading_upload_id = false;
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) if element.name().as_ref() == "UploadId" => {
                reading_upload_id = true;
            }
            Ok(Event::Text(text)) if reading_upload_id => {
                let upload_id = text.to_string();
                if !upload_id.is_empty() {
                    return Ok(upload_id);
                }
            }
            Ok(Event::End(element)) if element.name().as_ref() == "UploadId" => {
                reading_upload_id = false;
            }
            Ok(Event::Eof) => break,
            Err(error) => return Err(StorageError::Io(error.to_string())),
            _ => {}
        }
        buffer.clear();
    }
    Err(StorageError::Io(
        "S3 multipart initiation omitted upload ID".to_owned(),
    ))
}

fn multipart_completion_xml(parts: &[UploadedPart]) -> String {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for part in parts {
        let etag = quick_xml::escape::escape(&part.etag);
        xml.push_str(&format!(
            "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
            part.number
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

fn multipart_response_has_error(xml: &[u8]) -> Result<bool, StorageError> {
    let mut reader = Reader::from_reader(xml);
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) if element.name().as_ref() == "Error" => return Ok(true),
            Ok(Event::Eof) => return Ok(false),
            Err(error) => return Err(StorageError::Io(error.to_string())),
            _ => {}
        }
        buffer.clear();
    }
}

/// Parses a `ListObjectsV2` XML response into object metadata.
pub fn parse_list_objects(xml: &[u8]) -> Result<Vec<ObjectMeta>, StorageError> {
    let mut reader = Reader::from_reader(xml);
    let mut contents = false;
    let mut field: Option<String> = None;
    let mut key = String::new();
    let mut size = 0u64;
    let mut modified: Option<Timestamp> = None;
    let mut objects = Vec::new();
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) => {
                let name = element.name().as_ref().to_owned();
                if name == "Contents" {
                    contents = true;
                    key.clear();
                    size = 0;
                    modified = None;
                } else if contents {
                    field = Some(name);
                }
            }
            Ok(Event::Text(text)) if contents => {
                let value = text.to_string();
                match field.as_deref() {
                    Some("Key") => key = value,
                    Some("Size") => size = value.parse().unwrap_or_default(),
                    Some("LastModified") => modified = value.parse().ok(),
                    _ => {}
                }
            }
            Ok(Event::End(element)) => {
                let name = element.name().as_ref().to_owned();
                if name == "Contents" {
                    objects.push(ObjectMeta {
                        key: std::mem::take(&mut key),
                        size,
                        modified,
                        content_type: None,
                    });
                    contents = false;
                }
                field = None;
            }
            Ok(Event::Eof) => break,
            Err(error) => return Err(StorageError::Io(error.to_string())),
            _ => {}
        }
        buffer.clear();
    }
    Ok(objects)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axvora_integration::sigv4::SigningKey;

    fn config(endpoint: &str) -> S3Config {
        S3Config::new(
            endpoint,
            "us-east-1",
            "documents",
            SigningKey::new("AKIDEXAMPLE", "SECRET").unwrap_or_else(|error| panic!("{error}")),
        )
        .unwrap_or_else(|error| panic!("{error}"))
    }

    #[test]
    fn path_style_requests_are_signed_for_the_bucket() {
        let now: Timestamp = "2024-01-02T03:04:05Z"
            .parse()
            .unwrap_or_else(|error| panic!("{error}"));
        let request = build_request(
            &config("https://s3.us-east-1.amazonaws.com"),
            "GET",
            "tenant/acme/report.txt",
            &[("list-type".to_owned(), "2".to_owned())],
            None,
            EMPTY_SHA256,
            now,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            request.url,
            "https://s3.us-east-1.amazonaws.com/documents/tenant/acme/report.txt?list-type=2"
        );
        assert_eq!(
            request.headers.get("x-amz-date").map(String::as_str),
            Some("20240102T030405Z")
        );
        let authorization = request
            .headers
            .get("authorization")
            .unwrap_or_else(|| panic!("missing authorization"));
        assert!(authorization.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20240102/us-east-1/s3/aws4_request"
        ));
        assert!(authorization.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
    }

    #[test]
    fn virtual_hosted_style_moves_the_bucket_into_the_host() {
        let now: Timestamp = "2024-01-02T03:04:05Z"
            .parse()
            .unwrap_or_else(|error| panic!("{error}"));
        let request = build_request(
            &config("https://s3.us-east-1.amazonaws.com").with_virtual_hosted(true),
            "HEAD",
            "a.txt",
            &[],
            None,
            EMPTY_SHA256,
            now,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            request.url,
            "https://documents.s3.us-east-1.amazonaws.com/a.txt"
        );
    }

    #[test]
    fn request_uses_the_supplied_payload_hash() {
        let now: Timestamp = "2024-01-02T03:04:05Z"
            .parse()
            .unwrap_or_else(|error| panic!("{error}"));
        let payload_hash = sha256_hex(b"payload");
        let request = build_request(
            &config("https://s3.us-east-1.amazonaws.com"),
            "PUT",
            "object.txt",
            &[],
            Some("text/plain"),
            &payload_hash,
            now,
        )
        .unwrap_or_else(|error| panic!("{error}"));

        assert_eq!(
            request.headers.get("x-amz-content-sha256"),
            Some(&payload_hash)
        );
    }

    #[test]
    fn plaintext_endpoints_require_an_explicit_loopback_opt_in() {
        assert!(
            S3Config::new(
                "http://s3.example.test",
                "us-east-1",
                "bucket",
                SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}")),
            )
            .and_then(|config| config.validate_endpoint())
            .is_err()
        );
        let local = config("http://127.0.0.1:9000").with_insecure_endpoint();
        assert!(local.validate_endpoint().is_ok());
    }

    #[test]
    fn rejects_invalid_buckets_and_endpoints() {
        let key = SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}"));
        assert!(S3Config::new("https://s3.example.test", "r", "", key.clone()).is_err());
        assert!(S3Config::new("https://s3.example.test", "r", "bad bucket", key.clone()).is_err());
        let bad = S3Config::new("ftp://s3.example.test", "r", "bucket", key)
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(bad.validate_endpoint().is_err());
    }

    #[test]
    fn parses_list_objects_v2_responses() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8"?>
        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
          <Name>documents</Name>
          <Prefix>tenant/</Prefix>
          <KeyCount>2</KeyCount>
          <Contents>
            <Key>tenant/acme/a.txt</Key>
            <LastModified>2024-01-02T03:04:05.000Z</LastModified>
            <Size>12</Size>
          </Contents>
          <Contents>
            <Key>tenant/acme/b.txt</Key>
            <LastModified>2024-01-03T00:00:00.000Z</LastModified>
            <Size>0</Size>
          </Contents>
        </ListBucketResult>"#;
        let objects = parse_list_objects(xml).unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].key, "tenant/acme/a.txt");
        assert_eq!(objects[0].size, 12);
        assert!(objects[0].modified.is_some());
        assert_eq!(objects[1].size, 0);
        assert!(parse_list_objects(b"<not-xml").is_err());
    }
}
