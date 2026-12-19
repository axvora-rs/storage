use std::{collections::BTreeMap, fmt};

use axvora_integration::sigv4::{SignableRequest, SignedHeaders, SigningKey, sign};
use jiff::Timestamp;

use crate::StorageError;

/// Empty-payload SHA-256.
pub const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Smallest multipart part size accepted by S3 (5 MiB). Only the final part of
/// an upload may be smaller.
pub(super) const MIN_MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024;
/// Largest multipart part size accepted by S3 (5 GiB).
const MAX_MULTIPART_PART_SIZE: usize = 5 * 1024 * 1024 * 1024;
/// S3's hard ceiling on the number of parts in a single multipart upload.
pub(super) const S3_MAX_MULTIPART_PARTS: usize = 10_000;
pub(super) const DEFAULT_MULTIPART_PART_SIZE: usize = 8 * 1024 * 1024;
const DEFAULT_MAX_MULTIPART_PARTS: usize = S3_MAX_MULTIPART_PARTS;
pub(super) const DEFAULT_MAX_ACTIVE_UPLOADS: usize = 4;
/// Upper bound on concurrent multipart workers so a misconfiguration cannot
/// spawn an unbounded number of tasks.
const MAX_MAX_ACTIVE_UPLOADS: usize = 64;

/// S3 connection and credential settings.
#[derive(Clone)]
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
    /// Size of each part for streamed multipart uploads, clamped to the S3
    /// protocol range of 5 MiB to 5 GiB.
    pub part_size: usize,
    /// Maximum parts per multipart upload, capped at S3's 10,000-part limit.
    pub max_parts: usize,
    /// Maximum simultaneous multipart upload workers, bounded to `1..=64`.
    pub max_active_uploads: usize,
}

impl fmt::Debug for S3Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("S3Config")
            .field("endpoint", &"[REDACTED]")
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("credentials", &self.credentials)
            .field("virtual_hosted", &self.virtual_hosted)
            .field("allow_insecure_endpoint", &self.allow_insecure_endpoint)
            .field("timeout", &self.timeout)
            .field("part_size", &self.part_size)
            .field("max_parts", &self.max_parts)
            .field("max_active_uploads", &self.max_active_uploads)
            .finish()
    }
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
            part_size: DEFAULT_MULTIPART_PART_SIZE,
            max_parts: DEFAULT_MAX_MULTIPART_PARTS,
            max_active_uploads: DEFAULT_MAX_ACTIVE_UPLOADS,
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

    /// Sets the multipart part size, clamped to the S3 protocol range of
    /// 5 MiB to 5 GiB so the SDK never emits a part S3 will reject.
    pub fn with_part_size(mut self, part_size: usize) -> Self {
        self.part_size = part_size.clamp(MIN_MULTIPART_PART_SIZE, MAX_MULTIPART_PART_SIZE);
        self
    }

    /// Sets the multipart part ceiling, clamped to S3's 10,000-part limit.
    pub fn with_max_parts(mut self, max_parts: usize) -> Self {
        self.max_parts = max_parts.clamp(1, S3_MAX_MULTIPART_PARTS);
        self
    }

    /// Sets the simultaneous upload worker ceiling, clamped to `1..=64`.
    pub fn with_max_active_uploads(mut self, max_active_uploads: usize) -> Self {
        self.max_active_uploads = max_active_uploads.clamp(1, MAX_MAX_ACTIVE_UPLOADS);
        self
    }

    pub(super) fn validate_endpoint(&self) -> Result<url::Url, StorageError> {
        let url = url::Url::parse(&self.endpoint)
            .map_err(|_| StorageError::InvalidRoot("S3 endpoint is not a URL".to_owned()))?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
        {
            return Err(StorageError::InvalidRoot(
                "S3 endpoint must be an origin without credentials, path, query, or fragment"
                    .to_owned(),
            ));
        }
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
    .map_err(|error| StorageError::io("sign s3 request", error))?;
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
