//! Azure Blob Storage provider.
//!
//! Requests are authenticated with the SharedKey scheme: the account key signs
//! a canonicalized string of the HTTP verb, selected headers, and resource
//! path. HTTPS is required; plain HTTP is only accepted for a loopback
//! endpoint (Azurite) with an explicit opt-in.
//!
//! Streaming uploads use the block-blob protocol (`Put Block` followed by
//! `Put Block List`) because Azure requires a `Content-Length` for `Put Blob`
//! and the [`ObjectStore`] contract forbids buffering the whole stream.
//!
//! The account key is never printed: [`AzureBlobConfig`]'s `Debug` output
//! redacts it.
//!
//! No Azure server is required at compile time. The signature string format is
//! unit-tested and the full request/response flow is exercised against an
//! in-process mock and an opt-in Azurite conformance test.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use async_trait::async_trait;
use base64ct::{Base64, Encoding};
use futures_util::StreamExt as _;
use hmac::{Hmac, Mac};
use jiff::Timestamp;
use quick_xml::events::Event;
use quick_xml::{Reader, XmlVersion};
use sha2::Sha256;
use url::Url;

use crate::{ByteStream, ObjectKey, ObjectMeta, ObjectStore, StorageError};

type HmacSha256 = Hmac<Sha256>;

/// REST API version sent as `x-ms-version`.
pub const API_VERSION: &str = "2021-08-06";

/// Default block size for streaming uploads (8 MiB).
pub const DEFAULT_BLOCK_SIZE: usize = 8 * 1024 * 1024;

/// Azure limits a committed block blob to 50,000 blocks.
const MAX_BLOCKS_PER_BLOB: usize = 50_000;

/// Azure Blob connection settings.
#[derive(Clone)]
pub struct AzureBlobConfig {
    /// Account endpoint, e.g. `https://account.blob.core.windows.net` or
    /// `http://127.0.0.1:10000/devstoreaccount1` for Azurite.
    pub endpoint: String,
    pub account: String,
    pub container: String,
    account_key: Vec<u8>,
    pub allow_insecure_endpoint: bool,
    pub block_size: usize,
    pub timeout: Duration,
}

impl std::fmt::Debug for AzureBlobConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AzureBlobConfig")
            .field("endpoint", &"[REDACTED]")
            .field("account", &self.account)
            .field("container", &self.container)
            .field("account_key", &"[REDACTED]")
            .field("allow_insecure_endpoint", &self.allow_insecure_endpoint)
            .field("block_size", &self.block_size)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl AzureBlobConfig {
    /// Creates a configuration from a base64-encoded account key, as Azure
    /// and Azurite provide it.
    pub fn new(
        endpoint: impl Into<String>,
        account: impl Into<String>,
        container: impl Into<String>,
        account_key_base64: &str,
    ) -> Result<Self, StorageError> {
        let account = account.into();
        let container = container.into();
        validate_container(&container)?;
        if !(3..=63).contains(&account.len())
            || !account
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return Err(StorageError::InvalidRoot(
                "Azure account names are 3-63 lowercase alphanumeric characters".to_owned(),
            ));
        }
        let account_key = base64_decode(account_key_base64)
            .ok_or_else(|| StorageError::InvalidRoot("account key is not base64".to_owned()))?;
        if account_key.is_empty() {
            return Err(StorageError::InvalidRoot(
                "account key must not be empty".to_owned(),
            ));
        }
        Ok(Self {
            endpoint: endpoint.into().trim_end_matches('/').to_owned(),
            account,
            container,
            account_key,
            allow_insecure_endpoint: false,
            block_size: DEFAULT_BLOCK_SIZE,
            timeout: Duration::from_secs(30),
        })
    }

    /// Allows plain HTTP for a loopback endpoint (Azurite).
    pub fn with_insecure_endpoint(mut self) -> Self {
        self.allow_insecure_endpoint = true;
        self
    }

    /// Sets the block size used for streaming uploads.
    pub fn with_block_size(mut self, block_size: usize) -> Self {
        self.block_size = block_size.clamp(1024, 100 * 1024 * 1024);
        self
    }

    fn validate_endpoint(&self) -> Result<Url, StorageError> {
        let url = Url::parse(&self.endpoint)
            .map_err(|_| StorageError::InvalidRoot("Azure endpoint is not a URL".to_owned()))?;
        if !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(StorageError::InvalidRoot(
                "Azure endpoint must not contain credentials, a query, or a fragment".to_owned(),
            ));
        }
        let loopback = matches!(url.host_str(), Some("127.0.0.1" | "::1" | "localhost"));
        match url.scheme() {
            "https" => {}
            "http" if loopback && self.allow_insecure_endpoint => {}
            "http" => {
                return Err(StorageError::InvalidRoot(
                    "plain-HTTP Azure endpoints require an explicit loopback opt-in".to_owned(),
                ));
            }
            _ => {
                return Err(StorageError::InvalidRoot(
                    "Azure endpoint must use http or https".to_owned(),
                ));
            }
        }
        Ok(url)
    }
}

fn validate_container(container: &str) -> Result<(), StorageError> {
    let valid = (3..=63).contains(&container.len())
        && container
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !container.starts_with('-')
        && !container.ends_with('-');
    if !valid {
        return Err(StorageError::InvalidRoot(format!(
            "container `{container}` is invalid"
        )));
    }
    Ok(())
}

/// Azure Blob object store.
#[derive(Clone, Debug)]
pub struct AzureBlobStore {
    config: AzureBlobConfig,
    client: reqwest::Client,
}

impl AzureBlobStore {
    pub fn new(config: AzureBlobConfig) -> Result<Self, StorageError> {
        config.validate_endpoint()?;
        let mut config = config;
        config.block_size = config.block_size.clamp(1024, 100 * 1024 * 1024);
        let client = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|error| StorageError::io("build azure client", error))?;
        Ok(Self { config, client })
    }

    pub fn config(&self) -> &AzureBlobConfig {
        &self.config
    }

    fn blob_url(&self, key: &ObjectKey) -> String {
        format!(
            "{}/{}/{}",
            self.config.endpoint,
            self.config.container,
            key.as_str()
        )
    }

    fn container_url(&self) -> String {
        format!("{}/{}", self.config.endpoint, self.config.container)
    }

    /// Builds the SharedKey string-to-sign for a request.
    #[allow(clippy::too_many_arguments)]
    fn string_to_sign(
        &self,
        method: &str,
        content_length: Option<u64>,
        content_type: Option<&str>,
        ms_headers: &BTreeMap<String, String>,
        resource: &str,
    ) -> String {
        let content_length = match content_length {
            Some(0) | None => String::new(),
            Some(length) => length.to_string(),
        };
        let mut canonical_headers = String::new();
        for (name, value) in ms_headers {
            canonical_headers.push_str(&format!("{name}:{}\n", value.trim()));
        }
        format!(
            "{method}\n\n\n{content_length}\n\n{}\n\n\n\n\n\n\n{canonical_headers}{resource}",
            content_type.unwrap_or_default(),
        )
    }

    fn signature(&self, string_to_sign: &str) -> Result<String, StorageError> {
        let mut mac = HmacSha256::new_from_slice(&self.config.account_key)
            .map_err(|_| StorageError::protocol("sign azure request", "account key is invalid"))?;
        mac.update(string_to_sign.as_bytes());
        Ok(base64_encode(&mac.finalize().into_bytes()))
    }

    /// Signs a request and returns all headers to send.
    fn sign(
        &self,
        method: &str,
        url: &Url,
        query: &[(String, String)],
        content: SignedContent<'_>,
        now: Timestamp,
    ) -> Result<BTreeMap<String, String>, StorageError> {
        let date = now.strftime("%a, %d %b %Y %H:%M:%S GMT").to_string();
        let mut headers = BTreeMap::new();
        headers.insert("x-ms-date".to_owned(), date.clone());
        headers.insert("x-ms-version".to_owned(), API_VERSION.to_owned());
        for (name, value) in content.extra {
            headers.insert(name.to_ascii_lowercase(), (*value).to_owned());
        }
        let resource = canonical_resource(&self.config.account, url, query);
        let string_to_sign = self.string_to_sign(
            method,
            content.body_length,
            content.content_type,
            &headers,
            &resource,
        );
        let signature = self.signature(&string_to_sign)?;
        headers.insert(
            "authorization".to_owned(),
            format!("SharedKey {}:{signature}", self.config.account),
        );
        Ok(headers)
    }

    async fn send(
        &self,
        method: &str,
        url: &Url,
        query: &[(String, String)],
        body: Option<Vec<u8>>,
        content_type: Option<&str>,
        extra: &[(&str, &str)],
    ) -> Result<reqwest::Response, StorageError> {
        let content_length = body.as_ref().map(|body| body.len() as u64);
        let headers = self.sign(
            method,
            url,
            query,
            SignedContent {
                body_length: content_length,
                content_type,
                extra,
            },
            Timestamp::now(),
        )?;
        let mut full_url = url.to_string();
        if !query.is_empty() {
            full_url.push('?');
            full_url.push_str(&canonical_query(query));
        }
        let http_method = reqwest::Method::from_bytes(method.as_bytes())
            .map_err(|error| StorageError::io("build azure request method", error))?;
        let mut builder = self.client.request(http_method, full_url);
        for (name, value) in headers {
            builder = builder.header(name, value);
        }
        if let Some(content_type) = content_type {
            builder = builder.header(reqwest::header::CONTENT_TYPE, content_type);
        }
        if let Some(body) = body {
            builder = builder.body(body);
        }
        let response = builder
            .send()
            .await
            .map_err(|error| StorageError::io("send azure request", error.without_url()))?;
        match response.status().as_u16() {
            200..=299 => Ok(response),
            404 => Err(StorageError::NotFound("Azure Blob object".to_owned())),
            403 => Err(StorageError::protocol(
                "azure request",
                "Azure Blob access denied",
            )),
            status => Err(StorageError::protocol(
                "azure request",
                format!("Azure Blob returned HTTP {status}"),
            )),
        }
    }
}

/// Request content covered by the SharedKey signature.
struct SignedContent<'a> {
    body_length: Option<u64>,
    content_type: Option<&'a str>,
    extra: &'a [(&'a str, &'a str)],
}

fn canonical_resource(account: &str, url: &Url, query: &[(String, String)]) -> String {
    // The encoded URI path is always appended. In path-style Azurite URLs
    // this intentionally repeats the account name, as required by Shared Key.
    let mut resource = format!("/{account}{}", url.path());
    let mut query = query.to_vec();
    query.sort();
    for (name, value) in query {
        resource.push_str(&format!("\n{}:{}", name.to_ascii_lowercase(), value));
    }
    resource
}

fn canonical_query(query: &[(String, String)]) -> String {
    let mut query = query.to_vec();
    query.sort();
    query
        .into_iter()
        .map(|(name, value)| format!("{}={}", percent_encode(&name), percent_encode(&value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn percent_encode(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(char::from(byte));
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// Standard base64 with padding (RFC 4648 §4).
pub fn base64_encode(bytes: &[u8]) -> String {
    // Keep base64ct's length multiplication in range and padding on the final chunk.
    const MAX_CHUNK: usize = usize::MAX / 4 / 3 * 3;
    bytes.chunks(MAX_CHUNK).map(Base64::encode_string).collect()
}

/// Decodes canonical padded Base64, returning `None` for malformed encodings.
pub fn base64_decode(value: &str) -> Option<Vec<u8>> {
    Base64::decode_vec(value).ok()
}

fn block_id(index: u32) -> String {
    base64_encode(format!("block-{index:05}").as_bytes())
}

#[async_trait]
impl ObjectStore for AzureBlobStore {
    async fn put(
        &self,
        key: &ObjectKey,
        content_type: Option<&str>,
        mut stream: ByteStream,
    ) -> Result<ObjectMeta, StorageError> {
        let url = Url::parse(&self.blob_url(key))
            .map_err(|_| StorageError::InvalidRoot("Azure blob URL is invalid".to_owned()))?;
        let mut blocks = Vec::new();
        let mut buffer = Vec::with_capacity(self.config.block_size);
        let mut size = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            size = size.checked_add(chunk.len() as u64).ok_or_else(|| {
                StorageError::protocol("list azure objects", "Azure Blob size overflowed")
            })?;
            let mut remaining = chunk.as_ref();
            while !remaining.is_empty() {
                if buffer.len() == self.config.block_size {
                    if blocks.len() >= MAX_BLOCKS_PER_BLOB {
                        return Err(StorageError::protocol(
                            "azure operation",
                            "Azure Blob exceeds the 50,000 block limit",
                        ));
                    }
                    let block =
                        std::mem::replace(&mut buffer, Vec::with_capacity(self.config.block_size));
                    let id = block_id(blocks.len() as u32);
                    self.upload_block(&url, &id, block).await?;
                    blocks.push(id);
                }

                let count = (self.config.block_size - buffer.len()).min(remaining.len());
                buffer.extend_from_slice(&remaining[..count]);
                remaining = &remaining[count..];
            }
        }
        if !buffer.is_empty() || blocks.is_empty() {
            if blocks.len() >= MAX_BLOCKS_PER_BLOB {
                return Err(StorageError::protocol(
                    "azure operation",
                    "Azure Blob exceeds the 50,000 block limit",
                ));
            }
            let id = block_id(blocks.len() as u32);
            self.upload_block(&url, &id, buffer).await?;
            blocks.push(id);
        }

        let mut list = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
        for id in &blocks {
            list.push_str(&format!("<Latest>{id}</Latest>"));
        }
        list.push_str("</BlockList>");
        let query = vec![("comp".to_owned(), "blocklist".to_owned())];
        let content_type = content_type.unwrap_or("application/octet-stream");
        self.send(
            "PUT",
            &url,
            &query,
            Some(list.into_bytes()),
            Some("application/xml"),
            &[("x-ms-blob-content-type", content_type)],
        )
        .await?;
        Ok(ObjectMeta {
            key: key.as_str().to_owned(),
            size,
            modified: Some(Timestamp::now()),
            content_type: Some(content_type.to_owned()),
        })
    }

    async fn get(&self, key: &ObjectKey) -> Result<(ObjectMeta, ByteStream), StorageError> {
        let url = Url::parse(&self.blob_url(key))
            .map_err(|_| StorageError::InvalidRoot("Azure blob URL is invalid".to_owned()))?;
        let response = self.send("GET", &url, &[], None, None, &[]).await?;
        // HTTP clients may consume Content-Length for body framing, so the
        // response accessor is preferred over the raw header.
        let size = response
            .content_length()
            .or_else(|| {
                response
                    .headers()
                    .get(reqwest::header::CONTENT_LENGTH)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse().ok())
            })
            .unwrap_or_default();
        let meta = ObjectMeta {
            key: key.as_str().to_owned(),
            size,
            modified: response
                .headers()
                .get(reqwest::header::LAST_MODIFIED)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| jiff::fmt::rfc2822::parse(value).ok())
                .map(|zoned| zoned.timestamp()),
            content_type: response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        };
        Ok((meta, crate::response::stream(response)))
    }

    async fn head(&self, key: &ObjectKey) -> Result<ObjectMeta, StorageError> {
        let url = Url::parse(&self.blob_url(key))
            .map_err(|_| StorageError::InvalidRoot("Azure blob URL is invalid".to_owned()))?;
        let response = self.send("HEAD", &url, &[], None, None, &[]).await?;
        Ok(ObjectMeta {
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
                .and_then(|value| jiff::fmt::rfc2822::parse(value).ok())
                .map(|zoned| zoned.timestamp()),
            content_type: response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
        })
    }

    async fn delete(&self, key: &ObjectKey) -> Result<(), StorageError> {
        let url = Url::parse(&self.blob_url(key))
            .map_err(|_| StorageError::InvalidRoot("Azure blob URL is invalid".to_owned()))?;
        self.send("DELETE", &url, &[], None, None, &[])
            .await
            .map(|_| ())
    }

    async fn list(&self, prefix: Option<&str>) -> Result<Vec<ObjectMeta>, StorageError> {
        let url = Url::parse(&self.container_url())
            .map_err(|_| StorageError::InvalidRoot("Azure container URL is invalid".to_owned()))?;
        let mut marker: Option<String> = None;
        let mut seen_markers = HashSet::new();
        let mut objects = Vec::new();
        let mut budget = crate::response::XmlBudget::default();
        loop {
            budget.check_next_page()?;
            let mut query = vec![
                ("restype".to_owned(), "container".to_owned()),
                ("comp".to_owned(), "list".to_owned()),
            ];
            if let Some(prefix) = prefix {
                query.push(("prefix".to_owned(), prefix.to_owned()));
            }
            if let Some(marker) = &marker {
                query.push(("marker".to_owned(), marker.clone()));
            }
            let response = self.send("GET", &url, &query, None, None, &[]).await?;
            let body = budget.read(response).await?;
            let (page, next_marker) = parse_list_page(&body)?;
            objects.extend(page);
            let Some(next_marker) = next_marker.filter(|value| !value.is_empty()) else {
                return Ok(objects);
            };
            if !seen_markers.insert(next_marker.clone()) {
                return Err(StorageError::protocol(
                    "azure operation",
                    "Azure Blob listing returned a repeated continuation marker",
                ));
            }
            marker = Some(next_marker);
        }
    }
}

impl AzureBlobStore {
    async fn upload_block(&self, url: &Url, id: &str, block: Vec<u8>) -> Result<(), StorageError> {
        let query = vec![
            ("comp".to_owned(), "block".to_owned()),
            ("blockid".to_owned(), id.to_owned()),
        ];
        self.send("PUT", url, &query, Some(block), None, &[])
            .await
            .map(|_| ())
    }
}

/// Parses a `List Blobs` XML response.
pub fn parse_list_blobs(xml: &[u8]) -> Result<Vec<ObjectMeta>, StorageError> {
    parse_list_page(xml).map(|(objects, _)| objects)
}

fn parse_list_page(xml: &[u8]) -> Result<(Vec<ObjectMeta>, Option<String>), StorageError> {
    let mut reader = Reader::from_reader(xml);
    let mut in_blob = false;
    let mut in_next_marker = false;
    let mut next_marker = None;
    let mut field: Option<String> = None;
    let mut name = String::new();
    let mut size = 0u64;
    let mut modified: Option<Timestamp> = None;
    let mut content_type: Option<String> = None;
    let mut objects = Vec::new();
    let mut buffer = Vec::new();
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) => {
                let element = element.name().as_ref().to_owned();
                match element.as_str() {
                    "NextMarker" => in_next_marker = true,
                    "Blob" => {
                        in_blob = true;
                        name.clear();
                        size = 0;
                        modified = None;
                        content_type = None;
                    }
                    "Name" | "Content-Length" | "Last-Modified" | "Content-Type" if in_blob => {
                        field = Some(element);
                    }
                    _ => field = None,
                }
            }
            Ok(Event::Text(text)) if in_blob || in_next_marker => {
                let value = text.xml_content(XmlVersion::Implicit1_0).into_owned();
                if in_next_marker {
                    next_marker = Some(value);
                } else {
                    match field.as_deref() {
                        Some("Name") => name = value,
                        Some("Content-Length") => {
                            size = value.parse().map_err(|error| {
                                StorageError::protocol("storage operation", format!(
                                    "Azure Blob listing returned an invalid content length: {error}"
                                ))
                            })?;
                        }
                        Some("Last-Modified") => {
                            modified = jiff::fmt::rfc2822::parse(&value)
                                .ok()
                                .map(|zoned| zoned.timestamp())
                        }
                        Some("Content-Type") => content_type = Some(value),
                        _ => {}
                    }
                }
            }
            Ok(Event::End(element)) => {
                match element.name().as_ref() {
                    "NextMarker" => in_next_marker = false,
                    "Blob" => {
                        objects.push(ObjectMeta {
                            key: std::mem::take(&mut name),
                            size,
                            modified,
                            content_type: content_type.take(),
                        });
                        in_blob = false;
                    }
                    _ => {}
                }
                field = None;
            }
            Ok(Event::Eof) => break,
            Err(error) => {
                return Err(StorageError::protocol(
                    "parse azure list response",
                    error.to_string(),
                ));
            }
            _ => {}
        }
        buffer.clear();
    }
    Ok((objects, next_marker))
}

#[cfg(test)]
mod tests;
