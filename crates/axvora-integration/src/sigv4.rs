//! AWS Signature Version 4 request signing.
//!
//! This module is provider-neutral: it signs an arbitrary HTTP request and
//! returns the headers a caller must send. It is used by the S3-compatible
//! object store but also works for any service that accepts SigV4.
//!
//! The implementation follows the AWS specification for header-based
//! authentication:
//!
//! 1. build the canonical request from the method, canonical URI, canonical
//!    query string, canonical headers, signed-header list, and payload hash;
//! 2. hash it and build the string to sign;
//! 3. derive the signing key with four HMAC steps;
//! 4. sign the string to sign and format the `Authorization` header.
//!
//! Secrets are never included in `Debug` output: [`SigningKey`] uses a manual
//! redacted `Debug` implementation.

use std::collections::BTreeMap;

use hmac::{Hmac, Mac};
use sha2::digest::Output;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// SigV4 algorithm identifier.
pub const ALGORITHM: &str = "AWS4-HMAC-SHA256";

/// Access key id plus secret, kept opaque.
#[derive(Clone)]
pub struct SigningKey {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl std::fmt::Debug for SigningKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SigningKey")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[REDACTED]")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

impl SigningKey {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Result<Self, SigV4Error> {
        let access_key_id = access_key_id.into();
        let secret_access_key = secret_access_key.into();
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return Err(SigV4Error::InvalidCredentials);
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token: None,
        })
    }

    /// Attaches a temporary-credential session token.
    pub fn with_session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }

    pub fn access_key_id(&self) -> &str {
        &self.access_key_id
    }
}

/// A request to sign. Headers are case-insensitive names with their values.
#[derive(Clone)]
pub struct SignableRequest {
    pub method: String,
    /// Already-encoded path, beginning with `/`.
    pub path: String,
    /// Raw (unencoded) query parameters.
    pub query: Vec<(String, String)>,
    /// Includes `host` and any `x-amz-*` header that will be sent.
    pub headers: BTreeMap<String, String>,
    pub payload_hash: String,
}

impl std::fmt::Debug for SignableRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let query_keys = self.query.iter().map(|(name, _)| name).collect::<Vec<_>>();
        let header_names = self.headers.keys().collect::<Vec<_>>();
        formatter
            .debug_struct("SignableRequest")
            .field("method", &self.method)
            .field("path", &"[REDACTED]")
            .field("query_keys", &query_keys)
            .field("header_names", &header_names)
            .field("payload_hash", &"[REDACTED]")
            .finish()
    }
}

impl SignableRequest {
    pub fn new(method: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            path: path.into(),
            query: Vec::new(),
            headers: BTreeMap::new(),
            payload_hash: format!("{:x}", Sha256::digest(b"")),
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers
            .insert(name.into().to_ascii_lowercase(), value.into());
        self
    }

    pub fn query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((name.into(), value.into()));
        self
    }

    /// Uses the literal `UNSIGNED-PAYLOAD` marker (allowed for S3).
    pub fn unsigned_payload(mut self) -> Self {
        self.payload_hash = "UNSIGNED-PAYLOAD".to_owned();
        self
    }
}

/// The headers to send after signing.
#[derive(Clone, Eq, PartialEq)]
pub struct SignedHeaders {
    /// Complete `Authorization` header value.
    pub authorization: String,
    /// `x-amz-date` value.
    pub amz_date: String,
    /// `x-amz-content-sha256` value.
    pub content_sha256: String,
    /// `x-amz-security-token` when temporary credentials were used.
    pub security_token: Option<String>,
    /// Hex signature. Treat it as sensitive and keep it out of logs.
    pub signature: String,
}

impl std::fmt::Debug for SignedHeaders {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SignedHeaders")
            .field("authorization", &"[REDACTED]")
            .field("amz_date", &self.amz_date)
            .field("content_sha256", &"[REDACTED]")
            .field(
                "security_token",
                &self.security_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("signature", &"[REDACTED]")
            .finish()
    }
}

/// Signing failure.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SigV4Error {
    #[error("access key id and secret access key must not be empty")]
    InvalidCredentials,
    #[error("the request has no host header")]
    MissingHost,
    #[error("the timestamp is not a valid RFC 3339 UTC instant")]
    InvalidTimestamp,
}

/// Signs `request` for `region` and `service` at `amz_date`
/// (`YYYYMMDDTHHMMSSZ`).
pub fn sign(
    key: &SigningKey,
    request: &SignableRequest,
    region: &str,
    service: &str,
    amz_date: &str,
) -> Result<SignedHeaders, SigV4Error> {
    let date = amz_date.get(..8).ok_or(SigV4Error::InvalidTimestamp)?;
    if amz_date.len() != 16 || !amz_date.ends_with('Z') {
        return Err(SigV4Error::InvalidTimestamp);
    }
    if !request.headers.contains_key("host") {
        return Err(SigV4Error::MissingHost);
    }

    let mut headers = request.headers.clone();
    headers.insert("x-amz-date".to_owned(), amz_date.to_owned());
    headers.insert(
        "x-amz-content-sha256".to_owned(),
        request.payload_hash.clone(),
    );
    if let Some(token) = &key.session_token {
        headers.insert("x-amz-security-token".to_owned(), token.clone());
    }

    let canonical_headers = headers
        .iter()
        .map(|(name, value)| format!("{name}:{}\n", canonical_header_value(value)))
        .collect::<String>();
    let signed_headers = headers
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(";");
    let canonical_query = canonical_query(&request.query);
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        request.method.to_ascii_uppercase(),
        canonical_uri(&request.path),
        canonical_query,
        canonical_headers,
        signed_headers,
        request.payload_hash
    );

    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "{ALGORITHM}\n{amz_date}\n{scope}\n{:x}",
        Sha256::digest(canonical_request.as_bytes())
    );

    let signing_key = signing_key(&key.secret_access_key, date, region, service)?;
    let signature = format!("{:x}", hmac(&signing_key, string_to_sign.as_bytes())?);

    Ok(SignedHeaders {
        authorization: format!(
            "{ALGORITHM} Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            key.access_key_id
        ),
        amz_date: amz_date.to_owned(),
        content_sha256: request.payload_hash.clone(),
        security_token: key.session_token.clone(),
        signature,
    })
}

/// URI-encodes one component per the AWS rules: unreserved characters are
/// kept, everything else becomes uppercase `%XX`. `/` is encoded unless
/// `keep_slash` is set (object keys only).
pub fn uri_encode(value: &str, keep_slash: bool) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(char::from(byte));
            }
            b'/' if keep_slash => encoded.push('/'),
            _ => {
                encoded.push('%');
                encoded.push_str(&format!("{byte:02X}"));
            }
        }
    }
    encoded
}

fn canonical_uri(path: &str) -> String {
    if path.is_empty() {
        return "/".to_owned();
    }
    // The path is expected to be encoded already; re-encode only unsafe bytes
    // while keeping existing percent triplets intact.
    let mut encoded = String::with_capacity(path.len());
    let mut bytes = path.bytes().peekable();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            encoded.push('%');
            for _ in 0..2 {
                if let Some(next) = bytes.next() {
                    encoded.push(char::from(next).to_ascii_uppercase());
                }
            }
        } else if byte == b'/' {
            encoded.push('/');
        } else if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn canonical_header_value(value: &str) -> String {
    value.split_ascii_whitespace().collect::<Vec<_>>().join(" ")
}

/// Encodes, sorts, and joins query parameters.
pub fn canonical_query(query: &[(String, String)]) -> String {
    let mut encoded = query
        .iter()
        .map(|(name, value)| (uri_encode(name, false), uri_encode(value, false)))
        .collect::<Vec<_>>();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn signing_key(
    secret: &str,
    date: &str,
    region: &str,
    service: &str,
) -> Result<Output<Sha256>, SigV4Error> {
    let date_key = hmac(format!("AWS4{secret}").as_bytes(), date.as_bytes())?;
    let region_key = hmac(&date_key, region.as_bytes())?;
    let service_key = hmac(&region_key, service.as_bytes())?;
    hmac(&service_key, b"aws4_request")
}

fn hmac(key: &[u8], data: &[u8]) -> Result<Output<Sha256>, SigV4Error> {
    // HMAC accepts arbitrary key lengths. Never sign with an empty fallback key.
    let Ok(mut mac) = HmacSha256::new_from_slice(key) else {
        return Err(SigV4Error::InvalidCredentials);
    };
    mac.update(data);
    Ok(mac.finalize().into_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Official AWS SigV4 example: S3 GET object (`test.txt`) from the
    /// "Signature Calculation Examples" section of the S3 API reference.
    /// The expected signature is the one published by AWS.
    #[test]
    fn matches_the_aws_s3_get_object_example() {
        let key = SigningKey::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        )
        .unwrap_or_else(|error| panic!("{error}"));
        let request = SignableRequest::new("GET", "/test.txt")
            .header("host", "examplebucket.s3.amazonaws.com")
            .header("range", "bytes=0-9")
            .header(
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            );
        let signed = sign(&key, &request, "us-east-1", "s3", "20130524T000000Z")
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            signed.signature,
            "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    #[test]
    fn uri_encoding_follows_aws_rules() {
        assert_eq!(
            uri_encode("photos/Jan/sample.jpg", true),
            "photos/Jan/sample.jpg"
        );
        assert_eq!(
            uri_encode("photos/Jan/sample.jpg", false),
            "photos%2FJan%2Fsample.jpg"
        );
        assert_eq!(uri_encode("a b+c", false), "a%20b%2Bc");
        assert_eq!(uri_encode("ümlaut", false), "%C3%BCmlaut");
        assert_eq!(uri_encode("keep-._~", false), "keep-._~");
    }

    #[test]
    fn query_parameters_are_encoded_and_sorted() {
        assert_eq!(
            canonical_query(&[
                ("prefix".to_owned(), "a/b".to_owned()),
                ("max-keys".to_owned(), "2".to_owned()),
                ("marker".to_owned(), "".to_owned()),
            ]),
            "marker=&max-keys=2&prefix=a%2Fb"
        );
    }

    #[test]
    fn session_tokens_are_signed() {
        let key = SigningKey::new("AKID", "SECRET")
            .unwrap_or_else(|error| panic!("{error}"))
            .with_session_token("TOKEN");
        let request = SignableRequest::new("GET", "/").header("host", "s3.example.test");
        let signed = sign(&key, &request, "us-east-1", "s3", "20240101T000000Z")
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(signed.authorization.contains("x-amz-security-token"));
        assert_eq!(signed.security_token.as_deref(), Some("TOKEN"));
    }

    #[test]
    fn rejects_invalid_inputs_and_redacts_secrets() {
        assert!(SigningKey::new("", "SECRET").is_err());
        let key = SigningKey::new("AKID", "SECRET").unwrap_or_else(|error| panic!("{error}"));
        assert!(!format!("{key:?}").contains("SECRET"));
        let request = SignableRequest::new("GET", "/");
        assert_eq!(
            sign(&key, &request, "us-east-1", "s3", "20240101T000000Z"),
            Err(SigV4Error::MissingHost)
        );
        let request = SignableRequest::new("GET", "/").header("host", "s3.example.test");
        assert_eq!(
            sign(&key, &request, "us-east-1", "s3", "not-a-date"),
            Err(SigV4Error::InvalidTimestamp)
        );
    }
}
