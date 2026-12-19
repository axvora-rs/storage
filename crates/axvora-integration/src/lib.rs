//! Outbound integration contracts: retries, bounded backoff, and HMAC signing.
//!
//! This crate deliberately contains no HTTP client. A transport layer
//! implements [`IntegrationSender`] for a concrete stack, while this crate owns
//! the retry policy, the retryable-status rules, and request signing so all
//! integrations behave consistently.
//!
//! Retries are attempted only for requests explicitly marked idempotent and
//! only for transport errors, `429`, and `5xx` responses. Requests default to
//! a single attempt because a transport failure can happen after the remote
//! system has already applied a side effect.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
pub mod sigv4;

use hmac::{Hmac, Mac};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;

/// Bounded exponential backoff for outbound calls.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
        }
    }
}

impl RetryPolicy {
    /// Delay before retrying after `failed_attempt` failures (1 after the first
    /// failure). Attempt 0 needs no delay.
    pub fn delay(&self, failed_attempt: u32) -> Duration {
        if failed_attempt == 0 {
            return Duration::ZERO;
        }
        let exponent = failed_attempt.saturating_sub(1).min(31);
        let factor = 1u32.checked_shl(exponent).unwrap_or(u32::MAX);
        self.base_delay
            .checked_mul(factor)
            .unwrap_or(self.max_delay)
            .min(self.max_delay)
    }
}

/// One outbound request to an external system.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IntegrationRequest {
    pub id: String,
    pub endpoint: String,
    pub payload: serde_json::Value,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "RetrySafety::is_never")]
    pub retry_safety: RetrySafety,
}

impl IntegrationRequest {
    pub fn new(endpoint: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: format!("req-{}", Timestamp::now().as_nanosecond()),
            endpoint: endpoint.into(),
            payload: payload.into(),
            headers: BTreeMap::new(),
            retry_safety: RetrySafety::Never,
        }
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Marks this request safe to repeat after an ambiguous transport failure.
    ///
    /// Callers must ensure that repeating the same request cannot apply the
    /// operation more than once, for example because the operation is
    /// idempotent or the receiver honors a stable idempotency key.
    pub fn with_retry_safety(mut self, retry_safety: RetrySafety) -> Self {
        self.retry_safety = retry_safety;
        self
    }
}

/// Whether a request may be repeated after an ambiguous failure.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetrySafety {
    /// Do not repeat this request automatically.
    #[default]
    Never,
    /// The caller guarantees that repeating this request is safe.
    Idempotent,
}

impl RetrySafety {
    fn is_never(retry_safety: &Self) -> bool {
        matches!(retry_safety, Self::Never)
    }
}

/// A response from an external system.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IntegrationResponse {
    pub status: u16,
    pub body: String,
}

impl IntegrationResponse {
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Transport implementation for a concrete HTTP stack.
#[async_trait]
pub trait IntegrationSender: Send + Sync {
    /// `attempt` starts at 1. Senders may log it or attach it as a header.
    async fn send(
        &self,
        request: &IntegrationRequest,
        attempt: u32,
    ) -> Result<IntegrationResponse, IntegrationError>;
}

/// Sends an explicitly idempotent request until it succeeds, its attempt
/// budget is exhausted, or a non-retryable response is received. Requests
/// marked [`RetrySafety::Never`] are sent once, regardless of `policy`.
///
/// Status responses are retried only when [`is_retryable_status`] returns
/// `true`. Use [`send_with_retries_using`] to override that rule.
pub async fn send_with_retries(
    sender: &dyn IntegrationSender,
    request: &IntegrationRequest,
    policy: &RetryPolicy,
) -> Result<IntegrationResponse, IntegrationError> {
    send_with_retries_using(sender, request, policy, is_retryable_status).await
}

/// Like [`send_with_retries`], but the caller decides which HTTP status
/// responses are retryable.
///
/// `retryable` receives the response status and returns `true` when the
/// request should be retried. This lets an integration add provider-specific
/// codes (for example `408 Request Timeout`) or treat a normally retryable
/// code as terminal, without forking the crate. Pass [`is_retryable_status`]
/// for the built-in rule (`429` and `5xx`).
pub async fn send_with_retries_using<F>(
    sender: &dyn IntegrationSender,
    request: &IntegrationRequest,
    policy: &RetryPolicy,
    retryable: F,
) -> Result<IntegrationResponse, IntegrationError>
where
    F: Fn(u16) -> bool,
{
    let attempts = match request.retry_safety {
        RetrySafety::Never => 1,
        RetrySafety::Idempotent => policy.max_attempts.max(1),
    };
    let mut last_error = None;
    for attempt in 1..=attempts {
        match sender.send(request, attempt).await {
            Ok(response) if response.is_success() => return Ok(response),
            Ok(response) if retryable(response.status) => {
                last_error = Some(IntegrationError::UnexpectedStatus(response.status));
            }
            Ok(response) => return Err(IntegrationError::UnexpectedStatus(response.status)),
            Err(error) if error.is_retryable() => last_error = Some(error),
            Err(error) => return Err(error),
        }
        if attempt < attempts {
            tokio::time::sleep(policy.delay(attempt)).await;
        }
    }
    Err(last_error.unwrap_or(IntegrationError::Exhausted))
}

/// Default retry rule for HTTP status responses: `429` and `5xx`.
///
/// Pass this to [`send_with_retries_using`] for the built-in behaviour, or
/// wrap it (for example `|status| is_retryable_status(status) || status == 408`)
/// to extend it with provider-specific codes.
pub fn is_retryable_status(status: u16) -> bool {
    status == 429 || (500..600).contains(&status)
}

/// HMAC-SHA256 request signer.
///
/// The signed canonical input is `"{timestamp}.{body}"`, where `timestamp` is
/// Unix seconds and `body` is the exact request body bytes. Verifiers must use
/// the same encoding. Signatures are hex encoded.
#[derive(Clone)]
pub struct HmacSigner {
    secret: Vec<u8>,
}

impl std::fmt::Debug for HmacSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("HmacSigner { secret: <redacted> }")
    }
}

impl HmacSigner {
    pub fn new(secret: impl Into<Vec<u8>>) -> Result<Self, IntegrationError> {
        let secret = secret.into();
        if secret.is_empty() {
            return Err(IntegrationError::InvalidKey);
        }
        Ok(Self { secret })
    }

    pub fn sign(&self, timestamp: i64, body: &[u8]) -> Result<String, IntegrationError> {
        let mut mac =
            HmacSha256::new_from_slice(&self.secret).map_err(|_| IntegrationError::InvalidKey)?;
        mac.update(canonical_input(timestamp, body).as_slice());
        Ok(to_hex(&mac.finalize().into_bytes()))
    }

    /// Verifies a hex signature in constant time. A malformed signature is a
    /// verification failure, not an error.
    pub fn verify(
        &self,
        timestamp: i64,
        body: &[u8],
        signature_hex: &str,
    ) -> Result<bool, IntegrationError> {
        let Some(signature) = from_hex(signature_hex) else {
            return Ok(false);
        };
        let mut mac =
            HmacSha256::new_from_slice(&self.secret).map_err(|_| IntegrationError::InvalidKey)?;
        mac.update(canonical_input(timestamp, body).as_slice());
        Ok(mac.verify_slice(&signature).is_ok())
    }
}

fn canonical_input(timestamp: i64, body: &[u8]) -> Vec<u8> {
    let mut input = timestamp.to_string().into_bytes();
    input.push(b'.');
    input.extend_from_slice(body);
    input
}

fn to_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut index = 0;
    while index < bytes.len() {
        let high = hex_digit(bytes[index])?;
        let low = hex_digit(bytes[index + 1])?;
        out.push((high << 4) | low);
        index += 2;
    }
    Some(out)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Integration failures.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum IntegrationError {
    #[error("integration request was rejected")]
    Rejected,
    #[error("unexpected response status {0}")]
    UnexpectedStatus(u16),
    #[error("retry budget exhausted")]
    Exhausted,
    #[error("HMAC key is invalid")]
    InvalidKey,
    #[error("transport failed: {0}")]
    Transport(String),
}

impl IntegrationError {
    /// Whether this failure is retryable for a request explicitly marked
    /// [`RetrySafety::Idempotent`].
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) | Self::UnexpectedStatus(408 | 429) => true,
            Self::UnexpectedStatus(status) => (500..600).contains(status),
            Self::Rejected | Self::Exhausted | Self::InvalidKey => false,
        }
    }
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
