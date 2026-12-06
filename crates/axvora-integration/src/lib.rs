//! Outbound integration contracts: retries, bounded backoff, and HMAC signing.
//!
//! This crate deliberately contains no HTTP client. A transport layer
//! implements [`IntegrationSender`] for a concrete stack, while this crate owns
//! the retry policy, the retryable-status rules, and request signing so all
//! integrations behave consistently.
//!
//! Retries are attempted only for transport errors, `429`, and `5xx` responses.
//! Other `4xx` responses are returned immediately because retrying a rejected
//! request wastes quota and can repeat side effects.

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
}

impl IntegrationRequest {
    pub fn new(endpoint: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: format!("req-{}", Timestamp::now().as_nanosecond()),
            endpoint: endpoint.into(),
            payload: payload.into(),
            headers: BTreeMap::new(),
        }
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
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

/// Sends a request until it succeeds, an attempt budget is exhausted, or a
/// non-retryable response is received.
pub async fn send_with_retries(
    sender: &dyn IntegrationSender,
    request: &IntegrationRequest,
    policy: &RetryPolicy,
) -> Result<IntegrationResponse, IntegrationError> {
    let attempts = policy.max_attempts.max(1);
    let mut last_error = None;
    for attempt in 1..=attempts {
        match sender.send(request, attempt).await {
            Ok(response) if response.is_success() => return Ok(response),
            Ok(response) if is_retryable_status(response.status) => {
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

fn is_retryable_status(status: u16) -> bool {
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
    /// Whether [`send_with_retries`] should retry this failure.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Transport(_) | Self::UnexpectedStatus(408 | 429) => true,
            Self::UnexpectedStatus(status) => (500..600).contains(status),
            Self::Rejected | Self::Exhausted | Self::InvalidKey => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct FlakySender {
        failures_left: AtomicUsize,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl IntegrationSender for FlakySender {
        async fn send(
            &self,
            _request: &IntegrationRequest,
            _attempt: u32,
        ) -> Result<IntegrationResponse, IntegrationError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.failures_left.load(Ordering::SeqCst) > 0 {
                self.failures_left.fetch_sub(1, Ordering::SeqCst);
                Ok(IntegrationResponse {
                    status: 503,
                    body: "unavailable".to_owned(),
                })
            } else {
                Ok(IntegrationResponse {
                    status: 200,
                    body: "ok".to_owned(),
                })
            }
        }
    }

    #[tokio::test]
    async fn retries_until_success() {
        let sender = FlakySender {
            failures_left: AtomicUsize::new(2),
            calls: AtomicUsize::new(0),
        };
        let policy = RetryPolicy {
            max_attempts: 5,
            base_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(2),
        };
        let request = IntegrationRequest::new("https://example.test/hook", serde_json::json!({}));
        let response = send_with_retries(&sender, &request, &policy)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(response.status, 200);
        assert_eq!(sender.calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn non_retryable_status_stops_immediately() {
        struct Rejecting;
        #[async_trait]
        impl IntegrationSender for Rejecting {
            async fn send(
                &self,
                _request: &IntegrationRequest,
                _attempt: u32,
            ) -> Result<IntegrationResponse, IntegrationError> {
                Ok(IntegrationResponse {
                    status: 400,
                    body: String::new(),
                })
            }
        }
        let request = IntegrationRequest::new("https://example.test", serde_json::json!({}));
        assert_eq!(
            send_with_retries(&Rejecting, &request, &RetryPolicy::default()).await,
            Err(IntegrationError::UnexpectedStatus(400))
        );
    }

    #[test]
    fn backoff_is_bounded() {
        let policy = RetryPolicy {
            max_attempts: 10,
            base_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(8),
        };
        assert_eq!(policy.delay(0), Duration::ZERO);
        assert_eq!(policy.delay(1), Duration::from_secs(1));
        assert_eq!(policy.delay(3), Duration::from_secs(4));
        assert_eq!(policy.delay(20), Duration::from_secs(8));
    }

    #[test]
    fn signatures_round_trip_and_detect_tampering() {
        let signer =
            HmacSigner::new(b"top-secret".to_vec()).unwrap_or_else(|error| panic!("{error}"));
        let body = br#"{"event":"order.created"}"#;
        let signature = signer
            .sign(1_700_000_000, body)
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(signer.verify(1_700_000_000, body, &signature), Ok(true));
        assert_eq!(
            signer.verify(1_700_000_000, b"tampered", &signature),
            Ok(false)
        );
        assert_eq!(signer.verify(1_700_000_001, body, &signature), Ok(false));
        assert_eq!(signer.verify(1_700_000_000, body, "not-hex"), Ok(false));
    }

    #[test]
    fn different_secrets_do_not_verify() {
        let signer = HmacSigner::new(b"one".to_vec()).unwrap_or_else(|error| panic!("{error}"));
        let other = HmacSigner::new(b"two".to_vec()).unwrap_or_else(|error| panic!("{error}"));
        let signature = signer
            .sign(1, b"body")
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(other.verify(1, b"body", &signature), Ok(false));
    }

    #[test]
    fn empty_keys_are_rejected_and_redacted_in_debug() {
        assert_eq!(
            HmacSigner::new(Vec::new()).err(),
            Some(IntegrationError::InvalidKey)
        );
        let signer = HmacSigner::new(b"super-secret-value".to_vec())
            .unwrap_or_else(|error| panic!("{error}"));
        let debug = format!("{signer:?}");
        assert!(!debug.contains("super-secret-value"));
        assert!(debug.contains("redacted"));
    }
}
