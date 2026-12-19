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
    let request = IntegrationRequest::new("https://example.test/hook", serde_json::json!({}))
        .with_retry_safety(RetrySafety::Idempotent);
    let response = send_with_retries(&sender, &request, &policy)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(response.status, 200);
    assert_eq!(sender.calls.load(Ordering::SeqCst), 3);
}

#[test]
fn legacy_requests_deserialize_with_retries_disabled() {
    let request: IntegrationRequest = serde_json::from_str(
        r#"{"id":"request-1","endpoint":"https://example.test","payload":{}}"#,
    )
    .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(request.retry_safety, RetrySafety::Never);
    let serialized = serde_json::to_value(request).unwrap_or_else(|error| panic!("{error}"));
    assert!(serialized.get("retry_safety").is_none());
}

#[tokio::test]
async fn default_retry_safety_does_not_repeat_a_503_operation() {
    struct SideEffectSender(AtomicUsize);

    #[async_trait]
    impl IntegrationSender for SideEffectSender {
        async fn send(
            &self,
            _request: &IntegrationRequest,
            _attempt: u32,
        ) -> Result<IntegrationResponse, IntegrationError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(IntegrationResponse {
                status: 503,
                body: "operation may already have completed".to_owned(),
            })
        }
    }

    let sender = SideEffectSender(AtomicUsize::new(0));
    let request = IntegrationRequest::new("https://example.test/hook", serde_json::json!({}));
    assert_eq!(
        send_with_retries(&sender, &request, &RetryPolicy::default()).await,
        Err(IntegrationError::UnexpectedStatus(503))
    );
    assert_eq!(sender.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn default_retry_safety_does_not_repeat_a_transport_failure() {
    struct AmbiguousSender(AtomicUsize);

    #[async_trait]
    impl IntegrationSender for AmbiguousSender {
        async fn send(
            &self,
            _request: &IntegrationRequest,
            _attempt: u32,
        ) -> Result<IntegrationResponse, IntegrationError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(IntegrationError::Transport(
                "connection reset after request write".to_owned(),
            ))
        }
    }

    let sender = AmbiguousSender(AtomicUsize::new(0));
    let request = IntegrationRequest::new("https://example.test/hook", serde_json::json!({}));
    assert_eq!(
        send_with_retries(&sender, &request, &RetryPolicy::default()).await,
        Err(IntegrationError::Transport(
            "connection reset after request write".to_owned()
        ))
    );
    assert_eq!(sender.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idempotent_request_retries_an_ambiguous_transport_failure() {
    struct AmbiguousSender(AtomicUsize);

    #[async_trait]
    impl IntegrationSender for AmbiguousSender {
        async fn send(
            &self,
            _request: &IntegrationRequest,
            _attempt: u32,
        ) -> Result<IntegrationResponse, IntegrationError> {
            if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                // The remote side may have committed before the transport failed.
                return Err(IntegrationError::Transport("connection reset".to_owned()));
            }
            Ok(IntegrationResponse {
                status: 200,
                body: "ok".to_owned(),
            })
        }
    }

    let sender = AmbiguousSender(AtomicUsize::new(0));
    let request = IntegrationRequest::new("https://example.test/hook", serde_json::json!({}))
        .with_retry_safety(RetrySafety::Idempotent);
    let policy = RetryPolicy {
        max_attempts: 2,
        base_delay: Duration::ZERO,
        max_delay: Duration::ZERO,
    };

    let response = send_with_retries(&sender, &request, &policy)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(response.status, 200);
    assert_eq!(sender.0.load(Ordering::SeqCst), 2);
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
    let signer = HmacSigner::new(b"top-secret".to_vec()).unwrap_or_else(|error| panic!("{error}"));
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
    let signer =
        HmacSigner::new(b"super-secret-value".to_vec()).unwrap_or_else(|error| panic!("{error}"));
    let debug = format!("{signer:?}");
    assert!(!debug.contains("super-secret-value"));
    assert!(debug.contains("redacted"));
}
