# Storage implementation status

Snapshot: 2026-12-23.

Scope: the capabilities actually present in the `storage` workspace
(`axvora-storage`, `axvora-integration`). This document records implemented
state, not roadmap. Planned work, including the unified backend abstraction in
`STORAGE_ABSTRACTION_PLAN.md`, is intentionally not listed here.

Authority: source code, manifests, tests, and recorded evidence are
authoritative; this table only indexes them. Status uses the dimensions of
`DA-K2`:

- Implementation: `planned`, `partial`, `implemented`, `deprecated`, `removed`.
- Verification: `unverified`, `partially verified`, `verified`.

`partially verified` means named repository tests or dated evidence exist for
the claim. No `cargo` command was run for this snapshot, so nothing is marked
`verified` here; `verified` would require tests executed for this document.

## Capabilities

| Capability | Implementation | Verification | Evidence | Source |
|---|---|---|---|---|
| Streaming `ObjectStore` trait (`put`, `get`, `head`, `delete`, `list`) and `ByteStream` | implemented | partially verified | `src/lib_tests.rs` `round_trips_streamed_objects` | `crates/axvora-storage/src/lib.rs` |
| `ObjectKey` validation (lowercase, relative, traversal and absolute-path rejection) | implemented | partially verified | `src/lib_tests.rs` `keys_reject_traversal_and_absolute_paths` | `crates/axvora-storage/src/lib.rs` |
| `ObjectMeta` metadata model | implemented | partially verified | Exercised by `src/lib_tests.rs` `round_trips_streamed_objects` | `crates/axvora-storage/src/lib.rs` |
| `StorageError` redacting error model with preserved provider source | implemented | partially verified | `src/lib_tests.rs` `storage_error_display_is_bounded_and_debug_does_not_leak_source_message` | `crates/axvora-storage/src/error.rs` |
| Tenant-scoped view `TenantObjectStore` (prefixing, unscoped errors, filtered listing) | implemented | partially verified | `src/lib_tests.rs` `tenant_scoped_store_isolates_keys_and_listing`; `tests/s3_live.rs` `tenant_views_are_isolated_against_minio` (`#[ignore]`, dated evidence 2026-12-22) | `crates/axvora-storage/src/lib.rs`; `axvora-tenancy` dependency in `Cargo.toml` |
| Local filesystem provider `LocalFileStore` (staged rename, symlink-safe, sorted listing) | implemented | partially verified | `src/lib_tests.rs` `round_trips_streamed_objects`, `local_store_rejects_symlink_escapes_for_object_operations`, `staging_does_not_shadow_valid_object_keys`, `rejects_public_staging_directory`, `rejects_symlink_staging_directory`, `failed_and_cancelled_uploads_preserve_the_previous_object` | `crates/axvora-storage/src/lib.rs`, `crates/axvora-storage/src/local_write.rs` |
| S3-compatible provider `S3Store` (feature `s3`) | implemented | partially verified | `tests/s3_mock.rs` `s3_store_round_trips_against_a_mock_endpoint`; dated live evidence 2026-12-22 (MinIO, 2 passed) in `docs/LIVE_PROVIDER_EVIDENCE.md` | `crates/axvora-storage/src/s3/mod.rs`, `crates/axvora-storage/src/s3/object_store.rs`; `Cargo.toml` feature `s3` |
| S3 request construction and SigV4 signing (path-style and virtual-hosted) | implemented | partially verified | `src/s3/tests.rs` `path_style_requests_are_signed_for_the_bucket`, `virtual_hosted_style_moves_the_bucket_into_the_host`, `request_uses_the_supplied_payload_hash` | `crates/axvora-storage/src/s3/request.rs`; `crates/axvora-integration/src/sigv4.rs` |
| S3 multipart upload with bounded workers, abort, shutdown, and cancellation | implemented | partially verified | `tests/s3_mock.rs` `multipart_upload_failure_attempts_abort`, `multipart_abort_failure_is_reported_with_upload_failure`, `cancelling_upload_caller_aborts_multipart_during_store_shutdown`, `shutdown_cancels_and_joins_active_multipart_uploads`, `dropping_a_stalled_download_releases_the_connection` | `crates/axvora-storage/src/s3/object_store.rs`, `crates/axvora-storage/src/s3/mod.rs` |
| `S3Config` typed configuration, clamping, and endpoint validation | implemented | partially verified | `src/s3/tests.rs` `multipart_limits_are_configurable_and_clamped`, `plaintext_endpoints_require_an_explicit_loopback_opt_in`, `rejects_invalid_buckets_and_endpoints` | `crates/axvora-storage/src/s3/request.rs` |
| Azure Blob provider `AzureBlobStore` (feature `azure`), block-blob streaming | implemented | partially verified | `tests/azure_mock.rs` `azure_store_streams_blocks_and_round_trips`; dated live evidence 2026-12-22 (Azurite, 1 passed) in `docs/LIVE_PROVIDER_EVIDENCE.md` | `crates/axvora-storage/src/azure/mod.rs`; `Cargo.toml` feature `azure` |
| Azure SharedKey signing and canonical resource | implemented | partially verified | `src/azure/tests.rs` `string_to_sign_matches_the_azure_layout`, `canonical_resource_handles_real_and_emulator_endpoints`, `base64_matches_rfc_4648_vectors` | `crates/axvora-storage/src/azure/mod.rs` |
| `AzureBlobConfig` typed configuration, validation, and redaction | implemented | partially verified | `src/azure/tests.rs` `configuration_is_validated_and_redacted` | `crates/axvora-storage/src/azure/mod.rs` |
| Azure list-blobs response parsing | implemented | partially verified | `src/azure/tests.rs` `parses_list_blobs_responses` | `crates/axvora-storage/src/azure/mod.rs` |
| Shared bounded XML response budget (`XmlBudget`: bytes, pages) | implemented | partially verified | `src/response.rs` `chunked_limit_is_enforced_even_without_a_trustworthy_length`, `paginated_budget_accepts_exact_limit_and_rejects_excess`, `empty_pages_also_count_towards_page_limit`; `tests/s3_mock.rs` `oversized_list_is_rejected_before_waiting_for_payload` | `crates/axvora-storage/src/response.rs` |
| Provider error mapping to typed errors (no panic on 5xx) | implemented | partially verified | `tests/s3_mock.rs` `provider_5xx_returns_typed_error_not_panic` | `crates/axvora-storage/src/s3/mod.rs`, `crates/axvora-storage/src/error.rs` |
| Retention enforcement (`RetentionPolicy`, `RetentionPlan`, `enforce_retention`) | implemented | partially verified | `src/lifecycle/tests.rs` `retention_plan_expires_by_age_and_respects_floor_and_protection`, `retention_enforcement_deletes_expired_objects_idempotently`, `retention_bounds_block_before_any_deletion` | `crates/axvora-storage/src/lifecycle/retention.rs` |
| Tenant-scoped export (`ExportLimits`, `export_prefix`) | implemented | partially verified | `src/lifecycle/tests.rs` `export_copies_every_object_and_preserves_metadata`, `export_rejects_oversized_selection_before_copying`, `export_aborts_on_read_failure`, `tenant_scoped_export_only_moves_the_requested_tenant`; `tests/lifecycle.rs` `retention_and_export_stay_inside_one_tenant` | `crates/axvora-storage/src/lifecycle/export.rs` |
| Controlled deletion with confirmation, dry-run, protection, audit | implemented | partially verified | `src/lifecycle/tests.rs` `deletion_requires_matching_confirmation`, `deletion_dry_run_reports_without_deleting`, `deletion_skips_protected_prefixes_and_retries_are_idempotent`, `deletion_surfaces_provider_errors` | `crates/axvora-storage/src/lifecycle/deletion.rs` |
| Retry policy with bounded exponential backoff and `RetrySafety` | implemented | partially verified | `src/lib_tests.rs` `retries_until_success`, `non_retryable_status_stops_immediately`, `backoff_is_bounded`, `idempotent_request_retries_an_ambiguous_transport_failure`, `default_retry_safety_does_not_repeat_a_503_operation`, `default_retry_safety_does_not_repeat_a_transport_failure` | `crates/axvora-integration/src/lib.rs` |
| HMAC-SHA256 signer and constant-time verification | implemented | partially verified | `src/lib_tests.rs` `signatures_round_trip_and_detect_tampering`, `different_secrets_do_not_verify`, `empty_keys_are_rejected_and_redacted_in_debug` | `crates/axvora-integration/src/lib.rs` |
| SigV4 request signing helpers (`sign`, `uri_encode`, `canonical_query`) | implemented | partially verified | `src/sigv4.rs` `matches_the_aws_s3_get_object_example`, `uri_encoding_follows_aws_rules`, `query_parameters_are_encoded_and_sorted`, `session_tokens_are_signed`, `rejects_invalid_inputs_and_redacts_secrets` | `crates/axvora-integration/src/sigv4.rs` |

## Limitations

- The live conformance suites (`tests/s3_live.rs`, `tests/azure_live.rs`) are
  `#[ignore]`d and need disposable providers; the 2026-12-22 evidence covers
  MinIO and Azurite only, not production AWS S3 or Azure Blob.
- Tenant view isolation is asserted live only in the ignored S3 suite; the
  remaining tenant checks are unit tests.
- No test result was reproduced for this snapshot; every verification entry
  rests on the named test or the dated evidence record.
