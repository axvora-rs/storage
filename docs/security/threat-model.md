# Storage threat model

**Component:** `storage` (`axvora-storage`, `axvora-integration`)
**Parent model:** [../../../THREAT_MODEL.md](../../../THREAT_MODEL.md)

## Assets

- Stored objects and their keys/namespaces.
- Tenant-scoped listings and lifecycle/export operations.
- S3/Azure/MinIO credentials, session tokens and signed requests.
- Local staging directories and filesystem paths.

## Trust boundaries

- Client-supplied object keys and paths are untrusted.
- The local filesystem is shared with other processes; symlinks are untrusted.
- Object-store endpoints and credentials are external.
- HTTP responses from providers are untrusted (length may lie).

## Threats and controls

| STRIDE | Threat | Implemented control | Evidence |
|---|---|---|---|
| Tampering / Elevation | Path traversal or absolute key | Keys reject traversal and absolute paths | `keys_reject_traversal_and_absolute_paths` |
| Tampering / Elevation | Symlink escape on local store | Local store rejects symlink escapes for object operations; symlink staging dir rejected | `local_store_rejects_symlink_escapes_for_object_operations`, `rejects_symlink_staging_directory` |
| Information disclosure | Cross-tenant object access | Tenant-scoped store isolates keys and listing; lifecycle retention/export stays in one tenant | `tenant_scoped_store_isolates_keys_and_listing`, `retention_and_export_stay_inside_one_tenant` |
| Spoofing | Forged provider request | S3/Azure signing; session tokens signed; string-to-sign layout tested | `path_style_requests_are_signed_for_the_bucket`, `string_to_sign_matches_the_azure_layout`, `session_tokens_are_signed` |
| Information disclosure | Credentials in config/debug | Configuration validated and redacted; invalid inputs rejected with redacted secrets | `configuration_is_validated_and_redacted`, `rejects_invalid_inputs_and_redacts_secrets` |
| Denial of service | Oversized or endless provider response | Chunked limit enforced without trustworthy length; paginated budget rejects excess; multipart limits clamped | `chunked_limit_is_enforced_even_without_a_trustworthy_length`, `paginated_budget_accepts_exact_limit_and_rejects_excess`, `multipart_limits_are_configurable_and_clamped` |

## Residual risks / gaps

- Live provider tests against MinIO/S3/Azure are `#[ignore]`d; tenant view
  isolation is only asserted in the ignored live suite.
- Provider TLS trust is assumed for the endpoint.
- Local-store guarantees assume an OS filesystem without a hostile co-tenant
  process rewriting paths between check and use.

**Reviewed:** 2026-12-22
