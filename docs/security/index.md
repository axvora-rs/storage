# Security documentation

Scope: security considerations for the `storage` capability repository. This
section is authoritative for the storage-specific threat model, trust
boundaries, implemented controls, and residual risks. Ecosystem-wide security
policy stays with the coordinator and the framework.

## Documents

- [Storage threat model](threat-model.md) - assets, trust boundaries, STRIDE
  threats with their implemented controls and test evidence, residual risks,
  reviewed 2026-12-22.

## Related standards and policy

- `SECURITY.md` (repository root) - supported versions, private vulnerability
  reporting, and the dependency exception register
  ([RUSTSEC-2026-0543](../../SECURITY.md)).
- `AGENTS.md` (repository root) - security invariants for changes in this
  repository: tenant isolation, bounded streaming, signing correctness and
  fail-closed provider authentication, opt-in S3/Azure features, and no
  credential or signed-request logging.
- [Architecture overview](../architecture/overview.md) - where the trust
  boundaries sit (keys, providers, tenant views, local filesystem).

## Verification

- Controls in the threat model are tied to named tests in
  `crates/axvora-storage/src/**/tests.rs`, `lib_tests.rs`, and
  `crates/axvora-storage/tests/`.
- Live provider conformance suites (`tests/s3_live.rs`, `tests/azure_live.rs`)
  are `#[ignore]`d and require disposable services; `cargo test` alone does not
  run them.
- [Live provider test evidence](../LIVE_PROVIDER_EVIDENCE.md) records the
  MinIO and Azurite runs of 2026-12-22. It is dated evidence for those runs,
  not a guarantee about production providers.

## Known limitations

- Tenant view isolation is asserted only in the ignored live suites, as the
  threat model records.
- Provider TLS trust is assumed for the configured endpoint.
- Local-store guarantees assume an OS filesystem without a hostile co-tenant
  process rewriting paths between check and use.
- The threat model carries a review date; re-review it when a provider, trust
  boundary, or control changes.
