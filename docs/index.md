# AXVORA Storage documentation

Documentation discovery for the `storage` capability repository. The
workspace contains two library crates, `axvora-storage` and
`axvora-integration` (`Cargo.toml`, `crates/*/Cargo.toml`).

## Profile and authority

| Field | Value |
|---|---|
| Profile | Standard (storage abstraction and providers) |
| Documentation authority | This repository owns its capability documentation: the storage abstraction, providers, configuration, constraints, and verification evidence |
| Framework authority | Framework-wide contracts are owned by `axvora`; this repository owns its own capability implementation evidence |

Evidenced capabilities that shape this documentation: a security boundary
(provider credentials, tenant isolation), external integrations (S3-compatible
and Azure Blob endpoints), and configuration (feature-gated providers plus typed
configuration structs). The workspace manifests declare no binary target.

## Start here

- [Architecture overview](architecture/overview.md) - the `ObjectStore`
  abstraction, the three providers, data-lifecycle primitives, and the
  execution model.
- [Security](security/index.md) - routes to the threat model, trust
  boundaries, and controls.
- [Implementation status](implementation-status.md) - capability-by-capability
  implementation and verification status (snapshot 2026-12-23), with the
  supporting test or evidence for each entry.

## Existing documents

These documents are preserved at their current paths. Their knowledge type is
stated explicitly so they are not mistaken for architecture or guarantees.

- [Storage abstraction migration plan](STORAGE_ABSTRACTION_PLAN.md) - a
  **plan**. It records a proposed migration to a unified backend abstraction
  and open decision points; it is not implemented architecture.
- [Live provider test evidence](LIVE_PROVIDER_EVIDENCE.md) - **dated evidence**
  (2026-12-22) from disposable MinIO and Azurite runs. It demonstrates those
  runs only; it is not an evergreen guarantee and says nothing about live AWS
  S3 or Azure Blob services.

## Related repositories

Cross-repository links point at `master` and are **unreleased**.

- [axvora](https://github.com/axvora-rs/axvora) - framework facade, CLI, and
  ecosystem-wide contracts (`master`, unreleased).
- [identity](https://github.com/axvora-rs/identity) - source of the
  `axvora-tenancy` package used here for tenant scoping (`master`, unreleased).
- [integration](https://github.com/axvora-rs/integration) - examples and
  integration evidence (`master`, unreleased).

## Implementation sources

- `crates/axvora-storage/src/lib.rs` - `ObjectStore`, `ObjectKey`,
  `ObjectMeta`, `TenantObjectStore`, `LocalFileStore`.
- `crates/axvora-storage/src/s3/` - S3-compatible provider (feature `s3`).
- `crates/axvora-storage/src/azure/` - Azure Blob provider (feature `azure`).
- `crates/axvora-storage/src/lifecycle/` - retention, export, and deletion.
- `crates/axvora-storage/src/error.rs` - `StorageError`.
- `crates/axvora-integration/src/` - retry policy, HMAC signing, and SigV4.
- `Cargo.toml` and `crates/*/Cargo.toml` - features, dependencies, MSRV.

## Verification sources

- `crates/axvora-storage/tests/` - mock suites, `#[ignore]`d live conformance
  suites (`s3_mock`, `s3_live`, `azure_mock`, `azure_live`), and `lifecycle`.
- `crates/axvora-storage/src/lib_tests.rs` and
  `crates/axvora-storage/src/**/tests.rs` - unit tests.
- `crates/axvora-integration/src/lib_tests.rs` - integration-crate unit tests.
- `README.md` - reproducible verification commands.
- [Live provider test evidence](LIVE_PROVIDER_EVIDENCE.md) - recorded runs,
  bounded to 2026-12-22.

## Release

- [Version policy](version-policy.md) - declared release line and pinning guidance; ecosystem version sources are under reconciliation.
