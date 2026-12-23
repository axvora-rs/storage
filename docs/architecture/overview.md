# Storage architecture overview

Scope: the actual abstraction, providers, and execution model implemented by
the `storage` workspace (`axvora-storage`, `axvora-integration`). Claims here
come from the manifests, source, and existing documents listed at the end.

## Crates

| Crate | Role | Manifest |
|---|---|---|
| `axvora-storage` | Storage contracts, tenant scoping, local/S3/Azure providers, lifecycle primitives | `crates/axvora-storage/Cargo.toml` |
| `axvora-integration` | Outbound retry policy, bounded backoff, HMAC signing, SigV4 helpers | `crates/axvora-integration/Cargo.toml` |

Both are library crates. The workspace uses edition 2024, MSRV 1.94, and
Apache-2.0, and forbids `unsafe_code` through the workspace lint configuration
(`Cargo.toml`).

## Core abstraction

`crates/axvora-storage/src/lib.rs` defines the provider-neutral surface:

- `ByteStream` - a `Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>`.
  Reads and writes exchange streams, so large objects are not buffered whole
  in memory.
- `ObjectMeta` - `key`, `size`, `modified` (`Option<Timestamp>`), and
  `content_type` (`Option<String>`).
- `ObjectKey` - an object key proven safe for filesystem and URL use. Keys are
  lowercase, slash-separated, relative, at most 1024 bytes, and may contain only
  letters, digits, `.`, `_`, and `-` per segment. Empty segments, `.`, `..`, and
  a leading `/` are rejected.
- `ObjectStore` - the trait every provider implements: `put`, `get`, `head`,
  `delete`, and `list(prefix)`.

`ObjectStore` is an `async_trait` (`Send + Sync`). The contract states that
`put` implementations must not collect the whole stream first.

## Tenant scoping

`TenantObjectStore<S>` wraps any `ObjectStore` and confines every operation to
the prefix `tenants/{tenant}/`:

- Keys are prefixed on the way in; metadata keys are stripped of the prefix on
  the way out.
- `NotFound` errors are rewritten to the caller's unscoped key.
- `list` validates the caller prefix, queries the scoped prefix, filters
  results that start with it, and strips the prefix from returned metadata.

The type's documentation states the wrapped store must be private to trusted
application code: direct access to it bypasses the tenant view. Tenant
isolation is also a stated repository invariant in `AGENTS.md`.

## Providers

| Provider | Type | Module | Feature | Backing service |
|---|---|---|---|---|
| `LocalFileStore` | Filesystem | `src/lib.rs` | none (always available) | Local directory |
| `S3Store` | S3-compatible | `src/s3/` | `s3` | AWS S3, MinIO, and similar |
| `AzureBlobStore` | Azure Blob | `src/azure/` | `azure` | Azure Blob, Azurite |

No other provider is implemented. `STORAGE_ABSTRACTION_PLAN.md` discusses
`object_store` and OpenDAL as candidate abstractions; that is a plan, not an
adapter that exists in this tree.

### Local filesystem (`LocalFileStore`)

- `LocalFileStore::open(root)` rejects a root containing `..`, creates the
  directory, canonicalizes it, and opens it through `cap-std`.
- Writes are staged and made visible by renaming the staged file after the
  stream completes. The type documentation notes that cancellation during the
  final rename may still commit the object, that a flush does not guarantee
  crash durability, and that replacement preserves permission bits but may
  change ownership, ACLs, and extended attributes.
- On Unix, staging ownership and mode are checked. On other platforms the
  caller must secure the root and its inherited ACLs.
- `list` walks the directory tree, skips the staging directory, optionally
  retains a prefix, and returns entries sorted by key.

### S3-compatible (`S3Store`)

From `src/s3/mod.rs` and `src/s3/request.rs`:

- Requests are signed with AWS Signature Version 4 through
  `axvora-integration`'s `sigv4` module; HTTPS is the default.
- Path-style addressing is the default (works with MinIO and local endpoints);
  virtual-hosted style is opt-in via `with_virtual_hosted`.
- Uploads use bounded buffering: small objects use `PutObject`; larger streams
  use multipart upload. Upload bodies are signed with their SHA-256 hash; read,
  head, delete, and list requests sign the empty-payload hash.
- Concurrent multipart workers are bounded by `max_active_uploads`
  (default 4, clamped to `1..=64`). `S3Store::shutdown` cancels and joins them.
  Abrupt drop or a process crash can leave incomplete multipart uploads, so the
  documentation recommends an S3 lifecycle rule as a final recovery measure.
- Failure or caller cancellation of an in-flight upload triggers an abort
  request.

`S3Config` defaults and bounds:

| Setting | Default | Bound |
|---|---|---|
| `timeout` | 30 s | - |
| `part_size` | 8 MiB | 5 MiB to 5 GiB |
| `max_parts` | 10,000 | 1 to 10,000 |
| `max_active_uploads` | 4 | 1 to 64 |
| `virtual_hosted` | `false` | - |
| `allow_insecure_endpoint` | `false` | Plain HTTP only for loopback hosts |

Endpoint validation requires an origin with no credentials, path, query, or
fragment, and rejects plain HTTP unless it is loopback with the explicit
opt-in. `S3Config`'s `Debug` output redacts the endpoint.

### Azure Blob (`AzureBlobStore`)

From `src/azure/mod.rs`:

- Requests use the SharedKey scheme: the account key signs a canonicalized
  string of the HTTP verb, selected headers, and resource path. The account key
  is redacted in `AzureBlobConfig`'s `Debug` output.
- HTTPS is required. Plain HTTP is accepted only for a loopback endpoint
  (Azurite) with `with_insecure_endpoint`.
- Streaming uploads use the block-blob protocol (`Put Block` then
  `Put Block List`), because Azure requires `Content-Length` for `Put Blob` and
  the `ObjectStore` contract forbids buffering the whole stream.
- The REST API version header is `2021-08-06`.

`AzureBlobConfig` defaults and bounds:

| Setting | Default | Bound |
|---|---|---|
| `block_size` | 8 MiB | 1 KiB to 100 MiB |
| `timeout` | 30 s | - |
| `allow_insecure_endpoint` | `false` | Plain HTTP only for loopback |

Account names must be 3-63 lowercase alphanumeric characters; container names
must be 3-63 lowercase letters, digits, or hyphens, without a leading or
trailing hyphen. A committed block blob is limited to 50,000 blocks.

## Data lifecycle

`src/lifecycle/` provides bounded, fail-closed primitives for retention,
tenant-scoped export, and controlled deletion:

- Retention: `RetentionPolicy`, `RetentionPlan`, `RetentionReport`,
  `enforce_retention`.
- Export: `ExportLimits`, `ExportReport`, `export_prefix`.
- Deletion: `DeletionPolicy`, `DeletionRequest`, `DeletionReport`,
  `DeletionEvent`, `DeletionAudit`, `DeleteOutcome`, `delete_objects`,
  `delete_prefix`, plus `NoopAudit`.

The module documentation states that a selection exceeding its configured
object or byte budget is rejected before anything is deleted or copied, that a
provider error aborts the run, and that metadata without a modification time is
never expired automatically.

## Execution model

- **Streaming.** Every object path is stream-based. Local reads use
  `ReaderStream`; S3 and Azure uploads buffer only one part or block at a time.
- **Bounded provider responses.** S3 and Azure XML responses are read through a
  shared `XmlBudget` (`src/response.rs`): at most 16 MiB per response, 128 MiB
  of XML and 1,024 pages per listing. Exceeding a limit returns
  `StorageError::Io` without partial results. Object downloads stream
  independently of these limits.
- **Untrusted lengths.** The XML budget enforces limits while collecting
  chunks, not only from a declared `Content-Length`.
- **Error model.** `StorageError` (`src/error.rs`) is a cloneable enum:
  `InvalidKey`, `InvalidRoot`, `NotFound`, `Io { operation, source }`,
  `Cancelled`, `ShuttingDown`, and `CleanupFailed { operation, cleanup }`.
  Lifecycle APIs return `LifecycleError` with `LimitExceeded`,
  `ConfirmationRequired`, and `Storage(StorageError)` for underlying store
  failures. Provider causes are preserved as `#[source]`; `Display` and `Debug`
  redact keys, paths, and provider errors.
- **Cancellation and shutdown.** S3 uploads observe a cancellation channel and
  signal it when the caller future is dropped; `shutdown` sets a
  shutting-down state, closes the permit pool, and joins workers.

## Configuration and features

- `default = []`. The `s3` feature enables `reqwest`, `axvora-integration`,
  `quick-xml`, `sha2`, and `url`. The `azure` feature enables `base64ct`,
  `reqwest`, `hmac`, `sha2`, `quick-xml`, and `url`
  (`crates/axvora-storage/Cargo.toml`).
- S3 and Azure are opt-in; the default build pulls no provider HTTP client.
- Provider settings are typed configuration structs, not free-form strings:
  `S3Config` and `AzureBlobConfig`, each validated before use and constructible
  through builder methods that clamp to protocol ranges.

## `axvora-integration`

- `RetryPolicy` defaults to 5 attempts, a 1 s base delay, and a 60 s maximum
  delay; backoff is exponential and capped.
- Retries apply only to requests marked `RetrySafety::Idempotent`, and only for
  transport errors, `429`, and `5xx` responses. `RetrySafety::Never` requests are
  sent once. `send_with_retries_using` lets a caller override the retryable-status
  rule.
- `HmacSigner` signs `"{timestamp}.{body}"` with HMAC-SHA256 and returns a hex
  signature; `verify` compares in constant time and reports malformed signatures
  as verification failure. The `sigv4` module provides the S3 request signing
  used by `axvora-storage`.

## Constraints and invariants

From `AGENTS.md`, `README.md`, and source documentation:

- Preserve tenant isolation in object keys, metadata, access policies, and
  provider calls.
- Keep streaming and size limits bounded; do not buffer unbounded objects in
  memory.
- Preserve signing correctness and fail closed on provider authentication
  errors.
- Keep S3 and Azure features opt-in; never log credentials or signed request
  material.

## Sources

- `README.md`, `AGENTS.md`, `SECURITY.md`, `Cargo.toml`.
- `crates/axvora-storage/Cargo.toml`, `crates/axvora-integration/Cargo.toml`.
- `crates/axvora-storage/src/lib.rs`, `error.rs`, `response.rs`,
  `local_write.rs`, `s3/`, `azure/`, `lifecycle/`.
- `crates/axvora-integration/src/lib.rs`, `sigv4.rs`.
- [Storage abstraction migration plan](../STORAGE_ABSTRACTION_PLAN.md) - plan
  only.
- [Live provider test evidence](../LIVE_PROVIDER_EVIDENCE.md) - dated evidence.
