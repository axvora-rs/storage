# Live provider test evidence (2026-12-22)

Disposable, loopback-only providers for the `#[ignore]`d conformance suites in
`crates/axvora-storage/tests/{s3_live,azure_live}.rs`. No production endpoint or
credential was used.

## Environment

- Repository: `storage` at commit `e4305ba` (branch `master`), pre-existing
  uncommitted work preserved (`Cargo.lock`, `src/error.rs`, `src/lib.rs`,
  `tests/s3_live.rs`, untracked `src/lifecycle/`, `tests/lifecycle.rs`).
- `rustc 1.100.1`, `cargo 1.100.1`, Docker `29.10.2` (daemon up).
- `Cargo.lock` was byte-identical before and after the runs (checked with `cmp`).

## S3: MinIO

- Provider: `cgr.dev/chainguard/minio:latest` (local image, no pull needed).
- Container: `axvora-live-minio`, host port assigned dynamically
  (`docker run -d --name axvora-live-minio -p 127.0.0.1::9000 ... server /data --
  address :9000`, ephemeral `--tmpfs /data`), mapped to `127.0.0.1:59432`.
- Test configuration (documented variables only):
  `AXVORA_TEST_S3_PORT=59432 AXVORA_TEST_S3_ACCESS_KEY=... AXVORA_TEST_S3_SECRET_KEY=...`
  (disposable local root credentials, not printed here).

```sh
cargo test -p axvora-storage --features s3 --test s3_live -- --ignored
```

Result: **2 passed** (`s3_store_round_trips_against_minio`,
`tenant_views_are_isolated_against_minio`), covering small `PutObject`, a
>10 MiB streamed multipart upload, get/head/list, delete and `NotFound`, and
tenant-key isolation.

## Azure: Azurite

- Provider: `mcr.microsoft.com/azure-storage/azurite:3.33.0` (local image, no
  pull needed).
- Container: `axvora-live-azurite`, entrypoint `azurite-blob`, dynamic host
  port (`-p 127.0.0.1::10000`), mapped to `127.0.0.1:59696`, ephemeral
  `--tmpfs /data`.
- Container setup: the suite expects the blob container to exist already
  ("create the container separately with the official Azure SDK"). No `az`
  CLI or Azure/boto SDK is installed here, so the container
  `axvora-live-azure-<epoch>` was created with a small stdlib-only Python
  helper (`PUT ?restype=container`) signed with SharedKey using Azurite's
  public development account/key. Response: `HTTP 201`.
- Test configuration: `AXVORA_TEST_AZURE_PORT=59696
  AXVORA_TEST_AZURE_CONTAINER=axvora-live-azure-<epoch>`.

```sh
cargo test -p axvora-storage --features azure --test azure_live -- --ignored
```

Result: **1 passed** (`azure_store_round_trips_against_azurite`), covering
blocked upload/get/head/list, wrong-key access denial, delete and `NotFound`.
Cargo printed pre-existing "patch ... was not used in the crate graph"
warnings from the ecosystem patch table; the build succeeded.

## Teardown

```sh
docker rm -f axvora-live-minio axvora-live-azurite
```

Both containers were removed and neither left a volume (data lived on
`tmpfs`). `docker ps -a` shows no `axvora-live-minio`/`axvora-live-azurite`
remains. Note: `axvora-live-postgres`, `axvora-live-mysql` and
`axvora-live-mariadb` appeared during this session from unrelated work; they
are not part of this evidence and were left untouched.

## Gaps

- Only the providers above were exercised; no live AWS S3 or Azure Blob
  service was contacted (no credentials, and none should be).
- The Azure suite requires a pre-created container and an explicit
  unprivileged loopback port; both are supplied outside the test.
- No provider defect was found, so no source change was made.
