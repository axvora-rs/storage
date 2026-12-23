<div align="center">

# AXVORA Storage

**Streaming object storage contracts, filesystem storage, and opt-in S3/Azure providers.**

[![crates.io](https://img.shields.io/crates/v/axvora-storage?style=flat-square)](https://crates.io/crates/axvora-storage)
[![docs.rs](https://img.shields.io/docsrs/axvora-storage?style=flat-square)](https://docs.rs/axvora-storage)
[![License](https://img.shields.io/badge/License-Apache%202.0-2563eb?style=flat-square)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.94-d97706?style=flat-square)](Cargo.toml)

[Framework](https://github.com/axvora-rs/axvora) · [Examples](https://github.com/axvora-rs/integration) · [Implementation status](https://github.com/axvora-rs/axvora/blob/master/docs/implementation-status.md)

</div>

---

Streaming object storage contracts, filesystem storage, and opt-in S3/Azure providers for AXVORA.

## Install (pin 0.2.1 explicitly)

```toml
[dependencies]
axvora-storage = "0.2.1"      # features: s3, azure
axvora-integration = "0.2.1"  # outbound signing, retries, HMAC contracts
```

Requires Rust 1.94 or newer. Pre-1.0: APIs may change between minor releases.
The authoritative ecosystem line is `0.2.1`; pin it explicitly — a bare
`cargo add` resolves the historical `0.2.0` artifact, a premature release kept
only for transparency. Until `0.2.1` is published (publication requires
separate authorization), pin the Git revision. This checkout's history carries
the local `v0.0.1` tag; see [CHANGELOG.md](CHANGELOG.md) and the
[version policy](https://github.com/axvora-rs/axvora/blob/master/docs/version-policy.md)
(branch `master`, unreleased).

## Local ecosystem build

The ecosystem root Cargo configuration patches the git-pinned tenancy package to the local `identity` checkout for cross-repository development. Outbound signing primitives are part of this repository through `axvora-integration`.

## Verification

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo doc --workspace --no-deps
```

## Support & community

- Questions and ideas: [GitHub Discussions on axvora](https://github.com/axvora-rs/axvora/discussions)
- Bugs and docs fixes: reporting guidance in the [axvora repository](https://github.com/axvora-rs/axvora/blob/master/CONTRIBUTING.md#reporting-bugs); please check the repository-local `AGENTS.md` and the [contribution guide](https://github.com/axvora-rs/axvora/blob/master/CONTRIBUTING.md) first.
- Security issues: follow the [security policy](https://github.com/axvora-rs/axvora/blob/master/SECURITY.md); do not open a public issue with exploit details.

## License

Apache-2.0. See [LICENSE](LICENSE).

## Release notes

See [CHANGELOG.md](CHANGELOG.md) for version changes.
