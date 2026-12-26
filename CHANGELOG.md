# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.3] - 2026-12-26

Engineering quality & release checkpoint. Patch-line candidate on top of published `0.2.2`.

### Fixed

- Signed S3 and Azure requests now use `redirect::Policy::none()` so a
  redirect cannot resend stale signed headers to a same-host target or drop
  `Authorization` on a cross-host target. Azure returns 409 as
  `InvalidRoot` instead of a generic provider error.

### SemVer

- `cargo semver-checks` vs published `0.2.2`: pass (security fix only).

## [0.2.2] - 2026-12-24

Foundation Consolidation & Developer Adoption. Packages remain `axvora-storage`, `axvora-integration`.

### Changed

- Coordinated workspace version bump to `0.2.2`.

## [0.0.1] - 2026-12-19

### Added

- Initial `0.0.1` release.
- Packages: `axvora-integration`, `axvora-storage`.
- Initial commit (`f84b70d`).

### Changed

- Pin first-party dependencies to 0.0.1 commits (`948c2d6`).
- Rename default branch from main to master (`1dd02b7`).
- Record first-party git sources in lockfiles (`e4305ba`).

## Published crates.io artifacts (no matching tag)

- `0.1.0` - published 2026-12-06.
- `0.2.0` - published 2026-12-16.

These artifacts predate the corrected version policy. No `v0.1.0` or `v0.2.0` tag exists in this repository, and they are preserved for transparency - never yanked or deleted without explicit maintainer authorization. Their archive `.cargo_vcs_info.json` commits do not exist in this history (see `release/historical-archives.json`).

[Unreleased]: https://github.com/axvora-rs/storage/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/axvora-rs/storage/releases/tag/v0.2.2
[0.0.1]: https://github.com/axvora-rs/storage/releases/tag/v0.0.1
