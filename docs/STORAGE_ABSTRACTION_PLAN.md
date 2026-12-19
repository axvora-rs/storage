# Storage Abstraction Migration Plan (P1-5 / R1)

## Current state
- `axvora-storage` exposes backend-specific implementations (S3/Azure/local paths as configured) behind crate APIs.
- Feature flags gate providers/backends; minimal builds must not pull unused drivers.

## Decision (R1, owner)
Choose one primary abstraction:
1. **`object_store`** (Apache Arrow ecosystem): mature S3/Azure/GCP/local/memory, strong ecosystem, simpler API surface.
2. **OpenDAL**: broad service coverage, unified operator model, heavier dependency surface.

Recommendation (default if no objection): **`object_store`** for S3/Azure/local parity and smaller operational surface; keep provider-specific extensions behind feature-gated adapters.

## Migration path
1. Define `StorageBackend` trait contract (put/get/head/list/delete/stream, metadata, errors with `source`, bounded listing).
2. Add adapter implementing trait over existing backend (no behavior change).
3. Introduce `object_store` adapter behind `backend-object-store` feature (or chosen option).
4. Conformance suite: same tests run against local + S3-compatible + Azure (when configured) with disposable services.
5. Switch default feature/profile after conformance passes in CI.
6. Remove legacy direct-provider calls from consumers; keep compatibility shim for one minor cycle.

## Guardrails
- No secrets/URLs/tenant values in errors; preserve provider cause as `source`.
- Bounded list/pagination only; no silent truncation.
- Tenant/path scoping enforced before backend call.
- Timeouts/retries configured via typed config; no unbounded retries.
