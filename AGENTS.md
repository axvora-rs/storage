# Storage repository instructions

- Preserve tenant isolation in object keys, metadata, access policies, and provider calls.
- Keep streaming and size limits bounded; do not buffer unbounded objects in memory.
- Preserve signing correctness and fail closed on provider authentication errors.
- Keep S3 and Azure features opt-in; never log credentials or signed request material.
