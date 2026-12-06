# Layer 2 - Data & Interface Contracts (SSoT)

All inter-service schemas, topics, storage layouts, database tables, and HTTP payloads live here as the Single Source of Truth.
When any interface changes, update the matching contract file before editing implementation code.

- [`kafka-events-contract.md`](kafka-events-contract.md): Kafka topic names, partition keys, JSON message schemas, and DLQ structure.
- [`storage-layout-contract.md`](storage-layout-contract.md): MinIO bucket prefixes, naming conventions, and lifecycle policies.
- [`database-schema-contract.md`](database-schema-contract.md): PostgreSQL DDL for jobs, chunks, segments, highlights, clips, and telemetry metrics.
- [`stt-provider-contract.md`](stt-provider-contract.md): `STTProvider` protocol, request/response models, Vietnamese timestamp alignment, and provider mapping.
- [`model-inference-contract.md`](model-inference-contract.md): `POST /v1/predict` contract decoupling `serving/` from `training/`.
- [`api-contract.md`](api-contract.md): FastAPI REST + SSE routes, DTOs, and `ProblemDetails` error format.
