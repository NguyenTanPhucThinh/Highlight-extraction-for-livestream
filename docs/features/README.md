# Layer 3 - Feature Specifications & Execution Checklists

Each module under `serving/` maps to a dedicated feature directory containing `spec.md` (scope, data flow, contracts, invariants, acceptance criteria) and `tasks.md` (layered execution checklist).
To add a new feature, copy `_template/` into a new kebab-case directory.

- [`_template/`](_template): Standard specification and task checklist templates.
- [`ingest-and-chunking/`](ingest-and-chunking/spec.md): Parallel multi-video upload, MinIO raw upload persistence, and FFmpeg overlapping audio chunking.
- [`spark-streaming-pipeline/`](spark-streaming-pipeline/spec.md): Kafka consumer, Spark Structured Streaming micro-batch UDFs, stateful cross-chunk context, and telemetry sinks.
- [`stt-and-model-serving/`](stt-and-model-serving/spec.md): Pluggable Vietnamese commercial STT adapters and Served AI `model-service`.
- [`clip-cutting-and-storage/`](clip-cutting-and-storage/spec.md): Zero-edit FFmpeg clip extraction, MinIO clip upload, and PostgreSQL persistence.
- [`web-dashboard-and-telemetry/`](web-dashboard-and-telemetry/spec.md): React/Vite workspace UI, SSE job monitor, short-clip player, and SE363 telemetry panels.
