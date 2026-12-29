# Layer 4 - Architecture Decision Records (ADR)

Numbered ADRs capture major architectural shifts and trade-offs for the Big Data runtime system (`serving/`).
Historical Phase 1 data-collection decisions remain preserved in [`../DECISIONS.md`](../DECISIONS.md).

| ADR | Title | Status |
| :--- | :--- | :--- |
| [ADR-001](001-hybrid-spark-kafka-streaming-architecture.md) | Hybrid Kafka + Spark Structured Streaming Runtime with External Offline Training | Accepted |
| [ADR-002](002-recorded-multi-video-parallel-ingest.md) | Recorded Multi-Video Parallel Upload with Segmented Audio Chunk Streaming | Superseded by ADR-009 |
| [ADR-003](003-pluggable-commercial-stt-vietnamese.md) | Pluggable Commercial STT Provider for Vietnamese Timestamped Transcripts | Accepted |
| [ADR-004](004-served-ai-model-service-and-contract.md) | Served AI Highlight Classifier Microservice Decoupled from Training | Superseded by ADR-010 |
| [ADR-005](005-stream-copy-clip-cutting-no-edits.md) | Zero-Edit FFmpeg Stream-Copy Clip Cutting with Accurate-Seek Fallback | Accepted |
| [ADR-006](006-open-single-workspace-web-ui.md) | Open Single-Workspace React/Vite + FastAPI Dashboard | Accepted |
| [ADR-007](007-incremental-mid-video-highlight-emission-and-cutting.md) | Incremental Mid-Video Highlight Emission and Clip Cutting | Superseded by ADR-009 and ADR-010 |
| [ADR-008](008-presigned-s3-direct-upload-control-plane.md) | Presigned S3 Direct Upload Control Plane and Alignment Clarifications | Superseded by ADR-009 |
| [ADR-009](009-auto-monitored-tiktok-live-and-replay-ingestion.md) | Auto-Monitored TikTok Live Capture and Live Replay Ingestion | Accepted |
| [ADR-010](010-multi-scale-nucleus-expansion-and-product-extraction.md) | Four-Tier / Three-Pipeline Big Data Highlight Architecture (Single-Pass Features, O(1) Expansion, Async VLM) | Accepted |
| [ADR-011](011-spark-state-and-minio-feature-store-over-redis.md) | Spark RocksDB State Store and MinIO Feature Store for Stateful Streaming | Accepted |
| [ADR-012](012-product-workspace-observability-and-exports.md) | Product Workspace Navigation, Single-Call VLM Explanations, Chunked Uploads, Async Zip Exports, and Pipeline Observability | Accepted |
