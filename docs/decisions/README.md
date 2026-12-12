# Layer 4 - Architecture Decision Records (ADR)

Numbered ADRs capture major architectural shifts and trade-offs for the Big Data runtime system (`serving/`).
Historical Phase 1 data-collection decisions remain preserved in [`../DECISIONS.md`](../DECISIONS.md).

| ADR | Title | Status |
| :--- | :--- | :--- |
| [ADR-001](001-hybrid-spark-kafka-streaming-architecture.md) | Hybrid Kafka + Spark Structured Streaming Runtime with External Offline Training | Accepted |
| [ADR-002](002-recorded-multi-video-parallel-ingest.md) | Recorded Multi-Video Parallel Upload with Segmented Audio Chunk Streaming | Accepted |
| [ADR-003](003-pluggable-commercial-stt-vietnamese.md) | Pluggable Commercial STT Provider for Vietnamese Timestamped Transcripts | Accepted |
| [ADR-004](004-served-ai-model-service-and-contract.md) | Served AI Highlight Classifier Microservice Decoupled from Training | Accepted |
| [ADR-005](005-stream-copy-clip-cutting-no-edits.md) | Zero-Edit FFmpeg Stream-Copy Clip Cutting with Accurate-Seek Fallback | Accepted |
| [ADR-006](006-open-single-workspace-web-ui.md) | Open Single-Workspace React/Vite + FastAPI Dashboard | Accepted |
| [ADR-007](007-incremental-mid-video-highlight-emission-and-cutting.md) | Incremental Mid-Video Highlight Emission and Clip Cutting | Accepted |
| [ADR-008](008-presigned-s3-direct-upload-control-plane.md) | Presigned S3 Direct Upload Control Plane and Alignment Clarifications | Accepted |
