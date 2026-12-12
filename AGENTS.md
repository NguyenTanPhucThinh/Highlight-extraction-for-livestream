# Engineering Guidance & Guardrails - Livestream Highlight Extraction System

> **Target Platform (SE363 Big Data Streaming & Serving System):**
> - **Stream Ingestion & Storage (`serving/ingest/`, MinIO):** Parallel upload of recorded Vietnamese e-commerce livestream videos, chunked audio extraction (overlapping 30-60s 16 kHz mono FLAC/WAV), and claim-check object storage.
> - **Big Data Stream Engine (`serving/spark/`):** Apache Kafka (KRaft) + Apache Spark Structured Streaming for parallel multi-video chunk processing, stateful cross-chunk context assembly, and telemetry tracking.
> - **Served AI Layer (`serving/stt/`, `serving/model_service/`):** Pluggable third-party commercial STT adapter (`vi` timestamps) and a decoupled HTTP Model Inference Service running the self-trained highlight classification model.
> - **Clip Cutter & API (`serving/cutter/`, `serving/api/`):** FastAPI REST + SSE backend, PostgreSQL state/metrics store, and FFmpeg stream-copy clip cutting (no visual/audio edits).
> - **Web Workspace (`serving/web/`):** React 19 + Vite + Tailwind CSS + shadcn/ui open single-workspace dashboard for parallel upload, job tracking, highlight playback/download, and SE363 system telemetry.
> - **External Offline Modules (`crawler/`, `labeling/`, `training/`):** Preserved module boundaries for TikTok data collection, Label Studio annotation, and offline model training (training is external to the runtime Big Data system).
> **Project Vision & Priorities:** [`VISION.md`](VISION.md)
> **Master Documentation Map:** [`docs/README.md`](docs/README.md)

---

## 1. Context Routing Matrix

Never scan or load the entire `docs/` directory at once.
Load only the targeted documents required for your active task:

| Active Task | Required Documentation Before Writing Code |
| :--- | :--- |
| **New Feature / Module Implementation** | Copy [`docs/features/_template/`](docs/features/_template) + [`docs/foundations/coding-conventions.md`](docs/foundations/coding-conventions.md) |
| **System Architecture & Topology** | [`docs/foundations/architecture.md`](docs/foundations/architecture.md) + [`docs/foundations/big-data-pipeline.md`](docs/foundations/big-data-pipeline.md) |
| **Multi-Video Ingest & Chunking** | [`docs/features/ingest-and-chunking/spec.md`](docs/features/ingest-and-chunking/spec.md) + [`docs/contracts/storage-layout-contract.md`](docs/contracts/storage-layout-contract.md) + [`docs/specs/video-chunking-and-cutting.md`](docs/specs/video-chunking-and-cutting.md) |
| **Kafka Topics & Spark Structured Streaming** | [`docs/features/spark-streaming-pipeline/spec.md`](docs/features/spark-streaming-pipeline/spec.md) + [`docs/contracts/kafka-events-contract.md`](docs/contracts/kafka-events-contract.md) + [`docs/foundations/big-data-pipeline.md`](docs/foundations/big-data-pipeline.md) |
| **Commercial STT & Model Inference Serving** | [`docs/features/stt-and-model-serving/spec.md`](docs/features/stt-and-model-serving/spec.md) + [`docs/contracts/stt-provider-contract.md`](docs/contracts/stt-provider-contract.md) + [`docs/contracts/model-inference-contract.md`](docs/contracts/model-inference-contract.md) |
| **FFmpeg Clip Cutting & Persistence** | [`docs/features/clip-cutting-and-storage/spec.md`](docs/features/clip-cutting-and-storage/spec.md) + [`docs/contracts/database-schema-contract.md`](docs/contracts/database-schema-contract.md) + [`docs/specs/video-chunking-and-cutting.md`](docs/specs/video-chunking-and-cutting.md) |
| **FastAPI Backend & React/Vite Dashboard** | [`docs/features/web-dashboard-and-telemetry/spec.md`](docs/features/web-dashboard-and-telemetry/spec.md) + [`docs/contracts/api-contract.md`](docs/contracts/api-contract.md) + [`docs/ui-ux/screens-inventory.md`](docs/ui-ux/screens-inventory.md) + [`docs/ui-ux/design-tokens.md`](docs/ui-ux/design-tokens.md) |
| **SE363 Course Evaluation & Benchmarks** | [`docs/specs/se363-compliance-and-evaluation.md`](docs/specs/se363-compliance-and-evaluation.md) + [`docs/runbooks/se363-benchmark-runbook.md`](docs/runbooks/se363-benchmark-runbook.md) |
| **Architecture Decisions (ADR)** | [`docs/decisions/README.md`](docs/decisions/README.md) |
| **Legacy Labeling & Crawler Formats** | [`docs/GIAO_UOC_DU_LIEU.md`](docs/GIAO_UOC_DU_LIEU.md) + [`docs/HUONG_DAN_GAN_NHAN.md`](docs/HUONG_DAN_GAN_NHAN.md) |

---

## 2. Hard Architectural & Safety Guardrails (Enforced Rule Table)

Every hard engineering invariant must be backed by an automated check at the highest effective layer.
Prose rules apply only to design and judgment calls.

| Invariant / Mistake Class | Highest Enforcement Layer | Exact Enforcing Mechanism | What Fails On Violation |
| :--- | :--- | :--- | :--- |
| **Claim-Check Media Boundary (No Raw Bytes in Kafka)** | Guardrail Script + Schema Contracts | `scripts/check_guardrails.py` (`no-raw-media-in-kafka`) scanning `serving/` Kafka producers/schemas and `docs/contracts/kafka-events-contract.md` | `python3 scripts/check_guardrails.py` fails if Kafka payloads include raw media binary buffers or base64 video/audio blobs |
| **No Hardcoded Secrets or Provider Keys** | Guardrail Script + `.gitignore` | `scripts/check_guardrails.py` (`no-hardcoded-secrets`) scanning tracked source/config files for API tokens, private keys, or non-placeholder credentials | CI and guardrail checks fail with `HARDCODED_SECRET_DETECTED` |
| **Model-Agnostic Serving Boundary** | Guardrail Script + Contract SSoT | `scripts/check_guardrails.py` (`serving-training-decoupling`) ensuring `serving/spark/` and `serving/api/` never import training/notebook internals directly | Fails with `FORBIDDEN_CROSS_BOUNDARY_IMPORT` when serving code bypasses `model-inference-contract.md` |
| **Zero-Edit Clip Cutting Invariant** | Guardrail Script + Cutter Spec | `scripts/check_guardrails.py` (`zero-edit-clip-cutting`) scanning `serving/cutter/` for banned FFmpeg filtergraph/overlay flags (`-vf`, `-af`, `drawtext`, `subtitles`, `crop`, `overlay`) | Fails with `FORBIDDEN_VIDEO_EDIT_FILTER` so shorts remain pure cuts |
| **Module Boundary Preservation (`crawler/`, `labeling/`)** | Guardrail Script + PR Scope | `scripts/check_guardrails.py` (`preserve-external-modules`) checking that serving modules do not modify or couple to `crawler/` or `labeling/` internal scripts | Fails if `serving/` imports `crawler/` or `labeling/` |
| **Pluggable STT Provider Boundary** | Guardrail Script + STT Contract | `scripts/check_guardrails.py` (`stt-provider-boundary`) ensuring Spark/pipeline code calls `STTProvider` interface rather than direct SDK imports outside `serving/stt/providers/` | Fails with `DIRECT_STT_SDK_IMPORT` |
| **Markdown Sentence-Per-Line & Character Hygiene** | Guardrail Script | `scripts/check_guardrails.py` (`markdown-hygiene`) checking new/managed Markdown docs for em-dash prohibition (`U+2014`) | Fails with `FORBIDDEN_EM_DASH` |

### Residual Human Judgment Guidelines

1. **Recorded Video Parallelism Only:** The runtime serving pipeline processes recorded livestream videos uploaded in parallel rather than live RTMP ingest.
2. **External Training Boundary:** Model training (`training/`) stays offline and out of the runtime Docker Compose deployment; the serving stack only consumes exported model weights and metadata via the inference contract.
3. **Highlight Semantics Ownership:** Exact highlight definitions and label ontologies are owned by the training track (`training/`); `serving/` treats highlight predictions strictly through `docs/contracts/model-inference-contract.md`.
4. **Laptop RAM Budget & VPS Portability:** Default Docker Compose profiles must fit comfortably within a 15 GiB RAM, 4-core CPU laptop (Kafka KRaft without ZooKeeper, single Spark worker, single model-service container), while keeping concurrency/partition counts configurable via `.env` for VPS scale-out.
5. **Open Single-Workspace Demo Scope:** Do not introduce auth, multi-tenancy, or RBAC tables unless requirements explicitly change.
6. **Public Privacy & Data Hygiene:** Never commit video files, audio chunks, raw `events.jsonl`, real streamer/shop identifiers, or `.env` secrets to Git.

---

## 3. Spec-Driven Execution Workflow

When implementing any feature or pipeline component:
1. Copy [`docs/features/_template/`](docs/features/_template) or open the matching `docs/features/<feature>/spec.md` and `tasks.md`.
2. Verify all upstream contracts in `docs/contracts/` before writing implementation code.
3. Implement layer by layer: `Contracts / Schemas` -> `Storage & Messaging Adapters` -> `Spark / Worker / Inference Logic` -> `FastAPI Endpoints` -> `Web UI` -> `Unit & Integration Tests`.
4. Update the feature `tasks.md` checklist (`[x]`) and relevant contracts or ADRs when any interface changes.

---

## 4. Standard Verification Commands (Definition of Done)

Before declaring any task complete, run and verify clean results (exit code 0):

```bash
# Always run repository guardrails and guardrail tests:
python3 -m unittest scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py

# Once serving Python services/tests are added:
pytest

# Once serving/web frontend is added:
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
```
