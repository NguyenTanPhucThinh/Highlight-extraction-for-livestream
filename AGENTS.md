# Engineering Guidance & Guardrails - Livestream Highlight Extraction System

> **Target Platform (SE363 Big Data Streaming & Serving System - 4-Tier / 3-Pipeline):**
> - **Tier 0A - Live Collection & Replay (`serving/collector/`):** Auto-monitoring TikTok channel watchlist (`TikTokLive` v7+ resilience, PostgreSQL `SKIP LOCKED` leasing, `timestamp_iso - recording.started_at` sync, reconnect -> new session) plus deterministic Live Replay, rolling 10s MPEG-TS segments, 12s overlapped 16 kHz mono FLAC, 5s frame bundles (`IMAGES_PER_FRAME=1`), and anonymous 5s chat counts.
> - **Tier 0B - Stateless Feature Extraction (`serving/stt/`, `serving/model_service/` `/v1/encode`):** Partitioned by `session_id:seg_bucket`; runs pluggable STT + shared hallucination filter + single-pass SigLIP (`float16[768]`) & audio encoding into immutable MinIO Feature Store (`features/<session_id>/`).
> - **Tier 1 & 2 - Spark Stateful Pipeline 1 & 2 (`serving/spark/`, `serving/model_service/` `/v1/model2/predict`, `/v1/expand`):** RocksDB State Store keyed by `session_id` holding `O(1)` running stats (`img_sum`, `img_count`, `df_count`), causal z-score, `model2` 5s detector -> `group_runs(gap=2, shortest=3, longest=12)` last-frame `seed_frame` -> `+195s` lookahead -> `O(1)` 6-feature `-120s..+180s` expansion (`expansion_head.json`, fallback `[-60s, +120s]`) -> `finish(20..300s)`.
> - **Tier 2 & 3 - Zero-Edit Cutter & Async VLM (`serving/cutter/`, `serving/vlm_worker/`):** Stateless FFmpeg `concat` `-c copy` cutting (`livestream.clips.cut`) decoupled from async post-clip VLM product enrichment (`VLMProvider` with SigLIP-guided keyframe sampling, `tarfile` JPEG extraction, `livestream.clips.ready`).
> - **API & Web Workspace (`serving/api/`, `serving/web/`):** FastAPI REST + SSE backend, PostgreSQL 16 (8 tables, 10-stage telemetry), and React 19 + Vite + Tailwind CSS + shadcn/ui open single-workspace dashboard.
> - **External Offline Modules (`crawler/`, `labeling/`, `training/`):** Preserved strictly outside `serving/`.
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
| **Live Collection, Replay & 5s Sync** | [`docs/features/live-collection-and-sync/spec.md`](docs/features/live-collection-and-sync/spec.md) + [`docs/contracts/storage-layout-contract.md`](docs/contracts/storage-layout-contract.md) + [`docs/specs/video-chunking-and-cutting.md`](docs/specs/video-chunking-and-cutting.md) |
| **Kafka Topics & Spark Pipeline 1 + 2** | [`docs/features/spark-streaming-pipeline/spec.md`](docs/features/spark-streaming-pipeline/spec.md) + [`docs/contracts/kafka-events-contract.md`](docs/contracts/kafka-events-contract.md) + [`docs/foundations/big-data-pipeline.md`](docs/foundations/big-data-pipeline.md) |
| **STT, Encoder, Model2, Expand & VLM** | [`docs/features/stt-and-model-serving/spec.md`](docs/features/stt-and-model-serving/spec.md) + [`docs/contracts/stt-provider-contract.md`](docs/contracts/stt-provider-contract.md) + [`docs/contracts/model-inference-contract.md`](docs/contracts/model-inference-contract.md) |
| **Zero-Edit Cutter, VLM Worker & DB** | [`docs/features/clip-cutting-and-storage/spec.md`](docs/features/clip-cutting-and-storage/spec.md) + [`docs/contracts/database-schema-contract.md`](docs/contracts/database-schema-contract.md) + [`docs/specs/video-chunking-and-cutting.md`](docs/specs/video-chunking-and-cutting.md) |
| **FastAPI Backend & React/Vite Dashboard** | [`docs/features/web-dashboard-and-telemetry/spec.md`](docs/features/web-dashboard-and-telemetry/spec.md) + [`docs/contracts/api-contract.md`](docs/contracts/api-contract.md) + [`docs/ui-ux/screens-inventory.md`](docs/ui-ux/screens-inventory.md) + [`docs/ui-ux/design-tokens.md`](docs/ui-ux/design-tokens.md) |
| **SE363 Course Evaluation & Benchmarks** | [`docs/specs/se363-compliance-and-evaluation.md`](docs/specs/se363-compliance-and-evaluation.md) + [`docs/runbooks/se363-benchmark-runbook.md`](docs/runbooks/se363-benchmark-runbook.md) |
| **Architecture Decisions (ADR)** | [`docs/decisions/README.md`](docs/decisions/README.md) |
| **Legacy Labeling & Crawler Formats** | [`docs/GIAO_UOC_DU_LIEU.md`](docs/GIAO_UOC_DU_LIEU.md) + [`docs/HUONG_DAN_GAN_NHAN.md`](docs/HUONG_DAN_GAN_NHAN.md) |

---

## 2. Hard Architectural & Safety Guardrails (Enforced Rule Table)

Every hard engineering invariant must be backed by an automated check at the highest effective layer.
Note: `scripts/check_guardrails.py` directly scans all seven v2 topic tokens (`livestream.media.segments`, `livestream.frames.ready`, `livestream.highlights.seeds`, `livestream.highlights.ready`, `livestream.clips.cut`, `livestream.clips.ready`, `livestream.pipeline.dlq`), banned media/frame/vector fields (`video_bytes`, `audio_bytes`, `raw_pcm`, `base64_video`, `base64_audio`, `frame_bytes`, `base64_frame`, `image_vector_bytes`), and VLM provider SDK isolation under `serving/vlm_worker/providers/`.

| Invariant / Mistake Class | Highest Enforcement Layer | Exact Enforcing Mechanism | What Fails On Violation |
| :--- | :--- | :--- | :--- |
| **Claim-Check Media Boundary (No Raw Media/Vectors in Kafka)** | Guardrail Script + Schema Contracts | `scripts/check_guardrails.py` (`check_kafka_claim_check`) scanning `serving/` files for all seven v2 topic tokens and banned media/frame/vector fields | Fails with `FORBIDDEN_RAW_MEDIA_IN_KAFKA` |
| **No Hardcoded Secrets or Provider Keys** | Guardrail Script + `.gitignore` | `scripts/check_guardrails.py` (`check_hardcoded_secrets`) scanning tracked source/config files | Fails with `HARDCODED_SECRET_DETECTED` |
| **Model-Agnostic Serving Boundary** | Guardrail Script + Contract SSoT | `scripts/check_guardrails.py` (`check_python_boundaries`) ensuring `serving/` never imports `training/` internals directly | Fails with `FORBIDDEN_CROSS_BOUNDARY_IMPORT` |
| **Zero-Edit Clip Cutting Invariant** | Guardrail Script + Cutter Spec | `scripts/check_guardrails.py` (`check_zero_edit_cutter`) scanning `serving/cutter/` for banned FFmpeg filter flags (`-vf`, `-af`, `-filter_complex`, `drawtext`, `subtitles=`, `crop=`, `overlay=`, `setpts=`, `loudnorm`, `scale=`) | Fails with `FORBIDDEN_VIDEO_EDIT_FILTER` |
| **Module Boundary Preservation (`crawler/`, `labeling/`)** | Guardrail Script + PR Scope | `scripts/check_guardrails.py` (`check_python_boundaries`) ensuring `serving/` never imports `crawler/` or `labeling/` | Fails with `FORBIDDEN_CROSS_BOUNDARY_IMPORT` |
| **Pluggable STT Provider Boundary** | Guardrail Script + STT Contract | `scripts/check_guardrails.py` (`check_python_boundaries`) keeping vendor SDK imports inside `serving/stt/providers/` | Fails with `DIRECT_STT_SDK_IMPORT` |
| **Pluggable VLM Provider Boundary** | Guardrail Script + STT/VLM Contract | `scripts/check_guardrails.py` (`check_python_boundaries`) keeping external VLM SDK imports (`google.genai`, `google.generativeai`, `openai`, `anthropic`) inside `serving/vlm_worker/providers/` | Fails with `DIRECT_VLM_SDK_IMPORT` |
| **Markdown Character Hygiene & Link Integrity** | Guardrail Script | `scripts/check_guardrails.py` (`check_em_dash`, `check_broken_doc_links`) checking managed Markdown docs for em dashes (`U+2014`) and broken links | Fails with `FORBIDDEN_EM_DASH` or `BROKEN_DOC_LINK` |

### Residual Human Judgment Guidelines

1. **Auto-Monitored Live Capture + Live Replay:** `serving/collector/` monitors watched TikTok channels and supports deterministic Live Replay for CI, benchmarks, and reliable demos.
2. **Checkpoint-Consistent Stateful Counters:** Keep mutable `O(1)` running stats (`img_sum`, `img_count`, `df_count`) inside Spark checkpointed RocksDB state (ADR-011) so Kafka replay never double-counts, and coordinate collector leases via PostgreSQL `SKIP LOCKED`.
3. **Privacy-Clean Chat Counters:** Kafka carries anonymous 5-second frame chat/interaction counts only (never viewer usernames or IDs).
4. **Async VLM Isolation:** Run Pipeline 3 VLM enrichment strictly on `livestream.clips.cut` inside `serving/vlm_worker/` so slow or failed VLM calls never stall Spark or Cutter.
5. **Laptop RAM Budget & VPS Portability:** Default Docker Compose profiles fit within 15 GiB RAM / 4-core CPU (`IMAGES_PER_FRAME=1`, mock/API VLM) and scale horizontally via `.env`.
6. **Public Privacy & Data Hygiene:** Never commit videos, `.ts`, `.flac`, `_frames.tar`, `.parquet` vectors, raw `events.jsonl`, real streamer/shop identifiers, or `.env` secrets.

---

## 3. Spec-Driven Execution Workflow

1. Open the matching `docs/features/<feature>/spec.md` and `tasks.md`.
2. Verify all upstream contracts in `docs/contracts/` before writing implementation code.
3. Implement layer by layer: `Contracts / Schemas` -> `Storage & Messaging` -> `Collector / Feature Workers / Spark / Model Service / Cutter / VLM Worker` -> `FastAPI Endpoints` -> `Web UI` -> `Unit & Integration Tests`.
4. Update feature `tasks.md` checklists and ADRs when any interface changes.

---

## 4. Standard Verification Commands (Definition of Done)

```bash
python3 -m unittest scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py

# Once serving Python services/tests are refactored:
pytest

# Once serving/web frontend is refactored:
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
```
