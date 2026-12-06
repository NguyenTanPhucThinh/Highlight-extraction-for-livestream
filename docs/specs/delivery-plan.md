# Delivery Plan & Engineering Roadmap

> **Layer:** Master Specifications
> **Purpose:** Phased implementation sequence for building `serving/` on top of locked contracts

---

## Phase 0: Architecture & Guardrail Foundation (Current Preparation Branch)
- [x] Establish `AGENTS.md`, layered `docs/`, SSoT contracts, ADRs, and runbooks.
- [x] Implement `scripts/check_guardrails.py`, unit tests, and GitHub Actions CI.
- [ ] Review and merge preparation branch into `main`.

## Phase 1: Infrastructure Stack & Data Schemas
- [ ] Author `serving/docker-compose.yml` (Kafka KRaft, Spark Master/Worker, MinIO, PostgreSQL 16) sized for 15 GiB laptop.
- [ ] Implement `serving/db/schema.sql` / SQLAlchemy migrations matching `database-schema-contract.md`.
- [ ] Implement shared Pydantic contract package (`serving/common/`) covering Kafka events, storage keys, STT DTOs, and Model Inference DTOs.

## Phase 2: Ingest & Audio Chunking Pipeline
- [ ] Implement FastAPI multipart upload & job creation endpoints (`POST /api/v1/jobs/batch`, `GET /api/v1/jobs`).
- [ ] Implement `serving/ingest/` worker: download raw `video.mp4` from MinIO, extract 16 kHz mono overlapping FLAC chunks, upload to `chunks/`, and publish `livestream.audio.chunks`.
- [ ] Add unit + integration tests verifying chunk math, `is_last_chunk` sentinel, and claim-check enforcement.

## Phase 3: STT Adapters & Served AI Model Service
- [ ] Implement `STTProvider` abstraction (`serving/stt/`) with `MockSTTProvider`, `DeepgramSTTProvider`, and optional Google/Azure adapters.
- [ ] Implement `serving/model_service/` FastAPI server (`POST /v1/predict`, `GET /health`) supporting deterministic mock predictor and `model.pt` loader once `training/` delivers artifacts.
- [ ] Add contract compliance tests for both STT and model inference payloads.

## Phase 4: Spark Structured Streaming & FFmpeg Clip Cutter
- [ ] Implement `serving/spark/streaming_job.py`: consume `livestream.audio.chunks`, invoke `STTProvider` in batched `Iterator Pandas UDF`, perform overlap deduplication, maintain stateful cross-chunk context windows, invoke `model-service`, consolidate intervals, and write Postgres + MinIO Parquet + `livestream.highlights.ready` + `livestream.pipeline.dlq`.
- [ ] Implement `serving/cutter/` worker: consume `livestream.highlights.ready`, run zero-edit FFmpeg `-c copy` (with optional keyframe fallback), upload clips to MinIO `clips/`, update PostgreSQL, and emit `livestream.clips.ready`.

## Phase 5: React/Vite Dashboard & Live SSE Telemetry
- [ ] Implement FastAPI SSE job progress stream (`GET /api/v1/jobs/stream`), clip range streaming (`GET /api/v1/clips/{clip_id}/stream`), and SE363 telemetry query endpoints (`GET /api/v1/telemetry/summary`).
- [ ] Scaffold `serving/web/` (React 19 + Vite + TypeScript + Tailwind + shadcn/ui + Recharts) per `ui-ux/screens-inventory.md` and `ui-ux/design-tokens.md`.
- [ ] Add API contract tests, frontend Vitest tests, and Playwright E2E smoke tests.

## Phase 6: SE363 Benchmarks & VPS Scale-Out Verification
- [ ] Run multi-video concurrency benchmarks (`1`, `3`, `5` parallel recorded videos).
- [ ] Run Embedded AI vs. Served AI comparison benchmark (`runbooks/se363-benchmark-runbook.md`).
- [ ] Validate `compose.vps.yaml` override and prepare final SE363 evaluation charts & defense report.
