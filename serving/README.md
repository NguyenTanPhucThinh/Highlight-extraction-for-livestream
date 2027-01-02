# Livestream Highlight Serving

The `serving/` stack implements a **4-tier / 3-pipeline Big Data platform** built on Collector (TikTok Live + Replay), Kafka (KRaft), MinIO Feature Store, Spark Structured Streaming (RocksDB State Store), Served AI (`model-service`), zero-edit FFmpeg Cutter, async VLM & Explanation LLM Worker, PostgreSQL 16, FastAPI, and React 19 + Vite.
Architecture, SSoT contracts, and design decisions live in [`docs/foundations/architecture.md`](../docs/foundations/architecture.md), [`docs/contracts/README.md`](../docs/contracts/README.md), and [`docs/specs/delivery-plan.md`](../docs/specs/delivery-plan.md).

## Runtime Layout

- `collector/`: Auto-monitors TikTok channels with PostgreSQL `SKIP LOCKED` leasing, runs deterministic Live Replay, aligns clocks to session start, writes rolling 10s `.ts` segments, 12s overlapped `.flac` audio, 5s frame tars (`IMAGES_PER_FRAME=1`), and `.jsonl` events, publishes anonymous 5s chat counts, and provides media proxying.
- `stt/`: Pluggable Vietnamese `STTProvider` (`mock`, `deepgram`, `google`, `azure`) with segment grouping and a shared hallucination filter.
- `model_service/`: Shared FastAPI inference service exposing `/health`, `/v1/encode` (single-pass SigLIP vision + PhoBERT text encoding), `/v1/model2/predict` (Pipeline 1 causal 5s detector), and `/v1/expand` (Pipeline 2 `O(1)` 6-feature expansion with `expansion_head.json` and `[-60s, +120s]` fallback).
- `spark/`: Executes Tier 0B stateless feature fan-out (`feature_fanout.py`, partitioned by `session_id:seg_bucket`) and stateful Pipeline 1 + 2 (`streaming_job.py`, RocksDB state keyed by `session_id` holding `O(1)` running stats, `group_runs` last-frame seeds, lookahead expansion, and `finish()`).
- `cutter/`: Stateless zero-edit FFmpeg `concat` cutter (`-c copy` primary) with A/V sync drift checking and local segment caching, emitting `livestream.clips.cut` immediately for playback.
- `vlm_worker/`: Async Pipeline 3 consumer reading `livestream.clips.cut`, selecting diverse keyframes via SigLIP vectors and Python `tarfile` (no FFmpeg filters), running split VLM product extraction plus optional Vietnamese explanation LLM enrichment, and emitting `livestream.clips.ready`.
- `api/` and `web/`: Open single-workspace FastAPI backend (REST + 2-phase SSE, chunked uploads, async ZIP exports, replay launcher, library, and operator endpoints) paired with a React 19 + Vite + Tailwind CSS v4 frontend.
- `common/`, `db/schema.sql`, and Compose files: Shared Pydantic v2 contracts, validated `Settings` configuration, Kafka/MinIO/PostgreSQL/tracing helpers, 12-table PostgreSQL 16 DDL, `docker-compose.yml` (laptop-sized baseline), `docker-compose.demo.yml` (ONNX demo mount), and `docker-compose.m95.yml` (optional M9.5 dev overlay).

## Quick Start (Docker Compose)

Copy the environment template and launch from the repository root with an explicit `--env-file .env`:

```sh
cp .env.example .env
docker compose --env-file .env -f serving/docker-compose.yml --profile app --profile web up -d --build
```

Profiles:
- Base (no profile): `postgres`, `minio`, `minio-init`, `kafka`, `kafka-init`, `spark-master`, `spark-worker`.
- `--profile app`: `model-service`, `api`, `collector`, `feature-fanout`, `spark-streaming`, `cutter`, `vlm-worker`.
- `--profile web`: `web` (Nginx serving the built Vite SPA on `http://localhost:5173`).

Service endpoints (default host ports):
- Web UI: `http://localhost:5173`
- FastAPI Backend & Swagger: `http://localhost:8000` (`/docs`, `/health`)
- Model Service: `http://localhost:8001/health`
- MinIO Console: `http://localhost:9001` (`minioadmin` / `minioadmin_dev_password`)
- Spark Master UI: `http://localhost:8080`

Run the optional ONNX demo overlay (mounts `../outputs/demo_models:/models:ro` and `../data/replay`):

```sh
docker compose --env-file .env -f serving/docker-compose.yml -f serving/docker-compose.demo.yml --profile app --profile web up -d --build
```

Exercise a running stack end-to-end via deterministic Live Replay:

```sh
python3 scripts/e2e_docker_smoke.py
```

For full sizing details, real AI provider setup, and troubleshooting, see [`docs/runbooks/local-docker-setup.md`](../docs/runbooks/local-docker-setup.md) and the root [`README.md`](../README.md).

## Verify Locally

```sh
python3 -m unittest -v scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py
pytest -v
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
npm --prefix serving/web run build
docker compose --env-file .env.example -f serving/docker-compose.yml config --quiet
docker compose --env-file .env.example -f serving/docker-compose.yml -f serving/docker-compose.demo.yml config --quiet
```
