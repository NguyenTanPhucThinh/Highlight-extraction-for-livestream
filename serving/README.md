# Livestream Highlight Serving

The serving stack targets a **4-tier / 3-pipeline Big Data platform** built on Collector (TikTok Live + Replay), Kafka (KRaft), MinIO Feature Store, Spark Structured Streaming (RocksDB State Store), Served AI (`model-service`), zero-edit FFmpeg Cutter, async VLM Worker, PostgreSQL 16, FastAPI, and React/Vite.
Target architecture, contracts, and phased refactor checklists are locked in [`docs/foundations/architecture.md`](../docs/foundations/architecture.md), [`docs/contracts/README.md`](../docs/contracts/README.md), and [`docs/specs/delivery-plan.md`](../docs/specs/delivery-plan.md).

> **Refactor Status:** Documentation and SSoT contracts are updated to the finalized v2.0 3-pipeline architecture (ADR-009, ADR-010, ADR-011).
> Runtime source modules under `serving/` are still at the v1 upload-based baseline and will be refactored in Phases 1 through 6 of [`docs/specs/delivery-plan.md`](../docs/specs/delivery-plan.md).

## Target Runtime Layout (After Refactor)

- `collector/` (replaces `ingest/`): Auto-monitors TikTok channels using PostgreSQL `SKIP LOCKED` leasing, supports Live Replay, aligns clocks via `timestamp_iso - recording.started_at`, writes rolling 10s `.ts`, 12s overlapped `.flac`, 5s frame tars (`IMAGES_PER_FRAME=1`), and `.jsonl` events, and publishes anonymous 5s chat counts.
- `stt/`: Pluggable Vietnamese `STTProvider` (unified with `training/`) plus shared STT Hallucination Filter.
- `model_service/`: Shared FastAPI service exposing `/health`, `/v1/encode` (single-pass SigLIP `float16[768]` + audio encoder), `/v1/model2/predict` (Pipeline 1 causal 5s detector), and `/v1/expand` (Pipeline 2 `O(1)` 6-feature expansion with `expansion_head.json` + `[-60s, +120s]` fallback).
- `spark/`: Spark Structured Streaming executing Tier 0B stateless feature fan-out (`session_id:seg_bucket`) and stateful Pipeline 1 + 2 (`session_id`, RocksDB state holding `img_sum`, `img_count`, `df_count`, `group_runs` last-frame seed, `+195s` lookahead, `finish()`).
- `cutter/`: Stateless zero-edit FFmpeg `concat` cutter (`-c copy` primary) emitting `livestream.clips.cut` immediately for playback.
- `vlm_worker/`: Async consumer reading `livestream.clips.cut`, selecting 4-6 diverse keyframes via existing SigLIP vectors, extracting JPEGs via Python `tarfile` (no FFmpeg filters), calling `VLMProvider` (`mock`/`gemini`/`openai_compatible`), and emitting `livestream.clips.ready`.
- `api/` and `web/`: Open single-workspace FastAPI + React 19/Vite dashboard for watchlist, Live Replay, 5s frame/seed/clip timelines, two-phase clip + VLM product/price cards, and 10-stage SE363 telemetry.
- `common/`, `db/schema.sql`, and `docker-compose.yml`: Shared Pydantic v2 contracts, 8-table PostgreSQL 16 schema, and profile-driven Compose stack sized for a 15 GiB laptop locally and scalable horizontally.

## Verify Locally

```sh
python3 -m unittest -v scripts/test_check_guardrails.py
python3 scripts/check_guardrails.py
```

Once the v2 code refactor phases are implemented, also run:

```sh
pytest -v
npm --prefix serving/web run typecheck
npm --prefix serving/web run lint
npm --prefix serving/web run test
docker compose --env-file .env.example -f serving/docker-compose.yml config --quiet
```
