# Local Docker & Laptop Sizing Runbook

> **Layer:** Layer 5 - Runbooks
> **Target Baseline:** 4-core CPU, 15 GiB RAM laptop (no GPU) + VPS/1,000-channel scale-out

---

## 1. Prerequisites

- Docker Engine + Docker Compose v2 (`docker compose version`)
- Free RAM budget before launching stack: target at least `8.5 GiB` available memory
- `.env` copied from `.env.example` (never commit `.env`, `DEEPGRAM_API_KEY`, `SIGN_API_KEY`, `VLM_API_KEY`, or `TIKTOK_SESSIONID`)

---

## 2. Container Memory Allocation Budget (15 GiB Laptop Baseline)

| Service | Mode / Notes | Suggested Memory Limit |
| :--- | :--- | :---: |
| `postgres` | PostgreSQL 16 (`highlight_db`, 8 tables, `SKIP LOCKED` leasing) | `512m` |
| `minio` | Single-node S3 + Parquet Feature Store (`highlight-lake`) | `512m` |
| `kafka` | Single broker in KRaft mode (no ZooKeeper, 7 topics) | `768m` |
| `spark-master` | Spark 3.5+ Master | `512m` |
| `spark-worker` | 1 Spark Worker (`2` cores, `2g` worker RAM, RocksDB state) | `2200m` |
| `model-service` | FastAPI (`/v1/encode`, `/v1/model2/predict`, `/v1/expand`) | `1536m` |
| `collector` | Live TikTok + Live Replay (`MAX_CHANNELS=2`, `IMAGES_PER_FRAME=1`) | `768m` |
| `cutter` | Zero-edit FFmpeg `concat` cutter (`livestream.clips.cut`) | `512m` |
| `vlm-worker` | Async Pipeline 3 (`VLM_PROVIDER=mock` or external API) | `384m` |
| `api` | FastAPI REST + 2-phase SSE | `512m` |
| `web` | Vite dev server or static Nginx bundle | `256m` |
| **Total Steady Footprint** | **Fits comfortably inside 15 GiB host RAM** | **~8.4 GiB max** |

---

## 3. Verification Modes

### Mode A: Offline Zero-Cost Live Replay Smoke Test (CI / Laptop)
- Set `STT_PROVIDER=mock`, `ENCODER_MODE=mock`, `MODEL2_MODE=mock`, `VLM_PROVIDER=mock`, and point `EXPANSION_HEAD_PATH` at the experimental `expansion_head.json`.
- Note: When testing real SigLIP CPU on a laptop (~0.6 s/image), keep `IMAGES_PER_FRAME=1` (~12% of one CPU core per live channel).
- Trigger `POST /api/v1/sessions/replay` (`speed=4.0` or `max`) to exercise the full path: `Collector (Replay) -> MinIO -> Kafka media.segments -> Tier 0B STT + /v1/encode -> Spark RocksDB Pipeline 1 + 2 (O(1) /v1/expand) -> Cutter (clips.cut) -> Async VLM Worker (clips.ready) -> Web 2-phase SSE`.

### Mode B: Live TikTok Monitoring + Commercial STT + API VLM
- Add target `@username` channels via UI or `POST /api/v1/channels`.
- Set `SIGN_API_KEY` (optional EulerStream), `STT_PROVIDER=deepgram` (aligned with `training/` STT choice), and `VLM_PROVIDER=gemini` or `openai_compatible`.

### Mode C: VPS & Production Scale-Out (50-200+ Channels)
- Increase Kafka partitions (`32+`), scale `collector` replicas (`SKIP LOCKED`), run batched ONNX/TensorRT SigLIP on 1-2 L4/T4 GPU nodes, scale Spark workers (RocksDB), Cutter, and VLM workers independently by consumer lag.
- Address larger scale bottlenecks directly via windowed Parquet compaction/batching, GPU SigLIP workers, independent Cutter/VLM consumer groups, and per-replica or gateway rate limiting (see [ADR-011](../decisions/011-spark-state-and-minio-feature-store-over-redis.md)).
