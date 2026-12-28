# System Architecture

> **Layer:** Layer 1 - Foundations
> **Applies to:** `serving/` runtime Big Data platform and boundary interfaces with `crawler/`, `labeling/`, and `training/`
> **Governing ADRs:** [ADR-001](../decisions/001-hybrid-spark-kafka-streaming-architecture.md), [ADR-003](../decisions/003-pluggable-commercial-stt-vietnamese.md), [ADR-005](../decisions/005-stream-copy-clip-cutting-no-edits.md), [ADR-006](../decisions/006-open-single-workspace-web-ui.md), [ADR-009](../decisions/009-auto-monitored-tiktok-live-and-replay-ingestion.md), [ADR-010](../decisions/010-multi-scale-nucleus-expansion-and-product-extraction.md), [ADR-011](../decisions/011-spark-state-and-minio-feature-store-over-redis.md)

---

## 1. Executive Summary & Four-Tier / Three-Pipeline Design

This system automatically monitors designated Vietnamese e-commerce TikTok channels, captures live broadcasts continuously (plus deterministic Live Replay for CI, benchmarks, and reliable demos), extracts unedited same-product highlight clips (20-300 seconds), and enriches finished clips asynchronously using a Vision-Language Model (VLM).

The architecture cleanly separates **single-pass feature extraction** from **three decoupled AI pipelines** so each workload scales independently:

| Tier / Pipeline | Responsibility | Frequency (per channel/hr) | Scaling Partition Key |
| :--- | :--- | :---: | :--- |
| **Tier 0A: Live Collector & Replay** | Watch TikTok channels (PostgreSQL `SKIP LOCKED` leasing), record rolling 10s `.ts`, 12s overlapped `.flac`, 5s frame tars (`IMAGES_PER_FRAME=1`), sync via `timestamp_iso - recording.started_at`, publish anonymous 5s chat counts | 360 segments | Consistent hash by `channel_id` |
| **Tier 0B: Stateless Feature Extraction** | Run `STTProvider` + shared hallucination filter + single-pass batched SigLIP (`float16[768]`) & audio encoder via `/v1/encode` into immutable MinIO Feature Store (`features/<session_id>/`) | 360 segments (720 5s frames) | `session_id:seg_bucket` (max fan-out) |
| **Tier 1: Pipeline 1 (5s Detector)** | Spark stateful (`RocksDB`) running stats + `model2` causal detector (`/v1/model2/predict`) + `group_runs(gap=2, shortest=3, longest=12)` picking **last frame** as `seed_frame` (zero expansion/product logic) | 720 frames | `session_id` (ordered) |
| **Tier 2: Pipeline 2 (Expansion & Cut)** | Wait `+195s` lookahead -> `O(1)` 6-feature expansion (`/v1/expand`, `expansion_head.json`, `-120s..+180s`, fallback `[-60s, +120s]`) -> `finish(20..300s)` -> zero-edit FFmpeg `concat -c copy` (`livestream.clips.cut`) | ~5-15 seeds (sparse!) | Spark: `session_id` / Cutter: stateless pool |
| **Tier 3: Pipeline 3 (Async VLM)** | Independent worker consuming `livestream.clips.cut`, selecting 4-6 diverse keyframes using existing SigLIP vectors, calling `VLMProvider` with transcript + `OecLiveShoppingEvent` snapshots -> `{product_name, price_text, promo_text, best_frame_index}` (`livestream.clips.ready`) | ~5-15 clips (sparse!) | `clip_id` (zero backpressure) |

Mutable `O(1)` running statistics stay inside Spark checkpointed RocksDB state (preventing Kafka replay split-brain), immutable embeddings live in MinIO Parquet, and channel leasing uses PostgreSQL `SKIP LOCKED` (see [ADR-011](../decisions/011-spark-state-and-minio-feature-store-over-redis.md)).

---

## 2. Repository Module Boundaries

| Folder | Role | Runtime Boundary |
| :--- | :--- | :--- |
| `crawler/` | Standalone TikTok Live dataset recorder CLI | Offline dataset collection only; never imported by `serving/` |
| `labeling/` | Label Studio Docker config and JSON export validation | Offline annotation tooling (`data/labels/<live_id>.json`); never imported by `serving/` |
| `training/` | Offline ASR prep, PySpark dataset builder, `model2` training, and `expansion_head.json` export | Runs externally (Kaggle/GPU); `serving/` interacts only through `model-inference-contract.md` |
| `serving/` | Runtime Big Data streaming platform | Self-contained containerized stack (Collector, Kafka, MinIO, Spark, Model Service, Cutter, VLM Worker, PostgreSQL, FastAPI, React/Vite) |

---

## 3. End-to-End Architecture Diagram

```mermaid
flowchart TB
    subgraph Sources ["External Sources"]
        TT["TikTok LIVE Channels (Watchlist)"]
        RP["Live Replay Fixture (video.mp4 + events.jsonl)"]
    end

    subgraph T0A ["Tier 0A - Live Collector & Replay (serving/collector)"]
        COL["ChannelWatcher (SKIP LOCKED lease) + ReplayRunner + 10s Rolling Segmenter"]
    end

    subgraph Storage ["Shared Storage & Event Bus"]
        MN[("MinIO Feature Store & Media Lake: sessions/ features/ clips/ analytics/ models/")]
        KF{{"Kafka KRaft (7 Topics): media.segments | frames.ready | highlights.seeds | highlights.ready | clips.cut | clips.ready | pipeline.dlq"}}
        PG[("PostgreSQL 16 (8 Tables): channels | sessions | media_segments | timeline_frames_5s | highlight_seeds | highlights | clips | pipeline_metrics")]
    end

    subgraph T0B ["Tier 0B - Stateless Feature Extraction (key = session_id:seg_bucket)"]
        STT["STTProvider + Hallucination Filter (serving/stt)"]
        ENC["POST /v1/encode (SigLIP 1 img/5s + Audio)"]
    end

    subgraph T1T2 ["Tiers 1 & 2 - Spark Stateful (RocksDB, key = session_id)"]
        P1["Pipeline 1: Running Stats + /v1/model2/predict + group_runs (last-frame seed)"]
        P2["Pipeline 2: +195s Lookahead + O(1) /v1/expand + finish (20-300s)"]
    end

    subgraph CutVLM ["Stateless Cutter & Tier 3 Async VLM"]
        CUT["FFmpeg Cutter (serving/cutter): concat -c copy (Zero-Edit)"]
        VLM["Pipeline 3: VLM Worker (serving/vlm_worker): SigLIP Keyframes + tarfile JPG + VLMProvider"]
    end

    subgraph Delivery ["Open Control Plane & UI"]
        API["FastAPI Backend (REST + 2-Phase SSE + Range Stream)"]
        UI["React 19 + Vite Workspace (Watchlist | Replay | Timeline | Clips + VLM Cards | Telemetry)"]
    end

    OFF["Offline training/"] -.->|"Publish encoder / model2 / expansion_head.json"| MN
    TT --> COL
    RP --> COL
    COL -->|"PUT .ts, .flac, _frames.tar, .jsonl"| MN
    COL -->|"media.segments (anon 5s chat counts)"| KF
    COL -->|"Lease channels & log segments"| PG

    KF -->|"media.segments"| STT
    KF -->|"media.segments"| ENC
    MN -->|"Read .flac & _frames.tar"| STT
    STT -->|"PUT segments_k.jsonl"| MN
    ENC -->|"PUT frames_from_to.parquet (fp16[768])"| MN
    STT -->|"frames.ready (key=session_id)"| KF
    ENC -->|"frames.ready (key=session_id)"| KF

    KF -->|"frames.ready"| P1
    P1 -->|"highlights.seeds"| KF
    P1 -->|"Seeds + hot ring buffer"| P2
    MN -.->|"Local ~70-frame slice (~140 KB)"| P2
    P2 -->|"highlights.ready (with segment_uris)"| KF
    P2 -->|"Persist frames_5s, seeds, highlights, metrics"| PG

    KF -->|"highlights.ready"| CUT
    MN -->|"Read covering .ts"| CUT
    CUT -->|"PUT clip.mp4"| MN
    CUT -->|"Upsert clips (vlm_status=PENDING)"| PG
    CUT -->|"clips.cut (key=clip_id)"| KF

    KF -->|"clips.cut"| VLM
    MN -->|"Read SigLIP Parquet + _frames.tar + events.jsonl"| VLM
    VLM -->|"PUT product.jpg"| MN
    VLM -->|"Update clips (vlm_status=READY)"| PG
    VLM -->|"clips.ready"| KF

    KF -->|"seeds, clips.cut, clips.ready"| API
    PG --> API
    MN -->|"Range MP4 & product JPG"| API
    API <--> UI
```

---

## 4. Runtime Technology Stack (`serving/`)

| Layer | Technology | Role in Architecture |
| :--- | :--- | :--- |
| **Live Collector & Replay** | Python asyncio + `TikTokLive` v7+ + FFmpeg/ffprobe | Auto-monitoring with PostgreSQL `SKIP LOCKED` leasing, `timestamp_iso - recording.started_at` sync, 10s rolling `.ts`, 12s overlapped `.flac`, 5s frame tars, anonymous 5s chat counts, and Live Replay |
| **Message Broker** | Apache Kafka (KRaft mode, 7 topics) | Switches partitioning cleanly between stateless fan-out (`session_id:seg_bucket`, `clip_id`) and stateful ordering (`session_id`) |
| **Object Storage & Feature Store** | MinIO (S3 API) + Parquet | Stores raw segments, clips, thumbnails, analytics, model artifacts, immutable `features/<session_id>/frames_*.parquet` (`float16[768]`), and `segments_*.jsonl` |
| **Stream Processor** | Apache Spark 3.5+ Structured Streaming (RocksDB State Store) | Runs Pipeline 1 (online z-score, `model2`, `group_runs`) and Pipeline 2 (`O(1)` running mean/DF, `+195s` lookahead, `/v1/expand`, `finish()`) with exactly-once checkpoint recovery |
| **Model Service (`serving/model_service/`)** | FastAPI CPU/GPU container | Serves `/v1/encode` (SigLIP + audio), `/v1/model2/predict` (5s causal detector), and `/v1/expand` (NumPy 6-feature expansion with `expansion_head.json`) |
| **STT Layer (`serving/stt/`)** | Pluggable `STTProvider` + Hallucination Filter | Shared Vietnamese STT interface (unified with `training/` choice) stripping repetitive loops, music hallucinations, and promo boilerplate |
| **Video Cutter (`serving/cutter/`)** | FFmpeg Worker (`-c copy` primary) | Zero-edit multi-segment `concat` extraction publishing `livestream.clips.cut` immediately |
| **Async VLM Worker (`serving/vlm_worker/`)** | Pluggable `VLMProvider` (`mock`/`gemini`/`openai_compatible`) | Consumes `livestream.clips.cut` asynchronously, samples 4-6 keyframes via SigLIP, extracts JPEG via Python `tarfile`, writes product name/price/promo |
| **Metadata DB** | PostgreSQL 16 (8 tables) | Source of truth for `channels` (with lease columns), `sessions`, `media_segments`, `timeline_frames_5s`, `highlight_seeds`, `highlights`, `clips`, and 10-stage `pipeline_metrics` |
| **API & Web UI** | FastAPI + React 19 + Vite + Tailwind + shadcn/ui + Recharts | Open single-workspace dashboard with watchlist, Live Replay, 5s timeline, 2-phase clip + VLM cards, and 10-stage telemetry |

---

## 5. Deployment Profiles: Laptop Baseline vs. VPS vs. 1,000+ Channels

| Parameter | Local Laptop (15 GiB, 4-core CPU) | VPS / Cluster (50-200 Channels) | Production (1,000+ Channels) |
| :--- | :--- | :--- | :--- |
| **Kafka** | 1 broker KRaft (6 partitions) | 3 brokers KRaft (32 partitions) | 3-5 brokers (64+ partitions), KEDA lag autoscaling |
| **Collector** | 1 container (`MAX_CHANNELS=2`) | 4-8 replicas (`SKIP LOCKED`) | Autoscaled pool sharded by channel |
| **Encoder (`/v1/encode`)** | `IMAGES_PER_FRAME=1`, CPU/mock (~0.6s/img = 12% core/live) | 1-2 L4/T4 GPU nodes (batched ONNX/TensorRT SigLIP) | GPU pool autoscaled on `media.segments` lag |
| **Spark Cluster** | 1 Master + 1 Worker (`2 cores`, `2g`) | 4 Workers (RocksDB state) | N Workers (RocksDB state + checkpoints on S3/HDFS) |
| **Cutter & VLM** | 1 Cutter + 1 VLM (`mock` or API) | 4 Cutters + 2-4 VLM workers | Independent consumer groups scaled by lag |
| **Total Steady RAM** | ~8.0 - 8.5 GiB active | Configurable per node | Configurable per node pool |
