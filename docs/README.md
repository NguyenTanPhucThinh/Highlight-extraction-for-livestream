# Documentation & Context Map

Documentation in `docs/` follows a **Hierarchical Context Architecture** designed for fast navigation and high signal-to-noise ratio.
All runtime architecture, contracts, specs, ADRs, and runbooks are written in English to align with engineering conventions and SE363 presentation requirements.
Existing Vietnamese operational guides for TikTok data collection and Label Studio annotation are preserved under `docs/` and cross-linked below.
Product scope, non-goals, and priority trade-offs for the runtime `serving/` platform are defined in [`VISION.md`](../VISION.md).

---

## 1. Hierarchical Directory Map

```text
docs/
├── README.md                                  # [Layer 0] Overview map & selective context routing (this file)
│
├── foundations/                               # [Layer 1] Core architecture, Big Data streaming mechanics & conventions
│   ├── README.md
│   ├── architecture.md                        # 4-tier / 3-pipeline topology, RocksDB state, sizing & module boundaries
│   ├── big-data-pipeline.md                   # Stateless/stateful partitioning, O(1) math, RocksDB & async VLM
│   └── coding-conventions.md                  # Invariants, boundary rules, Python/TypeScript conventions & DoD
│
├── contracts/                                 # [Layer 2] Data & service contracts (Single Source of Truth - SSoT)
│   ├── README.md
│   ├── kafka-events-contract.md               # 7 Kafka topics (v2.0), partition keys & anonymous chat counts
│   ├── storage-layout-contract.md             # MinIO sessions/, features/, clips/, uploads/, exports/ & models/
│   ├── database-schema-contract.md            # PostgreSQL DDL for 12 tables + 10-stage metrics, traces, uploads & exports
│   ├── stt-provider-contract.md               # STTProvider + hallucination filter & single-call VLMProvider contracts
│   ├── model-inference-contract.md            # /v1/encode, /v1/model2/predict & /v1/expand (expansion_head.json)
│   └── api-contract.md                        # FastAPI REST + SSE routes, uploads, exports, library & operator APIs
│
├── specs/                                     # [Master Specs] System requirements, SE363 rubric & math
│   ├── README.md
│   ├── prd-mvp.md                             # Product requirements & non-goals for 3-pipeline architecture
│   ├── se363-compliance-and-evaluation.md     # SE363 alignment, O(1) scaling, stateful boundaries & 10-stage metrics
│   ├── video-chunking-and-cutting.md          # 10s rolling segments, 5s frames, group_runs, O(1) expand & cuts
│   ├── delivery-plan.md                       # Phased refactor roadmap (Phase 0 docs locked, Phases 1-6 code)
│   └── future-scale-out-proposals.md          # Deferred 200-1,000+ channel proposals (not active baseline SSoT)
│
├── features/                                  # [Layer 3] Feature specs & execution checklists
│   ├── README.md
│   ├── _template/                             # Standard templates: spec.template.md & tasks.template.md
│   ├── live-collection-and-sync/              # TikTok channel watcher (SKIP LOCKED), Replay & 5s sync
│   ├── stt-and-model-serving/                 # STT + hallucination filter, /v1/encode, model2, expand & VLM
│   ├── spark-streaming-pipeline/              # Stateless fan-out + stateful RocksDB Pipeline 1 & 2 (O(1))
│   ├── clip-cutting-and-storage/              # Zero-edit concat cutter + async serving/vlm_worker/
│   └── web-dashboard-and-telemetry/           # Watchlist, Replay, 5s timeline, 2-phase VLM cards & telemetry
│
├── ui-ux/                                     # [UI Reference] Design tokens & screen lookup
│   ├── README.md
│   ├── design-tokens.md                       # Palette, channel/VLM tokens, 5s timeline layers & typography
│   └── screens-inventory.md                   # Watchlist, session timeline, VLM product cards & telemetry
│
├── decisions/                                 # [Layer 4] Numbered Architecture Decision Records (ADR)
│   ├── README.md
│   ├── 001-hybrid-spark-kafka-streaming-architecture.md
│   ├── 002-recorded-multi-video-parallel-ingest.md              # Superseded by ADR-009
│   ├── 003-pluggable-commercial-stt-vietnamese.md
│   ├── 004-served-ai-model-service-and-contract.md              # Superseded by ADR-010
│   ├── 005-stream-copy-clip-cutting-no-edits.md
│   ├── 006-open-single-workspace-web-ui.md
│   ├── 007-incremental-mid-video-highlight-emission-and-cutting.md # Superseded by ADR-009 & ADR-010
│   ├── 008-presigned-s3-direct-upload-control-plane.md          # Superseded by ADR-009
│   ├── 009-auto-monitored-tiktok-live-and-replay-ingestion.md   # Accepted
│   ├── 010-multi-scale-nucleus-expansion-and-product-extraction.md # Accepted
│   ├── 011-spark-state-and-minio-feature-store-over-redis.md    # Accepted
│   └── 012-product-workspace-observability-and-exports.md       # Accepted
│
├── runbooks/                                  # [Layer 5] Local operations, Docker sizing & benchmarking
│   ├── README.md
│   ├── local-docker-setup.md                  # 15 GiB laptop sizing (1 img/5s) & VPS scale-out
│   ├── m95-development.md                     # Offline M9.5 development model runbook (preserved)
│   └── se363-benchmark-runbook.md             # Live Replay concurrency tests & Embedded vs Served AI benchmark
│
└── [Preserved Vietnamese Operational Docs]    # Data collection & annotation guides shared with team
    ├── DECISIONS.md                           # Historical Phase 1 team decision log
    ├── GIAO_UOC_DU_LIEU.md                    # Canonical label JSON schema (data/labels/<live_id>.json)
    ├── HUONG_DAN_GAN_NHAN.md                  # Annotation rules for Vietnamese livestream labels
    ├── DU_LIEU_CHOT_LAY.md                    # Raw crawl filtering rules
    ├── KE_HOACH_GIAI_DOAN_1.md                # Initial Phase 1 research plan
    ├── KE_HOACH_BUOC_TIEP.md                  # Pilot data milestones
    ├── KE_HOACH_THU_THAP_VA_LUU_TRU.md        # Data collection & storage batches
    ├── PHAN_CONG_NGUOI_A.md                   # Data collector checklist
    └── bao_cao_du_lieu_livestream_highlight.md # Platform data feasibility study (TikTok vs Shopee)
```

---

## 2. Selective Context Routing Guide

| Task Type | Read First |
| :--- | :--- |
| **System Architecture Overview** | `foundations/architecture.md` + `foundations/big-data-pipeline.md` |
| **Live Collector & Replay** | `features/live-collection-and-sync/spec.md` + `contracts/storage-layout-contract.md` + `specs/video-chunking-and-cutting.md` |
| **Spark Pipeline 1 & 2 (`O(1)`)** | `features/spark-streaming-pipeline/spec.md` + `contracts/kafka-events-contract.md` + `foundations/big-data-pipeline.md` |
| **STT, Encoder, Model2, Expand & VLM** | `features/stt-and-model-serving/spec.md` + `contracts/stt-provider-contract.md` + `contracts/model-inference-contract.md` |
| **FFmpeg Cutter, Async VLM & DB** | `features/clip-cutting-and-storage/spec.md` + `contracts/database-schema-contract.md` + `specs/video-chunking-and-cutting.md` |
| **FastAPI & React/Vite Dashboard** | `features/web-dashboard-and-telemetry/spec.md` + `contracts/api-contract.md` + `ui-ux/screens-inventory.md` |
| **SE363 Evaluation & Defense Prep** | `specs/se363-compliance-and-evaluation.md` + `runbooks/se363-benchmark-runbook.md` |
| **Data Labeling & Dataset Compatibility** | `GIAO_UOC_DU_LIEU.md` + `HUONG_DAN_GAN_NHAN.md` |
