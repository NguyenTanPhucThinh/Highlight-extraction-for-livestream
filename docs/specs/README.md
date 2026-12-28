# Master Specifications

System-wide requirements, SE363 evaluation criteria, exact streaming/expansion/cutting math, and the phased refactor roadmap for the **4-tier / 3-pipeline Big Data architecture**:

- [`prd-mvp.md`](prd-mvp.md): Product requirements, 3-pipeline workflow, and explicit non-goals.
- [`video-chunking-and-cutting.md`](video-chunking-and-cutting.md): Rolling 10s segmenting, `timestamp_iso - recording.started_at` sync, 5s frame cadence, STT hallucination filter, `group_runs` last-frame seed, `O(1)` 6-feature `-120s..+180s` expansion (`HUONG_DAN.md`), `finish(20..300s)`, zero-edit `concat` cutting, and SigLIP-guided VLM keyframe selection.
- [`se363-compliance-and-evaluation.md`](se363-compliance-and-evaluation.md): Mapping to SE363 rubric, `O(1)` scaling & stateful RocksDB design, AI quality & 10-stage Big Data metrics, and Embedded vs. Served benchmark plan.
- [`delivery-plan.md`](delivery-plan.md): Phased refactor roadmap (Phase 0 docs locked, Phases 1-6 code).
- [`future-scale-out-proposals.md`](future-scale-out-proposals.md): Deferred scale-out proposals for 200-1,000+ concurrent channels (kept separate from active baseline contracts).
