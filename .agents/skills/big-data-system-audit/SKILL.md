---
name: big-data-system-audit
description: >-
  Audit and critically evaluate Big Data streaming architectures, multi-stage AI pipelines,
  data contracts, storage layouts, and scalability trade-offs using a structured 5Vs +
  8 Streaming Engineering Pillars rubric. Make sure to use this skill whenever the user asks
  to evaluate, audit, review, critique, or stress-test a Big Data system, streaming pipeline,
  docs architecture, Kafka/Spark/MinIO/PostgreSQL contracts, bottlenecks, or SE363 compliance
  ("đánh giá hệ thống big data", "audit kiến trúc", "đánh giá pipeline", "stress-test khả năng scale",
  "phản biện thiết kế hệ thống"), even if they do not explicitly mention an audit skill.
---

# Big Data System Audit Skill

Use this skill to produce a rigorous, evidence-backed Big Data architecture evaluation before implementation or major refactors.
It focuses on **70% Big Data Systems Engineering** and **30% AI-Data Intersection** by default, prioritizes fixing bottlenecks at their **root cause inside the existing stack**, and prevents premature tool-hammering (e.g., pitching Redis or extra brokers without quantitative proof).

## Workflow (6 Steps)

### 1. Lock Source of Truth & Scope
Confirm these parameters before auditing (if the user invokes `/grill-me`, resolve them through structured rounds):
- **Target artifact:** Architecture docs (`docs/`) vs. runtime code (`serving/`) - never judge a target architecture using legacy baseline code.
- **Scale tiers:** Default to two tiers (e.g., VPS/Course 50-200 concurrent streams AND Production Stress-test 1,000+ streams), plus feasibility of a lightweight local dev profile (e.g., 15 GiB laptop).
- **Pipeline scope & weights:** List every pipeline and its immediate upstream/downstream handoffs; keep each pipeline evaluated strictly inside its stated spec scope (do not invent unsolicited product features unless asked).
- **Edit policy:** Default to **report-first** (write an evaluation artifact; wait for user approval before modifying contracts, specs, or code).

### 2. Selective Parallel Context Loading
Follow the repository's context routing table (`AGENTS.md` / `docs/README.md`) rather than blindly scanning the whole repo.
Batch independent `read_file` calls in parallel:
1. Foundations (`architecture.md`, `big-data-pipeline.md`).
2. Single-Source-of-Truth contracts (`kafka-events-contract.md`, `storage-layout-contract.md`, `database-schema-contract.md`, `model-inference-contract.md`, `stt-provider-contract.md`, `api-contract.md`).
3. Master specs, relevant feature specs, governing ADRs, and deployment/benchmark runbooks.

### 3. End-to-End Contract & I/O Tracing (High-Yield Bug Hunt)
Load [references/evaluation-framework.md](./references/evaluation-framework.md) and trace every stage end-to-end.
Hunt specifically for concrete failure modes with quantitative estimates rather than generic advice:
- **Contract field drops:** Compare producer JSON vs. consumer inputs across every topic hop and partition-key switch (`P0`).
- **Join barriers & DLQ deadlocks:** Check whether a missing/failed branch permanently stalls ordered progress despite missing-modality flags (`P0`).
- **Small-file & I/O amplification:** Compute `files/hour = (units/stream/hr) * (streams)` and exact S3/MinIO `GET` count per inference/expand/clip call (`P0`/`P1`).
- **HTTP payload & sync-call stalls:** Check unbounded dictionaries/arrays sent over HTTP and synchronous RPC inside stateful streaming executors (`P0`/`P1`).
- **Dual-write & terminal state machines:** Inspect non-atomic multi-sink writes and whether one failed/dropped item traps a session in `FINALIZING` (`P1`).
- **Online vs. offline AI-Data parity:** Check lookahead/micro-batch boundary drift, missing pre-window context events (e.g., pinned items before `start_sec`), input resolution, and keyframe sampling criteria (`P0`/`P1`).
- **External API bursts & CPU spikes:** Evaluate `429` storms during peak hours and heavy fallback paths (e.g., software video re-encoding) blocking lightweight workers (`P1`).
- **Business-assumption trade-offs:** Objectively weigh SLA impacts of lookahead delays or reconnect session-splitting rules (`P2`).

### 4. Root-Cause-First & YAGNI Gate (Anti-Tool-Hammer Rule)
Before proposing any **new infrastructure component** (e.g., Redis, ClickHouse, a separate message queue, or a new vector DB), run this mandatory check because adding stateful or distributed systems increases operational surface area, failure modes, and split-brain risk:
1. **Can we fix the root cause in layout or contract?** (e.g., Parquet/JSONL window compaction fixes small-file amplification; pruning payload dicts fixes HTTP bloat; propagating snapshot fields fixes missing context.)
2. **Can we use an existing stack primitive natively?** (e.g., Spark RocksDB state for replay-safe mutable counters, in-process bounded LRU cache for hot reads, per-replica Kafka `group.id` for SSE broadcast, PostgreSQL `SKIP LOCKED` / `LISTEN/NOTIFY`, Kafka `consumer.pause()` + `Retry-After` for backpressure.)
3. **Is new infrastructure strictly justified by math?** Only recommend adding a new service when steps 1 and 2 provably fail the target scale SLA; show the numbers and trade-offs explicitly.
Do not repeat or fixate on a technology just because a previous doc mentioned or banned it.

### 5. Write the Evaluation Artifact
Load [references/report-template.md](./references/report-template.md) and write the report as a structured Markdown artifact:
- Cite exact repository documents with clickable `file://` links (basename text).
- Include the 5Vs mapping, 8-pillar dual-scale scorecard, per-pipeline strengths & ranked `P0`/`P1`/`P2` findings, an honest Root-Cause & Infrastructure Justification table, a 3-profile scaling matrix (`local` / `vps` / `production`), and a final remediation table mapping every finding to the exact docs/files to update.
- Use clear Vietnamese or English matching the user's language, keeping canonical technical identifiers verbatim.
- Formatting hygiene: use plain hyphens `-` (never em dash `U+2014`) and put each full sentence on its own physical line in prose paragraphs.

### 6. Verify Hygiene & Hand Back Cleanly
Before replying to the user:
- Confirm the artifact has zero em dashes (`U+2014`) and accurate citations.
- Do **not** prematurely alter repository contracts, specs, or source code unless the user explicitly asked for immediate fixes.
- In the final reply, link directly to the artifact (avoid duplicating its entire body) and spotlight the `P0` decisions awaiting user approval.
