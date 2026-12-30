"""Operator observability API routes: DAG dataflow, traces, Kafka, services, logs, retries, and SSE."""

from __future__ import annotations

import json
import math
import os
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Header, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import Connection, text

from serving.api.deps import ApiResources, Resources
from serving.api.errors import ApiError
from serving.api.operator_sse import stream_operator_events
from serving.api.routes.health import probe_dependencies
from serving.api.schemas import (
    DataflowEdge,
    DataflowNode,
    DlqPreviewItem,
    DurationPercentiles,
    KafkaConsumerGroupInfo,
    KafkaPartitionInfo,
    KafkaTopicInfo,
    OperatorDataflowResponse,
    OperatorHealthStatus,
    OperatorKafkaResponse,
    OperatorLogItem,
    OperatorLogLevel,
    OperatorLogsResponse,
    OperatorRetryRequest,
    OperatorRetryResponse,
    OperatorServicesResponse,
    OperatorServiceStatus,
    SessionTraceResponse,
    SparkCheckpointLagInfo,
    TraceSpanItem,
)
from serving.common.db import SPARK_CHECKPOINT_LAG_SETTING_KEY, read_system_setting
from serving.common.events import (
    ClipCutEvent,
    Frame5sSummary,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    MediaSegmentEvent,
    clip_cut_key,
    highlights_ready_key,
    media_segment_key,
)
from serving.common.kafka import ALL_TOPICS, deployed_consumer_groups, publish_event
from serving.common.storage import build_s3_uri, features_prefix, frame_entry_name
from serving.common.tracing import record_trace_event, sanitize_error_message, sanitize_trace_metadata

router = APIRouter(prefix="/api/v1/operator", tags=["operator"])

_DATAFLOW_NODES: tuple[tuple[str, str, str], ...] = (
    ("collector", "Live / Replay Collector", "collect_segment"),
    ("stt", "STT Transcription", "stt_api"),
    ("encoder", "Multimodal Feature Encoder", "feature_encode"),
    ("spark_p1", "Spark Pipeline 1 (Model2)", "model2_predict"),
    ("spark_p2", "Spark Pipeline 2 (Expand)", "expand_clip"),
    ("cutter", "Zero-Edit Clip Cutter", "clip_cut"),
    ("vlm_worker", "Async VLM Worker", "vlm_enrich"),
)

_SERVICE_NAMES: tuple[str, ...] = (
    "api",
    "collector",
    "stt",
    "model-service",
    "spark",
    "cutter",
    "vlm-worker",
)

_SLOW_THRESHOLD_MS_DEFAULT = 2000


def _parse_dt(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
    return None


def _parse_json_dict(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if isinstance(raw, str):
        try:
            loaded = json.loads(raw)
            return dict(loaded) if isinstance(loaded, Mapping) else {}
        except ValueError:
            return {}
    if isinstance(raw, Mapping):
        return dict(raw)
    return {}


def _percentile(sorted_vals: list[int], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    pos = (len(sorted_vals) - 1) * q
    low = math.floor(pos)
    high = math.ceil(pos)
    if low == high:
        return float(sorted_vals[low])
    frac = pos - low
    return float(sorted_vals[low] * (1.0 - frac) + sorted_vals[high] * frac)


def _duration_percentiles(values: list[int]) -> DurationPercentiles:
    if not values:
        return DurationPercentiles(avg=0.0, p50=0.0, p95=0.0)
    ordered = sorted(values)
    avg = sum(ordered) / len(ordered)
    return DurationPercentiles(
        avg=round(avg, 2),
        p50=round(_percentile(ordered, 0.50), 2),
        p95=round(_percentile(ordered, 0.95), 2),
    )


def _within_clause(conn: Connection, column: str) -> str:
    if conn.dialect.name == "sqlite":
        return f"julianday({column}) BETWEEN julianday(:cutoff) AND julianday(:now)"
    return f"{column} BETWEEN :cutoff AND :now"


def _ts_param(conn: Connection, dt: datetime) -> Any:
    return dt.isoformat() if conn.dialect.name == "sqlite" else dt


def _default_model_version(resources: ApiResources, node_id: str) -> str | None:
    s = resources.settings
    mapping: dict[str, str | None] = {
        "collector": None,
        "stt": s.stt_provider,
        "encoder": s.encoder_model_version,
        "spark_p1": s.model2_model_version,
        "spark_p2": "expansion_head",
        "cutter": s.clip_cut_mode,
        "vlm_worker": s.vlm_model,
    }
    return mapping.get(node_id)


def _safe_kafka_topology(resources: ApiResources) -> tuple[dict[str, Any], dict[str, Any] | None]:
    settings = resources.settings
    groups = deployed_consumer_groups(settings)
    try:
        raw = resources.operator_kafka_probe(settings)
        if not isinstance(raw, Mapping) or "topics" not in raw:
            raise ValueError("invalid topology payload")
        topology = dict(raw)
    except Exception:
        topology = {
            "probe_status": "unavailable",
            "status_reason": "broker_unreachable",
            "topics": [
                {
                    "topic": topic,
                    "status_reason": "broker_unreachable",
                    "partitions": [],
                    "total_messages": 0,
                    "consumer_groups": [
                        {"group_id": gid, "committed_offset": None, "lag": None}
                        for gid, tname in groups
                        if tname == topic
                    ],
                }
                for topic in ALL_TOPICS
            ],
            "dlq_count": 0,
            "dlq_preview": [],
        }

    with resources.db_engine.connect() as conn:
        spark_setting = read_system_setting(conn, SPARK_CHECKPOINT_LAG_SETTING_KEY)
    spark_lag = dict(spark_setting) if isinstance(spark_setting, Mapping) else None
    return topology, spark_lag


def build_kafka_response(resources: ApiResources) -> OperatorKafkaResponse:
    """Build the 7-topic Kafka diagnostics payload without ever crashing on broker failure."""
    topology, spark_lag = _safe_kafka_topology(resources)
    topics_raw = {str(t["topic"]): t for t in topology.get("topics", []) if isinstance(t, Mapping)}

    topic_models: list[KafkaTopicInfo] = []
    for canonical_topic in ALL_TOPICS:
        t = topics_raw.get(canonical_topic)
        if t is None:
            topic_models.append(
                KafkaTopicInfo(
                    topic=canonical_topic,
                    status_reason=str(topology.get("status_reason") or "topic_not_found"),
                )
            )
            continue
        partitions = [
            KafkaPartitionInfo(
                partition=int(p["partition"]),
                low_offset=int(p["low_offset"]),
                high_offset=int(p["high_offset"]),
                message_count=int(p.get("message_count", max(0, int(p["high_offset"]) - int(p["low_offset"])))),
            )
            for p in t.get("partitions", [])
            if isinstance(p, Mapping)
        ]
        groups = [
            KafkaConsumerGroupInfo(
                group_id=str(g["group_id"]),
                committed_offset=int(g["committed_offset"]) if g.get("committed_offset") is not None else None,
                lag=int(g["lag"]) if g.get("lag") is not None else None,
            )
            for g in t.get("consumer_groups", [])
            if isinstance(g, Mapping)
        ]
        reason = str(t.get("status_reason") or "unknown")
        if reason == "N/A":
            reason = "unavailable"
        topic_models.append(
            KafkaTopicInfo(
                topic=canonical_topic,
                status_reason=reason,
                partitions=partitions,
                total_messages=int(t.get("total_messages", sum(p.message_count for p in partitions))),
                consumer_groups=groups,
            )
        )

    spark_model: SparkCheckpointLagInfo | None = None
    if spark_lag is not None:
        spark_model = SparkCheckpointLagInfo(
            source_topic=str(spark_lag.get("source_topic") or resources.settings.kafka_topic_frames_ready),
            latest_batch_id=(
                int(spark_lag["latest_batch_id"]) if spark_lag.get("latest_batch_id") is not None else None
            ),
            committed_offsets={
                str(k): int(v) for k, v in (spark_lag.get("committed_offsets") or {}).items()
            },
            estimated_lag=(
                int(spark_lag["estimated_lag"]) if spark_lag.get("estimated_lag") is not None else None
            ),
            per_partition_lag={
                str(k): int(v) for k, v in (spark_lag.get("per_partition_lag") or {}).items()
            },
            last_batch_at=_parse_dt(spark_lag.get("last_batch_at")),
        )

    dlq_preview = [
        DlqPreviewItem(
            topic=str(item.get("topic") or resources.settings.kafka_topic_dlq),
            partition=int(item.get("partition", 0)),
            offset=int(item.get("offset", 0)),
            timestamp=_parse_dt(item.get("timestamp")),
            source_stage=item.get("source_stage"),
            error_code=item.get("error_code"),
            error_message=sanitize_error_message(item.get("error_message"), max_len=300),
            session_id=str(item["session_id"]) if item.get("session_id") is not None else None,
            entity_id=str(item["entity_id"]) if item.get("entity_id") is not None else None,
        )
        for item in topology.get("dlq_preview", [])
        if isinstance(item, Mapping)
    ]

    probe_status = "ok" if topology.get("probe_status") == "ok" else "unavailable"
    status_reason = str(topology.get("status_reason") or ("ok" if probe_status == "ok" else "broker_unreachable"))
    if status_reason == "N/A":
        status_reason = "unavailable"

    return OperatorKafkaResponse(
        probe_status=probe_status,
        status_reason=status_reason,
        topics=topic_models,
        spark_checkpoint_lag=spark_model,
        dlq_count=int(topology.get("dlq_count", 0)),
        dlq_preview=dlq_preview,
        generated_at=datetime.now(UTC),
    )


def build_dataflow_response(
    resources: ApiResources,
    *,
    session_id: UUID | None = None,
    window_minutes: int = 60,
) -> OperatorDataflowResponse:
    """Assemble the 7-node / 7-topic pipeline DAG snapshot from traces and Kafka probes."""
    now = datetime.now(UTC)
    cutoff = now - timedelta(minutes=window_minutes)
    sid_str = str(session_id) if session_id is not None else None

    with resources.db_engine.connect() as conn:
        if sid_str is not None:
            exists = conn.execute(
                text("SELECT 1 FROM sessions WHERE id = :sid"),
                {"sid": sid_str},
            ).scalar_one_or_none()
            if exists is None:
                raise ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")

        within = _within_clause(conn, "created_at")
        params: dict[str, Any] = {"cutoff": _ts_param(conn, cutoff), "now": _ts_param(conn, now)}
        session_filter = ""
        if sid_str is not None:
            session_filter = " AND session_id = :sid"
            params["sid"] = sid_str

        trace_rows = conn.execute(
            text(
                f"SELECT stage, worker_id, status, wait_ms, processing_ms, retry_count, "
                f"metadata_json, finished_at, started_at, queued_at, created_at "
                f"FROM pipeline_trace_events WHERE {within}{session_filter} ORDER BY id ASC"
            ),
            params,
        ).mappings().all()

        pending_vlm_sql = "SELECT COUNT(*) FROM clips WHERE cut_status = 'READY' AND vlm_status = 'PENDING'"
        pending_vlm_params: dict[str, Any] = {}
        if sid_str is not None:
            pending_vlm_sql += " AND session_id = :sid"
            pending_vlm_params["sid"] = sid_str
        pending_vlm_clips = int(conn.execute(text(pending_vlm_sql), pending_vlm_params).scalar_one() or 0)

    by_stage: dict[str, list[Mapping[str, Any]]] = {stage: [] for _, _, stage in _DATAFLOW_NODES}
    for row in trace_rows:
        st = str(row["stage"])
        if st in by_stage:
            by_stage[st].append(row)

    kafka_info = build_kafka_response(resources)
    topic_lag_map: dict[str, int | None] = {}
    for t in kafka_info.topics:
        lags = [g.lag for g in t.consumer_groups if g.lag is not None]
        topic_lag_map[t.topic] = sum(lags) if lags else None
    topic_lag_map[resources.settings.kafka_topic_dlq] = kafka_info.dlq_count
    if kafka_info.spark_checkpoint_lag is not None and kafka_info.spark_checkpoint_lag.estimated_lag is not None:
        topic_lag_map[resources.settings.kafka_topic_frames_ready] = kafka_info.spark_checkpoint_lag.estimated_lag

    nodes: list[DataflowNode] = []
    for node_id, label, stage in _DATAFLOW_NODES:
        rows = by_stage[stage]
        in_count = len(rows)
        out_count = sum(1 for r in rows if r["status"] == "SUCCEEDED")
        error_count = sum(1 for r in rows if r["status"] == "FAILED")
        retry_count = sum(int(r["retry_count"] or 0) for r in rows)
        active_queue = sum(1 for r in rows if r["status"] in ("QUEUED", "RUNNING", "RETRYING"))
        if node_id == "vlm_worker":
            queue_depth = max(active_queue, pending_vlm_clips)
        else:
            queue_depth = active_queue

        wait_vals = [int(r["wait_ms"]) for r in rows if r["wait_ms"] is not None]
        proc_vals = [int(r["processing_ms"]) for r in rows if r["processing_ms"] is not None]
        wait_pct = _duration_percentiles(wait_vals)
        proc_pct = _duration_percentiles(proc_vals)

        worker_ids = sorted({str(r["worker_id"]) for r in rows if r["worker_id"]})
        timestamps = [
            _parse_dt(r["finished_at"] or r["started_at"] or r["queued_at"] or r["created_at"])
            for r in rows
        ]
        valid_ts = [ts for ts in timestamps if ts is not None]
        last_item_at = max(valid_ts) if valid_ts else None

        model_version: str | None = None
        for r in reversed(rows):
            meta = _parse_json_dict(r["metadata_json"])
            candidate = meta.get("model_version") or meta.get("model") or meta.get("provider")
            if candidate:
                model_version = str(candidate)
                break
        if model_version is None:
            model_version = _default_model_version(resources, node_id)

        if error_count > 0 and out_count == 0:
            node_status: OperatorHealthStatus = "error"
        elif error_count > 0 or retry_count > 0:
            node_status = "degraded"
        elif in_count > 0 or out_count > 0:
            node_status = "ok"
        else:
            node_status = "idle"

        nodes.append(
            DataflowNode(
                node_id=node_id,
                label=label,
                stage=stage,
                status=node_status,
                in_count=in_count,
                out_count=out_count,
                queue_depth=queue_depth,
                error_count=error_count,
                retry_count=retry_count,
                wait_ms=wait_pct,
                processing_ms=proc_pct,
                p50_ms=proc_pct.p50,
                p95_ms=proc_pct.p95,
                last_item_at=last_item_at,
                worker_ids=worker_ids,
                model_version=model_version,
            )
        )

    s = resources.settings
    edges = [
        DataflowEdge(
            from_node="collector",
            to="stt",
            topic=s.kafka_topic_media_segments,
            lag=topic_lag_map.get(s.kafka_topic_media_segments),
        ),
        DataflowEdge(
            from_node="collector",
            to="encoder",
            topic=s.kafka_topic_media_segments,
            lag=topic_lag_map.get(s.kafka_topic_media_segments),
        ),
        DataflowEdge(
            from_node="stt",
            to="spark_p1",
            topic=s.kafka_topic_frames_ready,
            lag=topic_lag_map.get(s.kafka_topic_frames_ready),
        ),
        DataflowEdge(
            from_node="encoder",
            to="spark_p1",
            topic=s.kafka_topic_frames_ready,
            lag=topic_lag_map.get(s.kafka_topic_frames_ready),
        ),
        DataflowEdge(
            from_node="spark_p1",
            to="spark_p2",
            topic=s.kafka_topic_highlights_seeds,
            lag=topic_lag_map.get(s.kafka_topic_highlights_seeds),
        ),
        DataflowEdge(
            from_node="spark_p2",
            to="cutter",
            topic=s.kafka_topic_highlights_ready,
            lag=topic_lag_map.get(s.kafka_topic_highlights_ready),
        ),
        DataflowEdge(
            from_node="cutter",
            to="vlm_worker",
            topic=s.kafka_topic_clips_cut,
            lag=topic_lag_map.get(s.kafka_topic_clips_cut),
        ),
        DataflowEdge(
            from_node="vlm_worker",
            to="api",
            topic=s.kafka_topic_clips_ready,
            lag=topic_lag_map.get(s.kafka_topic_clips_ready),
        ),
        DataflowEdge(
            from_node="spark_p2",
            to="dlq",
            topic=s.kafka_topic_dlq,
            lag=topic_lag_map.get(s.kafka_topic_dlq),
        ),
    ]

    return OperatorDataflowResponse(
        scope="session" if session_id is not None else "global",
        session_id=session_id,
        window_minutes=window_minutes,
        nodes=nodes,
        edges=edges,
        generated_at=now,
    )


@router.get("/dataflow", response_model=OperatorDataflowResponse)
def get_operator_dataflow(
    resources: Resources,
    session_id: UUID | None = None,
    window_minutes: Annotated[int, Query(ge=1, le=1440)] = 60,
) -> OperatorDataflowResponse:
    """Return global or session-scoped 7-node pipeline DAG metrics and Kafka edge lags."""
    return build_dataflow_response(resources, session_id=session_id, window_minutes=window_minutes)


def _synthesize_readonly_spans(conn: Connection, session_id: UUID) -> list[TraceSpanItem]:
    sid = str(session_id)
    spans: list[TraceSpanItem] = []
    seq = 0

    def next_id() -> int:
        nonlocal seq
        seq += 1
        return seq

    seg_rows = conn.execute(
        text(
            "SELECT segment_index, actual_start_sec, actual_end_sec, status, stt_latency_ms, "
            "encode_latency_ms, error_message, created_at, updated_at "
            "FROM media_segments WHERE session_id = :sid ORDER BY segment_index ASC"
        ),
        {"sid": sid},
    ).mappings().all()
    for seg in seg_rows:
        idx = int(seg["segment_index"])
        c_at = _parse_dt(seg["created_at"])
        u_at = _parse_dt(seg["updated_at"]) or c_at
        spans.append(
            TraceSpanItem(
                trace_id=next_id(),
                session_id=session_id,
                entity_type="segment",
                entity_id=str(idx),
                stage="collect_segment",
                service_name="collector",
                status="FAILED" if seg["status"] == "FAILED" else "SUCCEEDED",
                queued_at=c_at,
                started_at=c_at,
                finished_at=u_at,
                wait_ms=0,
                processing_ms=0,
                total_ms=0,
                metadata_json={"synthesized": True, "segment_index": idx},
                error_message=sanitize_error_message(seg["error_message"]),
            )
        )
        if seg["stt_latency_ms"] is not None:
            ms = max(0, int(seg["stt_latency_ms"]))
            spans.append(
                TraceSpanItem(
                    trace_id=next_id(),
                    session_id=session_id,
                    entity_type="segment",
                    entity_id=str(idx),
                    stage="stt_api",
                    service_name="stt",
                    status="SUCCEEDED",
                    queued_at=c_at,
                    started_at=c_at,
                    finished_at=u_at,
                    wait_ms=0,
                    processing_ms=ms,
                    total_ms=ms,
                    metadata_json={"synthesized": True, "segment_index": idx},
                )
            )
        if seg["encode_latency_ms"] is not None:
            ms = max(0, int(seg["encode_latency_ms"]))
            spans.append(
                TraceSpanItem(
                    trace_id=next_id(),
                    session_id=session_id,
                    entity_type="segment",
                    entity_id=str(idx),
                    stage="feature_encode",
                    service_name="model-service",
                    status="SUCCEEDED",
                    queued_at=c_at,
                    started_at=c_at,
                    finished_at=u_at,
                    wait_ms=0,
                    processing_ms=ms,
                    total_ms=ms,
                    metadata_json={"synthesized": True, "segment_index": idx},
                )
            )

    seed_rows = conn.execute(
        text(
            "SELECT id, seed_frame, model_version, status, created_at "
            "FROM highlight_seeds WHERE session_id = :sid ORDER BY seed_frame ASC"
        ),
        {"sid": sid},
    ).mappings().all()
    for seed in seed_rows:
        c_at = _parse_dt(seed["created_at"])
        spans.append(
            TraceSpanItem(
                trace_id=next_id(),
                session_id=session_id,
                entity_type="seed",
                entity_id=str(seed["id"]),
                stage="model2_predict",
                service_name="spark",
                status="SKIPPED" if seed["status"] in ("SKIPPED_COVERED", "DROPPED_SHORT") else "SUCCEEDED",
                queued_at=c_at,
                started_at=c_at,
                finished_at=c_at,
                wait_ms=0,
                processing_ms=0,
                total_ms=0,
                metadata_json={
                    "synthesized": True,
                    "seed_frame": int(seed["seed_frame"]),
                    "model_version": seed["model_version"],
                },
            )
        )

    hl_rows = conn.execute(
        text(
            "SELECT id, source_seed_id, expansion_mode, head_version, start_sec, end_sec, created_at "
            "FROM highlights WHERE session_id = :sid ORDER BY start_sec ASC"
        ),
        {"sid": sid},
    ).mappings().all()
    for hl in hl_rows:
        c_at = _parse_dt(hl["created_at"])
        spans.append(
            TraceSpanItem(
                trace_id=next_id(),
                session_id=session_id,
                entity_type="seed",
                entity_id=str(hl["source_seed_id"] or hl["id"]),
                stage="expand_clip",
                service_name="spark",
                status="SUCCEEDED",
                queued_at=c_at,
                started_at=c_at,
                finished_at=c_at,
                wait_ms=0,
                processing_ms=0,
                total_ms=0,
                metadata_json={
                    "synthesized": True,
                    "highlight_id": str(hl["id"]),
                    "expansion_mode": hl["expansion_mode"],
                    "head_version": hl["head_version"],
                },
            )
        )

    clip_rows = conn.execute(
        text(
            "SELECT id, highlight_id, cut_status, cut_error, cut_latency_ms, cut_mode, "
            "vlm_status, vlm_error, vlm_latency_ms, vlm_model, created_at, updated_at "
            "FROM clips WHERE session_id = :sid ORDER BY created_at ASC"
        ),
        {"sid": sid},
    ).mappings().all()
    for clip in clip_rows:
        c_at = _parse_dt(clip["created_at"])
        u_at = _parse_dt(clip["updated_at"]) or c_at
        cut_ms = max(0, int(clip["cut_latency_ms"])) if clip["cut_latency_ms"] is not None else 0
        spans.append(
            TraceSpanItem(
                trace_id=next_id(),
                session_id=session_id,
                entity_type="clip",
                entity_id=str(clip["id"]),
                stage="clip_cut",
                service_name="cutter",
                status="FAILED" if clip["cut_status"] == "FAILED" else "SUCCEEDED",
                queued_at=c_at,
                started_at=c_at,
                finished_at=u_at,
                wait_ms=0,
                processing_ms=cut_ms,
                total_ms=cut_ms,
                metadata_json={
                    "synthesized": True,
                    "clip_id": str(clip["id"]),
                    "highlight_id": str(clip["highlight_id"]),
                    "cut_mode": clip["cut_mode"],
                },
                error_message=sanitize_error_message(clip["cut_error"]),
            )
        )
        if clip["vlm_status"] in ("READY", "FAILED"):
            vlm_ms = max(0, int(clip["vlm_latency_ms"])) if clip["vlm_latency_ms"] is not None else 0
            spans.append(
                TraceSpanItem(
                    trace_id=next_id(),
                    session_id=session_id,
                    entity_type="clip",
                    entity_id=str(clip["id"]),
                    stage="vlm_enrich",
                    service_name="vlm-worker",
                    status="FAILED" if clip["vlm_status"] == "FAILED" else "SUCCEEDED",
                    queued_at=c_at,
                    started_at=c_at,
                    finished_at=u_at,
                    wait_ms=0,
                    processing_ms=vlm_ms,
                    total_ms=vlm_ms,
                    metadata_json={
                        "synthesized": True,
                        "clip_id": str(clip["id"]),
                        "model": clip["vlm_model"],
                    },
                    error_message=sanitize_error_message(clip["vlm_error"]),
                )
            )
    return spans


@router.get("/sessions/{session_id}/trace", response_model=SessionTraceResponse)
def get_session_trace(
    session_id: UUID,
    resources: Resources,
    entity_type: Literal["segment", "seed", "clip", "session"] | None = None,
    entity_id: str | None = None,
    stage: str | None = None,
    status: Literal["QUEUED", "RUNNING", "SUCCEEDED", "FAILED", "RETRYING", "SKIPPED"] | None = None,
    only_slow_or_failed: bool = False,
    q: str | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 200,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SessionTraceResponse:
    """Return filtered waterfall trace spans for a session, with read-only historical synthesis."""
    sid_str = str(session_id)
    with resources.db_engine.connect() as conn:
        exists = conn.execute(text("SELECT 1 FROM sessions WHERE id = :sid"), {"sid": sid_str}).scalar_one_or_none()
        if exists is None:
            raise ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")

        rows = conn.execute(
            text(
                "SELECT id, session_id, entity_type, entity_id, stage, service_name, worker_id, "
                "status, queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
                "metadata_json, error_message "
                "FROM pipeline_trace_events "
                "WHERE session_id = :sid "
                "ORDER BY COALESCE(started_at, queued_at, created_at) ASC, id ASC"
            ),
            {"sid": sid_str},
        ).mappings().all()

        if rows:
            all_spans: list[TraceSpanItem] = []
            for row in rows:
                w_ms = int(row["wait_ms"]) if row["wait_ms"] is not None else None
                p_ms = int(row["processing_ms"]) if row["processing_ms"] is not None else None
                total_ms = (w_ms or 0) + (p_ms or 0)
                meta = sanitize_trace_metadata(_parse_json_dict(row["metadata_json"]))
                all_spans.append(
                    TraceSpanItem(
                        trace_id=int(row["id"]),
                        session_id=session_id,
                        entity_type=row["entity_type"],
                        entity_id=str(row["entity_id"]),
                        stage=str(row["stage"]),
                        service_name=str(row["service_name"]),
                        worker_id=str(row["worker_id"]) if row["worker_id"] is not None else None,
                        status=row["status"],
                        queued_at=_parse_dt(row["queued_at"]),
                        started_at=_parse_dt(row["started_at"]),
                        finished_at=_parse_dt(row["finished_at"]),
                        wait_ms=w_ms,
                        processing_ms=p_ms,
                        total_ms=total_ms,
                        retry_count=int(row["retry_count"] or 0),
                        metadata_json=meta,
                        error_message=sanitize_error_message(row["error_message"]),
                    )
                )
        else:
            all_spans = _synthesize_readonly_spans(conn, session_id)

    stage_totals: dict[str, list[int]] = {}
    for span in all_spans:
        stage_totals.setdefault(span.stage, []).append(span.total_ms)
    stage_p95 = {
        st: max(_SLOW_THRESHOLD_MS_DEFAULT, _percentile(sorted(vals), 0.95))
        for st, vals in stage_totals.items()
    }

    q_lower = q.strip().lower() if q and q.strip() else None
    filtered: list[TraceSpanItem] = []
    for span in all_spans:
        if entity_type is not None and span.entity_type != entity_type:
            continue
        if entity_id is not None and span.entity_id != entity_id:
            continue
        if stage is not None and span.stage != stage:
            continue
        if status is not None and span.status != status:
            continue
        if only_slow_or_failed:
            threshold = stage_p95.get(span.stage, _SLOW_THRESHOLD_MS_DEFAULT)
            is_bad = span.status in ("FAILED", "RETRYING") or span.total_ms >= threshold
            if not is_bad:
                continue
        if q_lower is not None:
            haystack = " ".join(
                filter(
                    None,
                    [
                        span.entity_id,
                        span.stage,
                        span.service_name,
                        span.worker_id,
                        span.error_message,
                        json.dumps(span.metadata_json, ensure_ascii=False),
                    ],
                )
            ).lower()
            if q_lower not in haystack:
                continue
        filtered.append(span)

    return SessionTraceResponse(
        session_id=session_id,
        total=len(filtered),
        spans=filtered[offset : offset + limit],
    )


@router.get("/kafka", response_model=OperatorKafkaResponse)
def get_operator_kafka(resources: Resources) -> OperatorKafkaResponse:
    """Probe all 7 canonical Kafka topics, consumer group lag, Spark checkpoint lag, and DLQ preview."""
    return build_kafka_response(resources)


@router.get("/services", response_model=OperatorServicesResponse)
async def get_operator_services(resources: Resources) -> OperatorServicesResponse:
    """Return status, model versions, queue depth, recent errors, and non-secret config for 7 services."""
    now = datetime.now(UTC)
    cutoff = now - timedelta(minutes=60)
    dep_checks = await probe_dependencies(resources)
    s = resources.settings
    deployment_mode = os.getenv("DEPLOYMENT_MODE", "served_ai")

    with resources.db_engine.connect() as conn:
        within = _within_clause(conn, "created_at")
        trace_rows = conn.execute(
            text(
                f"SELECT service_name, status, error_message, finished_at, started_at, queued_at, created_at "
                f"FROM pipeline_trace_events WHERE {within} ORDER BY id DESC"
            ),
            {"cutoff": _ts_param(conn, cutoff), "now": _ts_param(conn, now)},
        ).mappings().all()
        pending_vlm = int(
            conn.execute(
                text("SELECT COUNT(*) FROM clips WHERE cut_status = 'READY' AND vlm_status = 'PENDING'")
            ).scalar_one()
            or 0
        )
        active_sessions = int(
            conn.execute(
                text("SELECT COUNT(*) FROM sessions WHERE status IN ('RECORDING', 'STREAMING', 'FINALIZING')")
            ).scalar_one()
            or 0
        )

    by_service: dict[str, list[Mapping[str, Any]]] = {name: [] for name in _SERVICE_NAMES}
    for row in trace_rows:
        svc = str(row["service_name"])
        if svc in by_service:
            by_service[svc].append(row)

    model_service_check = dep_checks.get("model_service")
    pg_check = dep_checks.get("postgres")
    minio_check = dep_checks.get("minio")
    kafka_check = dep_checks.get("kafka")

    config_summaries: dict[str, dict[str, Any]] = {
        "api": {
            "api_port": s.api_port,
            "cors_origins": s.cors_origin_list,
            "postgres_status": pg_check.status if pg_check else "unknown",
            "minio_status": minio_check.status if minio_check else "unknown",
        },
        "collector": {
            "max_concurrent_channels": s.collector_max_concurrent_channels,
            "seg_duration_sec": s.seg_duration_sec,
            "frame_sec": s.frame_sec,
            "images_per_frame": s.images_per_frame,
        },
        "stt": {
            "stt_provider": s.stt_provider,
            "stt_language": s.stt_language,
            "hallucination_filter_enabled": s.stt_hallucination_filter_enabled,
        },
        "model-service": {
            "encoder_mode": s.encoder_mode,
            "model2_mode": s.model2_mode,
            "model_service_url": s.model_service_url,
        },
        "spark": {
            "spark_trigger_interval": s.spark_trigger_interval,
            "segment_join_timeout_sec": s.segment_join_timeout_sec,
            "seed_threshold": s.highlight_seed_threshold,
        },
        "cutter": {
            "clip_cut_mode": s.clip_cut_mode,
            "clip_min_duration_sec": s.clip_min_duration_sec,
            "clip_max_duration_sec": s.clip_max_duration_sec,
        },
        "vlm-worker": {
            "vlm_provider": s.vlm_provider,
            "vlm_model": s.vlm_model,
            "vlm_rate_limit_rpm": s.vlm_rate_limit_rpm,
        },
    }
    model_versions: dict[str, str | None] = {
        "api": "v2.0",
        "collector": None,
        "stt": s.stt_provider,
        "model-service": s.encoder_model_version,
        "spark": s.model2_model_version,
        "cutter": s.clip_cut_mode,
        "vlm-worker": s.vlm_model,
    }

    services: list[OperatorServiceStatus] = []
    for svc_name in _SERVICE_NAMES:
        rows = by_service[svc_name]
        recent_errors = [r for r in rows if r["status"] == "FAILED"]
        last_error = sanitize_error_message(recent_errors[0]["error_message"]) if recent_errors else None
        ts_list = [
            _parse_dt(r["finished_at"] or r["started_at"] or r["queued_at"] or r["created_at"])
            for r in rows
        ]
        valid_ts = [ts for ts in ts_list if ts is not None]
        last_activity = max(valid_ts) if valid_ts else None

        queue_depth = sum(1 for r in rows if r["status"] in ("QUEUED", "RUNNING", "RETRYING"))
        if svc_name == "vlm-worker":
            queue_depth = max(queue_depth, pending_vlm)
        elif svc_name == "collector":
            queue_depth = max(queue_depth, active_sessions)

        latency_ms: float | None = None
        svc_status: OperatorHealthStatus
        if svc_name == "api":
            checks = [c for c in (pg_check, minio_check, kafka_check) if c is not None]
            latency_ms = round(max((c.latency_ms for c in checks), default=0.0), 2)
            svc_status = "ok" if checks and all(c.status == "ok" for c in checks) else "degraded"
        elif svc_name == "model-service":
            if model_service_check is not None:
                latency_ms = round(model_service_check.latency_ms, 2)
                svc_status = "ok" if model_service_check.status == "ok" else "error"
            else:
                svc_status = "idle"
        else:
            if recent_errors and len(recent_errors) == len(rows):
                svc_status = "error"
            elif recent_errors:
                svc_status = "degraded"
            elif rows:
                svc_status = "ok"
            else:
                svc_status = "idle"

        services.append(
            OperatorServiceStatus(
                service_name=svc_name,
                status=svc_status,
                latency_ms=latency_ms,
                deployment_mode=deployment_mode,
                model_version=model_versions.get(svc_name),
                queue_depth=queue_depth,
                recent_error_count=len(recent_errors),
                last_error=last_error,
                last_activity_at=last_activity,
                config_summary=config_summaries.get(svc_name, {}),
            )
        )

    return OperatorServicesResponse(services=services, generated_at=now)


@router.get("/logs", response_model=OperatorLogsResponse)
def get_operator_logs(
    resources: Resources,
    level: OperatorLogLevel | None = None,
    service: str | None = None,
    session_id: UUID | None = None,
    q: str | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> OperatorLogsResponse:
    """Query unified sanitized recent pipeline events and error logs newest-first."""
    with resources.db_engine.connect() as conn:
        trace_rows = conn.execute(
            text(
                "SELECT id, session_id, entity_type, entity_id, stage, service_name, status, "
                "error_message, metadata_json, COALESCE(finished_at, started_at, queued_at, created_at) AS event_at "
                "FROM pipeline_trace_events ORDER BY id DESC LIMIT 1000"
            )
        ).mappings().all()
        failed_sessions = conn.execute(
            text(
                "SELECT id, error_message, COALESCE(completed_at, ended_at, updated_at) AS event_at "
                "FROM sessions WHERE status = 'FAILED' AND error_message IS NOT NULL "
                "ORDER BY event_at DESC LIMIT 100"
            )
        ).mappings().all()

    items: list[OperatorLogItem] = []
    for row in trace_rows:
        st = str(row["status"])
        if st == "FAILED":
            row_level: OperatorLogLevel = "error"
        elif st in ("RETRYING", "SKIPPED"):
            row_level = "warn"
        else:
            row_level = "info"
        err = sanitize_error_message(row["error_message"])
        msg = err or f"{row['stage']} {st.lower()} for {row['entity_type']} {row['entity_id']}"
        items.append(
            OperatorLogItem(
                id=f"trace-{row['id']}",
                timestamp=_parse_dt(row["event_at"]) or datetime.now(UTC),
                level=row_level,
                service=str(row["service_name"]),
                stage=str(row["stage"]),
                session_id=str(row["session_id"]),
                entity_type=str(row["entity_type"]),
                entity_id=str(row["entity_id"]),
                status=st,
                message=msg,
            )
        )

    for srow in failed_sessions:
        err = sanitize_error_message(srow["error_message"]) or "Session failed"
        items.append(
            OperatorLogItem(
                id=f"session-{srow['id']}",
                timestamp=_parse_dt(srow["event_at"]) or datetime.now(UTC),
                level="error",
                service="collector",
                stage="session",
                session_id=str(srow["id"]),
                entity_type="session",
                entity_id=str(srow["id"]),
                status="FAILED",
                message=err,
            )
        )

    items.sort(key=lambda item: item.timestamp, reverse=True)
    sid_str = str(session_id) if session_id is not None else None
    q_lower = q.strip().lower() if q and q.strip() else None

    filtered: list[OperatorLogItem] = []
    for item in items:
        if level is not None and item.level != level:
            continue
        if service is not None and item.service != service:
            continue
        if sid_str is not None and item.session_id != sid_str:
            continue
        if q_lower is not None:
            haystack = " ".join(
                filter(None, [item.service, item.stage, item.entity_id, item.message])
            ).lower()
            if q_lower not in haystack:
                continue
        filtered.append(item)

    limited = filtered[:limit]
    return OperatorLogsResponse(items=limited, total=len(filtered))


def _retry_clip_vlm(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    clip_id: str,
    session_id: UUID | None,
) -> None:
    sql = """
        SELECT cl.id AS clip_id, cl.session_id, cl.highlight_id, cl.cut_status, cl.clip_minio_uri,
               h.batch_seq, h.start_sec, h.end_sec,
               s.highlights_finalized,
               hs.seed_sec
        FROM clips cl
        JOIN highlights h ON h.id = cl.highlight_id
        JOIN sessions s ON s.id = cl.session_id
        LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
        WHERE cl.id = :clip_id
    """
    params: dict[str, Any] = {"clip_id": clip_id}
    if session_id is not None:
        sql += " AND cl.session_id = :sid"
        params["sid"] = str(session_id)

    row = conn.execute(text(sql), params).mappings().one_or_none()
    if row is None:
        raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")
    if row["cut_status"] == "FAILED" or not row["clip_minio_uri"]:
        raise ApiError(409, "RETRY_NOT_ALLOWED", "Cannot retry VLM enrichment before clip cutting succeeds.")

    session_id_str = str(row["session_id"])
    seg_rows = conn.execute(
        text(
            "SELECT frames_tar_uri, events_jsonl_uri FROM media_segments "
            "WHERE session_id = :session_id AND actual_end_sec > :start_sec AND actual_start_sec < :end_sec "
            "ORDER BY segment_index ASC"
        ),
        {"session_id": session_id_str, "start_sec": float(row["start_sec"]), "end_sec": float(row["end_sec"])},
    ).mappings().all()

    now = datetime.now(UTC)
    conn.execute(
        text("UPDATE clips SET vlm_status = 'PENDING', vlm_error = NULL, updated_at = :now WHERE id = :clip_id"),
        {"clip_id": str(row["clip_id"]), "now": _ts_param(conn, now)},
    )
    record_trace_event(
        conn,
        session_id=session_id_str,
        entity_type="clip",
        entity_id=str(row["clip_id"]),
        stage="vlm_enrich",
        service_name="api",
        status="RETRYING",
        queued_at=now,
        started_at=now,
        finished_at=now,
        metadata_json={"target_type": "clip_vlm", "highlight_id": str(row["highlight_id"])},
    )
    event = ClipCutEvent(
        session_id=session_id_str,
        clip_id=str(row["clip_id"]),
        highlight_id=str(row["highlight_id"]),
        batch_seq=int(row["batch_seq"] or 0),
        is_final_batch=bool(row["highlights_finalized"]),
        start_sec=float(row["start_sec"]),
        end_sec=float(row["end_sec"]),
        seed_sec=(
            float(row["seed_sec"])
            if row["seed_sec"] is not None
            else (float(row["start_sec"]) + float(row["end_sec"])) / 2.0
        ),
        clip_minio_uri=str(row["clip_minio_uri"]),
        features_uri=build_s3_uri(resources.settings.minio_bucket, features_prefix(session_id_str)),
        frames_tar_uris=[str(seg["frames_tar_uri"]) for seg in seg_rows],
        events_jsonl_uris=[str(seg["events_jsonl_uri"]) for seg in seg_rows],
    )
    try:
        publish_event(
            producer,
            resources.settings.kafka_topic_clips_cut,
            clip_cut_key(str(row["clip_id"])),
            event,
            flush=True,
        )
    except Exception as exc:
        raise ApiError(503, "KAFKA_UNAVAILABLE", "Could not publish clip VLM retry event.") from exc


def _retry_clip_cut(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    highlight_id: str,
    session_id: UUID | None,
) -> None:
    sql = """
        SELECT h.id AS highlight_id, h.session_id, h.batch_seq, h.source_seed_id,
               h.start_sec, h.end_sec, h.confidence, h.expansion_mode, h.head_version,
               s.highlights_finalized, s.duration_sec,
               hs.run_start_frame, hs.seed_sec
        FROM highlights h
        JOIN sessions s ON s.id = h.session_id
        LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id
        WHERE h.id = :hid
    """
    params: dict[str, Any] = {"hid": highlight_id}
    if session_id is not None:
        sql += " AND h.session_id = :sid"
        params["sid"] = str(session_id)

    row = conn.execute(text(sql), params).mappings().one_or_none()
    if row is None:
        raise ApiError(404, "HIGHLIGHT_NOT_FOUND", "The highlight does not exist.")

    session_id_str = str(row["session_id"])
    seg_rows = conn.execute(
        text(
            "SELECT segment_index, actual_start_sec, actual_end_sec, video_ts_uri, frames_tar_uri "
            "FROM media_segments "
            "WHERE session_id = :session_id AND actual_end_sec > :start_sec AND actual_start_sec < :end_sec "
            "ORDER BY segment_index ASC"
        ),
        {"session_id": session_id_str, "start_sec": float(row["start_sec"]), "end_sec": float(row["end_sec"])},
    ).mappings().all()
    if not seg_rows or any(not seg["video_ts_uri"] or not seg["frames_tar_uri"] for seg in seg_rows):
        raise ApiError(409, "RETRY_NOT_ALLOWED", "Highlight has no recoverable covering media segments.")

    now = datetime.now(UTC)
    run_start_sec = (
        float(row["run_start_frame"]) * resources.settings.frame_sec
        if row["run_start_frame"] is not None
        else float(row["start_sec"])
    )
    seed_sec = (
        float(row["seed_sec"])
        if row["seed_sec"] is not None
        else (float(row["start_sec"]) + float(row["end_sec"])) / 2.0
    )
    source_seed_id = str(row["source_seed_id"] or row["highlight_id"])
    record_trace_event(
        conn,
        session_id=session_id_str,
        entity_type="seed",
        entity_id=source_seed_id,
        stage="clip_cut",
        service_name="api",
        status="RETRYING",
        queued_at=now,
        started_at=now,
        finished_at=now,
        metadata_json={"target_type": "clip_cut", "highlight_id": str(row["highlight_id"])},
    )
    event = HighlightsReadyEvent(
        session_id=session_id_str,
        batch_seq=int(row["batch_seq"] or 0),
        is_final_batch=bool(row["highlights_finalized"]),
        finalized_until_sec=float(row["duration_sec"] or row["end_sec"]),
        total_highlights_emitted=1,
        highlights=[
            HighlightItem(
                highlight_id=str(row["highlight_id"]),
                source_seed_id=source_seed_id,
                run_start_sec=run_start_sec,
                seed_sec=seed_sec,
                start_sec=float(row["start_sec"]),
                end_sec=float(row["end_sec"]),
                confidence=float(row["confidence"]),
                expansion_mode=row["expansion_mode"],
                head_version=str(row["head_version"]),
                segments=[
                    HighlightSegmentRef(
                        segment_index=int(seg["segment_index"]),
                        actual_start_sec=float(seg["actual_start_sec"]),
                        actual_end_sec=float(seg["actual_end_sec"]),
                        video_ts_uri=str(seg["video_ts_uri"]),
                        frames_tar_uri=str(seg["frames_tar_uri"]),
                    )
                    for seg in seg_rows
                ],
            )
        ],
    )
    try:
        publish_event(
            producer,
            resources.settings.kafka_topic_highlights_ready,
            highlights_ready_key(session_id_str),
            event,
            flush=True,
        )
    except Exception as exc:
        raise ApiError(503, "KAFKA_UNAVAILABLE", "Could not publish clip cut retry event.") from exc


def _retry_segment_stage(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    target_id: str,
    session_id: UUID | None,
) -> None:
    sql = """
        SELECT ms.id, ms.session_id, ms.segment_index, ms.actual_start_sec, ms.actual_end_sec,
               ms.audio_overlap_sec, ms.is_final_segment, ms.video_ts_uri, ms.audio_flac_uri,
               ms.frames_tar_uri, ms.events_jsonl_uri,
               s.source_mode, s.ws_status
        FROM media_segments ms
        JOIN sessions s ON s.id = ms.session_id
        WHERE ms.id = :target_id
    """
    params: dict[str, Any] = {"target_id": target_id}
    if session_id is not None:
        sql += " AND ms.session_id = :sid"
        params["sid"] = str(session_id)

    row = conn.execute(text(sql), params).mappings().one_or_none()
    if row is None and session_id is not None and target_id.isdigit():
        row = conn.execute(
            text(
                "SELECT ms.id, ms.session_id, ms.segment_index, ms.actual_start_sec, ms.actual_end_sec, "
                "ms.audio_overlap_sec, ms.is_final_segment, ms.video_ts_uri, ms.audio_flac_uri, "
                "ms.frames_tar_uri, ms.events_jsonl_uri, s.source_mode, s.ws_status "
                "FROM media_segments ms JOIN sessions s ON s.id = ms.session_id "
                "WHERE ms.session_id = :sid AND ms.segment_index = :seg_idx"
            ),
            {"sid": str(session_id), "seg_idx": int(target_id)},
        ).mappings().one_or_none()

    if row is None:
        raise ApiError(404, "SEGMENT_NOT_FOUND", "The media segment does not exist.")

    required_uris = (
        row["video_ts_uri"],
        row["audio_flac_uri"],
        row["frames_tar_uri"],
        row["events_jsonl_uri"],
    )
    if any(not isinstance(uri, str) or not uri.strip() for uri in required_uris):
        raise ApiError(409, "RETRY_NOT_ALLOWED", "Segment is missing claim-check media URIs for replay.")

    session_id_str = str(row["session_id"])
    seg_idx = int(row["segment_index"])
    actual_start = float(row["actual_start_sec"])
    actual_end = float(row["actual_end_sec"])
    overlap = float(row["audio_overlap_sec"] or 0.0)
    audio_start = max(0.0, actual_start - overlap)

    frame_rows = conn.execute(
        text(
            "SELECT frame_index, frame_entry, has_chat, comments_count, sales_keywords_count, "
            "likes_count, gift_diamonds, shares_count, follows_count, joins_count, "
            "viewer_count, shopping_events_count "
            "FROM timeline_frames_5s "
            "WHERE session_id = :sid AND segment_index = :seg_idx ORDER BY frame_index ASC"
        ),
        {"sid": session_id_str, "seg_idx": seg_idx},
    ).mappings().all()

    if frame_rows:
        frames_5s = [
            Frame5sSummary(
                frame_index=int(fr["frame_index"]),
                frame_entry=str(fr["frame_entry"]),
                has_chat=bool(fr["has_chat"]),
                comments_count=int(fr["comments_count"] or 0),
                sales_keywords_count=int(fr["sales_keywords_count"] or 0),
                likes_count=int(fr["likes_count"] or 0),
                gift_diamonds=int(fr["gift_diamonds"] or 0),
                shares_count=int(fr["shares_count"] or 0),
                follows_count=int(fr["follows_count"] or 0),
                joins_count=int(fr["joins_count"] or 0),
                viewer_count=int(fr["viewer_count"] or 0),
                shopping_events_count=int(fr["shopping_events_count"] or 0),
            )
            for fr in frame_rows
        ]
    else:
        step = resources.settings.frame_sec
        first_frame = int(actual_start // step)
        frame_count = max(1, math.ceil((actual_end - actual_start) / step))
        frames_5s = [
            Frame5sSummary(
                frame_index=first_frame + offset,
                frame_entry=frame_entry_name(first_frame + offset),
                has_chat=str(row["ws_status"]) != "DEGRADED",
            )
            for offset in range(frame_count)
        ]

    now = datetime.now(UTC)
    record_trace_event(
        conn,
        session_id=session_id_str,
        entity_type="segment",
        entity_id=str(seg_idx),
        stage="stt_api",
        service_name="api",
        status="RETRYING",
        queued_at=now,
        started_at=now,
        finished_at=now,
        metadata_json={"target_type": "segment_stage", "segment_id": str(row["id"]), "segment_index": seg_idx},
    )
    event = MediaSegmentEvent(
        session_id=session_id_str,
        source_mode=row["source_mode"],
        ws_status=row["ws_status"],
        segment_index=seg_idx,
        is_final_segment=bool(row["is_final_segment"]),
        actual_start_sec=actual_start,
        actual_end_sec=actual_end,
        audio_start_sec=audio_start,
        audio_end_sec=actual_end,
        audio_overlap_sec=overlap,
        sample_rate_hz=resources.settings.audio_sample_rate_hz,
        video_ts_uri=str(row["video_ts_uri"]),
        audio_flac_uri=str(row["audio_flac_uri"]),
        frames_tar_uri=str(row["frames_tar_uri"]),
        events_jsonl_uri=str(row["events_jsonl_uri"]),
        frames_5s=frames_5s,
    )
    try:
        publish_event(
            producer,
            resources.settings.kafka_topic_media_segments,
            media_segment_key(session_id_str, seg_idx, resources.settings.kafka_segment_partitions),
            event,
            flush=True,
        )
    except Exception as exc:
        raise ApiError(503, "KAFKA_UNAVAILABLE", "Could not publish segment stage retry event.") from exc


def _retry_dlq_item(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    target_id: str,
    session_id: UUID | None,
) -> None:
    if not target_id.isdigit():
        raise ApiError(409, "RETRY_NOT_ALLOWED", "DLQ item identifier cannot be safely retried.")
    trace_row = conn.execute(
        text(
            "SELECT id, session_id, entity_type, entity_id, stage "
            "FROM pipeline_trace_events WHERE id = :tid"
        ),
        {"tid": int(target_id)},
    ).mappings().one_or_none()
    if trace_row is None:
        raise ApiError(409, "RETRY_NOT_ALLOWED", "Referenced DLQ trace item does not exist.")
    if session_id is not None and str(trace_row["session_id"]) != str(session_id):
        raise ApiError(409, "RETRY_NOT_ALLOWED", "DLQ item does not belong to the specified session.")

    resolved_sid = UUID(str(trace_row["session_id"]))
    entity_type = str(trace_row["entity_type"])
    entity_id = str(trace_row["entity_id"])
    stage = str(trace_row["stage"])

    if entity_type == "clip" or stage in ("vlm_enrich", "clip_cut"):
        clip_row = conn.execute(
            text("SELECT id, highlight_id, cut_status FROM clips WHERE id = :eid"),
            {"eid": entity_id},
        ).mappings().one_or_none()
        if clip_row is not None and clip_row["cut_status"] == "READY":
            _retry_clip_vlm(conn, resources, producer, str(clip_row["id"]), resolved_sid)
            return
        if clip_row is not None:
            _retry_clip_cut(conn, resources, producer, str(clip_row["highlight_id"]), resolved_sid)
            return
    elif entity_type == "segment" or stage in ("collect_segment", "stt_api", "feature_encode"):
        _retry_segment_stage(conn, resources, producer, entity_id, resolved_sid)
        return

    raise ApiError(409, "RETRY_NOT_ALLOWED", "This DLQ item does not map to a recoverable clip or segment.")


@router.post("/retry", status_code=202, response_model=OperatorRetryResponse)
def post_operator_retry(
    payload: OperatorRetryRequest,
    resources: Resources,
) -> OperatorRetryResponse:
    """Execute a safe, targeted replay without restarting pipeline containers."""
    producer = resources.kafka_producer
    has_producer = producer is not None and callable(getattr(producer, "produce", None))
    if not has_producer:
        raise ApiError(503, "KAFKA_UNAVAILABLE", "Kafka producer is unavailable.")

    with resources.db_engine.begin() as conn:
        if payload.target_type == "clip_vlm":
            _retry_clip_vlm(conn, resources, producer, payload.target_id, payload.session_id)
        elif payload.target_type == "clip_cut":
            _retry_clip_cut(conn, resources, producer, payload.target_id, payload.session_id)
        elif payload.target_type == "segment_stage":
            _retry_segment_stage(conn, resources, producer, payload.target_id, payload.session_id)
        elif payload.target_type == "dlq_item":
            _retry_dlq_item(conn, resources, producer, payload.target_id, payload.session_id)

    return OperatorRetryResponse(
        accepted=True,
        target_type=payload.target_type,
        target_id=payload.target_id,
        retry_queued_at=datetime.now(UTC),
    )


@router.get("/stream")
async def stream_operator(
    resources: Resources,
    last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
) -> StreamingResponse:
    """Stream live operator trace events, alerts, dataflow snapshots, and Kafka lag via SSE."""
    return StreamingResponse(
        stream_operator_events(resources, last_event_id=last_event_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
