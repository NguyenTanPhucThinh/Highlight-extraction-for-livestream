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
from serving.api.routes.clips import requeue_clip_vlm
from serving.api.routes.health import probe_dependencies
from serving.api.routes.library import _escape_like
from serving.api.schemas import (
    DataflowEdge,
    DataflowNode,
    DlqPreviewItem,
    DurationPercentiles,
    HighlightLineageResponse,
    HighlightLineageStep,
    HighlightLineageSummary,
    KafkaConsumerGroupInfo,
    KafkaPartitionInfo,
    KafkaTopicInfo,
    LineageStepStatusLiteral,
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
    SessionTraceHighlightSummary,
    SessionTraceResponse,
    SessionTraceStageSummary,
    SessionTraceSummaryResponse,
    SparkCheckpointLagInfo,
    TraceEntityTypeLiteral,
    TraceSpanItem,
)
from serving.common.db import SPARK_CHECKPOINT_LAG_SETTING_KEY, read_system_setting
from serving.common.events import (
    Frame5sSummary,
    HighlightItem,
    HighlightSegmentRef,
    HighlightsReadyEvent,
    MediaSegmentEvent,
    highlights_ready_key,
    media_segment_key,
)
from serving.common.kafka import ALL_TOPICS, deployed_consumer_groups, publish_event
from serving.common.storage import frame_entry_name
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

_CANONICAL_TRACE_STAGES: tuple[tuple[int, str, str, str, TraceEntityTypeLiteral, bool], ...] = (
    (1, "collect_segment", "Capture Segments", "collector", "segment", True),
    (2, "stt_api", "Speech-to-Text", "stt", "segment", True),
    (3, "feature_encode", "Feature Encoding", "model-service", "segment", True),
    (4, "model2_predict", "Model2 Seed Detection", "spark", "seed", False),
    (5, "expand_clip", "Clip Expansion", "spark", "seed", False),
    (6, "clip_cut", "Zero-Edit Clip Cut", "cutter", "clip", False),
    (7, "vlm_enrich", "Async VLM Enrichment", "vlm-worker", "clip", False),
)

_STEP_STATUS_PRECEDENCE: tuple[LineageStepStatusLiteral, ...] = (
    "FAILED",
    "RETRYING",
    "RUNNING",
    "PENDING",
    "SUCCEEDED",
    "SKIPPED",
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
        source_topic = str(spark_lag.get("source_topic") or resources.settings.kafka_topic_frames_ready)
        committed = {str(k): int(v) for k, v in (spark_lag.get("committed_offsets") or {}).items()}
        stored_per_part = {str(k): int(v) for k, v in (spark_lag.get("per_partition_lag") or {}).items()}
        stored_estimated_lag = (
            int(spark_lag["estimated_lag"]) if spark_lag.get("estimated_lag") is not None else None
        )
        merged_per_part = dict(stored_per_part)
        if topology.get("probe_status") == "ok":
            source_info = next((t for t in topic_models if t.topic == source_topic), None)
            if source_info is not None:
                for part in source_info.partitions:
                    part_str = str(part.partition)
                    live_part_lag = max(0, part.high_offset - committed.get(part_str, 0))
                    merged_per_part[part_str] = max(stored_per_part.get(part_str, 0), live_part_lag)
        if stored_estimated_lag is not None:
            effective_estimated_lag: int | None = max(stored_estimated_lag, sum(merged_per_part.values()))
        elif committed:
            effective_estimated_lag = sum(merged_per_part.values())
        else:
            effective_estimated_lag = None
        spark_model = SparkCheckpointLagInfo(
            source_topic=source_topic,
            latest_batch_id=(
                int(spark_lag["latest_batch_id"]) if spark_lag.get("latest_batch_id") is not None else None
            ),
            committed_offsets=committed,
            estimated_lag=effective_estimated_lag,
            per_partition_lag=merged_per_part,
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


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _extract_int_list(raw: Any) -> list[int]:
    if not isinstance(raw, list | tuple | set):
        return []
    result: list[int] = []
    for item in raw:
        parsed = _safe_int(item)
        if parsed is not None:
            result.append(parsed)
    return result


def _load_session_trace_spans(conn: Connection, session_id: UUID) -> list[TraceSpanItem]:
    rows = conn.execute(
        text(
            "SELECT id, session_id, entity_type, entity_id, stage, service_name, worker_id, "
            "status, queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
            "metadata_json, error_message "
            "FROM pipeline_trace_events "
            "WHERE session_id = :sid "
            "ORDER BY COALESCE(started_at, queued_at, created_at) ASC, id ASC"
        ),
        {"sid": str(session_id)},
    ).mappings().all()

    spans: list[TraceSpanItem] = []
    for row in rows:
        w_ms = int(row["wait_ms"]) if row["wait_ms"] is not None else None
        p_ms = int(row["processing_ms"]) if row["processing_ms"] is not None else None
        total_ms = (w_ms or 0) + (p_ms or 0)
        meta = sanitize_trace_metadata(_parse_json_dict(row["metadata_json"]))
        spans.append(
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
    return spans


def _segment_model2_matches_highlight(
    span: TraceSpanItem,
    *,
    covered_seg_tokens: set[str],
    covered_seg_index_set: set[int],
    seed_frame: int | None,
) -> bool:
    if span.entity_id in covered_seg_tokens:
        return True
    meta = span.metadata_json
    if any(idx in covered_seg_index_set for idx in _extract_int_list(meta.get("segment_indices"))):
        return True
    if seed_frame is not None:
        start_frame = _safe_int(meta.get("start_frame"))
        end_frame = _safe_int(meta.get("end_frame"))
        if start_frame is not None and end_frame is not None and start_frame <= seed_frame <= end_frame:
            return True
    return False


def _aggregate_step_status(matched: list[TraceSpanItem]) -> LineageStepStatusLiteral:
    if not matched:
        return "MISSING"
    latest_by_entity: dict[tuple[str, str], LineageStepStatusLiteral] = {}
    for span in matched:
        mapped: LineageStepStatusLiteral = "PENDING" if span.status == "QUEUED" else span.status
        latest_by_entity[(span.entity_type, span.entity_id)] = mapped
    statuses = set(latest_by_entity.values())
    for candidate in _STEP_STATUS_PRECEDENCE:
        if candidate in statuses:
            return candidate
    return "MISSING"


def _step_business_context(
    stage: str,
    *,
    total_spans: int,
    succeeded_count: int,
    covered_segment_count: int,
    highlight: Mapping[str, Any],
    duration_sec: float,
) -> str:
    if total_spans == 0:
        empty_messages = {
            "collect_segment": "No segment capture trace spans recorded for covered window.",
            "stt_api": "No speech-to-text trace spans recorded for covered segments.",
            "feature_encode": "No feature encoding trace spans recorded for covered segments.",
            "model2_predict": "No Model2 seed detection trace spans recorded.",
            "expand_clip": "No clip expansion trace spans recorded.",
            "clip_cut": "No zero-edit clip cut trace spans recorded.",
            "vlm_enrich": "No async VLM enrichment trace spans recorded.",
        }
        return empty_messages.get(stage, "No trace spans recorded.")

    if stage == "collect_segment":
        return (
            f"Captured {covered_segment_count} covered segment(s) across "
            f"{duration_sec:.1f}s highlight window ({succeeded_count}/{total_spans} succeeded)."
        )
    if stage == "stt_api":
        return f"Transcribed {succeeded_count}/{total_spans} segment speech span(s)."
    if stage == "feature_encode":
        return f"Encoded multimodal features for {succeeded_count}/{total_spans} segment span(s)."
    if stage == "model2_predict":
        seed_frame = _safe_int(highlight.get("seed_frame"))
        conf = float(highlight["confidence"])
        if seed_frame is not None:
            return f"Scored window around seed frame {seed_frame} (confidence {conf:.2f})."
        return f"Scored highlight window with Model2 (confidence {conf:.2f})."
    if stage == "expand_clip":
        return (
            f"Expanded boundaries [{float(highlight['start_sec']):.1f}s, "
            f"{float(highlight['end_sec']):.1f}s] via {highlight['expansion_mode']} "
            f"({highlight['head_version']})."
        )
    if stage == "clip_cut":
        cut_status = str(highlight.get("cut_status") or "PENDING")
        return f"Zero-edit clip cut status: {cut_status} ({duration_sec:.1f}s)."
    if stage == "vlm_enrich":
        vlm_status = str(highlight.get("vlm_status") or "PENDING")
        product_name = highlight.get("product_name")
        if product_name:
            return f"Async VLM ({vlm_status}): product '{product_name}'."
        return f"Async VLM enrichment status: {vlm_status}."
    return f"Recorded {total_spans} span(s)."


def _match_stage_spans_for_highlight(
    stage: str,
    stage_spans: list[TraceSpanItem],
    *,
    highlight_id_str: str,
    seed_id_str: str | None,
    clip_id_str: str | None,
    seed_frame: int | None,
    covered_seg_tokens: set[str],
    covered_seg_index_set: set[int],
) -> list[TraceSpanItem]:
    if stage in ("collect_segment", "stt_api", "feature_encode"):
        return [
            s
            for s in stage_spans
            if s.entity_type == "segment" and s.entity_id in covered_seg_tokens
        ]
    if stage in ("model2_predict", "expand_clip"):
        seed_entity_ids = {highlight_id_str}
        if seed_id_str is not None:
            seed_entity_ids.add(seed_id_str)
        matched = [
            s
            for s in stage_spans
            if (
                (s.entity_type == "seed" and s.entity_id in seed_entity_ids)
                or str(s.metadata_json.get("highlight_id") or "") == highlight_id_str
                or (seed_id_str is not None and str(s.metadata_json.get("seed_id") or "") == seed_id_str)
            )
        ]
        if stage == "model2_predict" and not matched:
            matched = [
                s
                for s in stage_spans
                if s.entity_type == "segment"
                and _segment_model2_matches_highlight(
                    s,
                    covered_seg_tokens=covered_seg_tokens,
                    covered_seg_index_set=covered_seg_index_set,
                    seed_frame=seed_frame,
                )
            ]
        return matched
    if stage == "clip_cut":
        return [
            s
            for s in stage_spans
            if (
                (clip_id_str is not None and s.entity_type == "clip" and s.entity_id == clip_id_str)
                or str(s.metadata_json.get("highlight_id") or "") == highlight_id_str
            )
        ]
    if stage == "vlm_enrich":
        if clip_id_str is None:
            return []
        return [s for s in stage_spans if s.entity_type == "clip" and s.entity_id == clip_id_str]
    return []


def _build_highlight_lineage_steps(
    highlight: Mapping[str, Any],
    covered_segments: list[Mapping[str, Any]],
    spans_by_stage: dict[str, list[TraceSpanItem]],
    *,
    segment_offset: int = 0,
    segment_limit: int = 10,
) -> list[HighlightLineageStep]:
    highlight_id_str = str(highlight["highlight_id"])
    seed_id_str = str(highlight["source_seed_id"]) if highlight["source_seed_id"] is not None else None
    clip_id_str = str(highlight["clip_id"]) if highlight["clip_id"] is not None else None
    seed_frame = _safe_int(highlight.get("seed_frame"))
    covered_seg_index_set = {int(seg["segment_index"]) for seg in covered_segments}
    covered_seg_tokens = {str(seg["segment_index"]) for seg in covered_segments} | {
        str(seg["id"]) for seg in covered_segments
    }
    duration_sec = (
        float(highlight["duration_sec"])
        if highlight.get("duration_sec") is not None
        else round(max(0.0, float(highlight["end_sec"]) - float(highlight["start_sec"])), 3)
    )

    steps: list[HighlightLineageStep] = []
    for step_number, stage, label, service_name, entity_type, is_grouped in _CANONICAL_TRACE_STAGES:
        matched = _match_stage_spans_for_highlight(
            stage,
            spans_by_stage.get(stage, []),
            highlight_id_str=highlight_id_str,
            seed_id_str=seed_id_str,
            clip_id_str=clip_id_str,
            seed_frame=seed_frame,
            covered_seg_tokens=covered_seg_tokens,
            covered_seg_index_set=covered_seg_index_set,
        )
        status = _aggregate_step_status(matched)
        total_spans = len(matched)
        succeeded_count = sum(1 for s in matched if s.status == "SUCCEEDED")
        failed_count = sum(1 for s in matched if s.status == "FAILED")
        retrying_count = sum(1 for s in matched if s.status == "RETRYING")
        skipped_count = sum(1 for s in matched if s.status == "SKIPPED")
        total_wait_ms = sum(s.wait_ms or 0 for s in matched)
        total_processing_ms = sum(s.processing_ms or 0 for s in matched)
        proc_pct = _duration_percentiles([s.processing_ms for s in matched if s.processing_ms is not None])

        started_candidates = [ts for s in matched if (ts := (s.started_at or s.queued_at)) is not None]
        finished_candidates = [
            ts for s in matched if (ts := (s.finished_at or s.started_at or s.queued_at)) is not None
        ]
        started_at = min(started_candidates) if started_candidates else None
        finished_at = max(finished_candidates) if finished_candidates else None
        worker_ids = sorted({s.worker_id for s in matched if s.worker_id})

        error_message: str | None = None
        if status in ("FAILED", "RETRYING"):
            err_candidates = [
                s.error_message for s in matched if s.status in ("FAILED", "RETRYING") and s.error_message
            ]
            if err_candidates:
                error_message = err_candidates[-1]

        if is_grouped:
            paged_spans = matched[segment_offset : segment_offset + segment_limit]
            has_more_spans = (segment_offset + len(paged_spans)) < total_spans
        else:
            paged_spans = matched
            has_more_spans = False

        steps.append(
            HighlightLineageStep(
                step_number=step_number,
                stage=stage,
                label=label,
                service_name=service_name,
                entity_type=entity_type,
                is_grouped=is_grouped,
                status=status,
                total_spans=total_spans,
                succeeded_count=succeeded_count,
                failed_count=failed_count,
                retrying_count=retrying_count,
                skipped_count=skipped_count,
                total_wait_ms=total_wait_ms,
                total_processing_ms=total_processing_ms,
                avg_processing_ms=proc_pct.avg,
                p95_processing_ms=proc_pct.p95,
                started_at=started_at,
                finished_at=finished_at,
                worker_ids=worker_ids,
                business_context=_step_business_context(
                    stage,
                    total_spans=total_spans,
                    succeeded_count=succeeded_count,
                    covered_segment_count=len(covered_segments),
                    highlight=highlight,
                    duration_sec=duration_sec,
                ),
                error_message=error_message,
                spans=paged_spans,
                has_more_spans=has_more_spans,
            )
        )
    return steps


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
    limit: Annotated[int, Query(ge=1, le=500)] = 30,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> SessionTraceResponse:
    """Return filtered real waterfall trace spans for a session without fabricating spans."""
    sid_str = str(session_id)
    with resources.db_engine.connect() as conn:
        exists = conn.execute(text("SELECT 1 FROM sessions WHERE id = :sid"), {"sid": sid_str}).scalar_one_or_none()
        if exists is None:
            raise ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")

        all_spans = _load_session_trace_spans(conn, session_id)

    has_trace_data = len(all_spans) > 0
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

    paged_spans = filtered[offset : offset + limit]
    total = len(filtered)
    return SessionTraceResponse(
        session_id=session_id,
        has_trace_data=has_trace_data,
        total=total,
        spans=paged_spans,
        has_more=(offset + len(paged_spans)) < total,
        limit=limit,
        offset=offset,
    )


@router.get("/sessions/{session_id}/trace/summary", response_model=SessionTraceSummaryResponse)
def get_session_trace_summary(
    session_id: UUID,
    resources: Resources,
) -> SessionTraceSummaryResponse:
    """Return Level-1 7-stage funnel summary and per-highlight lineage rollups for a session."""
    sid_str = str(session_id)
    with resources.db_engine.connect() as conn:
        exists = conn.execute(text("SELECT 1 FROM sessions WHERE id = :sid"), {"sid": sid_str}).scalar_one_or_none()
        if exists is None:
            raise ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")

        all_spans = _load_session_trace_spans(conn, session_id)
        segments = conn.execute(
            text(
                "SELECT id, segment_index, actual_start_sec, actual_end_sec "
                "FROM media_segments WHERE session_id = :sid ORDER BY segment_index ASC"
            ),
            {"sid": sid_str},
        ).mappings().all()
        hl_rows = conn.execute(
            text(
                "SELECT h.id AS highlight_id, h.source_seed_id, h.start_sec, h.end_sec, "
                "h.confidence, h.expansion_mode, h.head_version, "
                "ROW_NUMBER() OVER ("
                "PARTITION BY h.session_id ORDER BY h.confidence DESC, h.start_sec ASC, h.id ASC"
                ") AS rank, "
                "hs.seed_frame, hs.seed_sec, "
                "cl.id AS clip_id, cl.cut_status, cl.vlm_status, cl.duration_sec, "
                "cl.product_name, cl.price_text, cl.promo_text "
                "FROM highlights h "
                "LEFT JOIN highlight_seeds hs ON hs.id = h.source_seed_id "
                "LEFT JOIN clips cl ON cl.highlight_id = h.id "
                "WHERE h.session_id = :sid "
                "ORDER BY rank ASC"
            ),
            {"sid": sid_str},
        ).mappings().all()

    spans_by_stage: dict[str, list[TraceSpanItem]] = {}
    for span in all_spans:
        spans_by_stage.setdefault(span.stage, []).append(span)

    stages: list[SessionTraceStageSummary] = []
    for _step_num, stage, label, service_name, _entity_type, _is_grouped in _CANONICAL_TRACE_STAGES:
        stage_spans = spans_by_stage.get(stage, [])
        proc_pct = _duration_percentiles([s.processing_ms for s in stage_spans if s.processing_ms is not None])
        wait_pct = _duration_percentiles([s.wait_ms for s in stage_spans if s.wait_ms is not None])
        stages.append(
            SessionTraceStageSummary(
                stage=stage,
                label=label,
                service_name=service_name,
                total_count=len(stage_spans),
                succeeded_count=sum(1 for s in stage_spans if s.status == "SUCCEEDED"),
                failed_count=sum(1 for s in stage_spans if s.status == "FAILED"),
                retrying_count=sum(1 for s in stage_spans if s.status == "RETRYING"),
                skipped_count=sum(1 for s in stage_spans if s.status == "SKIPPED"),
                p50_ms=proc_pct.p50,
                p95_ms=proc_pct.p95,
                avg_ms=proc_pct.avg,
                avg_wait_ms=wait_pct.avg,
            )
        )

    highlights: list[SessionTraceHighlightSummary] = []
    for row in hl_rows:
        start_sec = float(row["start_sec"])
        end_sec = float(row["end_sec"])
        covered = [
            seg
            for seg in segments
            if float(seg["actual_end_sec"]) > start_sec and float(seg["actual_start_sec"]) < end_sec
        ]
        steps = _build_highlight_lineage_steps(row, covered, spans_by_stage)
        duration_sec = (
            float(row["duration_sec"])
            if row["duration_sec"] is not None
            else round(max(0.0, end_sec - start_sec), 3)
        )
        highlights.append(
            SessionTraceHighlightSummary(
                highlight_id=UUID(str(row["highlight_id"])),
                clip_id=UUID(str(row["clip_id"])) if row["clip_id"] is not None else None,
                source_seed_id=UUID(str(row["source_seed_id"])) if row["source_seed_id"] is not None else None,
                rank=int(row["rank"]),
                start_sec=start_sec,
                end_sec=end_sec,
                duration_sec=duration_sec,
                confidence=float(row["confidence"]),
                expansion_mode=row["expansion_mode"],
                cut_status=row["cut_status"],
                vlm_status=row["vlm_status"],
                product_name=row["product_name"],
                price_text=row["price_text"],
                promo_text=row["promo_text"],
                covered_segment_count=len(covered),
                has_trace_data=any(step.total_spans > 0 for step in steps),
                failed_stage_count=sum(1 for step in steps if step.status == "FAILED"),
                total_processing_ms=sum(step.total_processing_ms for step in steps),
            )
        )

    total_spans = len(all_spans)
    return SessionTraceSummaryResponse(
        session_id=session_id,
        has_trace_data=total_spans > 0,
        total_spans=total_spans,
        stages=stages,
        highlights=highlights,
    )


@router.get("/sessions/{session_id}/highlights/{clip_id}/lineage", response_model=HighlightLineageResponse)
def get_highlight_lineage(
    session_id: UUID,
    clip_id: UUID,
    resources: Resources,
    segment_offset: Annotated[int, Query(ge=0)] = 0,
    segment_limit: Annotated[int, Query(ge=1, le=200)] = 10,
) -> HighlightLineageResponse:
    """Return Level-2 causal 7-step lineage drill-down for one clip within a session."""
    sid_str = str(session_id)
    cid_str = str(clip_id)
    with resources.db_engine.connect() as conn:
        exists = conn.execute(text("SELECT 1 FROM sessions WHERE id = :sid"), {"sid": sid_str}).scalar_one_or_none()
        if exists is None:
            raise ApiError(404, "SESSION_NOT_FOUND", "The session does not exist.")

        row = conn.execute(
            text(
                "WITH ranked_highlights AS ("
                "    SELECT h.id AS highlight_id, h.session_id, h.source_seed_id, h.start_sec, h.end_sec, "
                "           h.confidence, h.expansion_mode, h.head_version, "
                "           ROW_NUMBER() OVER ("
                "               PARTITION BY h.session_id ORDER BY h.confidence DESC, h.start_sec ASC, h.id ASC"
                "           ) AS rank "
                "    FROM highlights h "
                "    WHERE h.session_id = :sid"
                ") "
                "SELECT rh.highlight_id, rh.session_id, rh.source_seed_id, rh.start_sec, rh.end_sec, "
                "       rh.confidence, rh.expansion_mode, rh.head_version, rh.rank, "
                "       hs.seed_frame, hs.seed_sec, "
                "       cl.id AS clip_id, cl.cut_status, cl.vlm_status, cl.duration_sec, "
                "       cl.product_name, cl.price_text, cl.promo_text "
                "FROM clips cl "
                "JOIN ranked_highlights rh ON rh.highlight_id = cl.highlight_id "
                "LEFT JOIN highlight_seeds hs ON hs.id = rh.source_seed_id "
                "WHERE cl.id = :cid AND cl.session_id = :sid"
            ),
            {"sid": sid_str, "cid": cid_str},
        ).mappings().one_or_none()
        if row is None:
            raise ApiError(404, "CLIP_NOT_FOUND", "The clip does not exist.")

        start_sec = float(row["start_sec"])
        end_sec = float(row["end_sec"])
        covered = conn.execute(
            text(
                "SELECT id, segment_index, actual_start_sec, actual_end_sec "
                "FROM media_segments "
                "WHERE session_id = :sid AND actual_end_sec > :start_sec AND actual_start_sec < :end_sec "
                "ORDER BY segment_index ASC"
            ),
            {"sid": sid_str, "start_sec": start_sec, "end_sec": end_sec},
        ).mappings().all()

        all_spans = _load_session_trace_spans(conn, session_id)

    spans_by_stage: dict[str, list[TraceSpanItem]] = {}
    for span in all_spans:
        spans_by_stage.setdefault(span.stage, []).append(span)

    steps = _build_highlight_lineage_steps(
        row,
        covered,
        spans_by_stage,
        segment_offset=segment_offset,
        segment_limit=segment_limit,
    )
    has_trace_data = any(step.total_spans > 0 for step in steps)
    duration_sec = (
        float(row["duration_sec"])
        if row["duration_sec"] is not None
        else round(max(0.0, end_sec - start_sec), 3)
    )
    summary = HighlightLineageSummary(
        highlight_id=UUID(str(row["highlight_id"])),
        clip_id=clip_id,
        session_id=session_id,
        source_seed_id=UUID(str(row["source_seed_id"])) if row["source_seed_id"] is not None else None,
        rank=int(row["rank"]),
        start_sec=start_sec,
        end_sec=end_sec,
        duration_sec=duration_sec,
        confidence=float(row["confidence"]),
        expansion_mode=row["expansion_mode"],
        head_version=str(row["head_version"]),
        cut_status=row["cut_status"],
        vlm_status=row["vlm_status"],
        product_name=row["product_name"],
        price_text=row["price_text"],
        promo_text=row["promo_text"],
        covered_segment_count=len(covered),
        covered_segment_indices=[int(seg["segment_index"]) for seg in covered],
        seed_frame=_safe_int(row["seed_frame"]),
        seed_sec=float(row["seed_sec"]) if row["seed_sec"] is not None else None,
    )
    return HighlightLineageResponse(
        session_id=session_id,
        clip_id=clip_id,
        highlight_id=summary.highlight_id,
        has_trace_data=has_trace_data,
        segment_offset=segment_offset,
        segment_limit=segment_limit,
        highlight_summary=summary,
        steps=steps if has_trace_data else [],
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
        spark_setting = read_system_setting(conn, SPARK_CHECKPOINT_LAG_SETTING_KEY)
        pending_spark_segments = int(
            conn.execute(
                text("SELECT COUNT(*) FROM media_segments WHERE status = 'FEATURES_READY'")
            ).scalar_one()
            or 0
        )

    spark_last_batch_at = (
        _parse_dt(spark_setting.get("last_batch_at")) if isinstance(spark_setting, Mapping) else None
    )
    spark_stale = spark_last_batch_at is not None and (now - spark_last_batch_at) > timedelta(seconds=60)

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
            "pending_segments": pending_spark_segments,
            **(
                {"last_batch_at": spark_last_batch_at.isoformat()}
                if spark_last_batch_at is not None
                else {}
            ),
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
        if svc_name == "spark" and spark_last_batch_at is not None:
            valid_ts.append(spark_last_batch_at)
        last_activity = max(valid_ts) if valid_ts else None

        queue_depth = sum(1 for r in rows if r["status"] in ("QUEUED", "RUNNING", "RETRYING"))
        if svc_name == "vlm-worker":
            queue_depth = max(queue_depth, pending_vlm)
        elif svc_name == "collector":
            queue_depth = max(queue_depth, active_sessions)
        elif svc_name == "spark":
            queue_depth = max(queue_depth, pending_spark_segments)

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
            if svc_name == "spark":
                if pending_spark_segments > 0 and (spark_last_batch_at is None or spark_stale):
                    svc_status = "error"
                    last_error = (
                        last_error
                        or "Spark streaming heartbeat is stale while encoded segments are waiting"
                    )
                elif spark_stale and svc_status in ("idle", "ok"):
                    svc_status = "degraded"
                    last_error = last_error or "Spark streaming heartbeat is stale"
                elif spark_last_batch_at is not None and not spark_stale and svc_status == "idle":
                    svc_status = "ok"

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
    limit: Annotated[int, Query(ge=1, le=500)] = 30,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> OperatorLogsResponse:
    """Query unified sanitized pipeline events and failed session logs in SQL newest-first."""
    dialect = resources.db_engine.dialect.name
    clauses: list[str] = ["1 = 1"]
    params: dict[str, Any] = {"limit": limit, "offset": offset}

    if level is not None:
        params["level"] = level
        clauses.append("level = :level")

    if service is not None:
        params["service"] = service
        clauses.append("service = :service")

    if session_id is not None:
        params["session_id"] = str(session_id)
        clauses.append("session_id = :session_id")

    if q is not None and q.strip():
        escaped = _escape_like(q.strip())
        if dialect == "postgresql":
            params["q_like"] = f"%{escaped}%"
            clauses.append(
                "("
                "service ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(stage, '') ILIKE :q_like ESCAPE '\\' OR "
                "COALESCE(entity_id, '') ILIKE :q_like ESCAPE '\\' OR "
                "message ILIKE :q_like ESCAPE '\\'"
                ")"
            )
        else:
            params["q_like"] = f"%{escaped.lower()}%"
            clauses.append(
                "("
                "LOWER(service) LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(stage, '')) LIKE :q_like ESCAPE '\\' OR "
                "LOWER(COALESCE(entity_id, '')) LIKE :q_like ESCAPE '\\' OR "
                "LOWER(message) LIKE :q_like ESCAPE '\\'"
                ")"
            )

    where_sql = " AND ".join(clauses)
    order_sql = (
        "julianday(event_at) DESC, event_at DESC, sort_kind DESC, sort_seq DESC, id DESC"
        if dialect == "sqlite"
        else "event_at DESC, sort_kind DESC, sort_seq DESC, id DESC"
    )
    cte = """
        WITH log_entries AS (
            SELECT ('trace-' || CAST(id AS TEXT)) AS id,
                   COALESCE(finished_at, started_at, queued_at, created_at) AS event_at,
                   1 AS sort_kind,
                   id AS sort_seq,
                   CASE
                       WHEN status = 'FAILED' THEN 'error'
                       WHEN status IN ('RETRYING', 'SKIPPED') THEN 'warn'
                       ELSE 'info'
                   END AS level,
                   service_name AS service,
                   stage AS stage,
                   CAST(session_id AS TEXT) AS session_id,
                   entity_type AS entity_type,
                   entity_id AS entity_id,
                   status AS status,
                   error_message AS error_message,
                   COALESCE(
                       NULLIF(error_message, ''),
                       stage || ' ' || LOWER(status) || ' for ' || entity_type || ' ' || entity_id
                   ) AS message
            FROM pipeline_trace_events
            UNION ALL
            SELECT ('session-' || CAST(id AS TEXT)) AS id,
                   COALESCE(completed_at, ended_at, updated_at) AS event_at,
                   0 AS sort_kind,
                   CAST(0 AS BIGINT) AS sort_seq,
                   'error' AS level,
                   'collector' AS service,
                   'session' AS stage,
                   CAST(id AS TEXT) AS session_id,
                   'session' AS entity_type,
                   CAST(id AS TEXT) AS entity_id,
                   'FAILED' AS status,
                   error_message AS error_message,
                   COALESCE(NULLIF(error_message, ''), 'Session failed') AS message
            FROM sessions
            WHERE status = 'FAILED' AND error_message IS NOT NULL
        )
    """
    count_sql = text(f"{cte} SELECT COUNT(*) FROM log_entries WHERE {where_sql}")
    items_sql = text(
        f"{cte} "
        f"SELECT id, event_at, level, service, stage, session_id, entity_type, entity_id, status, error_message "
        f"FROM log_entries WHERE {where_sql} "
        f"ORDER BY {order_sql} "
        f"LIMIT :limit OFFSET :offset"
    )

    with resources.db_engine.connect() as conn:
        total = int(conn.execute(count_sql, params).scalar_one())
        rows = conn.execute(items_sql, params).mappings().all()

    items: list[OperatorLogItem] = []
    for row in rows:
        err = sanitize_error_message(row["error_message"])
        entity_type_val = str(row["entity_type"])
        status_val = str(row["status"])
        if entity_type_val == "session":
            msg = err or "Session failed"
        else:
            msg = err or f"{row['stage']} {status_val.lower()} for {entity_type_val} {row['entity_id']}"
        items.append(
            OperatorLogItem(
                id=str(row["id"]),
                timestamp=_parse_dt(row["event_at"]) or datetime.now(UTC),
                level=row["level"],
                service=str(row["service"]),
                stage=str(row["stage"]) if row["stage"] is not None else None,
                session_id=str(row["session_id"]) if row["session_id"] is not None else None,
                entity_type=entity_type_val,
                entity_id=str(row["entity_id"]) if row["entity_id"] is not None else None,
                status=status_val,
                message=msg,
            )
        )

    return OperatorLogsResponse(
        items=items,
        total=total,
        has_more=(offset + len(items)) < total,
    )


def _parse_uuid_str(value: str) -> str | None:
    try:
        return str(UUID(value))
    except (ValueError, TypeError, AttributeError):
        return None


def _retry_clip_vlm(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    clip_id: str,
    session_id: UUID | None,
) -> None:
    requeue_clip_vlm(
        conn,
        resources,
        producer,
        clip_id,
        session_id=session_id,
        cut_failed_error_code="RETRY_NOT_ALLOWED",
        cut_failed_detail="Cannot retry VLM enrichment before clip cutting succeeds.",
        kafka_error_detail="Could not publish clip VLM retry event.",
        record_trace=True,
    )


def _retry_clip_cut(
    conn: Connection,
    resources: ApiResources,
    producer: Any,
    highlight_id: str,
    session_id: UUID | None,
) -> None:
    parsed_highlight_id = _parse_uuid_str(highlight_id)
    if parsed_highlight_id is None:
        raise ApiError(404, "HIGHLIGHT_NOT_FOUND", "The highlight does not exist.")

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
    params: dict[str, Any] = {"hid": parsed_highlight_id}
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
    parsed_target_id = _parse_uuid_str(target_id)
    row = None
    if parsed_target_id is not None:
        sql = """
            SELECT ms.id, ms.session_id, ms.segment_index, ms.actual_start_sec, ms.actual_end_sec,
                   ms.audio_overlap_sec, ms.is_final_segment, ms.video_ts_uri, ms.audio_flac_uri,
                   ms.frames_tar_uri, ms.events_jsonl_uri,
                   s.source_mode, s.ws_status
            FROM media_segments ms
            JOIN sessions s ON s.id = ms.session_id
            WHERE ms.id = :target_id
        """
        params: dict[str, Any] = {"target_id": parsed_target_id}
        if session_id is not None:
            sql += " AND ms.session_id = :sid"
            params["sid"] = str(session_id)
        row = conn.execute(text(sql), params).mappings().one_or_none()
    elif session_id is not None and target_id.isdigit():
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
        parsed_entity_id = _parse_uuid_str(entity_id)
        if parsed_entity_id is None:
            raise ApiError(409, "RETRY_NOT_ALLOWED", "This DLQ item does not map to a recoverable clip or segment.")
        clip_row = conn.execute(
            text("SELECT id, highlight_id, cut_status FROM clips WHERE id = :eid"),
            {"eid": parsed_entity_id},
        ).mappings().one_or_none()
        if clip_row is not None and clip_row["cut_status"] == "READY":
            _retry_clip_vlm(conn, resources, producer, str(clip_row["id"]), resolved_sid)
            return
        if clip_row is not None:
            _retry_clip_cut(conn, resources, producer, str(clip_row["highlight_id"]), resolved_sid)
            return
    elif entity_type == "segment" or stage in ("collect_segment", "stt_api", "feature_encode"):
        if _parse_uuid_str(entity_id) is None and not entity_id.isdigit():
            raise ApiError(409, "RETRY_NOT_ALLOWED", "This DLQ item does not map to a recoverable clip or segment.")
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
