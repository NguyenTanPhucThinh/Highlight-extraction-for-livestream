"""Live Operator SSE stream for trace events, alerts, dataflow snapshots, and Kafka lag."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from anyio import to_thread
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from serving.api.deps import ApiResources
from serving.common.tracing import sanitize_error_message, sanitize_trace_metadata

logger = logging.getLogger(__name__)


def _format_sse_frame(event_id: int, event_name: str, payload: dict[str, Any]) -> str:
    data = json.dumps(payload, ensure_ascii=False, default=str)
    return f"id: {event_id}\nevent: {event_name}\ndata: {data}\n\n"


def _parse_meta(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            return sanitize_trace_metadata(parsed if isinstance(parsed, dict) else {})
        except ValueError:
            return {}
    if isinstance(raw, dict):
        return sanitize_trace_metadata(raw)
    return {}


def _iso_ts(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.isoformat()
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.isoformat()
        except ValueError:
            return value
    return str(value)


def _poll_operator_delta(
    resources: ApiResources,
    last_trace_id: int,
) -> tuple[int, list[dict[str, Any]]]:
    with resources.db_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT id, session_id, entity_type, entity_id, stage, service_name, worker_id, "
                "status, queued_at, started_at, finished_at, wait_ms, processing_ms, retry_count, "
                "metadata_json, error_message "
                "FROM pipeline_trace_events WHERE id > :last_id ORDER BY id ASC LIMIT 200"
            ),
            {"last_id": last_trace_id},
        ).mappings().all()

    events: list[dict[str, Any]] = []
    max_id = last_trace_id
    for row in rows:
        tid = int(row["id"])
        if tid > max_id:
            max_id = tid
        w_ms = int(row["wait_ms"]) if row["wait_ms"] is not None else None
        p_ms = int(row["processing_ms"]) if row["processing_ms"] is not None else None
        events.append(
            {
                "trace_id": tid,
                "session_id": str(row["session_id"]),
                "entity_type": str(row["entity_type"]),
                "entity_id": str(row["entity_id"]),
                "stage": str(row["stage"]),
                "service_name": str(row["service_name"]),
                "worker_id": str(row["worker_id"]) if row["worker_id"] is not None else None,
                "status": str(row["status"]),
                "queued_at": _iso_ts(row["queued_at"]),
                "started_at": _iso_ts(row["started_at"]),
                "finished_at": _iso_ts(row["finished_at"]),
                "wait_ms": w_ms,
                "processing_ms": p_ms,
                "total_ms": (w_ms or 0) + (p_ms or 0),
                "retry_count": int(row["retry_count"] or 0),
                "metadata_json": _parse_meta(row["metadata_json"]),
                "error_message": sanitize_error_message(row["error_message"]),
            }
        )
    return max_id, events


def _latest_trace_id(resources: ApiResources) -> int:
    try:
        with resources.db_engine.connect() as conn:
            val = conn.execute(text("SELECT COALESCE(MAX(id), 0) FROM pipeline_trace_events")).scalar_one()
            return int(val or 0)
    except SQLAlchemyError:
        return 0


def _collect_snapshots(resources: ApiResources) -> tuple[dict[str, Any], dict[str, Any]]:
    from serving.api.routes.operator import build_dataflow_response, build_kafka_response

    dataflow = build_dataflow_response(resources, session_id=None, window_minutes=60).model_dump(
        mode="json", by_alias=True,
    )
    kafka = build_kafka_response(resources).model_dump(mode="json")
    return dataflow, kafka


async def stream_operator_events(
    resources: ApiResources,
    *,
    last_event_id: str | None = None,
) -> AsyncIterator[str]:
    """Push trace spans, alerts, DAG snapshots, and Kafka lag updates over SSE."""
    last_trace_id = await to_thread.run_sync(_latest_trace_id, resources, abandon_on_cancel=True)
    event_seq = 0
    poll_interval = max(resources.sse_poll_interval_sec, 0.01)
    loop = asyncio.get_running_loop()
    next_heartbeat = loop.time() + 15.0
    snapshot_tick = 0

    def next_seq() -> int:
        nonlocal event_seq
        event_seq += 1
        return event_seq

    yield ": connected\n\n"
    if last_event_id and last_event_id.strip():
        yield _format_sse_frame(
            next_seq(),
            "operator.resync",
            {"reason": "last_event_id", "last_event_id": last_event_id.strip()},
        )

    with suppress(asyncio.CancelledError):
        while True:
            try:
                last_trace_id, new_traces = await to_thread.run_sync(
                    _poll_operator_delta,
                    resources,
                    last_trace_id,
                    abandon_on_cancel=True,
                )
                for span in new_traces:
                    yield _format_sse_frame(next_seq(), "trace.event", span)
                    if span["status"] == "FAILED":
                        yield _format_sse_frame(
                            next_seq(),
                            "alert.raised",
                            {
                                "severity": "error",
                                "session_id": span["session_id"],
                                "stage": span["stage"],
                                "service_name": span["service_name"],
                                "entity_type": span["entity_type"],
                                "entity_id": span["entity_id"],
                                "message": span["error_message"] or "Stage execution failed",
                                "timestamp": datetime.now(UTC).isoformat(),
                            },
                        )

                if snapshot_tick % 5 == 0:
                    dataflow_payload, kafka_payload = await to_thread.run_sync(
                        _collect_snapshots,
                        resources,
                        abandon_on_cancel=True,
                    )
                    yield _format_sse_frame(next_seq(), "dataflow.snapshot", dataflow_payload)
                    yield _format_sse_frame(next_seq(), "kafka.lag", kafka_payload)
                snapshot_tick += 1
            except SQLAlchemyError:
                logger.debug("Operator SSE poll failed", exc_info=True)

            now = loop.time()
            if now >= next_heartbeat:
                yield ": heartbeat\n\n"
                next_heartbeat = now + 15.0

            await asyncio.sleep(poll_interval)
