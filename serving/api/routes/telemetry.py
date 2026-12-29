"""Aggregate 10-stage operational metrics for the SE363 workspace."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from confluent_kafka import KafkaException
from fastapi import APIRouter, Query
from sqlalchemy import text

from serving.api.deps import Resources
from serving.api.schemas import DeploymentModeStats, StageLatencyStats, TelemetrySummaryResponse
from serving.common.db import PIPELINE_METRIC_STAGES

router = APIRouter(prefix="/api/v1/telemetry", tags=["telemetry"])

LagSource = Literal["broker", "metrics_fallback", "unavailable"]


def _attribute_lag(broker_lag: int | None, metrics_lag: int | None) -> tuple[int | None, LagSource]:
    """Prefer a live broker offset lag sample, then Spark's timestamped microbatch lag."""
    if broker_lag is not None:
        return broker_lag, "broker"
    if metrics_lag is not None:
        return metrics_lag, "metrics_fallback"
    return None, "unavailable"


def _metrics_sql(within: str) -> str:
    return f"""
        WITH recent AS (
            SELECT stage, deployment_mode AS mode, duration_ms FROM pipeline_metrics WHERE {within}
        ), combined AS (
            SELECT stage, mode, duration_ms FROM recent
            UNION ALL SELECT stage, 'all', duration_ms FROM recent
        ), ranked AS (
            SELECT stage, mode, duration_ms,
                   ROW_NUMBER() OVER (PARTITION BY stage, mode ORDER BY duration_ms) - 1 AS idx,
                   COUNT(*) OVER (PARTITION BY stage, mode) AS sample_count
            FROM combined
        )
        SELECT stage, mode, COUNT(*) AS count, AVG(duration_ms) AS avg,
               SUM(CASE WHEN ABS(idx - (sample_count - 1) * 0.50) < 1
                        THEN duration_ms * (1 - ABS(idx - (sample_count - 1) * 0.50)) ELSE 0 END) AS p50,
               SUM(CASE WHEN ABS(idx - (sample_count - 1) * 0.95) < 1
                        THEN duration_ms * (1 - ABS(idx - (sample_count - 1) * 0.95)) ELSE 0 END) AS p95
        FROM ranked GROUP BY stage, mode
    """


@router.get("/summary")
def telemetry_summary(
    resources: Resources, window_minutes: Annotated[int, Query(ge=1, le=1440)] = 60,
) -> TelemetrySummaryResponse:
    """Return 10-stage latency percentiles, throughput, Kafka lag, and session/channel counts."""
    now = datetime.now(UTC)
    params = {"cutoff": now - timedelta(minutes=window_minutes), "now": now}
    stages: dict[str, StageLatencyStats] = {
        stage: StageLatencyStats(p50=0.0, p95=0.0, avg=0.0, count=0)
        for stage in PIPELINE_METRIC_STAGES
    }
    modes = {name: DeploymentModeStats() for name in ("served_ai", "embedded_ai")}
    with resources.db_engine.connect() as connection:
        def within(column: str) -> str:
            if connection.dialect.name == "sqlite":
                return f"julianday({column}) BETWEEN julianday(:cutoff) AND julianday(:now)"
            return f"{column} BETWEEN :cutoff AND :now"

        for row in connection.execute(text(_metrics_sql(within("recorded_at"))), params).mappings():
            stats = StageLatencyStats.model_validate(row)
            if row["mode"] == "all":
                stages[row["stage"]] = stats
            else:
                mode = modes[row["mode"]]
                mode.stage_latency_ms[row["stage"]] = stats
                mode.total_samples += stats.count
        sessions = connection.execute(text(f"""
            SELECT status, COUNT(*) AS count FROM sessions
            WHERE status NOT IN ('READY', 'PARTIAL', 'FAILED')
               OR ({within('COALESCE(completed_at, ended_at, updated_at)')})
            GROUP BY status
        """), params).all()
        counts = dict(sessions)
        channel_row = connection.execute(text("""
            SELECT
                COUNT(*) AS watched_channels,
                COALESCE(SUM(CASE WHEN live_status IN ('LIVE', 'RECORDING') THEN 1 ELSE 0 END), 0) AS live_channels
            FROM channels
            WHERE enabled = TRUE
        """)).mappings().one()
        throughput_seconds = connection.execute(text(f"""
            SELECT COALESCE(SUM(actual_end_sec - actual_start_sec), 0)
            FROM media_segments
            WHERE status IN ('FEATURES_READY', 'SCORED') AND {within('updated_at')}
        """), params).scalar_one()
        fallback_lag = connection.execute(text(f"""
            SELECT kafka_lag FROM pipeline_metrics WHERE kafka_lag IS NOT NULL AND {within('recorded_at')}
            ORDER BY CASE WHEN stage = 'spark_microbatch' THEN 0 ELSE 1 END, recorded_at DESC, id DESC LIMIT 1
        """), params).scalar_one_or_none()
    try:
        broker_lag = resources.kafka_lag_provider(resources.settings)
    except (KafkaException, OSError):
        broker_lag = None
    lag, source = _attribute_lag(broker_lag, fallback_lag)
    return TelemetrySummaryResponse(
        window_minutes=window_minutes,
        active_sessions=sum(count for status, count in counts.items() if status not in {"READY", "PARTIAL", "FAILED"}),
        completed_sessions=counts.get("READY", 0) + counts.get("PARTIAL", 0),
        failed_sessions=counts.get("FAILED", 0),
        watched_channels=int(channel_row["watched_channels"] or 0),
        live_channels=int(channel_row["live_channels"] or 0),
        kafka_consumer_lag=lag,
        kafka_lag_source=source,
        throughput_live_min_per_wall_min=float(throughput_seconds) / (60 * window_minutes),
        stage_latency_ms=stages,
        deployment_mode_breakdown=modes,
        generated_at=now,
    )
