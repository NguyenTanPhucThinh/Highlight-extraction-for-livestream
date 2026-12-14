"""Process liveness and dependency availability."""

import asyncio
from collections.abc import Callable
from time import monotonic

import httpx
from confluent_kafka.admin import AdminClient
from fastapi import APIRouter
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from serving.api.deps import ApiResources, Resources
from serving.api.schemas import DependencyCheck, DetailedHealthResponse, HealthResponse

router = APIRouter(tags=["health"])


@router.get("/health")
def health() -> HealthResponse:
    """Report that the API process can accept requests."""
    return HealthResponse()

def _probe(action: Callable[[], object]) -> DependencyCheck:
    started = monotonic()
    try:
        action()
    except Exception:
        return DependencyCheck(status="error", latency_ms=(monotonic() - started) * 1000, detail="Unavailable")
    return DependencyCheck(status="ok", latency_ms=(monotonic() - started) * 1000)

def _postgres(resources: ApiResources) -> None:
    with resources.db_engine.connect() as connection:
        connection.execute(text("SELECT 1"))

@router.get("/api/v1/health")
async def dependency_health(resources: Resources) -> DetailedHealthResponse:
    if resources.health_checker is not None:
        checks = await run_in_threadpool(resources.health_checker, resources)
    else:
        settings = resources.settings
        probes: dict[str, Callable[[], object]] = {
            "postgres": lambda: _postgres(resources),
            "minio": lambda: resources.s3_client.head_bucket(Bucket=settings.minio_bucket),
            "kafka": lambda: AdminClient(
                {"bootstrap.servers": settings.kafka_bootstrap_servers}
            ).list_topics(timeout=1),
            "model_service": lambda: httpx.get(
                f"{settings.model_service_url.rstrip('/')}/health", timeout=1
            ).raise_for_status(),
        }
        results = await asyncio.gather(*(run_in_threadpool(_probe, probe) for probe in probes.values()))
        checks = dict(zip(probes, results, strict=True))
    status = "ok" if all(check.status == "ok" for check in checks.values()) else "degraded"
    return DetailedHealthResponse(status=status, dependencies=checks)
