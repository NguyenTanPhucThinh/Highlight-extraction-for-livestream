"""Process liveness and dependency availability."""

import asyncio
from collections.abc import Callable
from time import monotonic

import httpx
from confluent_kafka.admin import AdminClient
from fastapi import APIRouter
from pydantic import ValidationError
from sqlalchemy import text
from starlette.concurrency import run_in_threadpool

from serving.api.deps import ApiResources, Resources
from serving.api.schemas import DependencyCheck, DetailedHealthResponse, HealthResponse
from serving.common.inference import ModelHealthResponse

router = APIRouter(tags=["health"])
MODEL_COMPONENTS = ("encoder", "model2", "expansion")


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


def _probe_model_service(resources: ApiResources) -> dict[str, DependencyCheck]:
    started = monotonic()
    url = f"{resources.settings.model_service_url.rstrip('/')}/health"
    try:
        response = httpx.get(url, timeout=1.0)
        latency = (monotonic() - started) * 1000
        parsed = ModelHealthResponse.model_validate_json(response.content)
    except (httpx.HTTPError, ValidationError, ValueError):
        latency = (monotonic() - started) * 1000
        unavailable = DependencyCheck(status="error", latency_ms=latency, detail="Unavailable")
        return {
            "model_service": unavailable,
            **{name: unavailable for name in MODEL_COMPONENTS},
        }

    service_ok = response.status_code == 200 and parsed.status == "ok"
    checks: dict[str, DependencyCheck] = {
        "model_service": DependencyCheck(
            status="ok" if service_ok else "error",
            latency_ms=latency,
            detail=None if service_ok else f"Model service {parsed.status}",
        ),
    }
    for name in MODEL_COMPONENTS:
        component = parsed.models.get(name)
        if component is None:
            checks[name] = DependencyCheck(status="error", latency_ms=latency, detail="Component missing")
            continue
        comp_ok = component.status == "ok"
        checks[name] = DependencyCheck(
            status="ok" if comp_ok else "error",
            latency_ms=latency,
            detail=None if comp_ok else f"Component {component.status}",
            mode=component.mode,
            model_version=component.model_version,
        )
    return checks


async def probe_dependencies(resources: ApiResources) -> dict[str, DependencyCheck]:
    """Probe PostgreSQL, MinIO, Kafka, and served model components cleanly."""
    if resources.health_checker is not None:
        return await run_in_threadpool(resources.health_checker, resources)
    settings = resources.settings
    infra_probes: dict[str, Callable[[], object]] = {
        "postgres": lambda: _postgres(resources),
        "minio": lambda: resources.s3_client.head_bucket(Bucket=settings.minio_bucket),
        "kafka": lambda: AdminClient(
            {"bootstrap.servers": settings.kafka_bootstrap_servers},
        ).list_topics(timeout=1),
    }
    infra_results, model_checks = await asyncio.gather(
        asyncio.gather(*(run_in_threadpool(_probe, probe) for probe in infra_probes.values())),
        run_in_threadpool(_probe_model_service, resources),
    )
    return {**dict(zip(infra_probes, infra_results, strict=True)), **model_checks}


@router.get("/api/v1/health")
async def dependency_health(resources: Resources) -> DetailedHealthResponse:
    """Return dependency readiness including independent model components."""
    checks = await probe_dependencies(resources)
    status = "ok" if all(check.status == "ok" for check in checks.values()) else "degraded"
    return DetailedHealthResponse(status=status, dependencies=checks)
