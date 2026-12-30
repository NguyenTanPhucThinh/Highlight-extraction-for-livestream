"""ASGI entrypoint for the v2 livestream monitoring, replay, and telemetry API."""

from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from serving.api.deps import (
    HealthChecker,
    KafkaConsumerFactory,
    KafkaLagProvider,
    OperatorKafkaProbe,
    resource_lifespan,
)
from serving.api.errors import register_error_handlers
from serving.api.replay_manager import ReplayLauncher
from serving.api.routes import channels, clips, exports, health, library, operator, sessions, telemetry, uploads
from serving.api.routes import settings as settings_routes
from serving.common.config import Settings, get_settings
from serving.common.kafka import create_consumer, get_consumer_lag_total, probe_kafka_topology


def create_app(
    settings: Settings | None = None,
    *,
    db_engine: Any | None = None,
    s3_client: Any | None = None,
    public_s3_client: Any | None = None,
    kafka_producer: Any | None = None,
    kafka_consumer_factory: KafkaConsumerFactory = create_consumer,
    kafka_lag_provider: KafkaLagProvider = get_consumer_lag_total,
    operator_kafka_probe: OperatorKafkaProbe = probe_kafka_topology,
    health_checker: HealthChecker | None = None,
    replay_launcher: ReplayLauncher | None = None,
    upload_manager: Any | None = None,
    export_manager: Any | None = None,
    sse_poll_interval_sec: float = 2.0,
) -> FastAPI:
    """Compose the v2 API with optional caller-owned infrastructure clients."""
    settings = settings if settings is not None else get_settings()
    app = FastAPI(
        title="Livestream Highlight API",
        lifespan=resource_lifespan(
            settings,
            db_engine=db_engine,
            s3_client=s3_client,
            public_s3_client=public_s3_client,
            kafka_producer=kafka_producer,
            kafka_consumer_factory=kafka_consumer_factory,
            kafka_lag_provider=kafka_lag_provider,
            operator_kafka_probe=operator_kafka_probe,
            health_checker=health_checker,
            replay_launcher=replay_launcher,
            upload_manager=upload_manager,
            export_manager=export_manager,
            sse_poll_interval_sec=sse_poll_interval_sec,
        ),
    )
    register_error_handlers(app)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(dict.fromkeys(["http://localhost:5173", *settings.cors_origin_list])),
        allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        allow_headers=["Content-Type", "Range", "Last-Event-ID", "Accept"],
        expose_headers=["Content-Range", "Accept-Ranges", "Content-Length", "Content-Disposition"],
    )
    app.include_router(health.router)
    app.include_router(channels.router)
    app.include_router(settings_routes.router)
    app.include_router(uploads.router)
    app.include_router(exports.router)
    app.include_router(library.router)
    app.include_router(sessions.router)
    app.include_router(clips.router)
    app.include_router(telemetry.router)
    app.include_router(operator.router)
    return app


app = create_app()
