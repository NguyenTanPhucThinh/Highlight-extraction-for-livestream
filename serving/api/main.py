"""ASGI entrypoint for the livestream upload control plane."""

from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from serving.api.deps import resource_lifespan
from serving.api.errors import register_error_handlers
from serving.api.routes import health, jobs, uploads
from serving.common.config import Settings, get_settings


def create_app(
    settings: Settings | None = None,
    *,
    db_engine: Any | None = None,
    s3_client: Any | None = None,
    public_s3_client: Any | None = None,
    kafka_producer: Any | None = None,
) -> FastAPI:
    """Compose the API with optional caller-owned infrastructure clients."""
    settings = settings if settings is not None else get_settings()
    app = FastAPI(
        title="Livestream Highlight API",
        lifespan=resource_lifespan(
            settings, db_engine=db_engine, s3_client=s3_client,
            public_s3_client=public_s3_client, kafka_producer=kafka_producer,
        ),
    )
    register_error_handlers(app)
    app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origin_list, allow_methods=["GET", "POST"],
                       allow_headers=["Content-Type"])
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(uploads.router)
    return app


app = create_app()
