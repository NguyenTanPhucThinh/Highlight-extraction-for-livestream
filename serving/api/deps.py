"""Request dependencies and ownership of application resources."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, ExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request
from sqlalchemy import Engine

from serving.common.config import Settings
from serving.common.db import create_db_engine
from serving.common.kafka import create_producer
from serving.common.storage import create_s3_client


@dataclass(frozen=True)
class ApiResources:
    """Shared clients used by synchronous route handlers."""

    settings: Settings
    db_engine: Engine
    s3_client: Any
    public_s3_client: Any
    kafka_producer: Any


def resource_lifespan(
    settings: Settings,
    *,
    db_engine: Any | None,
    s3_client: Any | None,
    public_s3_client: Any | None,
    kafka_producer: Any | None,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    """Open missing clients on startup and release only owned clients."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        with ExitStack() as cleanup:
            engine = db_engine
            if engine is None:
                engine = create_db_engine(settings)
                cleanup.callback(engine.dispose)
            store = s3_client
            if store is None:
                store = create_s3_client(settings)
                cleanup.callback(store.close)
            signer = public_s3_client
            if signer is None:
                signer = create_s3_client(settings, public=True)
                cleanup.callback(signer.close)
            producer = kafka_producer
            if producer is None:
                producer = create_producer(settings)
                cleanup.callback(producer.flush, 15.0)
            app.state.resources = ApiResources(settings, engine, store, signer, producer)
            yield

    return lifespan


def get_resources(request: Request) -> ApiResources:
    """Resolve resources from the current application's lifespan."""
    return request.app.state.resources


Resources = Annotated[ApiResources, Depends(get_resources)]
