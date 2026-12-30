"""Request dependencies and ownership of application resources."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, ExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Request
from sqlalchemy import Engine

from serving.api.export_manager import ExportManager
from serving.api.replay_manager import ReplayLauncher, ReplayManager
from serving.api.schemas import DependencyCheck
from serving.api.upload_manager import UploadManager
from serving.common.config import Settings
from serving.common.db import create_db_engine
from serving.common.kafka import create_consumer, create_producer, get_consumer_lag_total, probe_kafka_topology
from serving.common.storage import create_s3_client

KafkaConsumerFactory = Callable[..., Any]
KafkaLagProvider = Callable[[Settings], int | None]
OperatorKafkaProbe = Callable[[Settings], dict[str, Any]]
HealthChecker = Callable[["ApiResources"], dict[str, DependencyCheck]]


@dataclass(frozen=True)
class ApiResources:
    """Shared clients used by synchronous and SSE route handlers."""

    settings: Settings
    db_engine: Engine
    s3_client: Any
    public_s3_client: Any
    kafka_producer: Any
    replay_launcher: ReplayLauncher
    upload_manager: UploadManager
    export_manager: ExportManager
    kafka_consumer_factory: KafkaConsumerFactory = create_consumer
    kafka_lag_provider: KafkaLagProvider = get_consumer_lag_total
    operator_kafka_probe: OperatorKafkaProbe = probe_kafka_topology
    health_checker: HealthChecker | None = None
    sse_poll_interval_sec: float = 2.0


def resource_lifespan(
    settings: Settings,
    *,
    db_engine: Any | None,
    s3_client: Any | None,
    public_s3_client: Any | None,
    kafka_producer: Any | None,
    kafka_consumer_factory: KafkaConsumerFactory = create_consumer,
    kafka_lag_provider: KafkaLagProvider = get_consumer_lag_total,
    operator_kafka_probe: OperatorKafkaProbe = probe_kafka_topology,
    health_checker: HealthChecker | None = None,
    replay_launcher: ReplayLauncher | None = None,
    upload_manager: Any | None = None,
    export_manager: Any | None = None,
    sse_poll_interval_sec: float = 2.0,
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
            launcher = replay_launcher
            if launcher is None:
                launcher = ReplayManager(
                    settings=settings,
                    db_engine=engine,
                    s3_client=store,
                    kafka_producer=producer,
                )
                cleanup.callback(launcher.close)
            up_mgr = upload_manager
            if up_mgr is None:
                up_mgr = UploadManager(settings=settings, db_engine=engine, s3_client=store)
                cleanup.callback(up_mgr.close)
            exp_mgr = export_manager
            if exp_mgr is None:
                exp_mgr = ExportManager(settings=settings, db_engine=engine, s3_client=store)
            if callable(getattr(exp_mgr, "close", None)):
                cleanup.callback(exp_mgr.close)
            from serving.api.sse import KafkaRelay

            resources = ApiResources(
                settings=settings,
                db_engine=engine,
                s3_client=store,
                public_s3_client=signer,
                kafka_producer=producer,
                replay_launcher=launcher,
                upload_manager=up_mgr,
                export_manager=exp_mgr,
                kafka_consumer_factory=kafka_consumer_factory,
                kafka_lag_provider=kafka_lag_provider,
                operator_kafka_probe=operator_kafka_probe,
                health_checker=health_checker,
                sse_poll_interval_sec=sse_poll_interval_sec,
            )
            app.state.resources = resources
            async with KafkaRelay(resources) as relay:
                app.state.kafka_relay = relay
                yield

    return lifespan


def get_resources(request: Request) -> ApiResources:
    """Resolve resources from the current application's lifespan."""
    return request.app.state.resources


Resources = Annotated[ApiResources, Depends(get_resources)]
