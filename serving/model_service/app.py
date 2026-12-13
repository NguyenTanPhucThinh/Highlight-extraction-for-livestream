"""HTTP entrypoints for one loaded highlight model per process."""

import logging
from asyncio import sleep
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.concurrency import run_in_threadpool
from pydantic import ValidationError

from serving.common.config import Settings, get_settings

from .predictors import OnnxHighlightPredictor, TorchHighlightPredictor, create_predictor
from .schemas import (
    HighlightPredictor,
    ModelHealthResponse,
    ModelInferenceError,
    ModelLoadError,
    PredictRequest,
    PredictResponse,
    TransientModelStorageError,
)

logger = logging.getLogger(__name__)
RuntimeMode = Literal["mock", "pytorch", "onnx"]
_S3_STARTUP_BACKOFF_SEC = (0.5, 1.0, 2.0, 4.0)


async def _load_predictor(settings: Settings) -> HighlightPredictor:
    for delay in _S3_STARTUP_BACKOFF_SEC:
        try:
            return await run_in_threadpool(create_predictor, settings)
        except TransientModelStorageError:
            logger.warning("Retrying model storage in %.1f seconds", delay)
            await sleep(delay)
    return await run_in_threadpool(create_predictor, settings)


def create_app(
    settings: Settings | None = None, predictor: HighlightPredictor | None = None, *,
    runtime_mode: RuntimeMode | None = None, artifact_uri: str | None = None, startup_error: str | None = None,
) -> FastAPI:
    """Create the service and expose readiness only after its predictor loads."""
    active: HighlightPredictor | None = None
    health: ModelHealthResponse | None = None

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        nonlocal active, health
        configuration = settings or get_settings()
        if startup_error is None:
            try:
                loaded = predictor if predictor is not None else await _load_predictor(configuration)
                mode = runtime_mode
                if mode is None:
                    if isinstance(loaded, TorchHighlightPredictor):
                        mode = "pytorch"
                    elif isinstance(loaded, OnnxHighlightPredictor):
                        mode = "onnx"
                    else:
                        mode = "mock"
                uri = artifact_uri if artifact_uri is not None else configuration.model_artifact_uri
                if isinstance(loaded, (TorchHighlightPredictor, OnnxHighlightPredictor)) and artifact_uri is None:
                    if loaded.artifact_uri.startswith("s3://"):
                        uri = loaded.artifact_uri
                    elif not uri.startswith("s3://"):
                        uri = f"s3://{configuration.minio_bucket}/models/local/{Path(uri).name}"
                health = ModelHealthResponse(mode=mode, model_version=loaded.model_version, artifact_uri=uri)
                active = loaded
            except ModelLoadError as error:
                logger.warning("Model is unavailable: %s", error)
            except ValidationError:
                logger.warning("Model is unavailable: invalid health configuration")
        try:
            yield
        finally:
            active = None
            health = None

    service = FastAPI(title="Highlight Model Service", lifespan=lifespan)

    @service.get("/health", response_model=ModelHealthResponse)
    def get_health() -> ModelHealthResponse:
        if health is None:
            raise HTTPException(status_code=503, detail="Model is not ready")
        return health

    @service.post("/v1/predict", response_model=PredictResponse)
    def predict(request: PredictRequest) -> PredictResponse:
        if active is None:
            raise HTTPException(status_code=503, detail="Model is not ready")
        try:
            return active.predict_window(request)
        except ModelInferenceError:
            raise HTTPException(status_code=503, detail="Model could not score this window") from None

    return service


app = create_app()
