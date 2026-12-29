"""V2 encode, encode-text, model2 and expansion routes with fail-closed readiness."""

import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from serving.common.config import Settings, get_settings
from serving.common.inference import (
    ClipExpander,
    ComponentHealth,
    EncodeRequest,
    EncodeResponse,
    EncodeTextRequest,
    EncodeTextResponse,
    ExpandRequest,
    ExpandResponse,
    FrameEncoder,
    Model2Predictor,
    Model2PredictRequest,
    Model2PredictResponse,
    ModelHealthResponse,
    TextEncoder,
)
from serving.common.storage import create_s3_client

from .encoders import checked_s3_uri, create_encoder, create_text_encoder
from .expansion import LinearClipExpander, create_clip_expander, default_sample_expansion_head
from .predictors import create_model2_predictor

logger = logging.getLogger(__name__)
Component = TypeVar("Component")


def create_app(
    settings: Settings | None = None,
    *,
    encoder: FrameEncoder | None = None,
    text_encoder: TextEncoder | None = None,
    model2_predictor: Model2Predictor | None = None,
    clip_expander: ClipExpander | None = None,
    s3_client: Any | None = None,
    startup_error: str | None = None,
) -> FastAPI:
    """Expose routes only after encoder, text_encoder, model2, and expansion initialize cleanly."""
    active_encoder: FrameEncoder | None = None
    active_text_encoder: TextEncoder | None = None
    active_model2: Model2Predictor | None = None
    active_expander: ClipExpander | None = None
    health = ModelHealthResponse(status="error", models={})

    async def load_component(
        name: str, injected: Component | None, factory: Callable[[], Component], mode: str,
        version: str, version_of: Callable[[Component], str],
    ) -> Component | None:
        health.models[name] = ComponentHealth(status="error", mode=mode, model_version=version)
        if startup_error is not None:
            return None
        try:
            component = injected if injected is not None else await run_in_threadpool(factory)
            health.models[name] = ComponentHealth(status="ok", model_version=version_of(component),
                                                   mode=getattr(component, "mode", mode))
            return component
        except Exception as error:
            logger.warning("%s is unavailable (%s)", name, type(error).__name__)
            return None

    async def load_internal_component(
        name: str, injected: Component | None, factory: Callable[[], Component],
    ) -> Component | None:
        if startup_error is not None:
            return None
        try:
            return injected if injected is not None else await run_in_threadpool(factory)
        except Exception as error:
            logger.warning("%s is unavailable (%s)", name, type(error).__name__)
            return None

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        nonlocal active_encoder, active_text_encoder, active_model2, active_expander
        configuration = settings or get_settings()
        store = s3_client if s3_client is not None else create_s3_client(configuration)
        active_text_encoder = await load_internal_component(
            "text_encoder", text_encoder, lambda: create_text_encoder(configuration, s3_client=store),
        )
        active_encoder = await load_component(
            "encoder",
            encoder,
            lambda: create_encoder(configuration, s3_client=store, text_encoder=active_text_encoder),
            configuration.encoder_mode,
            configuration.encoder_model_version,
            lambda component: component.model_version,
        )
        active_model2 = await load_component(
            "model2", model2_predictor, lambda: create_model2_predictor(configuration, s3_client=store),
            configuration.model2_mode, configuration.model2_model_version, lambda component: component.model_version,
        )
        active_expander = await load_component(
            "expansion", clip_expander, lambda: create_clip_expander(configuration, s3_client=store),
            "learned", "unavailable", lambda component: component.head_version,
        )
        models_ok = all(item.status == "ok" for item in health.models.values())
        health.status = "ok" if (models_ok and active_text_encoder is not None) else "error"
        try:
            yield
        finally:
            active_encoder = active_text_encoder = active_model2 = active_expander = None
            health.status = "error"
            if s3_client is None:
                store.close()

    service = FastAPI(title="Highlight AI Model Service", lifespan=lifespan)

    def ready() -> tuple[FrameEncoder, TextEncoder, Model2Predictor, ClipExpander]:
        if (
            health.status != "ok"
            or active_encoder is None
            or active_text_encoder is None
            or active_model2 is None
            or active_expander is None
        ):
            raise HTTPException(status_code=503, detail="Model service is not ready")
        return active_encoder, active_text_encoder, active_model2, active_expander

    def validate_uris(*uris: str) -> None:
        try:
            for uri in uris:
                checked_s3_uri(uri)
        except ValueError:
            raise HTTPException(status_code=422, detail="Invalid object storage path") from None

    @service.get("/health", response_model=ModelHealthResponse)
    def get_health() -> ModelHealthResponse | JSONResponse:
        if health.status != "ok":
            return JSONResponse(status_code=503, content=health.model_dump(mode="json"))
        return health

    @service.post("/v1/encode", response_model=EncodeResponse)
    def encode(request: EncodeRequest) -> EncodeResponse:
        component, _, _, _ = ready()
        uris = [request.frames_tar_uri, request.audio_flac_uri]
        if request.events_jsonl_uri is not None:
            uris.append(request.events_jsonl_uri)
        validate_uris(*uris)
        try:
            return component.encode(request)
        except ValueError:
            raise HTTPException(status_code=422, detail="Invalid frame input") from None
        except Exception as error:
            logger.warning("Encode failed (%s)", type(error).__name__)
            raise HTTPException(status_code=503, detail="Encoder could not process this segment") from None

    @service.post("/v1/encode-text", response_model=EncodeTextResponse)
    def encode_text(request: EncodeTextRequest) -> EncodeTextResponse:
        _, component, _, _ = ready()
        try:
            return component.encode_speech(request)
        except ValueError:
            raise HTTPException(status_code=422, detail="Invalid text input") from None
        except Exception as error:
            logger.warning("Encode-text failed (%s)", type(error).__name__)
            raise HTTPException(status_code=503, detail="Text encoder could not process this segment") from None

    @service.post("/v1/model2/predict", response_model=Model2PredictResponse)
    def predict(request: Model2PredictRequest) -> Model2PredictResponse:
        _, _, component, _ = ready()
        validate_uris(request.features_uri)
        try:
            return component.predict(request)
        except Exception as error:
            logger.warning("Model2 failed (%s)", type(error).__name__)
            raise HTTPException(status_code=503, detail="Model2 could not score these frames") from None

    @service.post("/v1/expand", response_model=ExpandResponse)
    def expand(request: ExpandRequest) -> ExpandResponse:
        _, _, _, component = ready()
        validate_uris(request.features_uri)
        try:
            return component.expand(request)
        except Exception as error:
            logger.warning("Expansion failed (%s)", type(error).__name__)
            fallback = LinearClipExpander(default_sample_expansion_head().model_copy(update={"mode": "fixed"}), None)
            return fallback.expand(request)

    return service


app = create_app()
