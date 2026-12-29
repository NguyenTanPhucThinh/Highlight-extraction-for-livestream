"""Pooled, bounded model-service clients shared by workers and Spark executors."""

from collections.abc import Callable
from functools import lru_cache
from time import sleep
from typing import Any, Protocol, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from serving.common.config import Settings, get_settings
from serving.common.inference import (
    ClipExpander,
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
    TextEncoder,
)

TRANSIENT_STATUSES = frozenset({429, 502, 503, 504})
ResponseT = TypeVar("ResponseT", bound=BaseModel)


class ModelClientError(RuntimeError):
    """A sanitized permanent or retryable inference boundary failure."""

    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


def retry_delay(attempt: int) -> float:
    """Return bounded exponential backoff in seconds."""
    return min(5.0, 0.1 * 2 ** min(attempt, 6))


class ModelServiceClient(Protocol):
    """Identical inference ports for HTTP and embedded deployments."""

    def encode(self, request: EncodeRequest) -> EncodeResponse: ...
    def encode_text(self, request: EncodeTextRequest) -> EncodeTextResponse: ...
    def predict_model2(self, request: Model2PredictRequest) -> Model2PredictResponse: ...
    def expand(self, request: ExpandRequest) -> ExpandResponse: ...
    def close(self) -> None: ...


class HttpModelServiceClient:
    """Reuse keep-alive connections and retry transient failures without switching models."""

    def __init__(
        self, base_url: str, *, timeout_sec: float = 30.0, max_retries: int = 3,
        max_connections: int = 16, max_keepalive_connections: int = 8,
        client: httpx.Client | None = None, sleep_fn: Callable[[float], None] = sleep,
    ) -> None:
        if timeout_sec <= 0 or max_retries < 0:
            raise ValueError("timeout must be positive and retries non-negative")
        self._base_url = base_url.rstrip("/")
        self._client = client if client is not None else httpx.Client(limits=httpx.Limits(
            max_connections=max_connections, max_keepalive_connections=max_keepalive_connections,
        ))
        self._timeout = timeout_sec
        self._max_retries = max_retries
        self._sleep = sleep_fn

    def _post(self, path: str, request: BaseModel, response_type: type[ResponseT]) -> ResponseT:
        for attempt in range(self._max_retries + 1):
            try:
                response = self._client.post(
                    self._base_url + path, json=request.model_dump(mode="json"), timeout=self._timeout,
                )
                if not response.is_success:
                    raise ModelClientError(
                        "model service rejected inference", status_code=response.status_code,
                        retryable=response.status_code in TRANSIENT_STATUSES,
                    )
                try:
                    return response_type.model_validate_json(response.content)
                except ValidationError:
                    raise ModelClientError("model service returned an invalid response") from None
            except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError):
                error = ModelClientError("model service connection failed", retryable=True)
            except httpx.RequestError:
                raise ModelClientError("model service request failed") from None
            except ModelClientError as caught:
                error = caught
            if not error.retryable or attempt == self._max_retries:
                raise error
            self._sleep(retry_delay(attempt))
        raise AssertionError("unreachable retry state")

    def encode(self, request: EncodeRequest) -> EncodeResponse:
        """Encode a segment using the configured remote encoder."""
        response = self._post("/v1/encode", request, EncodeResponse)
        if response.session_id != request.session_id or len(response.has_image_flags) != len(request.frames):
            raise ModelClientError("encoder response does not match the requested frames")
        return response

    def encode_text(self, request: EncodeTextRequest) -> EncodeTextResponse:
        """Encode frame speech transcripts using the configured remote text encoder."""
        response = self._post("/v1/encode-text", request, EncodeTextResponse)
        if response.session_id != request.session_id or len(response.has_speech_flags) != len(request.frames):
            raise ModelClientError("text encoder response does not match the requested frames")
        return response

    def predict_model2(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Score every requested frame in the same order."""
        response = self._post("/v1/model2/predict", request, Model2PredictResponse)
        if response.session_id != request.session_id or [item.frame_index for item in response.predictions] != [
            item.frame_index for item in request.frames
        ]:
            raise ModelClientError("model2 response does not match the requested frames")
        return response

    def expand(self, request: ExpandRequest) -> ExpandResponse:
        """Expand a seed without silently falling back to embedded inference."""
        response = self._post("/v1/expand", request, ExpandResponse)
        if response.session_id != request.session_id or response.seed_frame != request.seed_frame:
            raise ModelClientError("expansion response does not match the requested seed")
        return response

    def close(self) -> None:
        """Release the underlying connection pool."""
        self._client.close()


class EmbeddedModelServiceClient:
    """Call the same model components and DTOs without an HTTP boundary."""

    def __init__(
        self, *, settings: Settings | None = None, encoder: FrameEncoder | None = None,
        text_encoder: TextEncoder | None = None,
        predictor: Model2Predictor | None = None, expander: ClipExpander | None = None,
        s3_client: Any | None = None,
    ) -> None:
        from serving.model_service.encoders import create_encoder, create_text_encoder
        from serving.model_service.expansion import create_clip_expander
        from serving.model_service.predictors import create_model2_predictor

        settings = settings or get_settings()
        self.text_encoder = (
            text_encoder if text_encoder is not None else create_text_encoder(settings, s3_client=s3_client)
        )
        self.encoder = (
            encoder
            if encoder is not None
            else create_encoder(settings, s3_client=s3_client, text_encoder=self.text_encoder)
        )
        self.predictor = predictor if predictor is not None else create_model2_predictor(settings, s3_client=s3_client)
        self.expander = expander if expander is not None else create_clip_expander(settings, s3_client=s3_client)

    def encode(self, request: EncodeRequest) -> EncodeResponse:
        """Encode with the embedded encoder."""
        return self.encoder.encode(request)

    def encode_text(self, request: EncodeTextRequest) -> EncodeTextResponse:
        """Encode frame speech transcripts with the embedded text encoder."""
        return self.text_encoder.encode_speech(request)

    def predict_model2(self, request: Model2PredictRequest) -> Model2PredictResponse:
        """Score with the embedded detector."""
        return self.predictor.predict(request)

    def expand(self, request: ExpandRequest) -> ExpandResponse:
        """Expand with the embedded expansion head."""
        return self.expander.expand(request)

    def close(self) -> None:
        """Release optional resources owned by embedded components."""
        for component in (self.encoder, self.text_encoder, self.predictor, self.expander):
            close = getattr(component, "close", None)
            if close is not None:
                close()


def create_model_service_client(
    settings: Settings, *, deployment_mode: str = "served_ai", timeout_sec: float = 30.0,
    max_retries: int = 3, s3_client: Any | None = None,
) -> ModelServiceClient:
    """Select a deployment explicitly, never on an inference failure."""
    if deployment_mode == "embedded_ai":
        return EmbeddedModelServiceClient(settings=settings, s3_client=s3_client)
    if deployment_mode != "served_ai":
        raise ValueError("unknown deployment mode")
    return HttpModelServiceClient(settings.model_service_url, timeout_sec=timeout_sec, max_retries=max_retries)


@lru_cache(maxsize=4)
def _cached_worker_client(
    settings_json: str, deployment_mode: str, timeout_sec: float, max_retries: int,
) -> ModelServiceClient:
    return create_model_service_client(
        Settings.model_validate_json(settings_json), deployment_mode=deployment_mode,
        timeout_sec=timeout_sec, max_retries=max_retries,
    )


def worker_model_service_client(
    settings: Settings, *, deployment_mode: str = "served_ai", timeout_sec: float = 30.0, max_retries: int = 3,
) -> ModelServiceClient:
    """Keep one reusable model client per executor configuration."""
    return _cached_worker_client(settings.model_dump_json(), deployment_mode, timeout_sec, max_retries)
