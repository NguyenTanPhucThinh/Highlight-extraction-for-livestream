"""Resilient served model adapter and embedded predictor selection."""

from functools import lru_cache
from random import uniform
from time import sleep
from typing import Literal

import httpx
from pydantic import ValidationError

from serving.common.config import Settings, get_settings
from serving.common.inference import HighlightPredictor, PredictRequest, PredictResponse
from serving.model_service.predictors import create_predictor

TRANSIENT_STATUSES = {429, 502, 503, 504}


class ModelClientError(Exception):
    def __init__(self, message: str, *, status_code: int | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = retryable


def retry_delay(attempt: int) -> float:
    maximum = 0.1 * 2 ** min(attempt, 5)
    return uniform(maximum / 2, maximum)


def validate_scores(request: PredictRequest, response: PredictResponse) -> None:
    expected = sorted(segment.segment_index for segment in request.segments)
    actual = sorted(score.segment_index for score in response.segment_scores)
    if request.job_id != response.job_id or expected != actual:
        raise ModelClientError("model response did not match the inference window")


class HttpModelClient:
    def __init__(
        self, url: str, model_version: str, *, http_client: httpx.Client, timeout_sec: float,
        max_retries: int, fallback: HighlightPredictor | None = None,
    ) -> None:
        if timeout_sec <= 0 or max_retries < 0:
            raise ValueError("model timeout must be positive and retries non-negative")
        self.model_version = model_version
        self._url = f"{url.rstrip('/')}/v1/predict"
        self._client = http_client
        self._timeout_sec = timeout_sec
        self._max_retries = max_retries
        self._fallback = fallback

    def _predict(self, request: PredictRequest) -> PredictResponse:
        try:
            received = self._client.post(self._url, json=request.model_dump(mode="json"), timeout=self._timeout_sec)
        except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError):
            raise ModelClientError("model service connection failed", retryable=True) from None
        except httpx.RequestError:
            raise ModelClientError("model service request failed") from None
        if not received.is_success:
            raise ModelClientError(
                "model service rejected the inference request", status_code=received.status_code,
                retryable=received.status_code in TRANSIENT_STATUSES,
            )
        try:
            response = PredictResponse.model_validate_json(received.content)
        except ValidationError:
            raise ModelClientError("model service returned an invalid response") from None
        validate_scores(request, response)
        return response

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        attempt = 0
        while True:
            try:
                return self._predict(request)
            except ModelClientError as error:
                if not error.retryable:
                    raise
                if attempt >= self._max_retries:
                    if self._fallback is not None:
                        return self._fallback.predict_window(request)
                    raise
                sleep(retry_delay(attempt))
                attempt += 1


def create_model_client(
    settings: Settings | None = None,
    *,
    deployment_mode: Literal["served_ai", "embedded_ai"] | None = None,
    http_client: httpx.Client | None = None,
    timeout_sec: float = 30.0,
    max_retries: int = 3,
    allow_mock_fallback: bool = True,
) -> HighlightPredictor:
    settings = settings or get_settings()
    if deployment_mode == "embedded_ai":
        return create_predictor(settings)
    fallback = create_predictor(settings) if allow_mock_fallback and settings.model_inference_mode == "mock" else None
    return HttpModelClient(
        settings.model_service_url, settings.model_version, http_client=http_client or httpx.Client(),
        timeout_sec=timeout_sec, max_retries=max_retries, fallback=fallback,
    )


@lru_cache(maxsize=1)
def worker_model_client(
    settings_json: str, deployment_mode: Literal["served_ai", "embedded_ai"], timeout_sec: float, max_retries: int,
) -> HighlightPredictor:
    return create_model_client(
        Settings.model_validate_json(settings_json), deployment_mode=deployment_mode,
        timeout_sec=timeout_sec, max_retries=max_retries,
    )
