"""Configuration and retry policy for timestamped STT calls."""

import logging
import random
import time
from collections import Counter
from collections.abc import Callable
from math import isfinite
from typing import Any

from serving.common.config import Settings, get_settings

from .contracts import STTProvider, STTRequest, STTResponse, STTRetryableError
from .hallucination_filter import HallucinationFilterConfig, filter_hallucinated_segments
from .providers import AzureSTTProvider, DeepgramSTTProvider, GoogleSTTProvider, MockSTTProvider


class FilteringSTTProvider:
    """Apply shared filtering with last-call and cumulative rejection metrics."""

    def __init__(self, provider: STTProvider, config: HallucinationFilterConfig) -> None:
        self.name = provider.name
        self._provider = provider
        self._config = config
        self.last_dropped_count = 0
        self.dropped_count = 0
        self.dropped_by_reason: Counter[str] = Counter()

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Filter only successful provider responses, preserving their metadata."""
        response = self._provider.transcribe(request)
        result = filter_hallucinated_segments(response.segments, self._config)
        self.last_dropped_count = result.dropped_count
        self.dropped_count += result.dropped_count
        self.dropped_by_reason.update(result.dropped_by_reason)
        if result.dropped_count:
            logging.getLogger(__name__).info("STT filtered %s segments: %s", result.dropped_count,
                                             result.dropped_by_reason)
        return response.model_copy(update={"segments": result.segments})


class RetryingSTTProvider:
    """Retry transient errors only, leaving all other failures to the caller."""

    def __init__(
        self, provider: STTProvider, *, max_retries: int = 3, base_delay_sec: float = 0.5, max_delay_sec: float = 8.0,
        sleep_fn: Callable[[float], None] = time.sleep, jitter_fn: Callable[[float, float], float] = random.uniform,
    ) -> None:
        if max_retries < 0 or not all(isfinite(delay) and delay >= 0 for delay in (base_delay_sec, max_delay_sec)):
            raise ValueError("retry counts and delays must be non-negative and finite")
        self.name = provider.name
        self._provider = provider
        self._max_retries = max_retries
        self._base_delay_sec = base_delay_sec
        self._max_delay_sec = max_delay_sec
        self._sleep = sleep_fn
        self._jitter = jitter_fn

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Honor Retry-After when available, otherwise back off with bounded jitter."""
        delay = min(self._base_delay_sec, self._max_delay_sec)
        for attempt in range(self._max_retries + 1):
            try:
                return self._provider.transcribe(request)
            except STTRetryableError as error:
                if attempt == self._max_retries:
                    raise
                if error.retry_after_sec is not None and isfinite(error.retry_after_sec) and error.retry_after_sec >= 0:
                    self._sleep(error.retry_after_sec)
                else:
                    self._sleep(min(self._max_delay_sec, delay + self._jitter(0.0, delay)))
                delay = min(self._max_delay_sec, delay * 2)
        raise AssertionError("retry loop must return a response or raise the last error")


def create_stt_provider(
    settings: Settings | None = None, *, wrap_retries: bool = True, **provider_kwargs: Any,
) -> STTProvider:
    """Build the configured adapter and, by default, apply the shared retry policy."""
    settings = settings or get_settings()
    provider: STTProvider
    if settings.stt_provider == "mock":
        provider = MockSTTProvider(**provider_kwargs)
    else:
        provider_kwargs.setdefault("timeout_sec", settings.stt_timeout_sec)
        match settings.stt_provider:
            case "deepgram":
                provider_kwargs.setdefault("model", settings.deepgram_model)
                provider = DeepgramSTTProvider(settings.deepgram_api_key, **provider_kwargs)
            case "google":
                provider = GoogleSTTProvider(settings.google_application_credentials, **provider_kwargs)
            case "azure":
                provider = AzureSTTProvider(settings.azure_speech_key, settings.azure_speech_region, **provider_kwargs)
    if wrap_retries:
        provider = RetryingSTTProvider(provider, max_retries=settings.stt_max_retries)
    if settings.stt_hallucination_filter_enabled:
        provider = FilteringSTTProvider(provider, HallucinationFilterConfig(
            max_repeat=settings.stt_hallucination_max_repeat,
            blocklist=tuple(settings.stt_hallucination_blocklist.split(",")),
        ))
    return provider
