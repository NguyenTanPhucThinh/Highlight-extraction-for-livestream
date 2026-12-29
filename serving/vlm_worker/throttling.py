"""Per-replica token bucket rate limiter and Retry-After backoff helpers."""

from __future__ import annotations

import math
import random
import time
from collections.abc import Callable
from threading import Lock

from .contracts import VLMRetryableError


class TokenBucket:
    """Thread-safe per-replica token bucket enforcing ``VLM_RATE_LIMIT_RPM``."""

    def __init__(
        self,
        rpm: int,
        *,
        capacity: float | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if isinstance(rpm, bool) or not isinstance(rpm, int) or rpm < 1:
            raise ValueError("rpm must be a positive integer")
        resolved_capacity = float(rpm) if capacity is None else float(capacity)
        if not math.isfinite(resolved_capacity) or resolved_capacity < 1.0:
            raise ValueError("bucket capacity must be finite and >= 1.0")
        self.rpm = rpm
        self.capacity = resolved_capacity
        self._rate_per_sec = rpm / 60.0
        self._clock = clock
        self._tokens = resolved_capacity
        self._last_refill = clock()
        self._lock = Lock()

    def now(self) -> float:
        """Return the current bucket clock timestamp."""
        return self._clock()

    def credit_elapsed(self, elapsed_sec: float) -> None:
        """Advance token refill for non-blocking test sleeps without moving wall clock."""
        if not math.isfinite(elapsed_sec) or elapsed_sec <= 0.0:
            return
        with self._lock:
            self._tokens = min(self.capacity, self._tokens + elapsed_sec * self._rate_per_sec)

    def acquire_wait_sec(self, tokens: float = 1.0) -> float:
        """Consume ``tokens`` if available, otherwise return seconds until sufficient tokens refill."""
        if not math.isfinite(tokens) or tokens <= 0.0 or tokens > self.capacity:
            raise ValueError("requested tokens must be positive and within capacity")
        with self._lock:
            now = self._clock()
            elapsed = max(0.0, now - self._last_refill)
            self._tokens = min(self.capacity, self._tokens + elapsed * self._rate_per_sec)
            self._last_refill = now
            if self._tokens >= tokens:
                self._tokens -= tokens
                return 0.0
            deficit = tokens - self._tokens
            return deficit / self._rate_per_sec


def is_rate_limit_error(exc: VLMRetryableError) -> bool:
    """Return True when the retryable error represents HTTP 429 / rate-limit throttling."""
    text = str(exc).lower()
    return "429" in text or "rate limit" in text or "too many requests" in text


def compute_backoff_sec(
    attempt: int,
    *,
    retry_after_sec: float | None = None,
    base_delay_sec: float = 1.0,
    max_delay_sec: float = 60.0,
    jitter_ratio: float = 0.25,
    rng: Callable[[], float] = random.random,
) -> float:
    """Compute ``max(retry_after_sec, exponential_backoff) + jitter`` in seconds."""
    if base_delay_sec <= 0 or max_delay_sec <= 0:
        raise ValueError("backoff bounds must be positive")
    exp_delay = min(max_delay_sec, base_delay_sec * (2 ** max(0, attempt - 1)))
    anchor = exp_delay
    if retry_after_sec is not None and math.isfinite(retry_after_sec) and retry_after_sec > 0:
        anchor = max(anchor, float(retry_after_sec))
    jitter_factor = max(0.0, min(1.0, float(rng())))
    jitter = anchor * max(0.0, jitter_ratio) * jitter_factor
    return anchor + jitter
