"""CPU-only benchmark primitive; returns aggregate metrics, never texts or scores.

Run in a fresh process for meaningful memory comparisons: Windows ``peak_wset``
is a process-lifetime high-water mark, not a benchmark-local allocation counter.
"""
from collections.abc import Callable
import math
from numbers import Real
import threading
import time

import psutil


_SAMPLE_SECONDS = 0.005


def _nearest_rank(values: list[float], percentile: float) -> float:
    ordered = sorted(values)
    return ordered[math.ceil(percentile * len(ordered)) - 1]


def _scores(value: object, size: int) -> list[float]:
    if not isinstance(value, list) or len(value) != size:
        raise ValueError('predict must return one score per input in a list')
    if any(isinstance(score, bool) or not isinstance(score, Real)
           or not math.isfinite(score) for score in value):
        raise ValueError('predict scores must be finite real numbers')
    return [float(score) for score in value]


def measure(loader: Callable, requests: dict[str, list[str]], repeats: int = 5) -> dict:
    """Load once, warm each ordered batch once, then time ``repeats`` calls.

    Each named request must contain exactly 16 or 64 strings. Prediction receives
    a fresh list preserving that order. Scores must match the warm-up exactly on
    every repeat. Timing covers prediction only, not validation or sampling.
    Throughput is total timed segments divided by total prediction seconds.
    RSS includes the entire current process; the sampler also incorporates the
    Windows process-lifetime peak working set when available. Request names should
    be non-sensitive labels: they are the only caller-supplied values returned.
    """
    if not callable(loader):
        raise ValueError('loader must be callable')
    if isinstance(repeats, bool) or not isinstance(repeats, int) or repeats < 1:
        raise ValueError('repeats must be a positive integer')
    if not isinstance(requests, dict) or not requests:
        raise ValueError('requests must be a nonempty dictionary')
    batches = {}
    for name, texts in requests.items():
        if not isinstance(name, str) or not name:
            raise ValueError('request names must be nonempty strings')
        if (not isinstance(texts, list) or len(texts) not in (16, 64)
                or any(not isinstance(text, str) for text in texts)):
            raise ValueError('each request must be a list of exactly 16 or 64 strings')
        batches[name] = list(texts)

    process = psutil.Process()
    baseline = process.memory_info()
    peak = max(baseline.rss, getattr(baseline, 'peak_wset', 0))
    errors = []
    stop = threading.Event()

    def sample():
        nonlocal peak
        info = process.memory_info()
        peak = max(peak, info.rss, getattr(info, 'peak_wset', 0))
        return info.rss

    def monitor():
        try:
            while not stop.wait(_SAMPLE_SECONDS):
                sample()
        except Exception as exc:
            errors.append(exc)

    sampler = threading.Thread(target=monitor, name='cpu-measure-rss', daemon=True)
    sampler.start()
    try:
        started = time.perf_counter()
        predict = loader()
        load_seconds = time.perf_counter() - started
        after_load = sample()
        if not callable(predict):
            raise ValueError('loader must return a callable predictor')
        results = {}
        for name, texts in batches.items():
            reference = _scores(predict(list(texts)), len(texts))
            sample()
            latencies = []
            for _ in range(repeats):
                request = list(texts)
                started = time.perf_counter()
                output = predict(request)
                elapsed = time.perf_counter() - started
                if not math.isfinite(elapsed) or elapsed <= 0:
                    raise ValueError('prediction timer must produce positive finite seconds')
                if _scores(output, len(texts)) != reference:
                    raise ValueError('predict scores are not reproducible')
                latencies.append(elapsed)
                sample()
            results[name] = {
                'segments_per_request': len(texts),
                'latency_p50_seconds': _nearest_rank(latencies, 0.50),
                'latency_p95_seconds': _nearest_rank(latencies, 0.95),
                'throughput_segments_per_second': len(texts) * repeats / sum(latencies),
            }
    finally:
        stop.set()
        sampler.join()
    sample()
    if errors:
        raise RuntimeError('process memory sampling failed') from errors[0]
    return {
        'schema_version': 1,
        'repeats': repeats,
        'warmup_calls_per_request': 1,
        'load_seconds': load_seconds,
        'memory': {
            'rss_baseline_bytes': baseline.rss,
            'rss_after_load_bytes': after_load,
            'peak_rss_bytes': peak,
        },
        'requests': results,
    }
