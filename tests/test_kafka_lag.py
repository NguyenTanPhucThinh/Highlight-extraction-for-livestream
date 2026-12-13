import os
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from serving.common import kafka
from serving.common.config import Settings


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX native signals")
def test_native_lag_probe_failure_does_not_exit_the_caller(monkeypatch, caplog):
    run = subprocess.run

    def fault(_command, **kwargs):
        return run([sys.executable, "-c", "import os, resource, signal; "
                    "resource.setrlimit(resource.RLIMIT_CORE, (0, 0)); os.kill(os.getpid(), signal.SIGSEGV)"], **kwargs)

    monkeypatch.setattr(kafka.subprocess, "run", fault)
    assert kafka._run_lag_probe("broker:9092", "audio-chunks", 1.0) is None
    assert f"status {-signal.SIGSEGV}" in caplog.text


def test_lag_probe_timeout_is_bounded_and_falls_back(monkeypatch):
    def timeout(command, **kwargs):
        assert kwargs["timeout"] == 4
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(kafka.subprocess, "run", timeout)
    assert kafka._run_lag_probe("broker:9092", "audio-chunks", 1.0) is None


@pytest.mark.parametrize("lag", [None, 0, 17])
def test_concurrent_telemetry_requests_share_one_probe(monkeypatch, lag):
    calls = []
    clock = [100.0]
    settings = Settings(_env_file=None)
    ready = Barrier(12)

    def sample(*args):
        calls.append(args)
        return lag

    def request():
        ready.wait(timeout=4)
        return kafka.get_consumer_lag_total(settings)

    monkeypatch.setattr(kafka, "_lag_sample", None)
    monkeypatch.setattr(kafka, "_run_lag_probe", sample)
    monkeypatch.setattr(kafka, "monotonic", lambda: clock[0])
    with ThreadPoolExecutor(max_workers=12) as pool:
        assert list(pool.map(lambda _: request(), range(12))) == [lag] * 12
    assert calls == [(settings.kafka_bootstrap_servers, settings.kafka_topic_audio_chunks, 1.0)]
    clock[0] += 2
    assert kafka.get_consumer_lag_total(settings) == lag
    assert len(calls) == 2
