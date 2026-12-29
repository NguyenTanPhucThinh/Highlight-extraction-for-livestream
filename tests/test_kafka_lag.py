import os
import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

import pytest

from serving.common import kafka, kafka_lag_probe
from serving.common.config import Settings


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX native signals")
def test_native_lag_probe_failure_does_not_exit_the_caller(monkeypatch, caplog):
    run = subprocess.run

    def fault(_command, **kwargs):
        return run([sys.executable, "-c", "import os, resource, signal; "
                    "resource.setrlimit(resource.RLIMIT_CORE, (0, 0)); os.kill(os.getpid(), signal.SIGSEGV)"], **kwargs)

    monkeypatch.setattr(kafka.subprocess, "run", fault)
    groups = (("livestream-ingest", "livestream.video.uploaded"),)
    assert kafka._run_lag_probe("broker:9092", groups, 1.0) is None
    assert f"status {-signal.SIGSEGV}" in caplog.text

def test_lag_probe_timeout_is_bounded_and_falls_back(monkeypatch):
    def timeout(command, **kwargs):
        assert kwargs["timeout"] == 4
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(kafka.subprocess, "run", timeout)
    groups = (("clip-cutter", "livestream.highlights.ready"),)
    assert kafka._run_lag_probe("broker:9092", groups, 1.0) is None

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
    groups = (("feature-fanout", settings.kafka_topic_media_segments),
              ("clip-cutter", settings.kafka_topic_highlights_ready),
              ("vlm-worker", settings.kafka_topic_clips_cut))
    assert calls == [(settings.kafka_bootstrap_servers, groups, 1.0)]
    clock[0] += 2
    assert kafka.get_consumer_lag_total(settings) == lag
    assert len(calls) == 2

class _CommittedPartition:
    def __init__(self, partition, offset):
        self.partition = partition
        self.offset = offset
        self.error = None

def _install_probe(monkeypatch, committed, latest=10):
    def admin(_config):
        return SimpleNamespace(
            list_topics=lambda timeout=None: SimpleNamespace(
                topics={"orders": SimpleNamespace(partitions={0: None, 1: None, 2: None}, error=None)},
            ),
            list_offsets=lambda parts, **kwargs: {
                part: SimpleNamespace(result=lambda offset=latest: SimpleNamespace(offset=offset)) for part in parts
            },
        )

    def consumer(_config):
        return SimpleNamespace(
            committed=lambda parts, timeout=None: [
                _CommittedPartition(part.partition, committed.get(part.partition, -1001))
                for part in parts
            ],
            close=lambda: None,
        )

    monkeypatch.setattr(kafka_lag_probe, "AdminClient", admin)
    monkeypatch.setattr(kafka_lag_probe, "Consumer", consumer)

def test_lag_probe_requires_every_partition_committed(monkeypatch):
    _install_probe(monkeypatch, {0: 4, 1: 5})
    assert kafka_lag_probe.read_group_lag("broker:9092", "livestream-ingest", "orders", 1.0) is None

def test_lag_probe_sums_all_committed_partitions(monkeypatch):
    _install_probe(monkeypatch, {0: 4, 1: 5, 2: 6}, latest=10)
    assert kafka_lag_probe.read_group_lag("broker:9092", "livestream-ingest", "orders", 1.0) == 15

def test_lag_probe_declines_partial_group_subset(monkeypatch):
    def fake(broker, group_id, topic_name, timeout_sec):
        return None if group_id == "clip-cutter" else 3

    monkeypatch.setattr(kafka_lag_probe, "read_group_lag", fake)
    groups = [("livestream-ingest", "livestream.video.uploaded"), ("clip-cutter", "livestream.highlights.ready")]
    assert kafka_lag_probe.read_lag("broker:9092", groups, 1.0) is None

def test_deployed_groups_follow_configured_topics():
    settings = Settings(_env_file=None)
    assert kafka.deployed_consumer_groups(settings) == (
        ("feature-fanout", settings.kafka_topic_media_segments),
        ("clip-cutter", settings.kafka_topic_highlights_ready),
        ("vlm-worker", settings.kafka_topic_clips_cut),
    )
