"""Opt-in verification of a running v2 Docker stack, offline by default."""

import os

import pytest

from scripts.e2e_docker_smoke import SmokeConfig, run_smoke

pytestmark = pytest.mark.skipif(os.getenv("RUN_DOCKER_E2E") != "1", reason="Set RUN_DOCKER_E2E=1 for live Docker E2E")


def test_docker_replay_to_two_phase_playable_clips():
    report = run_smoke(SmokeConfig(
        api_url=os.getenv("E2E_API_URL", "http://localhost:8000").rstrip("/"),
        model_url=os.getenv("E2E_MODEL_URL", "http://localhost:8001").rstrip("/"),
        web_url=os.getenv("E2E_WEB_URL", "http://localhost:5173").rstrip("/") or None,
        replay_source_path=os.getenv("E2E_REPLAY_SOURCE", "demo_fixture"),
        replay_speed=os.getenv("E2E_REPLAY_SPEED", "max"),
    ))
    assert report["status"] in {"READY", "PARTIAL"}
    assert report["clip_count"] > 0
    assert "session.completed" in report["sse_events"]
