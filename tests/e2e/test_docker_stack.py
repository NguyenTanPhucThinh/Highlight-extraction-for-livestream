"""Opt-in verification of a running Docker stack, offline by default."""

import os
import subprocess
from pathlib import Path

import pytest

from scripts.e2e_docker_smoke import SmokeConfig, run_smoke

pytestmark = pytest.mark.skipif(os.getenv("RUN_DOCKER_E2E") != "1", reason="Set RUN_DOCKER_E2E=1 for live Docker E2E")


def test_docker_upload_to_playable_clips(tmp_path):
    video_path = Path(os.environ["E2E_VIDEO_PATH"]) if os.getenv("E2E_VIDEO_PATH") else tmp_path / "synthetic.mp4"
    if not os.getenv("E2E_VIDEO_PATH"):
        subprocess.run([
            "ffmpeg", "-v", "error", "-y", "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=16000", "-t", "45",
            "-c:v", "libx264", "-preset", "ultrafast", "-g", "25", "-c:a", "aac", str(video_path),
        ], check=True, timeout=60)
    report = run_smoke(SmokeConfig(
        api_url=os.getenv("E2E_API_URL", "http://localhost:8000").rstrip("/"),
        model_url=os.getenv("E2E_MODEL_URL", "http://localhost:8001").rstrip("/"),
        web_url=os.getenv("E2E_WEB_URL", "http://localhost:5173").rstrip("/") or None,
        video_path=video_path,
    ))
    assert report["status"] == "READY"
    assert report["clip_count"] > 0
    assert "job.completed" in report["sse_events"]
