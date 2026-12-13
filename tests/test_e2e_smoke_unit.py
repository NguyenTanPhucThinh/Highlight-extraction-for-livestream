"""Offline checks for live Docker smoke assertions and command line handling."""

import asyncio
import importlib
import io
import json
import subprocess
import wave
from pathlib import Path
from uuid import UUID

import httpx
import pytest

from scripts import e2e_docker_smoke as smoke
from serving.common.stt import STTRequest
from serving.model_service.predictors import MockHighlightPredictor
from serving.spark.interval_decoder import DecoderConfig, JobStreamState
from serving.spark.transcript_merger import ChunkTranscript, align_chunk_segments
from serving.stt.providers import MockSTTProvider


def telemetry():
    return {
        "window_minutes": 60, "active_jobs": 0, "completed_jobs": 1, "failed_jobs": 0,
        "kafka_consumer_lag": 0, "kafka_lag_source": "broker", "throughput_audio_min_per_wall_min": 1,
        "stage_latency_ms": {name: {"p50": 1, "p95": 2, "avg": 1.5, "count": 1} for name in smoke.STAGES},
        "deployment_mode_breakdown": {}, "generated_at": "2026-12-14T00:00:00Z",
    }


def test_health_requires_all_dependencies():
    payload = {"status": "ok", "dependencies": {
        name: {"status": "ok"} for name in ("postgres", "minio", "kafka", "model_service")
    }}
    smoke.check_health(payload)
    payload["dependencies"].pop("kafka")
    with pytest.raises(smoke.SmokeError, match="dependencies"):
        smoke.check_health(payload)
    payload["dependencies"]["kafka"] = {"status": "error"}
    with pytest.raises(smoke.SmokeError):
        smoke.check_health(payload)


@pytest.mark.parametrize("stage", smoke.STAGES)
@pytest.mark.parametrize("defect", ["missing", "empty", "negative", "nonfinite"])
def test_telemetry_requires_populated_valid_stages(stage, defect):
    payload = telemetry()
    smoke.check_telemetry(payload)
    if defect == "missing":
        del payload["stage_latency_ms"][stage]
    elif defect == "empty":
        payload["stage_latency_ms"][stage]["count"] = 0
    else:
        payload["stage_latency_ms"][stage]["avg"] = -1 if defect == "negative" else float("nan")
    with pytest.raises(smoke.SmokeError, match=stage):
        smoke.check_telemetry(payload)


def test_sse_frames_comments_multiline_and_job_id():
    async def lines():
        for line in [": heartbeat", "", "event: job.completed", 'data: {"job_id":', 'data: "job-1"}', "", ""]:
            yield line

    async def collect():
        return [event async for event in smoke.parse_sse(lines())]

    assert asyncio.run(collect()) == [("job.completed", {"job_id": "job-1"})]


@pytest.mark.parametrize("size", [8, 2048])
def test_range_checks_status_headers_and_length(size):
    end = min(1023, size - 1)
    headers = {"Accept-Ranges": "bytes", "Content-Range": f"bytes 0-{end}/{size}"}
    smoke.check_range(httpx.Response(206, headers=headers, content=b"x" * (end + 1)), size)
    for response in (
        httpx.Response(200, headers=headers, content=b"x" * (end + 1)),
        httpx.Response(206, content=b"x" * (end + 1)),
        httpx.Response(206, headers=headers, content=b"x"),
    ):
        with pytest.raises(smoke.SmokeError):
            smoke.check_range(response, size)


@pytest.mark.parametrize("defect", [None, "no_video", "zero_duration", "wrong_container", "ffprobe_error"])
def test_ffprobe_checks_playable_mp4(monkeypatch, defect):
    probe = {"format": {"duration": "1.5", "format_name": "mov,mp4,m4a,3gp,3g2,mj2"},
             "streams": [{"codec_type": "video"}]}
    if defect == "no_video":
        probe["streams"] = []
    elif defect == "zero_duration":
        probe["format"]["duration"] = "0"
    elif defect == "wrong_container":
        probe["format"]["format_name"] = "matroska,webm"

    def fake_run(command, **kwargs):
        assert command[0] == "ffprobe"
        assert kwargs["check"] and kwargs["timeout"] == 30
        if defect == "ffprobe_error":
            raise subprocess.CalledProcessError(1, command)
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(probe))

    monkeypatch.setattr(smoke.subprocess, "run", fake_run)
    if defect:
        with pytest.raises(smoke.SmokeError):
            smoke.probe_clip_mp4(Path("clip.mp4"))
    else:
        assert smoke.probe_clip_mp4(Path("clip.mp4")) == probe


def test_cli_flags_and_environment(monkeypatch, capsys):
    monkeypatch.setenv("E2E_VIDEO_PATH", "/tmp/input.mp4")
    monkeypatch.setenv("E2E_API_URL", "http://api:1234/")
    configs = []

    def fake_smoke(config):
        configs.append(config)
        return {"status": "READY"}

    monkeypatch.setattr(smoke, "run_smoke", fake_smoke)
    assert smoke.main(["--model-url", "http://model:4567/", "--web-url", ""]) == 0
    assert configs[0].api_url == "http://api:1234"
    assert configs[0].model_url == "http://model:4567"
    assert configs[0].web_url is None
    assert configs[0].video_path == Path("/tmp/input.mp4")
    assert json.loads(capsys.readouterr().out) == {"status": "READY"}
    assert smoke.main(["--job-timeout-sec", "-1"]) == 1
    monkeypatch.delenv("E2E_VIDEO_PATH")
    with pytest.raises(SystemExit) as error:
        smoke.main([])
    assert error.value.code == 2


@pytest.mark.parametrize("enabled", [None, "0", "true", "1"])
def test_live_wrapper_is_strictly_opt_in(monkeypatch, enabled):
    if enabled is None:
        monkeypatch.delenv("RUN_DOCKER_E2E", raising=False)
    else:
        monkeypatch.setenv("RUN_DOCKER_E2E", enabled)
    module = importlib.import_module("tests.e2e.test_docker_stack")
    module = importlib.reload(module)
    assert module.pytestmark.args[0] is (enabled != "1")


def test_missing_video_fails_before_network(tmp_path):
    with pytest.raises(smoke.SmokeError, match="non-empty"):
        smoke.run_smoke(smoke.SmokeConfig("http://api", "http://model", None, tmp_path / "missing.mp4"))


def test_mock_transcript_produces_clips_with_default_decoder_thresholds():
    audio = io.BytesIO()
    with wave.open(audio, "wb") as writer:
        writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        writer.writeframes(b"\0\0" * 16000 * 30)
    job_id = str(UUID(int=7))
    transcript = MockSTTProvider().transcribe(STTRequest(
        job_id=job_id, chunk_index=0, audio_bytes=audio.getvalue(), mime_type="audio/wav",
    ))
    chunk = ChunkTranscript(
        job_id=job_id, chunk_index=0, total_chunks=1, is_last_chunk=True,
        chunk_start_sec=0, chunk_end_sec=30, overlap_sec=0,
        segments=tuple(align_chunk_segments(job_id, 0, 0, 30, transcript.segments)),
    )
    batches = JobStreamState(job_id).ingest_chunks([chunk], MockHighlightPredictor(), DecoderConfig())
    highlights = [highlight for batch in batches for highlight in batch.highlights]
    assert highlights
    assert all(highlight.end_sec - highlight.start_sec >= 5 for highlight in highlights)


@pytest.mark.parametrize("failure", [None, "job_failed", "sse_closed", "no_completion"])
def test_upload_sse_completion_clip_and_telemetry_flow(monkeypatch, tmp_path, failure):
    job_id, clip_id = str(UUID(int=11)), str(UUID(int=12))
    video = tmp_path / "video.mp4"
    video.write_bytes(b"source video")
    confirmed = asyncio.Event()
    stream_connected = asyncio.Event()
    calls = []

    class Events(httpx.AsyncByteStream):
        async def __aiter__(self):
            stream_connected.set()
            yield b": connected\n\n"
            if failure == "sse_closed":
                return
            await confirmed.wait()
            if failure != "no_completion":
                yield f'event: job.completed\ndata: {{"job_id":"{job_id}"}}\n\n'.encode()
            await asyncio.Event().wait()

    def handle(request):
        path = request.url.path
        calls.append((request.method, path))
        if path == "/api/v1/health":
            return httpx.Response(200, json={"status": "ok", "dependencies": {
                name: {"status": "ok"} for name in ("postgres", "minio", "kafka", "model_service")
            }})
        if path == "/api/v1/uploads/init":
            assert json.loads(request.content)["file_size_bytes"] == video.stat().st_size
            return httpx.Response(200, json={
                "job_id": job_id, "object_key": "uploads/video.mp4", "upload_url": "http://storage/upload",
                "method": "PUT", "required_headers": {"x-amz-tagging": "upload_state=unconfirmed",
                                                       "If-None-Match": "*"}, "expires_in_sec": 3600,
            })
        if path == "/upload":
            assert request.method == "PUT" and request.content == video.read_bytes()
            assert request.headers["if-none-match"] == "*"
            assert request.headers["x-amz-tagging"] == "upload_state=unconfirmed"
            return httpx.Response(200)
        if path == "/api/v1/jobs/stream":
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=Events())
        if path.endswith("/complete"):
            assert stream_connected.is_set()
            confirmed.set()
            return httpx.Response(202, json={})
        if path == f"/api/v1/jobs/{job_id}":
            return httpx.Response(200, json={
                "job_id": job_id, "source_filename": video.name,
                "status": "FAILED" if failure == "job_failed" else "READY",
                "file_size_bytes": 12, "created_at": "2026-12-14T00:00:00Z", "duration_sec": 45,
                "total_chunks": 2, "processed_chunks": 2, "clip_count": 1, "highlights_finalized": True,
                "error_message": None, "updated_at": "2026-12-14T00:01:00Z", "completed_at": None,
                "transcript_segments": [], "highlights": [{
                    "highlight_id": str(UUID(int=13)), "rank": 1, "start_sec": 5, "end_sec": 11,
                    "confidence": 0.95, "label": "highlight", "model_version": "mock", "batch_seq": 0,
                    "clip": {"clip_id": clip_id, "cut_mode": "stream_copy", "actual_start_sec": 5,
                             "actual_end_sec": 11, "duration_sec": 6, "file_size_bytes": 8,
                             "cut_latency_ms": 1, "stream_url": "unused", "download_url": "unused"},
                }],
            })
        if path == f"/api/v1/clips/{clip_id}/stream":
            assert request.headers["Range"] == "bytes=0-1023"
            return httpx.Response(206, headers={"Accept-Ranges": "bytes", "Content-Range": "bytes 0-7/8"},
                                  content=b"clipdata")
        if path == f"/api/v1/clips/{clip_id}/download":
            return httpx.Response(200, headers={"Content-Disposition": 'attachment; filename="clip.mp4"'},
                                  content=b"clipdata")
        if path == "/api/v1/telemetry/summary":
            return httpx.Response(200, json=telemetry())
        return httpx.Response(200, json={"status": "ok"})

    original_client = httpx.AsyncClient
    monkeypatch.setattr(smoke.httpx, "AsyncClient", lambda **kwargs: original_client(
        transport=httpx.MockTransport(handle), **kwargs,
    ))
    probes = []

    def probe(path):
        assert path.read_bytes() == b"clipdata"
        probes.append(path)
        return {}

    monkeypatch.setattr(smoke, "probe_clip_mp4", probe)
    config = smoke.SmokeConfig("http://api", "http://model", "http://web", video,
                               health_timeout_sec=1, job_timeout_sec=1, poll_interval_sec=0.001)
    if failure:
        with pytest.raises(smoke.SmokeError, match="FAILED|closed|deadline"):
            smoke.run_smoke(config)
    else:
        report = smoke.run_smoke(config)
        assert report["sse_events"] == ["job.completed"] and report["clip_count"] == 1
        assert probes and all(not path.exists() for path in probes)
        assert ("GET", "/telemetry") in calls and ("GET", f"/jobs/{job_id}") in calls


def test_unhealthy_stack_respects_deadline_and_redacts_network_errors(monkeypatch, tmp_path):
    video = tmp_path / "video.mp4"
    video.write_bytes(b"input")
    original_client = httpx.AsyncClient

    def fail(request):
        raise httpx.ConnectError("sensitive request detail", request=request)

    monkeypatch.setattr(smoke.httpx, "AsyncClient", lambda **kwargs: original_client(
        transport=httpx.MockTransport(fail), **kwargs,
    ))
    with pytest.raises(smoke.SmokeError, match="health deadline") as error:
        smoke.run_smoke(smoke.SmokeConfig("http://api", "http://model", None, video,
                                         health_timeout_sec=0.01, poll_interval_sec=0.001))
    assert "sensitive" not in str(error.value)
