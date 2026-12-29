"""Offline checks for v2 live Docker smoke assertions and CLI handling."""

from __future__ import annotations

import asyncio
import importlib
import json
import subprocess
from pathlib import Path
from uuid import UUID

import httpx
import pytest

from scripts import benchmark_m95
from scripts import e2e_docker_smoke as smoke
from serving.common.db import PIPELINE_METRIC_STAGES
from serving.common.events import (
    Frame5sSummary,
    FramesReadyEvent,
    SegmentMetadata,
    make_highlight_id,
    make_seed_id,
)
from serving.common.inference import ENCODER_EMBEDDING_DIM, EncodeResponse, ExpandResponse
from serving.common.storage import (
    build_s3_uri,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
)
from serving.common.stt import TranscriptSegment
from serving.model_service.expansion import LinearClipExpander, default_sample_expansion_head
from serving.model_service.predictors import MockModel2Predictor
from serving.spark.interval_decoder import PipelineConfig, SegmentFeaturePayload, SessionStreamState

REQUIRED_STAGES = PIPELINE_METRIC_STAGES


def telemetry():
    return {
        "window_minutes": 60,
        "active_sessions": 0,
        "completed_sessions": 1,
        "failed_sessions": 0,
        "watched_channels": 2,
        "live_channels": 1,
        "kafka_consumer_lag": 0,
        "kafka_lag_source": "broker",
        "throughput_live_min_per_wall_min": 1.0,
        "stage_latency_ms": {name: {"p50": 1, "p95": 2, "avg": 1.5, "count": 1} for name in REQUIRED_STAGES},
        "deployment_mode_breakdown": {},
        "generated_at": "2026-12-29T00:00:00Z",
    }


@pytest.mark.parametrize(
    "dependency",
    ["postgres", "minio", "kafka", "model_service", "encoder", "model2", "expansion"],
)
@pytest.mark.parametrize("defect", ["missing", "unhealthy"])
def test_health_requires_all_dependencies(dependency, defect):
    payload = {
        "status": "ok",
        "dependencies": {
            name: {"status": "ok"}
            for name in ("postgres", "minio", "kafka", "model_service", "encoder", "model2", "expansion")
        },
    }
    smoke.check_health(payload)
    if defect == "missing":
        del payload["dependencies"][dependency]
    else:
        payload["dependencies"][dependency]["status"] = "error"
    with pytest.raises(smoke.SmokeError):
        smoke.check_health(payload)


@pytest.mark.parametrize("stage", REQUIRED_STAGES)
@pytest.mark.parametrize("defect", ["missing", "empty", "negative", "nonfinite"])
def test_telemetry_requires_populated_valid_stages(stage, defect):
    payload = telemetry()
    smoke.check_telemetry(payload, {})
    if defect == "missing":
        del payload["stage_latency_ms"][stage]
    elif defect == "empty":
        payload["stage_latency_ms"][stage]["count"] = 0
    else:
        payload["stage_latency_ms"][stage]["avg"] = -1 if defect == "negative" else float("nan")
    with pytest.raises(smoke.SmokeError, match=stage):
        smoke.check_telemetry(payload, {})


@pytest.mark.parametrize("stale_stage", REQUIRED_STAGES)
def test_telemetry_requires_each_stage_to_advance(stale_stage):
    baseline = dict.fromkeys(REQUIRED_STAGES, 1)
    payload = telemetry()
    for stats in payload["stage_latency_ms"].values():
        stats["count"] = 2
    smoke.check_telemetry(payload, baseline)
    payload["stage_latency_ms"][stale_stage]["count"] = 1
    with pytest.raises(smoke.SmokeError, match=rf"{stale_stage}.*did not advance"):
        smoke.check_telemetry(payload, baseline)


def test_sse_frames_comments_multiline_and_session_id():
    async def lines():
        raw_lines = [
            ": heartbeat",
            "",
            "event: session.completed",
            'data: {"session_id":',
            'data: "session-1"}',
            "",
            "",
        ]
        for line in raw_lines:
            yield line

    async def collect():
        return [event async for event in smoke.parse_sse(lines())]

    assert asyncio.run(collect()) == [("session.completed", {"session_id": "session-1"})]


@pytest.mark.parametrize("size", [8, 2048])
@pytest.mark.parametrize("defect", ["status", "accept_ranges", "content_range", "total_size", "body_length"])
def test_range_checks_status_headers_and_length(size, defect):
    end = min(1023, size - 1)
    headers = {"Accept-Ranges": "bytes", "Content-Range": f"bytes 0-{end}/{size}"}
    content = b"x" * (end + 1)
    smoke.check_range(httpx.Response(206, headers=headers, content=content), size)
    if defect == "accept_ranges":
        del headers["Accept-Ranges"]
    elif defect == "content_range":
        del headers["Content-Range"]
    elif defect == "total_size":
        headers["Content-Range"] = f"bytes 0-{end}/{size + 1}"
    elif defect == "body_length":
        content = content[:-1]
    response = httpx.Response(200 if defect == "status" else 206, headers=headers, content=content)
    with pytest.raises(smoke.SmokeError):
        smoke.check_range(response, size)


@pytest.mark.parametrize(
    "defect",
    [None, "no_video", "zero_duration", "wrong_container", "ffprobe_error",
     "zero_decoded_frames", "missing_decoded_frames", "decode_error"],
)
def test_ffprobe_checks_playable_mp4(monkeypatch, defect):
    probe = {
        "format": {"duration": "1.5", "format_name": "mov,mp4,m4a,3gp,3g2,mj2"},
        "streams": [{"codec_type": "video", "nb_read_frames": "12"}],
    }
    if defect == "no_video":
        probe["streams"] = []
    elif defect == "zero_duration":
        probe["format"]["duration"] = "0"
    elif defect == "wrong_container":
        probe["format"]["format_name"] = "matroska,webm"
    elif defect == "zero_decoded_frames":
        probe["streams"][0]["nb_read_frames"] = "0"
    elif defect == "missing_decoded_frames":
        del probe["streams"][0]["nb_read_frames"]

    def fake_run(command, **kwargs):
        assert command[0] == "ffprobe"
        assert kwargs["check"] and kwargs["timeout"] == 30
        if defect == "ffprobe_error":
            raise subprocess.CalledProcessError(1, command)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout=json.dumps(probe),
            stderr="Error decoding frame\n" if defect == "decode_error" else "",
        )

    monkeypatch.setattr(smoke.subprocess, "run", fake_run)
    if defect:
        with pytest.raises(smoke.SmokeError):
            smoke.probe_clip_mp4(Path("clip.mp4"))
    else:
        assert smoke.probe_clip_mp4(Path("clip.mp4")) == probe


def test_real_ffprobe_rejects_truncated_mp4_with_intact_metadata(tmp_path):
    valid = tmp_path / "valid.mp4"
    subprocess.run(
        [
            "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=64x64:rate=12",
            "-t", "1", "-c:v", "libx264", "-movflags", "+faststart", str(valid),
        ],
        check=True,
        timeout=30,
    )
    smoke.probe_clip_mp4(valid)

    content = valid.read_bytes()
    media_start = content.index(b"mdat") + len(b"mdat")
    assert content.index(b"moov") < media_start < len(content)
    truncated = tmp_path / "truncated.mp4"
    truncated.write_bytes(content[:media_start])
    with pytest.raises(smoke.SmokeError, match="FFprobe MP4 verification"):
        smoke.probe_clip_mp4(truncated)


def test_cli_flags_and_environment(monkeypatch, capsys):
    monkeypatch.setenv("E2E_REPLAY_SOURCE", "demo_fixture")
    monkeypatch.setenv("E2E_API_URL", "http://api:1234/")
    configs = []

    def fake_smoke(config):
        configs.append(config)
        return {"status": "READY"}

    monkeypatch.setattr(smoke, "run_smoke", fake_smoke)
    assert smoke.main(["--model-url", "http://model:4567/", "--web-url", "", "--speed", "4x"]) == 0
    assert configs[0].api_url == "http://api:1234"
    assert configs[0].model_url == "http://model:4567"
    assert configs[0].web_url is None
    assert configs[0].replay_source_path == "demo_fixture"
    assert configs[0].replay_speed == "4x"
    assert json.loads(capsys.readouterr().out) == {"status": "READY"}
    assert smoke.main(["--session-timeout-sec", "-1"]) == 1
    monkeypatch.delenv("E2E_REPLAY_SOURCE")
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


def test_v2_stateful_pipeline_produces_expanded_clips_and_benchmark_replay_works():
    class _StubModelClient:
        def __init__(self):
            self._predictor = MockModel2Predictor()
            self._expander = LinearClipExpander(default_sample_expansion_head(), None)

        def encode(self, _request) -> EncodeResponse:
            raise NotImplementedError

        def predict_model2(self, request):
            return self._predictor.predict(request)

        def expand(self, request) -> ExpandResponse:
            return self._expander.expand(request)

        def close(self):
            pass

    intervals = benchmark_m95.replay(_StubModelClient(), total_segments=24)
    assert isinstance(intervals, list)
    # Also verify SessionStreamState directly accepts v2 FramesReadyEvent pairs
    session_id = str(UUID(int=7))
    state = SessionStreamState(session_id, PipelineConfig(clip_min_duration_sec=20.0, clip_max_duration_sec=300.0))
    bucket = "highlight-lake"
    feat_uri = build_s3_uri(bucket, features_prefix(session_id).rstrip("/")) + "/"
    meta = SegmentMetadata(
        ws_status="REPLAY",
        actual_start_sec=0.0,
        actual_end_sec=10.0,
        video_ts_uri=build_s3_uri(bucket, f"sessions/{session_id}/segments/seg_00000.ts"),
        frames_tar_uri=build_s3_uri(bucket, f"sessions/{session_id}/frames/seg_00000_frames.tar"),
        events_jsonl_uri=build_s3_uri(bucket, f"sessions/{session_id}/events/seg_00000.jsonl"),
        frames_5s=[
            Frame5sSummary(frame_index=0, frame_entry=frame_entry_name(0), comments_count=10, has_chat=True),
            Frame5sSummary(frame_index=1, frame_entry=frame_entry_name(1), comments_count=15, has_chat=True),
        ],
    )
    output = state.process_events(
        [
            FramesReadyEvent(
                session_id=session_id, segment_index=0, is_final_segment=True, modality="stt", status="OK",
                frame_indices=[0, 1], has_text=True, features_uri=feat_uri,
                artifact_uri=build_s3_uri(bucket, features_segments_jsonl_key(session_id, 0)),
                latency_ms=4, segment_metadata=meta,
            ),
            FramesReadyEvent(
                session_id=session_id, segment_index=0, is_final_segment=True, modality="encode", status="OK",
                frame_indices=[0, 1], has_image_flags=[True, True], features_uri=feat_uri,
                artifact_uri=build_s3_uri(bucket, features_frames_parquet_key(session_id, 0, 1)),
                latency_ms=4, segment_metadata=meta,
            ),
        ],
        model_client=_StubModelClient(),
        feature_loader=lambda _s, _e: SegmentFeaturePayload(
            frame_vectors={
                0: (True, [0.0] * ENCODER_EMBEDDING_DIM, True),
                1: (True, [0.0] * ENCODER_EMBEDDING_DIM, True),
            },
            transcript_segments=[TranscriptSegment(start_sec=0.0, end_sec=9.0, text="Gia hom nay 99k", confidence=0.9)],
        ),
        now_ms=1000,
    )
    assert output.is_finalized is True


@pytest.mark.parametrize(
    "failure",
    [None, "session_detail_failed", "session_sse_failed", "sse_closed", "no_completion",
     "other_session_completion", "range_bytes", "stale_clip_cut"],
)
def test_replay_sse_completion_two_phase_clip_and_telemetry_flow(monkeypatch, failure):
    session_id = str(UUID(int=11))
    seed_id = make_seed_id(session_id, 2, 5)
    highlight_id = make_highlight_id(session_id, 10.0, 40.0)
    clip_id = str(UUID(int=12))
    launched = asyncio.Event()
    stream_connected = asyncio.Event()
    calls = []
    clip_content = bytes(range(256)) * 4 + b"unrequested tail"
    jpeg_content = b"\xff\xd8\xff\xe0MOCK\xff\xd9"
    telemetry_route = ("GET", "api", "/api/v1/telemetry/summary")
    replay_route = ("POST", "api", "/api/v1/sessions/replay")
    health_and_web_routes = {
        ("GET", "api", "/health"),
        ("GET", "model", "/health"),
        ("GET", "web", "/"),
        ("GET", "web", "/telemetry"),
        ("GET", "web", f"/sessions/{session_id}"),
    }

    class Events(httpx.AsyncByteStream):
        async def __aiter__(self):
            stream_connected.set()
            yield b": connected\n\n"
            if failure == "sse_closed":
                return
            await launched.wait()
            if failure != "no_completion":
                event_sid = str(UUID(int=14)) if failure == "other_session_completion" else session_id
                if failure == "session_sse_failed":
                    yield f'event: session.failed\ndata: {{"session_id":"{event_sid}"}}\n\n'.encode()
                else:
                    cut_payload = json.dumps({"session_id": event_sid, "clip_id": clip_id})
                    yield f"event: session.clip_cut\ndata: {cut_payload}\n\n".encode()
                    yield f"event: session.clip_enriched\ndata: {cut_payload}\n\n".encode()
                    yield f'event: session.completed\ndata: {{"session_id":"{event_sid}"}}\n\n'.encode()
            await asyncio.Event().wait()

    def handle(request):
        path = request.url.path
        route = (request.method, request.url.host, path)
        calls.append(route)
        if route in health_and_web_routes:
            return httpx.Response(200, json={"status": "ok"})
        if route == ("GET", "api", "/api/v1/health"):
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "dependencies": {
                        name: {"status": "ok"}
                        for name in ("postgres", "minio", "kafka", "model_service", "encoder", "model2", "expansion")
                    },
                },
            )
        if route == ("GET", "api", "/api/v1/sessions/stream"):
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=Events())
        if route == replay_route:
            assert stream_connected.is_set()
            assert json.loads(request.content) == {"source_path": "demo_fixture", "speed": "max"}
            launched.set()
            return httpx.Response(
                202,
                json={
                    "session_id": session_id,
                    "channel_id": None,
                    "source_mode": "replay",
                    "replay_source_ref": "demo_fixture/video.mp4",
                    "replay_speed": None,
                    "status": "RECORDING",
                    "ws_status": "REPLAY",
                    "started_at": "2026-12-29T00:00:00Z",
                },
            )
        if route == ("GET", "api", f"/api/v1/sessions/{session_id}"):
            return httpx.Response(
                200,
                json={
                    "session_id": session_id,
                    "channel_id": None,
                    "unique_id": None,
                    "source_mode": "replay",
                    "room_id": None,
                    "room_title": None,
                    "replay_source_ref": "demo_fixture/video.mp4",
                    "replay_speed": None,
                    "status": "FAILED" if failure == "session_detail_failed" else "READY",
                    "ws_status": "REPLAY",
                    "total_segments": 3,
                    "processed_segments": 3,
                    "processed_minutes": 0.5,
                    "duration_sec": 30.0,
                    "highlights_finalized": True,
                    "expected_clips": 1,
                    "clip_count": 1,
                    "seed_count": 1,
                    "error_message": None,
                    "started_at": "2026-12-29T00:00:00Z",
                    "ended_at": "2026-12-29T00:00:10Z",
                    "updated_at": "2026-12-29T00:00:10Z",
                    "completed_at": "2026-12-29T00:00:10Z",
                    "frames_5s": [],
                    "seeds": [
                        {
                            "seed_id": seed_id,
                            "run_start_frame": 2,
                            "run_end_frame": 5,
                            "seed_frame": 5,
                            "seed_sec": 25.0,
                            "run_frame_count": 4,
                            "confidence": 0.87,
                            "model_version": "model2-v1",
                            "status": "EXPANDED",
                            "created_at": "2026-12-29T00:00:05Z",
                        },
                    ],
                    "highlights": [
                        {
                            "highlight_id": highlight_id,
                            "rank": 1,
                            "source_seed_id": seed_id,
                            "start_sec": 10.0,
                            "end_sec": 40.0,
                            "confidence": 0.87,
                            "expansion_mode": "learned",
                            "head_version": "head-v1",
                            "batch_seq": 0,
                            "clip": {
                                "clip_id": clip_id,
                                "cut_status": "READY",
                                "cut_error": None,
                                "cut_mode": "stream_copy",
                                "actual_start_sec": 10.0,
                                "actual_end_sec": 40.0,
                                "duration_sec": 30.0,
                                "file_size_bytes": len(clip_content),
                                "cut_latency_ms": 1,
                                "stream_url": f"/api/v1/clips/{clip_id}/stream",
                                "download_url": f"/api/v1/clips/{clip_id}/download",
                                "vlm_status": "READY",
                                "vlm_model": "mock-vlm",
                                "vlm_latency_ms": 10,
                                "vlm_error": None,
                                "product": {
                                    "product_name": "Ao thun cotton",
                                    "price_text": "99.000d",
                                    "promo_text": "Freeship",
                                    "product_confidence": 0.94,
                                    "best_frame_index": 5,
                                    "image_url": f"/api/v1/clips/{clip_id}/product-image",
                                },
                            },
                        },
                    ],
                },
            )
        if route == ("GET", "api", f"/api/v1/clips/{clip_id}/stream"):
            assert request.headers["Range"] == "bytes=0-1023"
            partial = clip_content[:1024]
            if failure == "range_bytes":
                partial = b"\xff" + partial[1:]
            return httpx.Response(
                206,
                headers={"Accept-Ranges": "bytes", "Content-Range": f"bytes 0-1023/{len(clip_content)}"},
                content=partial,
            )
        if route == ("GET", "api", f"/api/v1/clips/{clip_id}/download"):
            return httpx.Response(
                200,
                headers={"Content-Disposition": 'attachment; filename="clip.mp4"'},
                content=clip_content,
            )
        if route == ("GET", "api", f"/api/v1/clips/{clip_id}/product-image"):
            return httpx.Response(200, headers={"Content-Type": "image/jpeg"}, content=jpeg_content)
        if route == telemetry_route:
            payload = telemetry()
            if launched.is_set():
                for stage, stats in payload["stage_latency_ms"].items():
                    if (failure, stage) != ("stale_clip_cut", "clip_cut"):
                        stats["count"] += 1
            return httpx.Response(200, json=payload)
        pytest.fail(f"Unexpected request: {route}")

    original_client = httpx.AsyncClient
    monkeypatch.setattr(
        smoke.httpx,
        "AsyncClient",
        lambda **kwargs: original_client(transport=httpx.MockTransport(handle), **kwargs),
    )
    probes = []

    def probe(path):
        assert path.read_bytes() == clip_content
        probes.append(path)
        return {}

    monkeypatch.setattr(smoke, "probe_clip_mp4", probe)
    config = smoke.SmokeConfig(
        "http://api",
        "http://model",
        "http://web",
        "demo_fixture",
        replay_speed="max",
        health_timeout_sec=1,
        session_timeout_sec=1,
        poll_interval_sec=0.001,
    )
    if failure:
        expected_error = {
            "session_detail_failed": "FAILED",
            "session_sse_failed": "failed according to SSE",
            "sse_closed": "closed",
            "no_completion": "deadline",
            "other_session_completion": "deadline",
            "range_bytes": "Range response bytes do not match the download",
            "stale_clip_cut": "clip_cut.*did not advance",
        }
        with pytest.raises(smoke.SmokeError, match=expected_error[failure]):
            smoke.run_smoke(config)
    else:
        report = smoke.run_smoke(config)
        assert report["sse_events"] == ["session.clip_cut", "session.clip_enriched", "session.completed"]
        assert report["clip_count"] == 1
        assert probes and all(not path.exists() for path in probes)
        assert calls.index(telemetry_route) < calls.index(replay_route)
        assert calls.count(telemetry_route) == 2
        assert all(report["stage_latency_ms"][stage]["count"] == 2 for stage in REQUIRED_STAGES)
        assert set(calls) == health_and_web_routes | {
            ("GET", "api", "/api/v1/health"),
            ("POST", "api", "/api/v1/sessions/replay"),
            ("GET", "api", "/api/v1/sessions/stream"),
            ("GET", "api", f"/api/v1/sessions/{session_id}"),
            ("GET", "api", f"/api/v1/clips/{clip_id}/stream"),
            ("GET", "api", f"/api/v1/clips/{clip_id}/download"),
            ("GET", "api", f"/api/v1/clips/{clip_id}/product-image"),
            ("GET", "api", "/api/v1/telemetry/summary"),
        }


def test_unhealthy_stack_respects_deadline_and_redacts_network_errors(monkeypatch):
    original_client = httpx.AsyncClient

    def fail(request):
        raise httpx.ConnectError("sensitive request detail", request=request)

    monkeypatch.setattr(
        smoke.httpx,
        "AsyncClient",
        lambda **kwargs: original_client(transport=httpx.MockTransport(fail), **kwargs),
    )
    with pytest.raises(smoke.SmokeError, match="health deadline") as error:
        smoke.run_smoke(
            smoke.SmokeConfig(
                "http://api",
                "http://model",
                None,
                "demo_fixture",
                health_timeout_sec=0.01,
                poll_interval_sec=0.001,
            ),
        )
    assert "sensitive" not in str(error.value)
