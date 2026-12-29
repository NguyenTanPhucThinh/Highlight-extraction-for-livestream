#!/usr/bin/env python3
"""Exercise a running v2 serving stack from deterministic Live Replay through 2-phase VLM clips."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import subprocess
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any

import httpx

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from serving.api.schemas import (
    DetailedHealthResponse,
    ReplayLaunchResponse,
    SessionDetail,
    TelemetrySummaryResponse,
)
from serving.common.db import PIPELINE_METRIC_STAGES

STAGES = PIPELINE_METRIC_STAGES
LIVE_EVENTS = {
    "session.progress",
    "session.seed_detected",
    "session.clip_cut",
    "session.clip_enriched",
    "session.completed",
}


class SmokeError(RuntimeError):
    """A smoke assertion failed without exposing credentials or host internals."""


@dataclass(frozen=True)
class SmokeConfig:
    api_url: str
    model_url: str
    web_url: str | None
    replay_source_path: str
    replay_speed: str = "max"
    health_timeout_sec: float = 180.0
    session_timeout_sec: float = 300.0
    poll_interval_sec: float = 2.0

    def __post_init__(self) -> None:
        if not self.replay_source_path.strip():
            raise ValueError("replay_source_path must not be empty")
        for value in (self.health_timeout_sec, self.session_timeout_sec, self.poll_interval_sec):
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Timeouts and poll interval must be positive finite numbers")


async def parse_sse(lines: AsyncIterator[str]) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    """Parse framed SSE, ignoring comments and joining multiline JSON data."""
    event = "message"
    data: list[str] = []
    async for line in lines:
        if not line:
            if data:
                payload = json.loads("\n".join(data))
                if not isinstance(payload, dict):
                    raise SmokeError("SSE data must be a JSON object")
                yield event, payload
            event, data = "message", []
        elif not line.startswith(":"):
            field, _, value = line.partition(":")
            value = value.removeprefix(" ")
            if field == "event":
                event = value
            elif field == "data":
                data.append(value)


def probe_clip_mp4(clip_path: Path) -> dict[str, Any]:
    """Require a positive-duration MP4 with video frames that decode without errors."""
    try:
        result = subprocess.run(
            [
                "ffprobe", "-v", "error", "-select_streams", "V", "-count_frames",
                "-show_format", "-show_streams", "-of", "json", str(clip_path),
            ],
            capture_output=True, text=True, check=True, timeout=30,
        )
        probe = json.loads(result.stdout)
        duration = float(probe["format"]["duration"])
        if (
            result.stderr.strip()
            or "mp4" not in probe["format"]["format_name"].split(",")
            or not math.isfinite(duration)
            or duration <= 0
            or not any(
                stream.get("codec_type") == "video" and int(stream.get("nb_read_frames", 0)) > 0
                for stream in probe["streams"]
            )
        ):
            raise ValueError("Not a playable MP4")
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        raise SmokeError("Downloaded clip failed FFprobe MP4 verification") from None
    return probe


def check_health(payload: dict[str, Any]) -> None:
    """Require healthy API dependencies and all three model-service components."""
    health = DetailedHealthResponse.model_validate(payload)
    required = ("postgres", "minio", "kafka", "model_service", "encoder", "model2", "expansion")
    if health.status != "ok" or any(
        name not in health.dependencies or health.dependencies[name].status != "ok"
        for name in required
    ):
        raise SmokeError("API dependencies are not healthy")


def check_telemetry(payload: dict[str, Any], baseline_counts: dict[str, int]) -> None:
    """Verify all 10 SE363 telemetry stages are finite and advanced over baseline."""
    telemetry = TelemetrySummaryResponse.model_validate(payload)
    for stage in STAGES:
        stats = telemetry.stage_latency_ms.get(stage)
        if stats is None or stats.count < 1 or any(
            not math.isfinite(value) or value < 0 for value in (stats.p50, stats.p95, stats.avg)
        ):
            raise SmokeError(f"Telemetry stage {stage} has no valid samples")
        baseline_count = baseline_counts.get(stage, 0)
        if stats.count <= baseline_count:
            raise SmokeError(f"Telemetry stage {stage} count did not advance ({baseline_count} -> {stats.count})")


def check_range(response: httpx.Response, file_size: int) -> None:
    """Verify HTTP 206 partial-content response headers and byte length."""
    end = min(1023, file_size - 1)
    if (
        response.status_code != 206
        or response.headers.get("accept-ranges") != "bytes"
        or response.headers.get("content-range") != f"bytes 0-{end}/{file_size}"
        or len(response.content) != end + 1
    ):
        raise SmokeError("Clip Range response did not return the requested partial bytes")


async def _request(client: httpx.AsyncClient, method: str, url: str, **kwargs: Any) -> httpx.Response:
    response = await client.request(method, url, **kwargs)
    if not response.is_success:
        raise SmokeError(f"{method} request failed with HTTP {response.status_code}")
    return response


async def _wait_healthy(client: httpx.AsyncClient, config: SmokeConfig) -> None:
    deadline = monotonic() + config.health_timeout_sec
    while True:
        try:
            async with asyncio.timeout(max(0, deadline - monotonic())):
                liveness = await _request(client, "GET", f"{config.api_url}/health")
                if liveness.json().get("status") != "ok":
                    raise SmokeError("API liveness is not ok")
                check_health((await _request(client, "GET", f"{config.api_url}/api/v1/health")).json())
                model = await _request(client, "GET", f"{config.model_url}/health")
                if model.json().get("status") != "ok":
                    raise SmokeError("Model health is not ok")
                if config.web_url:
                    web = await _request(client, "GET", config.web_url)
                    if web.status_code != 200:
                        raise SmokeError("Web root did not return HTTP 200")
            return
        except (httpx.HTTPError, SmokeError, ValueError, TimeoutError):
            if monotonic() >= deadline:
                raise SmokeError("Stack did not become healthy before the health deadline") from None
            await asyncio.sleep(min(config.poll_interval_sec, max(0, deadline - monotonic())))


async def _collect_events(
    client: httpx.AsyncClient,
    api_url: str,
    session_id_holder: list[str],
    connected: asyncio.Event,
    events: list[str],
    completed: asyncio.Event,
) -> None:
    async with client.stream("GET", f"{api_url}/api/v1/sessions/stream", timeout=None) as response:
        if response.status_code != 200 or not response.headers.get("content-type", "").startswith("text/event-stream"):
            raise SmokeError("Sessions SSE subscription failed")

        async def lines() -> AsyncIterator[str]:
            async for line in response.aiter_lines():
                if line == ": connected":
                    connected.set()
                yield line

        async for event, payload in parse_sse(lines()):
            if session_id_holder and payload.get("session_id") == session_id_holder[0]:
                if event == "session.failed":
                    raise SmokeError("Replay session failed according to SSE")
                if event in LIVE_EVENTS:
                    events.append(event)
                if event == "session.completed":
                    completed.set()
    raise SmokeError("Sessions SSE stream closed before verification finished")


async def _wait_session(
    client: httpx.AsyncClient, config: SmokeConfig, session_id: str, collector: asyncio.Task[None],
) -> SessionDetail:
    while True:
        if collector.done():
            await collector
        session = SessionDetail.model_validate(
            (await _request(client, "GET", f"{config.api_url}/api/v1/sessions/{session_id}")).json(),
        )
        if session.status == "FAILED":
            raise SmokeError("Replay session reached FAILED")
        if session.status in {"READY", "PARTIAL"}:
            clips = [h.clip for h in session.highlights if h.clip is not None]
            if not session.highlights or not clips:
                raise SmokeError("Completed session has no highlights with clips")
            if all(c.cut_status == "READY" and c.vlm_status == "READY" for c in clips):
                return session
        await asyncio.sleep(config.poll_interval_sec)


async def _run_smoke(config: SmokeConfig) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=30, follow_redirects=False) as client:
        await _wait_healthy(client, config)
        telemetry_url = f"{config.api_url}/api/v1/telemetry/summary"
        baseline = TelemetrySummaryResponse.model_validate((await _request(client, "GET", telemetry_url)).json())
        baseline_counts = {stage: stats.count for stage, stats in baseline.stage_latency_ms.items()}

        connected, completed = asyncio.Event(), asyncio.Event()
        events: list[str] = []
        session_id_holder: list[str] = []
        collector = asyncio.create_task(
            _collect_events(client, config.api_url, session_id_holder, connected, events, completed),
        )
        try:
            async with asyncio.timeout(config.session_timeout_sec):
                connection = asyncio.create_task(connected.wait())
                try:
                    await asyncio.wait((collector, connection), return_when=asyncio.FIRST_COMPLETED)
                    if collector.done():
                        await collector
                finally:
                    connection.cancel()
                    with suppress(asyncio.CancelledError):
                        await connection

                launch = ReplayLaunchResponse.model_validate((await _request(
                    client,
                    "POST",
                    f"{config.api_url}/api/v1/sessions/replay",
                    json={"source_path": config.replay_source_path, "speed": config.replay_speed},
                )).json())
                session_id = str(launch.session_id)
                session_id_holder.append(session_id)

                session = await _wait_session(client, config, session_id, collector)
                while not completed.is_set():
                    if collector.done():
                        await collector
                    await asyncio.sleep(config.poll_interval_sec)
        except TimeoutError:
            raise SmokeError("Replay session or SSE completion exceeded the timeout deadline") from None
        finally:
            collector.cancel()
            with suppress(asyncio.CancelledError):
                await collector

        clips = [highlight.clip for highlight in session.highlights if highlight.clip is not None]
        with TemporaryDirectory(prefix="highlight-smoke-") as temporary:
            for clip in clips:
                if clip.cut_status != "READY" or clip.file_size_bytes is None:
                    raise SmokeError("Smoke clip did not reach READY cut_status")
                base = f"{config.api_url}/api/v1/clips/{clip.clip_id}"
                partial = await _request(client, "GET", f"{base}/stream", headers={"Range": "bytes=0-1023"})
                check_range(partial, clip.file_size_bytes)
                download = await _request(client, "GET", f"{base}/download")
                if (
                    download.status_code != 200
                    or len(download.content) != clip.file_size_bytes
                    or not re.fullmatch(
                        r'attachment; filename="[^"/]+\.mp4"',
                        download.headers.get("content-disposition", ""),
                    )
                ):
                    raise SmokeError("Clip download has invalid size or MP4 attachment headers")
                destination = Path(temporary) / f"{clip.clip_id}.mp4"
                destination.write_bytes(download.content)
                probe_clip_mp4(destination)
                if partial.content != download.content[:len(partial.content)]:
                    raise SmokeError("Clip Range response bytes do not match the download")
                if clip.product and clip.product.image_url:
                    image = await _request(client, "GET", f"{config.api_url}{clip.product.image_url}")
                    if not image.headers.get("content-type", "").startswith("image/jpeg") or not image.content:
                        raise SmokeError("Clip product image proxy returned invalid JPEG payload")

        last_telemetry_error = "Telemetry did not respond"
        try:
            async with asyncio.timeout(config.health_timeout_sec):
                while True:
                    telemetry = (await _request(client, "GET", telemetry_url)).json()
                    try:
                        check_telemetry(telemetry, baseline_counts)
                        break
                    except SmokeError as error:
                        last_telemetry_error = str(error)
                        await asyncio.sleep(config.poll_interval_sec)
        except TimeoutError:
            raise SmokeError(f"{last_telemetry_error} before the telemetry deadline") from None

        if config.web_url:
            for route in ("/", f"/sessions/{session_id}", "/telemetry"):
                if (await _request(client, "GET", f"{config.web_url}{route}")).status_code != 200:
                    raise SmokeError("Web route did not return HTTP 200")

        return {
            "session_id": session_id,
            "status": session.status,
            "seed_count": len(session.seeds),
            "highlight_count": len(session.highlights),
            "clip_count": len(clips),
            "sse_events": events,
            "stage_latency_ms": telemetry["stage_latency_ms"],
        }


def run_smoke(config: SmokeConfig) -> dict[str, Any]:
    """Verify an isolated running v2 stack via Live Replay and 2-phase SSE."""
    try:
        return asyncio.run(_run_smoke(config))
    except (httpx.HTTPError, ValueError, TimeoutError):
        raise SmokeError("Smoke verification encountered a network, response, or deadline error") from None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default=os.getenv("E2E_API_URL", "http://localhost:8000"))
    parser.add_argument("--model-url", default=os.getenv("E2E_MODEL_URL", "http://localhost:8001"))
    parser.add_argument("--web-url", default=os.getenv("E2E_WEB_URL", "http://localhost:5173"))
    parser.add_argument("--source-path", default=os.getenv("E2E_REPLAY_SOURCE"))
    parser.add_argument("--speed", default=os.getenv("E2E_REPLAY_SPEED", "max"))
    parser.add_argument("--health-timeout-sec", type=float, default=180.0)
    parser.add_argument("--session-timeout-sec", type=float, default=300.0)
    parser.add_argument("--poll-interval-sec", type=float, default=2.0)
    args = parser.parse_args(argv)
    if not args.source_path:
        parser.error("--source-path or E2E_REPLAY_SOURCE is required")
    try:
        config = SmokeConfig(
            args.api_url.rstrip("/"),
            args.model_url.rstrip("/"),
            args.web_url.rstrip("/") or None,
            args.source_path,
            args.speed,
            args.health_timeout_sec,
            args.session_timeout_sec,
            args.poll_interval_sec,
        )
        print(json.dumps(run_smoke(config), indent=2))
    except (SmokeError, ValueError) as error:
        print(f"Smoke verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
