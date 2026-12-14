#!/usr/bin/env python3
"""Exercise a running serving stack from direct upload through playable clips."""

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

from serving.api.schemas import DetailedHealthResponse, JobDetail, TelemetrySummaryResponse, UploadInitResponse

STAGES = ("ingest_chunk", "spark_microbatch", "clip_cut", "end_to_end")
LIVE_EVENTS = {"job.progress", "job.clips_updated", "job.completed"}


class SmokeError(RuntimeError):
    """A smoke assertion failed without including credentials or signed URLs."""


@dataclass(frozen=True)
class SmokeConfig:
    api_url: str
    model_url: str
    web_url: str | None
    video_path: Path
    health_timeout_sec: float = 180.0
    job_timeout_sec: float = 300.0
    poll_interval_sec: float = 2.0

    def __post_init__(self) -> None:
        for value in (self.health_timeout_sec, self.job_timeout_sec, self.poll_interval_sec):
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
            ["ffprobe", "-v", "error", "-select_streams", "V", "-count_frames",
             "-show_format", "-show_streams", "-of", "json", str(clip_path)],
            capture_output=True, text=True, check=True, timeout=30,
        )
        probe = json.loads(result.stdout)
        duration = float(probe["format"]["duration"])
        if (
            result.stderr.strip() or "mp4" not in probe["format"]["format_name"].split(",")
            or not math.isfinite(duration) or duration <= 0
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
    health = DetailedHealthResponse.model_validate(payload)
    if health.status != "ok" or any(
        name not in health.dependencies or health.dependencies[name].status != "ok"
        for name in ("postgres", "minio", "kafka", "model_service")
    ):
        raise SmokeError("API dependencies are not healthy")


def check_telemetry(payload: dict[str, Any], baseline_counts: dict[str, int]) -> None:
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
    end = min(1023, file_size - 1)
    if (
        response.status_code != 206 or response.headers.get("accept-ranges") != "bytes"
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
    client: httpx.AsyncClient, api_url: str, job_id: str,
    connected: asyncio.Event, events: list[str], completed: asyncio.Event,
) -> None:
    async with client.stream("GET", f"{api_url}/api/v1/jobs/stream", timeout=None) as response:
        if response.status_code != 200 or not response.headers.get("content-type", "").startswith("text/event-stream"):
            raise SmokeError("Jobs SSE subscription failed")
        async def lines() -> AsyncIterator[str]:
            async for line in response.aiter_lines():
                if line == ": connected":
                    connected.set()
                yield line

        async for event, payload in parse_sse(lines()):
            if payload.get("job_id") == job_id:
                if event == "job.failed":
                    raise SmokeError("Uploaded job failed according to SSE")
                if event in LIVE_EVENTS:
                    events.append(event)
                if event == "job.completed":
                    completed.set()
    raise SmokeError("Jobs SSE stream closed before verification finished")


async def _wait_job(
    client: httpx.AsyncClient, config: SmokeConfig, job_id: str, collector: asyncio.Task[None],
) -> JobDetail:
    while True:
        if collector.done():
            await collector
        job = JobDetail.model_validate((await _request(client, "GET", f"{config.api_url}/api/v1/jobs/{job_id}")).json())
        if job.status == "FAILED":
            raise SmokeError("Uploaded job reached FAILED")
        if job.status == "READY":
            if not job.highlights or not any(highlight.clip for highlight in job.highlights):
                raise SmokeError("READY job has no highlights with clips")
            return job
        await asyncio.sleep(config.poll_interval_sec)


async def _run_smoke(config: SmokeConfig) -> dict[str, Any]:
    if not config.video_path.is_file() or config.video_path.stat().st_size == 0:
        raise SmokeError("Provide an existing non-empty MP4 video")
    async with httpx.AsyncClient(timeout=30, follow_redirects=False) as client:
        await _wait_healthy(client, config)
        telemetry_url = f"{config.api_url}/api/v1/telemetry/summary"
        baseline = TelemetrySummaryResponse.model_validate((await _request(client, "GET", telemetry_url)).json())
        baseline_counts = {stage: stats.count for stage, stats in baseline.stage_latency_ms.items()}
        upload = UploadInitResponse.model_validate((await _request(
            client, "POST", f"{config.api_url}/api/v1/uploads/init", json={
                "source_filename": config.video_path.name, "content_type": "video/mp4",
                "file_size_bytes": config.video_path.stat().st_size,
            },
        )).json())

        async def video_bytes() -> AsyncIterator[bytes]:
            with config.video_path.open("rb") as source:
                while block := source.read(1024 * 1024):
                    yield block

        headers = {**upload.required_headers, "Content-Length": str(config.video_path.stat().st_size)}
        await _request(client, upload.method, upload.upload_url, content=video_bytes(), headers=headers)
        job_id = str(upload.job_id)
        connected, completed = asyncio.Event(), asyncio.Event()
        events: list[str] = []
        collector = asyncio.create_task(_collect_events(client, config.api_url, job_id, connected, events, completed))
        try:
            async with asyncio.timeout(config.job_timeout_sec):
                connection = asyncio.create_task(connected.wait())
                try:
                    await asyncio.wait((collector, connection), return_when=asyncio.FIRST_COMPLETED)
                    if collector.done():
                        await collector
                finally:
                    connection.cancel()
                    with suppress(asyncio.CancelledError):
                        await connection
                await _request(client, "POST", f"{config.api_url}/api/v1/uploads/{job_id}/complete",
                               json={"source_filename": config.video_path.name})
                job = await _wait_job(client, config, job_id, collector)
                while not completed.is_set():
                    if collector.done():
                        await collector
                    await asyncio.sleep(config.poll_interval_sec)
        except TimeoutError:
            raise SmokeError("Job or live SSE completion exceeded the job deadline") from None
        finally:
            collector.cancel()
            with suppress(asyncio.CancelledError):
                await collector
        clips = [highlight.clip for highlight in job.highlights if highlight.clip is not None]
        with TemporaryDirectory(prefix="highlight-smoke-") as temporary:
            for clip in clips:
                base = f"{config.api_url}/api/v1/clips/{clip.clip_id}"
                partial = await _request(client, "GET", f"{base}/stream", headers={"Range": "bytes=0-1023"})
                check_range(partial, clip.file_size_bytes)
                download = await _request(client, "GET", f"{base}/download")
                if (
                    download.status_code != 200 or len(download.content) != clip.file_size_bytes
                    or not re.fullmatch(r'attachment; filename="[^"/]+\.mp4"',
                                        download.headers.get("content-disposition", ""))
                ):
                    raise SmokeError("Clip download has invalid size or MP4 attachment headers")
                destination = Path(temporary) / f"{clip.clip_id}.mp4"
                destination.write_bytes(download.content)
                probe_clip_mp4(destination)
                if partial.content != download.content[:len(partial.content)]:
                    raise SmokeError("Clip Range response bytes do not match the download")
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
            for route in ("/", f"/jobs/{job_id}", "/telemetry"):
                if (await _request(client, "GET", f"{config.web_url}{route}")).status_code != 200:
                    raise SmokeError("Web route did not return HTTP 200")
        return {"job_id": job_id, "status": job.status, "highlight_count": len(job.highlights),
                "clip_count": len(clips), "sse_events": events, "stage_latency_ms": telemetry["stage_latency_ms"]}


def run_smoke(config: SmokeConfig) -> dict[str, Any]:
    """Verify an isolated stack where no other uploads can advance workspace telemetry."""
    try:
        return asyncio.run(_run_smoke(config))
    except (httpx.HTTPError, ValueError, TimeoutError):
        raise SmokeError("Smoke verification encountered a network, response, or deadline error") from None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api-url", default=os.getenv("E2E_API_URL", "http://localhost:8000"))
    parser.add_argument("--model-url", default=os.getenv("E2E_MODEL_URL", "http://localhost:8001"))
    parser.add_argument("--web-url", default=os.getenv("E2E_WEB_URL", "http://localhost:5173"))
    parser.add_argument("--video-path", type=Path, default=os.getenv("E2E_VIDEO_PATH"))
    parser.add_argument("--health-timeout-sec", type=float, default=180.0)
    parser.add_argument("--job-timeout-sec", type=float, default=300.0)
    parser.add_argument("--poll-interval-sec", type=float, default=2.0)
    args = parser.parse_args(argv)
    if args.video_path is None:
        parser.error("--video-path or E2E_VIDEO_PATH is required")
    try:
        config = SmokeConfig(args.api_url.rstrip("/"), args.model_url.rstrip("/"),
                             args.web_url.rstrip("/") or None, args.video_path,
                             args.health_timeout_sec, args.job_timeout_sec, args.poll_interval_sec)
        print(json.dumps(run_smoke(config), indent=2))
    except (SmokeError, ValueError) as error:
        print(f"Smoke verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
