"""Local v2 Pipeline 1+2 to zero-edit cutter benchmark against a running model service."""

from __future__ import annotations

import argparse
import json
import subprocess
from math import ceil
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import httpx

from serving.common.events import (
    Frame5sSummary,
    FramesReadyEvent,
    SegmentMetadata,
)
from serving.common.inference import ENCODER_EMBEDDING_DIM, ModelHealthResponse
from serving.common.storage import (
    build_s3_uri,
    features_frames_parquet_key,
    features_prefix,
    features_segments_jsonl_key,
    frame_entry_name,
)
from serving.common.stt import TranscriptSegment
from serving.cutter.ffmpeg_cut import SegmentSource, cut_clip_from_segments
from serving.spark.interval_decoder import PipelineConfig, SegmentFeaturePayload, SessionStreamState
from serving.spark.model_client import HttpModelServiceClient

VERSION = "m95-r1-dev"
TEXTS = (
    "Xin chào cả nhà!",
    "Mình thử trực tiếp sản phẩm nhé.",
    "Giá hôm nay là 99 nghìn.",
    "Đây là kết quả sau khi dùng.",
    "Ưu đãi hôm nay.",
)


def replay(client: HttpModelServiceClient, *, total_segments: int = 24) -> list[tuple[float, float]]:
    """Run deterministic v2 causal Pipeline 1+2 scoring and O(1) expansion over synthetic segments."""
    session_id = str(uuid4())
    bucket = "highlight-lake"
    state = SessionStreamState(session_id, PipelineConfig(clip_min_duration_sec=20.0, clip_max_duration_sec=300.0))
    events: list[FramesReadyEvent] = []
    payloads: dict[int, SegmentFeaturePayload] = {}
    for seg_idx in range(total_segments):
        start_sec = seg_idx * 10.0
        end_sec = start_sec + 10.0
        f0, f1 = seg_idx * 2, seg_idx * 2 + 1
        meta = SegmentMetadata(
            ws_status="REPLAY",
            actual_start_sec=start_sec,
            actual_end_sec=end_sec,
            video_ts_uri=build_s3_uri(bucket, f"sessions/{session_id}/segments/seg_{seg_idx:05d}.ts"),
            frames_tar_uri=build_s3_uri(bucket, f"sessions/{session_id}/frames/seg_{seg_idx:05d}_frames.tar"),
            events_jsonl_uri=build_s3_uri(bucket, f"sessions/{session_id}/events/seg_{seg_idx:05d}.jsonl"),
            frames_5s=[
                Frame5sSummary(frame_index=f0, frame_entry=frame_entry_name(f0), comments_count=12, has_chat=True),
                Frame5sSummary(frame_index=f1, frame_entry=frame_entry_name(f1), comments_count=18, has_chat=True),
            ],
        )
        feat_uri = build_s3_uri(bucket, features_prefix(session_id).rstrip("/")) + "/"
        is_final = seg_idx == total_segments - 1
        events.append(FramesReadyEvent(
            session_id=session_id,
            segment_index=seg_idx,
            is_final_segment=is_final,
            modality="stt",
            status="OK",
            frame_indices=[f0, f1],
            has_text=True,
            features_uri=feat_uri,
            artifact_uri=build_s3_uri(bucket, features_segments_jsonl_key(session_id, seg_idx)),
            latency_ms=5,
            segment_metadata=meta,
        ))
        events.append(FramesReadyEvent(
            session_id=session_id,
            segment_index=seg_idx,
            is_final_segment=is_final,
            modality="encode",
            status="OK",
            frame_indices=[f0, f1],
            has_image_flags=[True, True],
            features_uri=feat_uri,
            artifact_uri=build_s3_uri(bucket, features_frames_parquet_key(session_id, f0, f1)),
            latency_ms=5,
            segment_metadata=meta,
        ))
        vec = [0.01] * ENCODER_EMBEDDING_DIM
        payloads[seg_idx] = SegmentFeaturePayload(
            frame_vectors={f0: (True, vec, True), f1: (True, vec, True)},
            transcript_segments=[
                TranscriptSegment(
                    start_sec=start_sec,
                    end_sec=start_sec + 5.0,
                    text=TEXTS[f0 % len(TEXTS)],
                    confidence=0.98,
                ),
                TranscriptSegment(
                    start_sec=start_sec + 5.0,
                    end_sec=end_sec,
                    text=TEXTS[f1 % len(TEXTS)],
                    confidence=0.98,
                ),
            ],
        )

    output = state.process_events(
        events,
        model_client=client,
        feature_loader=lambda speech, encoded: payloads[(speech or encoded).segment_index],
        now_ms=1_000_000,
    )
    if not output.is_finalized:
        raise RuntimeError("Incomplete replay finalization")
    return [
        (highlight.start_sec, highlight.end_sec)
        for batch in output.highlights_ready_events
        for highlight in batch.highlights
    ]


def summary(samples: list[float]) -> dict[str, float]:
    return {"p50_ms": median(samples), "p95_ms": sorted(samples)[ceil(0.95 * len(samples)) - 1]}


def benchmark(url: str, runs: int) -> dict[str, object]:
    """Benchmark Pipeline 1+2 scoring and zero-edit MPEG-TS cutting."""
    if runs < 1:
        raise ValueError("runs must be positive")
    with httpx.Client(base_url=url, trust_env=False) as http, TemporaryDirectory() as tmp:
        health = ModelHealthResponse.model_validate(http.get("/health").raise_for_status().json())
        model2 = health.models.get("model2")
        if model2 is None or model2.mode != "onnx" or model2.model_version != VERSION:
            raise RuntimeError("Expected M9.5 model2 ONNX, not mock or another version")
        client = HttpModelServiceClient(url, timeout_sec=30.0, max_retries=0, client=http)
        seg_dir = Path(tmp) / "segs"
        seg_dir.mkdir()
        subprocess.run(
            [
                "ffmpeg", "-nostdin", "-v", "error",
                "-f", "lavfi", "-i", "color=size=160x90:rate=10",
                "-f", "lavfi", "-i", "anullsrc=r=16000:cl=mono",
                "-t", "240", "-c:v", "libx264", "-g", "10", "-c:a", "aac",
                "-f", "segment", "-segment_time", "10", "-reset_timestamps", "0",
                str(seg_dir / "seg_%05d.ts"),
            ],
            check=True,
        )
        segments = [
            SegmentSource(idx, path, idx * 10.0, (idx + 1) * 10.0)
            for idx, path in enumerate(sorted(seg_dir.glob("seg_*.ts")))
        ]
        expected = replay(client, total_segments=len(segments))
        if not expected:
            raise RuntimeError("No clips to benchmark")
        decode_ms, total_ms = [], []
        for _ in range(runs):
            started = perf_counter()
            clips = replay(client, total_segments=len(segments))
            decode_ms.append(1000 * (perf_counter() - started))
            if clips != expected:
                raise RuntimeError("Inconsistent intervals")
            for a, b in clips:
                covering = [seg for seg in segments if seg.actual_end_sec > a and seg.actual_start_sec < b]
                out = Path(tmp) / "clip.mp4"
                cut_clip_from_segments(covering, out, a, b, cut_mode="stream_copy")
                out.unlink()
            total_ms.append(1000 * (perf_counter() - started))
        return {
            "scope": "synthetic_v2_pipeline_to_stream_copy",
            "model": VERSION,
            "runs": runs,
            "segments": len(segments),
            "intervals": expected,
            "decode": summary(decode_ms),
            "total": summary(total_ms),
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8001")
    parser.add_argument("--runs", type=int, default=20)
    args = parser.parse_args()
    print(json.dumps(benchmark(args.url, args.runs), indent=2))
