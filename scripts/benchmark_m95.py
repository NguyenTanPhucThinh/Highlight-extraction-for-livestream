"""Local transcript-to-clip benchmark against a running development model service."""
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

from serving.cutter.ffmpeg_cut import cut_clip
from serving.spark.interval_decoder import DecoderConfig, JobStreamState
from serving.spark.model_client import HttpModelClient
from serving.spark.transcript_merger import ChunkTranscript, GlobalTranscriptSegment

VERSION = 'm95-r1-dev'
TEXTS = ('Xin chào cả nhà!', 'Mình thử trực tiếp sản phẩm nhé.',
         'Giá hôm nay là 99 nghìn.', 'Đây là kết quả sau khi dùng.', 'Ưu đãi hôm nay.')


def replay(client):
    job = str(uuid4())
    state = JobStreamState(job)
    chunks = []
    for i in range(4):
        start = i * 40
        rows = tuple(GlobalTranscriptSegment(job, i, t, t + 2, TEXTS[t // 2 % len(TEXTS)])
                     for t in range(start, start + 44, 2))
        chunks.append(ChunkTranscript(job, i, 4, i == 3, start, start + 44, 4 if i else 0, rows))
    outputs = state.ingest_chunks(chunks, client, DecoderConfig())
    if (not state.complete or state.next_segment != 82 or state.model_version != VERSION
            or any(batch.model_failed_chunks for batch in outputs)):
        raise RuntimeError('Incomplete transcript or model failure')
    return [(h.start_sec, h.end_sec) for batch in outputs for h in batch.highlights]


def summary(samples):
    return {'p50_ms': median(samples), 'p95_ms': sorted(samples)[ceil(.95 * len(samples)) - 1]}


def benchmark(url, runs):
    if runs < 1:
        raise ValueError('runs must be positive')
    with httpx.Client(base_url=url, trust_env=False) as http, TemporaryDirectory() as tmp:
        health = http.get('/health').raise_for_status().json()
        if health['mode'] != 'onnx' or health['model_version'] != VERSION:
            raise RuntimeError('Expected M9.5 ONNX, not mock or another version')
        client = HttpModelClient(url, VERSION, http_client=http, timeout_sec=30, max_retries=0)
        source = Path(tmp) / 'source.mp4'
        subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-f', 'lavfi', '-i',
                        'color=size=160x90:rate=10', '-f', 'lavfi', '-i', 'anullsrc=r=16000:cl=mono',
                        '-t', '164', '-c:v', 'libx264', '-g', '10', '-c:a', 'aac', str(source)], check=True)
        expected = replay(client)
        if not expected:
            raise RuntimeError('No clips to benchmark')
        decode, total = [], []
        for _ in range(runs):
            start = perf_counter()
            clips = replay(client)
            decode.append(1000 * (perf_counter() - start))
            if clips != expected:
                raise RuntimeError('Inconsistent intervals')
            for a, b in clips:
                path = Path(tmp) / 'clip.mp4'
                cut_clip(str(source), path, a, b, allow_fallback=False)
                path.unlink()
            total.append(1000 * (perf_counter() - start))
        return dict(scope='synthetic_transcript_http_to_stream_copy', model=VERSION, runs=runs,
                    segments=82, intervals=expected, decode=summary(decode), total=summary(total))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--url', default='http://127.0.0.1:8001')
    parser.add_argument('--runs', type=int, default=20)
    args = parser.parse_args()
    print(json.dumps(benchmark(args.url, args.runs), indent=2))
