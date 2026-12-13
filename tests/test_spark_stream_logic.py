"""Contract tests for Task 04's public Spark Python and packaging surfaces."""

import json
from dataclasses import asdict
from importlib import import_module
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock
from uuid import UUID

import httpx
import pytest
import yaml
from botocore.stub import Stubber

from serving.common.config import Settings
from serving.common.events import AudioChunkEvent, HighlightsReadyEvent, PipelineDlqEvent, make_highlight_id
from serving.common.inference import PredictRequest, PredictResponse, SegmentScore
from serving.common.storage import create_s3_client
from serving.common.stt import STTRequest, STTResponse, TranscriptSegment
from serving.stt.contracts import STTError, STTRetryableError

ROOT = Path(__file__).resolve().parents[1]
JOB = "5f725c53-7295-46f4-8dbb-e1b332c61862"


def spark_api(name):
    path = f"serving.spark.{name}"
    if find_spec("serving.spark") is None or find_spec(path) is None:
        pytest.fail(f"Task 04 public entrypoint not implemented: {path}", pytrace=False)
    return import_module(path)


def transcript(start, end, text):
    return TranscriptSegment(start_sec=start, end_sec=end, text=text)


def chunk(merger, index, segments=(), *, total=3, failed=False):
    start, end = ((0.0, 30.0), (25.0, 55.0), (50.0, 68.0))[index]
    return merger.ChunkTranscript(
        job_id=JOB, chunk_index=index, total_chunks=total, is_last_chunk=index == total - 1,
        chunk_start_sec=start, chunk_end_sec=end, overlap_sec=5.0 if index else 0.0,
        segments=tuple(merger.align_chunk_segments(JOB, index, start, end, segments)),
        failed=failed, error_code="STT_EXHAUSTED" if failed else None,
        error_message="provider timeout" if failed else None,
        audio_minio_uri=f"s3://highlight-lake/chunks/{JOB}/chunk-{index:06d}.flac",
    )


class WindowScores:
    model_version = "test-window-scores"

    def __init__(self, scores=()):
        self.scores = scores
        self.calls: list[tuple[int, ...]] = []

    def predict_window(self, request: PredictRequest) -> PredictResponse:
        assert request.job_id == JOB
        indices = tuple(segment.segment_index for segment in request.segments)
        scores = self.scores[len(self.calls)] if self.scores else {}
        self.calls.append(indices)
        return PredictResponse(
            job_id=request.job_id, model_version=self.model_version, inference_latency_ms=13,
            segment_scores=[
                SegmentScore(segment_index=index, score=scores.get(index, 0.0), label="highlight")
                for index in indices
            ],
        )


def test_alignment_and_seam_ties_choose_later_chunk():
    merger = spark_api("transcript_merger")
    first = chunk(merger, 0, [transcript(26.6, 27.2, "before"), transcript(27, 28, "at-first-tie")])
    middle = chunk(merger, 1, [
        transcript(1.6, 2.2, "before"), transcript(2, 3, "at-first-tie"),
        transcript(5.1234, 6.4566, "rounded"), transcript(27, 28, "at-second-tie"),
    ])
    last = chunk(merger, 2, [transcript(2, 3, "at-second-tie"), transcript(7, 8, "last")])

    assert merger.handoff_boundary_sec(25, 5) == 27.5
    assert [item.text for item in merger.deduplicate_chunk_pair(first, next_chunk=middle)] == ["before"]
    merged, _ = merger.merge_contiguous_chunks({2: last, 0: first, 1: middle}, start_segment_index=7)
    assert [(item.chunk_index, item.start_sec, item.end_sec, item.text, item.segment_index) for item in merged] == [
        (0, 26.6, 27.2, "before", 7), (1, 27, 28, "at-first-tie", 8),
        (1, 30.123, 31.457, "rounded", 9), (2, 52, 53, "at-second-tie", 10), (2, 57, 58, "last", 11),
    ]
    assert json.loads(merger.to_transcript_jsonl_line(merged[2])) == {
        "start": 30.123, "end": 31.457, "text": "rounded",
    }


@pytest.mark.parametrize(("start", "end", "text"), [(4, 4, "zero"), (4, 3, "reverse"), (3, 4, "")])
def test_align_drops_one_invalid_segment_and_preserves_valid_sibling(start, end, text):
    merger = spark_api("transcript_merger")
    aligned = merger.align_chunk_segments(JOB, 1, 25, 55, [transcript(start, end, text), transcript(8, 9, "keep")])
    assert [(item.start_sec, item.end_sec, item.text) for item in aligned] == [(33, 34, "keep")]

def test_adr007_holds_candidate_until_late_segment_can_merge():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(window_segments=2, window_stride=2, chunk_overlap_sec=5, merge_gap_sec=10)
    predictor = WindowScores([{0: 0.9, 1: 0.1}, {2: 0.9}])
    first = chunk(merger, 0, [transcript(10, 16, "positive"), transcript(17, 30, "negative")], total=2)
    last = chunk(merger, 1, [transcript(0, 7, "late positive")], total=2)

    interim = state.ingest_chunks([first], predictor, config)

    assert predictor.calls == [(0, 1)]
    assert [(batch.is_final_batch, batch.finalized_until_sec, batch.total_highlights_emitted) for batch in interim] == [
        (False, 25, 0),
    ]
    assert interim[0].highlights == ()

    final = state.ingest_chunks([last], predictor, config)

    assert predictor.calls == [(0, 1), (2,)]
    assert [(batch.is_final_batch, batch.finalized_until_sec, batch.total_highlights_emitted) for batch in final] == [
        (True, 55, 1),
    ]
    assert [(item.start_sec, item.end_sec, item.highlight_id) for item in final[0].highlights] == [
        (10, 32, make_highlight_id(JOB, 10, 32)),
    ]

def test_adr007_emits_at_late_merge_safe_frontier_without_successor():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(
        window_segments=2, window_stride=2, chunk_overlap_sec=5, merge_gap_sec=10, min_duration_sec=5,
    )
    predictor = WindowScores([{0: 0.9, 1: 0.1}])
    first = chunk(merger, 0, [transcript(8, 14, "positive"), transcript(17, 30, "negative")], total=2)

    batches = state.ingest_chunks([first], predictor, config)

    assert predictor.calls == [(0, 1)]
    assert [(batch.is_final_batch, batch.finalized_until_sec, batch.total_highlights_emitted) for batch in batches] == [
        (False, 25, 1),
    ]
    assert [(item.start_sec, item.end_sec, item.highlight_id) for item in batches[0].highlights] == [
        (8, 14, make_highlight_id(JOB, 8, 14)),
    ]

def test_fractional_merge_gap_equality_holds_at_frontier_across_checkpoint():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(
        window_segments=2, window_stride=2, chunk_overlap_sec=5, merge_gap_sec=10.0, min_duration_sec=0.1,
    )
    predictor = WindowScores([{0: 0.9, 1: 0.1}, {2: 0.9}])
    first = chunk(merger, 0, [
        transcript(0.100, 0.351, "first positive"),
        transcript(0.400, 10.351, "negative"),
        transcript(10.351, 10.500, "unscored positive"),
    ], total=2)

    interim = state.ingest_chunks([first], predictor, config)

    assert predictor.calls == [(0, 1)]
    assert [(batch.is_final_batch, batch.finalized_until_sec, batch.highlights) for batch in interim] == [
        (False, 10.351, ()),
    ]

    restored = decoder.JobStreamState.from_json(state.to_json())
    final = restored.ingest_chunks([chunk(merger, 1, total=2)], predictor, config)

    assert predictor.calls == [(0, 1), (2,)]
    assert [(batch.is_final_batch, batch.total_highlights_emitted) for batch in final] == [(True, 1)]
    assert [(item.start_sec, item.end_sec, item.highlight_id) for item in final[0].highlights] == [
        (0.100, 10.500, make_highlight_id(JOB, 0.100, 10.500)),
    ]

def wide_seam_chunks(merger):
    first = chunk(merger, 0, [
        transcript(10, 16, "opening"), transcript(21, 23, "earlier"), transcript(24, 28, "earlier copy"),
    ], total=2)
    last = merger.ChunkTranscript(
        job_id=JOB, chunk_index=1, total_chunks=2, is_last_chunk=True,
        chunk_start_sec=20, chunk_end_sec=50, overlap_sec=10,
        audio_minio_uri=f"s3://highlight-lake/chunks/{JOB}/chunk-000001.flac",
        segments=tuple(merger.align_chunk_segments(JOB, 1, 20, 50, [
            transcript(4, 8, "later copy"), transcript(15, 22, "closing"),
        ])),
    )
    return first, last

@pytest.mark.parametrize("microbatches", [((0, 1),), ((1, 0),), ((0,), (1,)), ((1,), (0,))])
@pytest.mark.parametrize("restore_checkpoint", [False, True])
def test_wide_seam_ownership_matches_merger_across_microbatches(microbatches, restore_checkpoint):
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    chunks = wide_seam_chunks(merger)
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(
        window_segments=1, window_stride=1, chunk_overlap_sec=10, merge_gap_sec=1, min_duration_sec=1,
    )
    predictor = WindowScores([{index: 0.9} for index in range(4)])
    batches = []
    for indices in microbatches:
        if restore_checkpoint:
            state = decoder.JobStreamState.from_json(state.to_json())
        batches.extend(state.ingest_chunks([chunks[index] for index in indices], predictor, config))

    expected, _ = merger.merge_contiguous_chunks(dict(enumerate(chunks)))
    assert [segment for batch in batches for segment in batch.new_segments] == expected
    assert [(segment.segment_index, segment.chunk_index, segment.text) for segment in expected] == [
        (0, 0, "opening"), (1, 0, "earlier"), (2, 1, "later copy"), (3, 1, "closing"),
    ]
    intervals = [(10, 16), (21, 28), (35, 42)]
    assert [(item.start_sec, item.end_sec, item.highlight_id) for batch in batches for item in batch.highlights] == [
        (start, end, make_highlight_id(JOB, start, end)) for start, end in intervals
    ]
    published = [batch for batch in batches if batch.highlights or batch.is_final_batch]
    assert [batch.batch_seq for batch in published] == list(range(len(published)))
    assert batches[-1].is_final_batch and batches[-1].total_highlights_emitted == len(intervals)

def test_successor_cannot_exceed_configured_overlap():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    config = decoder.DecoderConfig(chunk_overlap_sec=9)
    first, successor = wide_seam_chunks(merger)
    state = decoder.JobStreamState(job_id=JOB)
    predictor = WindowScores()
    before = state.to_json()

    with pytest.raises(decoder.ChunkGeometryError, match="successor exceeds the configured chunk overlap") as error:
        state.ingest_chunks([first, successor], predictor, config)

    assert error.value.chunk == successor
    assert state.to_json() == before
    assert predictor.calls == []

def test_sink_quarantines_previously_transcribed_geometry_failure_with_claim_check():
    sinks = spark_api("sinks")
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    engine = MagicMock()
    transaction = engine.begin.return_value.__enter__.return_value
    transaction.execute.return_value.scalar_one_or_none.return_value = f"s3://highlight-lake/uploads/{JOB}/video.mp4"
    _, successor = wide_seam_chunks(merger)
    transaction.execute.return_value.__iter__.return_value = [
        SimpleNamespace(chunk_index=successor.chunk_index, status="TRANSCRIBED"),
    ]
    storage = Mock()
    producer = Mock()
    producer.flush.return_value = 0
    settings = Settings(_env_file=None)
    writer = sinks.SparkSinkWriter(settings, engine=engine, s3_client=storage, producer=producer)
    failure = decoder.ChunkGeometryError(successor)
    tombstone = {
        **asdict(successor), "segments": (), "failed": True,
        "error_code": "CHUNK_OVERLAP_EXCEEDS_CONFIG", "error_message": str(failure),
    }

    counts = writer.write_batch(0, [{"kind": "chunk", "payload": tombstone}])

    assert counts == {"batch_id": 0, "jobs": 1, "highlights_ready": 0, "dlq": 1}
    assert [
        call.args[1]["status"] for call in transaction.execute.call_args_list
        if "INSERT INTO video_chunks" in str(call.args[0])
    ] == ["FAILED"]
    storage.put_object.assert_not_called()
    producer.produce.assert_called_once()
    assert producer.produce.call_args.args == (settings.kafka_topic_dlq,)
    dlq = PipelineDlqEvent.model_validate_json(producer.produce.call_args.kwargs["value"])
    assert (dlq.job_id, dlq.chunk_index, dlq.stage, dlq.error_code, dlq.original_payload) == (
        JOB, successor.chunk_index, "stateful_decode", "CHUNK_OVERLAP_EXCEEDS_CONFIG",
        {"audio_minio_uri": successor.audio_minio_uri},
    )

def test_sink_hot_path_persists_incremental_event_without_canonical_snapshot_reads():
    sinks = spark_api("sinks")
    decoder = spark_api("interval_decoder")
    engine = MagicMock()
    transaction = engine.begin.return_value.__enter__.return_value
    transaction.execute.return_value.scalar_one_or_none.return_value = f"s3://highlight-lake/uploads/{JOB}/video.mp4"
    storage = Mock()
    producer = Mock()
    producer.flush.return_value = 0
    settings = Settings(_env_file=None)
    writer = sinks.SparkSinkWriter(settings, engine=engine, s3_client=storage, producer=producer)
    highlight = decoder.EmittedHighlight(make_highlight_id(JOB, 10, 16), 10, 16, 0.9)
    intermediate = decoder.HighlightBatchOutput(JOB, 0, False, 30, 1, "test-model", (highlight,), (), ())
    empty = decoder.HighlightBatchOutput(JOB, 1, False, 30, 1, "test-model", (), (), ())

    assert writer.write_batch(0, [{"kind": "decoded", "payload": asdict(intermediate)}])["highlights_ready"] == 1
    assert writer.write_batch(1, [{"kind": "decoded", "payload": asdict(empty)}])["highlights_ready"] == 0
    assert writer.write_batch(2, [])["jobs"] == 0
    engine.connect.assert_not_called()
    storage.put_object.assert_not_called()
    producer.produce.assert_called_once()
    assert producer.produce.call_args.args == (settings.kafka_topic_highlights_ready,)
    event = HighlightsReadyEvent.model_validate_json(producer.produce.call_args.kwargs["value"])
    assert not event.is_final_batch
    assert [(item.highlight_id, item.start_sec, item.end_sec) for item in event.highlights] == [
        (highlight.highlight_id, 10, 16),
    ]


@pytest.mark.parametrize("poison_middle", [False, True])
def test_out_of_order_chunk_waits_and_restores_through_checkpoint(poison_middle):
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(window_segments=4, window_stride=2)
    predictor = WindowScores()
    collected = state.ingest_chunks([chunk(merger, 0, [transcript(0, 6, "first")])], predictor, config)
    waiting = state.ingest_chunks([chunk(merger, 2, [transcript(6, 12, "last")])], predictor, config)
    assert not any(batch.is_final_batch or batch.new_segments for batch in waiting)
    assert predictor.calls == []

    restored = decoder.JobStreamState.from_json(state.to_json())
    middle = [] if poison_middle else [transcript(6, 12, "middle")]
    completed = restored.ingest_chunks([chunk(merger, 1, middle, failed=poison_middle)], predictor, config)
    all_segments = [segment for batch in [*collected, *waiting, *completed] for segment in batch.new_segments]
    assert [(item.segment_index, item.text) for item in all_segments] == (
        [(0, "first"), (1, "last")] if poison_middle else [(0, "first"), (1, "middle"), (2, "last")]
    )
    assert completed[-1].is_final_batch
    assert completed[-1].total_highlights_emitted == 0
    assert completed[-1].highlights == ()
    assert predictor.calls == [tuple(range(len(all_segments)))]


def test_overlapping_scores_advance_frontier_and_emit_only_after_strict_gap():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(window_segments=4, window_stride=2, merge_gap_sec=5, min_duration_sec=5)
    predictor = WindowScores([{0: 0.9, 2: 0.9, 3: 0.8}, {2: 0.3, 3: 0.0}, {6: 0.8}])
    first = chunk(merger, 0, [
        transcript(0, 5, "positive"), transcript(8, 10, "strict frontier"),
        transcript(15, 20, "averaged positive"), transcript(21, 23, "averaged negative"),
    ])
    at_limit = state.ingest_chunks([first], predictor, config)
    assert predictor.calls == [(0, 1, 2, 3)]
    assert not any(batch.highlights for batch in at_limit)

    second = chunk(merger, 1, [transcript(5, 6, "later"), transcript(10, 11, "still later")])
    advanced = state.ingest_chunks([second], predictor, config)
    emitted = [batch for batch in advanced if batch.highlights]
    assert len(emitted) == 1
    interim = emitted[0]
    assert (interim.is_final_batch, interim.finalized_until_sec, interim.total_highlights_emitted) == (False, 23, 1)
    highlight = interim.highlights[0]
    assert (highlight.start_sec, highlight.end_sec, highlight.highlight_id) == (0, 5, make_highlight_id(JOB, 0, 5))
    assert UUID(highlight.highlight_id).version == 5
    assert '"strict frontier"' not in state.to_json()

    last = chunk(merger, 2, [transcript(4, 9, "partial tail")])
    finished = state.ingest_chunks([last], predictor, config)
    assert predictor.calls == [(0, 1, 2, 3), (2, 3, 4, 5), (4, 5, 6)]
    assert finished[-1].is_final_batch and finished[-1].batch_seq > interim.batch_seq
    assert finished[-1].total_highlights_emitted == 3
    tail = [item for batch in finished for item in batch.highlights]
    assert [(item.start_sec, item.end_sec) for item in tail] == [(15, 20), (54, 59)]
    assert [item.confidence for item in tail] == pytest.approx([0.6, 0.8])
    assert [item.highlight_id for item in tail] == [make_highlight_id(JOB, 15, 20), make_highlight_id(JOB, 54, 59)]


@pytest.mark.parametrize(("second_start", "expected"), [(10.0, [(0, 15)]), (10.001, [(0, 5), (10.001, 15.001)])])
def test_merge_gap_is_inclusive_and_minimum_duration_is_retained(second_start, expected):
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    state = decoder.JobStreamState(job_id=JOB)
    config = decoder.DecoderConfig(window_segments=4, window_stride=2, merge_gap_sec=5, min_duration_sec=5)
    final = chunk(merger, 0, [transcript(0, 5, "first"), transcript(second_start, second_start + 5, "second")], total=1)
    results = state.ingest_chunks([final], WindowScores([{0: 0.5, 1: 0.5}]), config)
    assert [(item.start_sec, item.end_sec) for batch in results for item in batch.highlights] == expected


def test_final_only_merges_at_fractional_gap_equality():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    config = decoder.DecoderConfig(window_segments=2, window_stride=2, merge_gap_sec=10.0, min_duration_sec=0.1)
    final = chunk(merger, 0, [
        transcript(0.100, 0.351, "first positive"), transcript(10.351, 10.500, "second positive"),
    ], total=1)

    results = decoder.JobStreamState(job_id=JOB).ingest_chunks([final], WindowScores([{0: 0.9, 1: 0.9}]), config)

    assert [(batch.is_final_batch, batch.total_highlights_emitted) for batch in results] == [(True, 1)]
    assert [(item.start_sec, item.end_sec) for item in results[0].highlights] == [(0.100, 10.500)]


def test_final_only_retains_fractional_endpoints_at_minimum_duration():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    config = decoder.DecoderConfig(min_duration_sec=10.0)
    final = chunk(merger, 0, [transcript(6.016, 16.016, "exact minimum")], total=1)

    results = decoder.JobStreamState(job_id=JOB).ingest_chunks([final], WindowScores([{0: 0.9}]), config)

    assert [(batch.is_final_batch, batch.total_highlights_emitted) for batch in results] == [(True, 1)]
    assert [(item.start_sec, item.end_sec) for item in results[0].highlights] == [(6.016, 16.016)]


def test_empty_job_emits_final_sentinel_without_calling_model():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    predictor = WindowScores()
    result = decoder.JobStreamState(job_id=JOB).ingest_chunks(
        [chunk(merger, 0, total=1)], predictor, decoder.DecoderConfig(),
    )
    assert len(result) == 1
    assert (result[0].is_final_batch, result[0].total_highlights_emitted, result[0].highlights) == (True, 0, ())
    assert predictor.calls == []


def test_positive_interval_under_minimum_duration_is_not_emitted():
    merger = spark_api("transcript_merger")
    decoder = spark_api("interval_decoder")
    final = chunk(merger, 0, [transcript(0, 4.999, "just below minimum")], total=1)
    config = decoder.DecoderConfig(min_duration_sec=5)
    results = decoder.JobStreamState(job_id=JOB).ingest_chunks([final], WindowScores([{0: 0.9}]), config)
    assert results[-1].is_final_batch and results[-1].total_highlights_emitted == 0
    assert [item for batch in results for item in batch.highlights] == []


def predict_request():
    return PredictRequest(job_id=JOB, window_index=0, segments=[
        {"segment_index": 0, "start_sec": 0, "end_sec": 8, "text": "san pham"},
    ])


@pytest.mark.parametrize("transient", [429, 502, 503, 504, httpx.ReadTimeout, httpx.ConnectError])
def test_served_model_retries_each_transient_and_validates_wire_request(transient):
    model = spark_api("model_client")
    request = predict_request()
    response = WindowScores([{0: 0.85}]).predict_window(request)
    calls = []

    def transport(received):
        calls.append(received)
        if len(calls) == 1:
            if isinstance(transient, int):
                return httpx.Response(transient)
            raise transient("temporary network failure", request=received)
        return httpx.Response(200, json=response.model_dump(mode="json"))

    settings = Settings(model_inference_mode="http", model_service_url="http://inference.test:8010")
    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        predictor = model.create_model_client(settings, deployment_mode="served_ai", http_client=client, max_retries=1)
        assert predictor.predict_window(request) == response
    assert [(message.method, str(message.url), json.loads(message.content)) for message in calls] == [
        ("POST", "http://inference.test:8010/v1/predict", request.model_dump(mode="json")),
    ] * 2


@pytest.mark.parametrize(("status", "attempts"), [(400, 1), (503, 2)])
def test_served_http_mode_never_falls_back_and_retries_are_bounded(status, attempts):
    model = spark_api("model_client")
    calls = []

    def reject(request):
        calls.append(request)
        return httpx.Response(status)

    with httpx.Client(transport=httpx.MockTransport(reject)) as client:
        predictor = model.create_model_client(
            Settings(model_inference_mode="http"), deployment_mode="served_ai", http_client=client,
            max_retries=1, allow_mock_fallback=True,
        )
        with pytest.raises(model.ModelClientError) as error:
            predictor.predict_window(predict_request())
    assert error.value.status_code == status
    assert len(calls) == attempts


def test_mock_fallback_and_embedded_match_the_shared_predictor():
    from serving.model_service import create_predictor

    model = spark_api("model_client")
    settings = Settings(model_inference_mode="mock")
    request = predict_request()
    expected = create_predictor(settings).predict_window(request)
    received = []

    def unavailable(message):
        received.append(message)
        return httpx.Response(503)

    with httpx.Client(transport=httpx.MockTransport(unavailable)) as client:
        embedded = model.create_model_client(settings, deployment_mode="embedded_ai", http_client=client)
        results = [embedded.predict_window(request)]
        assert received == []
        served = model.create_model_client(
            settings, deployment_mode="served_ai", http_client=client, max_retries=0, allow_mock_fallback=True,
        )
        results.append(served.predict_window(request))
        assert len(received) == 1
    for result in results:
        excluded = {"inference_latency_ms"}
        assert result.model_dump(exclude=excluded) == expected.model_dump(exclude=excluded)


@pytest.mark.parametrize(("error_type", "expected_attempts"), [(STTError, 1), (STTRetryableError, 2)])
def test_stt_record_tombstone_preserves_claim_check_and_does_not_drop_sibling(error_type, expected_attempts):
    stt = spark_api("stt_udf")
    settings = Settings(stt_max_retries=1)
    s3 = create_s3_client(settings)
    calls: list[STTRequest] = []
    records = [
        AudioChunkEvent(
            job_id=JOB, chunk_index=index, total_chunks=2, is_last_chunk=index == 1,
            chunk_start_sec=25 * index, chunk_end_sec=25 * index + 30, overlap_sec=5 * index,
            audio_minio_uri=f"s3://highlight-lake/chunks/{JOB}/chunk-{index:06d}.flac",
        ).model_dump(mode="json")
        for index in range(2)
    ]

    class Provider:
        name = "test-stt"

        def transcribe(self, request: STTRequest) -> STTResponse:
            calls.append(request)
            if request.chunk_index == 0:
                raise error_type("fixture provider rejected the first chunk", provider=self.name)
            return STTResponse(provider=self.name, language="vi", latency_ms=17, segments=[transcript(1, 2, "keep")])

    with Stubber(s3) as storage:
        for index in range(2):
            storage.add_response(
                "get_object", {"Body": BytesIO(f"synthetic-{index}".encode())},
                {"Bucket": "highlight-lake", "Key": f"chunks/{JOB}/chunk-{index:06d}.flac"},
            )
        outputs = stt.transcribe_chunk_records(records, settings=settings, stt_provider=Provider(), s3_client=s3,
                                               max_workers=1)
        storage.assert_no_pending_responses()
    assert [(call.chunk_index, call.language, call.audio_bytes) for call in calls] == [
        (0, "vi", b"synthetic-0"),
    ] * expected_attempts + [(1, "vi", b"synthetic-1")]
    failed, successful = sorted(outputs, key=lambda row: row["chunk_index"])
    assert failed["failed"] is True and failed["audio_minio_uri"] == records[0]["audio_minio_uri"]
    assert failed["error_code"] and failed["error_message"] and "audio_bytes" not in failed
    assert successful["failed"] is False and successful["stt_latency_ms"] == 17


def test_runtime_config_has_isolated_defaults_and_overrides():
    runtime = spark_api("streaming_job").SparkRuntimeConfig
    defaults = runtime.from_env({})
    assert (defaults.deployment_mode, defaults.max_offsets_per_trigger, defaults.stt_concurrency) == (
        "served_ai", 12, 4,
    )
    assert (defaults.starting_offsets, defaults.model_timeout_sec, defaults.model_max_retries) == ("earliest", 30.0, 3)
    overrides = runtime.from_env({
        "DEPLOYMENT_MODE": "embedded_ai", "SPARK_MAX_OFFSETS_PER_TRIGGER": "24", "SPARK_STT_CONCURRENCY": "2",
        "SPARK_STARTING_OFFSETS": "latest", "MODEL_REQUEST_TIMEOUT_SEC": "1.5", "MODEL_MAX_RETRIES": "0",
    })
    assert (overrides.deployment_mode, overrides.max_offsets_per_trigger, overrides.stt_concurrency) == (
        "embedded_ai", 24, 2,
    )
    assert (overrides.starting_offsets, overrides.model_timeout_sec, overrides.model_max_retries) == ("latest", 1.5, 0)


def test_spark_state_ttl_defaults_and_environment_overrides(monkeypatch):
    runtime = spark_api("streaming_job").SparkRuntimeConfig
    defaults = runtime.from_env({})
    assert (defaults.completed_state_ttl_sec, defaults.stalled_state_ttl_sec) == (3600, 86400)

    monkeypatch.setenv("SPARK_COMPLETED_STATE_TTL_SEC", "12")
    monkeypatch.setenv("SPARK_STALLED_STATE_TTL_SEC", "90")
    overrides = runtime.from_env()
    assert (overrides.completed_state_ttl_sec, overrides.stalled_state_ttl_sec) == (12, 90)

@pytest.mark.parametrize("name", ["SPARK_COMPLETED_STATE_TTL_SEC", "SPARK_STALLED_STATE_TTL_SEC"])
def test_spark_state_ttl_requires_positive_values(name):
    runtime = spark_api("streaming_job").SparkRuntimeConfig
    with pytest.raises(ValueError, match="Spark state TTLs must be positive"):
        runtime.from_env({name: "0"})

def test_compose_uses_one_spark_image_and_persistent_checkpoints():
    services: dict[str, Any] = yaml.safe_load((ROOT / "serving/docker-compose.yml").read_text())["services"]
    master, worker, driver = (services[name] for name in ("spark-master", "spark-worker", "spark-streaming"))
    assert [service.get("image") for service in (master, worker, driver)] == ["highlight-spark:3.5.8"] * 3
    assert [service["mem_limit"] for service in (master, worker, driver)] == ["512m", "2200m", "1024m"]
    assert driver["profiles"] == ["app"]
    assert any(mount.startswith("spark-checkpoints:") for mount in driver["volumes"])
    assert driver["build"]["dockerfile"] == "serving/spark/Dockerfile"
    assert "serving/spark/streaming_job.py" in json.dumps(driver["command"])
    assert "--packages" not in json.dumps(driver["command"])


def test_spark_image_declares_offline_connectors_and_python_runtime():
    dockerfile = ROOT / "serving/spark/Dockerfile"
    assert dockerfile.is_file(), "Task 04 Spark image and offline connector bundle are not implemented"
    recipe = dockerfile.read_text()
    assert "FROM apache/spark:3.5.8" in recipe
    assert "python3.11" in recipe and "PYSPARK_PYTHON" in recipe and "PYSPARK_DRIVER_PYTHON" in recipe
    artifacts = ("spark-sql-kafka-0-10_2.12", "spark-token-provider-kafka-0-10_2.12", "kafka-clients", "commons-pool2")
    for artifact in artifacts:
        assert artifact in recipe
