"""Blind, spec-first Phase 4 tests through declared public contracts and DI ports."""

import json
import random
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from phase4_fixtures import (
    BUCKET,
    SESSION,
    Features,
    MemoryS3,
    Models,
    Producer,
    Speech,
    api,
    highlights,
    media,
    metadata,
    ready,
    settings,
    state,
    step,
    uri,
)

from serving.common.events import (
    FramesReadyEvent,
    HighlightsReadyEvent,
    PipelineDlqEvent,
    frames_ready_key,
    make_highlight_id,
    make_seed_id,
)
from serving.common.inference import EncodeRequest, ExpandRequest, Model2FrameInput, Model2PredictRequest
from serving.common.storage import features_prefix, features_segments_jsonl_key, session_transcript_jsonl_key
from serving.common.stt import TranscriptSegment
from serving.stt.contracts import STTError

ROOT = Path(__file__).resolve().parents[1]


def test_ac1_fanout_forwards_full_metadata_on_both_modalities():
    event = media(1)
    store, speech, models = MemoryS3(), Speech(), Models()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    result = api("feature_fanout", "process_media_segment")(
        event, settings=settings(), stt_provider=speech, model_client=models, s3_client=store,
    )
    assert result.dlq_events == []
    assert {item.modality for item in result.frames_ready_events} == {"stt", "encode"}
    for item in result.frames_ready_events:
        assert item.status == "OK"
        assert item.segment_metadata == metadata(event)
        assert item.frame_indices == [2, 3]
        FramesReadyEvent.model_validate_json(item.model_dump_json())
    assert {metric.stage for metric in result.metrics} == {"stt_api", "feature_encode"}
    assert len(models.encode_requests) == 1
    request = models.encode_requests[0]
    assert request.frames_tar_uri == event.frames_tar_uri
    assert request.audio_flac_uri == event.audio_flac_uri
    assert [frame.frame_index for frame in request.frames] == [2, 3]
    assert features_segments_jsonl_key(SESSION, 1) in {key for _, key in store.objects}


def test_ac1_stt_adapter_shifts_filters_deduplicates_and_is_immutable():
    event = media(1)
    segments = [
        TranscriptSegment(start_sec=0, end_sec=1, text="truoc bien"),
        TranscriptSegment(start_sec=0.5, end_sec=1.5, text="tai bien"),
        TranscriptSegment(start_sec=2, end_sec=4, text="san pham moi"),
        TranscriptSegment(start_sec=4, end_sec=5, text="!!!"),
        TranscriptSegment(start_sec=5, end_sec=7, text="dang ky kenh"),
    ]
    store, speech = MemoryS3(), Speech(segments)
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    adapter = api("stt_adapter", "transcribe_media_segment")
    result = adapter(event, settings=settings(), stt_provider=speech, s3_client=store)
    assert [(segment.start_sec, segment.end_sec, segment.text) for segment in result.segments] == [
        (8.5, 9.5, "tai bien"), (10, 12, "san pham moi"),
    ]
    assert result.dropped_count >= 2
    assert result.has_text is True
    assert speech.requests[0].segment_index == 1
    assert speech.requests[0].audio_bytes == b"synthetic-flac"
    original = store.objects[BUCKET, features_segments_jsonl_key(SESSION, 1)]
    speech.segments = [TranscriptSegment(start_sec=2, end_sec=4, text="different retry content")]
    adapter(event, settings=settings(), stt_provider=speech, s3_client=store)
    assert store.objects[BUCKET, features_segments_jsonl_key(SESSION, 1)] == original
    lines = [json.loads(line) for line in original.decode().splitlines()]
    assert len(lines) == 2
    assert "san pham moi" in original.decode()


@pytest.mark.parametrize("failed_modality", ["stt", "encode"])
def test_ac2_one_failed_modality_emits_claim_check_dlq_and_unblocking_tombstone(failed_modality):
    event, store = media(2), MemoryS3()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    error_type = api("model_client", "ModelClientError")
    models = Models(encode_error=error_type("permanent", status_code=400) if failed_modality == "encode" else None)
    speech = Speech(error=STTError("permanent", provider="contract-stt") if failed_modality == "stt" else None)
    result = api("feature_fanout", "process_media_segment")(
        event, settings=settings(), stt_provider=speech, model_client=models, s3_client=store,
    )
    assert len(result.dlq_events) == 1
    dead = result.dlq_events[0]
    assert dead.stage == ("stt_api" if failed_modality == "stt" else "feature_encode")
    assert dead.segment_index == 2
    assert dead.original_payload.model_dump(exclude_none=True)
    for value in dead.original_payload.model_dump(exclude_none=True).values():
        assert (all(item.startswith("s3://") for item in value) if isinstance(value, list)
                else value.startswith("s3://"))
    by_modality = {item.modality: item for item in result.frames_ready_events}
    tombstone = by_modality[failed_modality]
    assert tombstone.status == "DEGRADED" and tombstone.artifact_uri is None
    assert tombstone.segment_metadata == metadata(event)
    assert (tombstone.has_text is False if failed_modality == "stt"
            else tombstone.has_image_flags == [False, False])
    assert by_modality["encode" if failed_modality == "stt" else "stt"].status == "OK"


def test_ac1_worker_run_once_publishes_session_key_and_commits_after_both_modalities():
    event = media()
    sink, _, store, producer = capture_sink()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    worker = api("feature_fanout", "FeatureFanoutWorker")(
        settings(), stt_provider=Speech(), model_client=Models(), s3_client=store, producer=producer, sink=sink,
    )
    message = SimpleNamespace(error=lambda: None, value=lambda: event.model_dump_json().encode())
    committed = []

    def commit(*args, **kwargs):
        assert len(producer.records) == 2
        committed.append((args, kwargs))

    consumer = SimpleNamespace(poll=lambda timeout: message, commit=commit)
    assert worker.run_once(consumer) == 1
    assert len(committed) == 1
    emitted = []
    for topic, key, payload in producer.records:
        assert topic == settings().kafka_topic_frames_ready
        assert (key.decode() if isinstance(key, bytes) else key) == frames_ready_key(SESSION)
        emitted.append(FramesReadyEvent.model_validate_json(payload))
    assert {item.modality for item in emitted} == {"stt", "encode"}
    assert all(item.segment_metadata == metadata(event) for item in emitted)


def test_ac1_worker_handle_event_preserves_function_contract():
    event = media()
    sink, _, store, producer = capture_sink()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    worker = api("feature_fanout", "FeatureFanoutWorker")(
        settings(), stt_provider=Speech(), model_client=Models(), s3_client=store, producer=producer, sink=sink,
    )
    result = worker.handle_event(event)
    assert len(result.frames_ready_events) == 2
    assert result.dlq_events == []


def test_worker_run_once_skips_and_commits_empty_frames_segment():
    event = media().model_copy(update={"frames_5s": []})
    sink, _, store, producer = capture_sink()
    worker = api("feature_fanout", "FeatureFanoutWorker")(
        settings(), stt_provider=Speech(), model_client=Models(), s3_client=store, producer=producer, sink=sink,
    )
    message = SimpleNamespace(value=lambda: event.model_dump_json().encode(), error=lambda: None)
    committed = []
    consumer = SimpleNamespace(poll=lambda timeout: message, commit=lambda *a, **kw: committed.append((a, kw)))

    assert worker.run_once(consumer) == 0
    assert len(committed) == 1
    assert producer.records == []


def test_worker_run_once_emits_degraded_final_tombstones_for_empty_final_segment():
    event = media(3, final=True).model_copy(update={
        "actual_start_sec": 30.078,
        "actual_end_sec": 31.887,
        "frames_5s": [],
    })
    sink, _, store, producer = capture_sink()
    worker = api("feature_fanout", "FeatureFanoutWorker")(
        settings(), stt_provider=Speech(), model_client=Models(), s3_client=store, producer=producer, sink=sink,
    )
    message = SimpleNamespace(value=lambda: event.model_dump_json().encode(), error=lambda: None)
    committed = []
    consumer = SimpleNamespace(poll=lambda timeout: message, commit=lambda *a, **kw: committed.append((a, kw)))

    assert worker.run_once(consumer) == 1
    assert len(committed) == 1
    emitted = [FramesReadyEvent.model_validate_json(payload) for topic, _, payload in producer.records
               if topic == settings().kafka_topic_frames_ready]
    assert {item.modality for item in emitted} == {"stt", "encode"}
    assert all(item.is_final_segment is True and item.status == "DEGRADED" for item in emitted)
    assert all(item.frame_indices == [6] and item.artifact_uri is None for item in emitted)

    # Feeding those degraded final tombstones after segments 0..2 must finalize Spark cleanly
    current, models = state(), Models()
    step(current, ready(0) + ready(1) + ready(2), models)
    final_output = step(current, emitted, models)
    assert final_output.is_finalized is True
    assert final_output.highlights_ready_events[-1].is_final_batch is True


def test_worker_run_once_skips_and_commits_malformed_json():
    sink, _, store, producer = capture_sink()
    worker = api("feature_fanout", "FeatureFanoutWorker")(
        settings(), stt_provider=Speech(), model_client=Models(), s3_client=store, producer=producer, sink=sink,
    )
    message = SimpleNamespace(value=lambda: b"{not-valid-json", error=lambda: None)
    committed = []
    consumer = SimpleNamespace(poll=lambda timeout: message, commit=lambda *a, **kw: committed.append((a, kw)))

    assert worker.run_once(consumer) == 0
    assert len(committed) == 1
    assert producer.records == []


def test_ac3_out_of_order_segments_and_modalities_wait_then_advance_contiguously():
    current, models = state(), Models()
    assert step(current, ready(2), models).timeline_frames == []
    first = ready(0)
    assert step(current, [first[1]], models).timeline_frames == []
    assert [frame.frame_index for frame in step(current, [first[0]], models).timeline_frames] == [0, 1]
    assert [frame.frame_index for frame in step(current, ready(1), models).timeline_frames] == [2, 3, 4, 5]
    assert current.next_segment_index == 3


@pytest.mark.parametrize("missing_modality", ["stt", "encode"])
def test_ac3_join_timeout_is_inclusive_at_exactly_30000ms(missing_modality):
    current, models = state(), Models()
    available = [event for event in ready() if event.modality != missing_modality]
    assert step(current, available, models, now_ms=100).timeline_frames == []
    assert step(current, [], models, now_ms=30099).timeline_frames == []
    output = step(current, [], models, now_ms=30100)
    assert [frame.frame_index for frame in output.timeline_frames] == [0, 1]
    request = models.predict_requests[-1]
    assert all(not getattr(frame, "has_text" if missing_modality == "stt" else "has_image")
               for frame in request.frames)
    assert current.next_segment_index == 1


def test_ac3_missing_entire_segment_does_not_deadlock_later_complete_segment():
    current, models = state(), Models()
    assert step(current, ready(1), models, now_ms=100).timeline_frames == []
    output = step(current, [], models, now_ms=30100)
    indices = [frame.frame_index for frame in output.timeline_frames]
    assert indices[-2:] == [2, 3]
    assert indices == sorted(set(indices))
    assert current.next_segment_index == 2


@pytest.mark.parametrize("degraded", ["stt", "encode"])
def test_ac3_explicit_tombstone_advances_without_waiting(degraded):
    output = step(state(), ready(degraded=degraded), now_ms=0)
    assert [frame.frame_index for frame in output.timeline_frames] == [0, 1]


def test_ac4_batches_all_new_frames_and_uses_only_causal_chat_statistics():
    current, models = state(), Models()
    step(current, ready(0, counts=[1, 3]) + ready(1, counts=[5, 7]), models)
    assert len(models.predict_requests) == 1
    frames = models.predict_requests[0].frames
    assert [frame.frame_index for frame in frames] == [0, 1, 2, 3]
    assert frames[0].chat_counts_z.get("comments_count", 0) == 0
    checkpoint = json.loads(current.to_json())
    assert checkpoint["online_zscore"]
    independent, alternate = state(), Models()
    step(independent, ready(0, counts=[1, 3]) + ready(1, counts=[5, 1000000]), alternate)
    assert [frame.chat_counts_z for frame in alternate.predict_requests[0].frames[:3]] == [
        frame.chat_counts_z for frame in frames[:3]
    ]


@pytest.mark.parametrize(("ws_status", "has_chat"), [("DEGRADED", True), ("CONNECTED", False)])
def test_ac4_each_chat_dropout_boundary_zeroes_features_without_updating_stats(ws_status, has_chat):
    current, models = state(), Models()
    step(current, ready(0), models)
    before = json.loads(current.to_json())["online_zscore"]
    output = step(current, ready(1, ws_status=ws_status, has_chat=has_chat), models)
    assert all(frame.has_chat is False for frame in models.predict_requests[-1].frames)
    assert all(not any(frame.chat_counts_z.values()) for frame in models.predict_requests[-1].frames)
    assert all(frame.has_chat is False for frame in output.timeline_frames)
    assert json.loads(current.to_json())["online_zscore"] == before


@pytest.mark.parametrize(("scores", "expected"), [
    ([0.9, 0.9], []),
    ([0.9] * 3, [(0, 2, 2, 3)]),
    ([0.9] * 12, [(0, 11, 11, 12)]),
    ([0.9] * 3 + [0.0] + [0.9] * 3, [(0, 6, 6, 7)]),
    ([0.9] * 3 + [0.0] * 2 + [0.9] * 3, [(0, 7, 7, 8)]),
    ([0.9] * 3 + [0.0] * 3 + [0.9] * 3, [(0, 2, 2, 3), (6, 8, 8, 3)]),
])
def test_ac5_batch_run_boundary_oracle(scores, expected):
    runs = api("interval_decoder", "group_runs_batch")(scores)
    assert [(run.run_start_frame, run.run_end_frame, run.seed_frame, run.run_frame_count)
            for run in runs] == expected


@pytest.mark.parametrize("random_seed", [7, 19, 83, 101])
def test_ac5_streaming_matches_batch_across_random_microbatches_and_checkpoint(random_seed):
    generator = random.Random(random_seed)
    scores = [0.9] * 15 + [0.0] * 3 + [generator.choice([0.0, 0.9]) for _ in range(182)]
    expected = api("interval_decoder", "group_runs_batch")(scores)
    current, models, outputs = state(), Models(dict(enumerate(scores))), []
    position = 0
    while position < 100:
        end = min(100, position + generator.randint(1, 13))
        events = [event for index in range(position, end) for event in ready(index, final=index == 99)]
        outputs.append(step(current, events, models, now_ms=position * 1000))
        current = api("interval_decoder", "SessionStreamState").from_json(current.to_json())
        position = end
    seeds = [seed for output in outputs for seed in output.seed_events]
    assert [(seed.run_start_frame, seed.run_end_frame, seed.seed_frame, seed.run_frame_count)
            for seed in seeds] == [
        (run.run_start_frame, run.run_end_frame, run.seed_frame, run.run_frame_count) for run in expected
    ]
    for seed in seeds:
        assert seed.seed_frame == seed.run_end_frame
        assert seed.seed_id == make_seed_id(SESSION, seed.run_start_frame, seed.seed_frame)


def test_ac5_batch_absolute_frame_offset_preserves_seed_identity():
    runs = api("interval_decoder", "group_runs_batch")([0.9, 0.9, 0.9], start_frame_index=40)
    assert [(run.run_start_frame, run.run_end_frame, run.seed_frame) for run in runs] == [(40, 42, 42)]


def test_ac6_tokenizer_uses_half_open_20second_uniform_word_windows_and_bigrams():
    tokenize = api("interval_decoder", "tokenize_frame_grams")
    segments = [TranscriptSegment(start_sec=0, end_sec=20, text="alpha beta gamma delta")]
    assert tokenize(segments, 0) == {"alpha", "beta", "alpha beta"}
    assert tokenize(segments, 2) == {
        "alpha", "beta", "gamma", "delta", "alpha beta", "beta gamma", "gamma delta",
    }
    assert tokenize(segments, 4) == {"gamma", "delta", "gamma delta"}


def test_ac6_lookahead_waits_until_seed_plus_195_seconds():
    current, models = state(), Models({index: 0.9 for index in range(3)})
    step(current, [event for index in range(20) for event in ready(index)], models)
    assert models.expand_requests == []
    step(current, ready(20), models)
    assert len(models.expand_requests) == 1
    assert models.expand_requests[0].seed_frame == 2
    assert models.expand_requests[0].total_frames == 39


def test_ac6_exact_snapshot_matches_fast_replay_and_prunes_to_local_vocabulary():
    transcripts = [TranscriptSegment(start_sec=index * 5, end_sec=index * 5 + 4,
                                    text=f"product token{index // 10}") for index in range(202)]
    loader = Features(transcripts=transcripts)
    scores = {index: 0.9 for index in range(80, 83)}
    slow, slow_models, slow_outputs = state(), Models(scores), []
    for index in range(101):
        slow_outputs.append(step(slow, ready(index, final=index == 100), slow_models, loader))
    fast, fast_models = state(), Models(scores)
    fast_output = step(fast, [event for index in range(101)
                             for event in ready(index, final=index == 100)], fast_models, loader)
    assert len(slow_models.expand_requests) == len(fast_models.expand_requests) == 1
    request = fast_models.expand_requests[0]
    assert request.model_dump(exclude={"available_frames"}) == slow_models.expand_requests[0].model_dump(
        exclude={"available_frames"},
    )
    assert request.total_frames == 119
    assert request.running_img_mean == pytest.approx([60.0] * 768)
    tokenize = api("interval_decoder", "tokenize_frame_grams")
    grams = [tokenize(transcripts, index) for index in range(119)]
    local_vocab = set().union(*grams[max(0, 82 - 24 - 9):119])
    expected_counts = {token: sum(token in frame for frame in grams) for token in local_vocab}
    assert request.running_df_counts == expected_counts
    assert "token0" not in request.running_df_counts
    assert [item.model_dump() for item in highlights(slow_outputs)] == [
        item.model_dump() for item in highlights([fast_output])
    ]


def test_ac6_all_missing_images_passes_none_not_a_wrong_size_mean():
    models = Models({index: 0.9 for index in range(3)})
    step(state(), [event for index in range(22) for event in ready(index, final=index == 21)],
         models, Features(missing=range(44)))
    assert len(models.expand_requests) == 1
    assert models.expand_requests[0].running_img_mean is None


def test_ac7_http_expansion_failure_uses_fixed_fallback_and_claim_check_segments():
    error = api("model_client", "ModelClientError")("timeout", retryable=True)
    models = Models({index: 0.9 for index in range(3)}, expand_error=error)
    output = step(state(), [event for index in range(30)
                            for event in ready(index, final=index == 29)], models)
    approved = highlights([output])
    assert len(approved) == 1
    item = approved[0]
    assert (item.start_sec, item.end_sec, item.expansion_mode) == (0, 130, "fixed")
    assert item.highlight_id == make_highlight_id(SESSION, 0, 130)
    assert item.segments[0].actual_start_sec <= item.start_sec
    assert item.segments[-1].actual_end_sec >= item.end_sec
    assert all(segment.video_ts_uri.endswith(".ts") for segment in item.segments)
    assert item.active_shopping_snapshot_at_start == media().active_shopping_snapshot


@pytest.mark.parametrize(("missing_count", "expected_mode"), [(7, "learned"), (8, "fixed")])
def test_ac7_missing_image_fallback_threshold_is_strictly_above_20_percent(missing_count, expected_mode):
    models = Models({index: 0.9 for index in range(3)})
    output = step(state(), [event for index in range(20)
                            for event in ready(index, final=index == 19)], models,
                  Features(missing=range(missing_count)))
    assert [item.expansion_mode for item in highlights([output])] == [expected_mode]


@pytest.mark.parametrize(("span_end", "expected_count", "status"), [
    (19.999, 0, "DROPPED_SHORT"), (20.0, 1, "EXPANDED"),
])
def test_ac7_finish_20_second_minimum_is_inclusive(span_end, expected_count, status):
    models = Models({index: 0.9 for index in range(3)}, spans={2: (0, span_end)})
    output = step(state(), ready(0) + ready(1, final=True), models)
    assert len(highlights([output])) == expected_count
    assert status in {update.status for update in output.seed_updates}
    assert output.expected_clips == expected_count


def test_ac7_chronological_finish_skips_covered_clamps_300_and_never_merges():
    scores = {index: 0.9 for start in (0, 20, 80) for index in range(start, start + 3)}
    models = Models(scores, spans={2: (0, 180), 22: (60, 200), 82: (170, 590)})
    current, outputs = state(), []
    for index in range(80):
        outputs.append(step(current, ready(index, final=index == 79), models))
    approved = highlights(outputs)
    assert [(item.start_sec, item.end_sec) for item in approved] == [(0, 180), (180, 480)]
    assert "SKIPPED_COVERED" in {update.status for output in outputs for update in output.seed_updates}
    assert outputs[-1].expected_clips == 2
    assert len({item.highlight_id for item in approved}) == 2
    assert [request.seed_frame for request in models.expand_requests] == [2, 82]


def test_ac8_zero_highlight_final_sentinel_is_always_emitted_once():
    current = state()
    output = step(current, ready(final=True))
    final = [event for event in output.highlights_ready_events if event.is_final_batch]
    assert len(final) == 1
    assert final[0].highlights == [] and final[0].total_highlights_emitted == 0
    assert output.is_finalized is True and output.expected_clips == 0
    assert step(current, ready(final=True)).highlights_ready_events == []


def test_ac8_nonempty_session_final_sentinel_reports_approved_count():
    models = Models({index: 0.9 for index in range(3)})
    output = step(state(), ready(0) + ready(1, final=True), models)
    final = [event for event in output.highlights_ready_events if event.is_final_batch]
    assert len(final) == 1
    assert final[0].total_highlights_emitted == len(highlights([output])) == 1
    assert output.expected_clips == 1


def test_ac9_checkpoint_roundtrip_duplicate_delivery_never_double_counts():
    current, models = state(), Models({index: 0.9 for index in range(3)})
    output = step(current, [event for index in range(25) for event in ready(index)], models)
    assert highlights([output])
    restored = api("interval_decoder", "SessionStreamState").from_json(current.to_json())
    before = json.loads(restored.to_json())
    assert before == json.loads(current.to_json())
    repeated = step(restored, [event for index in range(25) for event in ready(index)], models)
    after = json.loads(restored.to_json())
    for field in ("img_sum", "img_count", "df_count", "online_zscore", "total_highlights_emitted"):
        assert after[field] == before[field]
    assert repeated.timeline_frames == repeated.seed_events == repeated.highlights_ready_events == []
    assert len(models.expand_requests) == 1


def test_ac10_three_hour_session_has_bounded_ring_transcripts_refs_and_checkpoint():
    transcripts = [TranscriptSegment(start_sec=index * 10 + 1, end_sec=index * 10 + 2,
                                    text="san pham") for index in range(1080)]
    current, loader = state(), Features(transcripts=transcripts)
    sizes = []
    for index in range(1080):
        step(current, ready(index, final=index == 1079), loader=loader)
        assert len(current.hot_frames) <= 100
        assert len(current.segment_refs) <= 60
        encoded = current.to_json()
        assert len(encoded.encode()) < 2_000_000
        if index in (100, 500, 1000):
            sizes.append(len(encoded))
        if index > 100:
            assert min(map(int, current.hot_frames)) >= index * 2 + 1 - 35
    assert max(sizes) < min(sizes) * 2
    assert current.img_count == 2160


def requests_for_all_model_endpoints():
    event = media()
    return {
        "encode": EncodeRequest(
            session_id=SESSION, segment_index=0, frames_tar_uri=event.frames_tar_uri,
            audio_flac_uri=event.audio_flac_uri,
            frames=[{"frame_index": 0, "frame_entry": event.frames_5s[0].frame_entry}],
        ),
        "predict_model2": Model2PredictRequest(
            session_id=SESSION, features_uri=uri(features_prefix(SESSION)),
            frames=[Model2FrameInput(frame_index=0, has_image=True, has_audio=True,
                                     has_text=True, has_chat=True)],
        ),
        "expand": ExpandRequest(
            session_id=SESSION, seed_frame=0, available_frames=50, total_frames=37,
            features_uri=uri(features_prefix(SESSION)), running_img_mean=[1.0] * 768,
            running_df_counts={"product": 5},
        ),
    }


@pytest.mark.parametrize("method", ["encode", "predict_model2", "expand"])
@pytest.mark.parametrize("status", [429, 502, 503, 504])
def test_ac4_http_client_retries_each_transient_on_every_endpoint_with_bounded_timeout(method, status):
    request = requests_for_all_model_endpoints()[method]
    expected_path = {"encode": "/v1/encode", "predict_model2": "/v1/model2/predict",
                     "expand": "/v1/expand"}[method]
    boundary = Models()
    response = getattr(boundary, method)(request)
    calls, sleeps = [], []

    def respond(wire):
        calls.append(wire)
        assert wire.url.path == expected_path
        assert json.loads(wire.content) == request.model_dump(mode="json")
        assert all(0 < value <= 3 for value in wire.extensions["timeout"].values())
        return httpx.Response(status if len(calls) == 1 else 200,
                              json={"detail": "transient"} if len(calls) == 1 else response.model_dump())

    with httpx.Client(transport=httpx.MockTransport(respond)) as transport:
        client = api("model_client", "HttpModelServiceClient")(
            "http://model-service:8001", client=transport, timeout_sec=3, max_retries=2,
            sleep_fn=sleeps.append,
        )
        assert getattr(client, method)(request) == response
        assert len(calls) == 2 and len(sleeps) == 1
        assert sleeps[0] == api("model_client", "retry_delay")(0)
        client.close()


@pytest.mark.parametrize("method", ["encode", "predict_model2", "expand"])
@pytest.mark.parametrize(("status", "expected_attempts"), [(400, 1), (401, 1), (422, 1), (503, 3)])
def test_ac4_http_errors_are_bounded_and_never_fall_back_to_embedded(method, status, expected_attempts):
    calls = []

    def respond(wire):
        calls.append(wire)
        return httpx.Response(status, json={"detail": "rejected"})

    with httpx.Client(transport=httpx.MockTransport(respond)) as transport:
        client = api("model_client", "HttpModelServiceClient")(
            "http://model-service:8001", client=transport, max_retries=2, sleep_fn=lambda delay: None,
        )
        with pytest.raises(api("model_client", "ModelClientError")) as caught:
            getattr(client, method)(requests_for_all_model_endpoints()[method])
        assert caught.value.status_code == status
        assert len(calls) == expected_attempts


@pytest.mark.parametrize("method", ["encode", "predict_model2", "expand"])
def test_ac4_network_timeout_retries_are_bounded_for_every_endpoint(method):
    calls = []

    def respond(wire):
        calls.append(wire)
        raise httpx.ReadTimeout("test timeout", request=wire)

    with httpx.Client(transport=httpx.MockTransport(respond)) as transport:
        client = api("model_client", "HttpModelServiceClient")(
            "http://model-service:8001", client=transport, max_retries=2, sleep_fn=lambda delay: None,
        )
        with pytest.raises(api("model_client", "ModelClientError")) as caught:
            getattr(client, method)(requests_for_all_model_endpoints()[method])
        assert caught.value.retryable is True
        assert len(calls) == 3


@pytest.mark.parametrize("method", ["encode", "predict_model2", "expand"])
def test_ac4_embedded_client_uses_same_dtos_at_all_three_declared_model_ports(method):
    models = Models()
    client = api("model_client", "EmbeddedModelServiceClient")(
        settings=settings(), encoder=models, predictor=SimpleNamespace(
            predict=models.predict_model2, model_version=models.model_version,
        ),
        expander=models, s3_client=MemoryS3(),
    )
    request = requests_for_all_model_endpoints()[method]
    expected = getattr(Models(), method)(request)
    assert getattr(client, method)(request) == expected
    assert len(getattr(models, {"encode": "encode_requests", "predict_model2": "predict_requests",
                               "expand": "expand_requests"}[method])) == 1
    client.close()


def test_ac4_model_factory_selects_http_mode_without_connecting_or_importing_training():
    client = api("model_client", "create_model_service_client")(settings(), deployment_mode="served_ai")
    assert isinstance(client, api("model_client", "HttpModelServiceClient"))
    client.close()


def test_ac4_worker_model_client_reuses_connection_pool_in_same_worker():
    factory = api("model_client", "worker_model_service_client")
    first = factory(settings(), deployment_mode="served_ai", timeout_sec=2, max_retries=1)
    assert factory(settings(), deployment_mode="served_ai", timeout_sec=2, max_retries=1) is first
    first.close()


def capture_sink():
    connection = MagicMock()
    engine = MagicMock()
    engine.begin.return_value.__enter__.return_value = connection
    engine.connect.return_value.__enter__.return_value = connection
    store, producer = MemoryS3(), Producer()
    sink = api("sinks", "SparkSinkWriter")(
        settings(), engine=engine, s3_client=store, producer=producer,
    )
    return sink, connection, store, producer


def statements(connection):
    return [str(call.args[0]).lower() for call in connection.execute.call_args_list if call.args]


def test_ac8_sink_persists_seed_before_highlight_finalization_metadata_metrics_and_transcript():
    sink, connection, store, producer = capture_sink()
    models = Models({index: 0.9 for index in range(3)})
    output = step(state(), [event for index in range(20)
                            for event in ready(index, final=index == 19)], models)
    sink.write_step_output(output)
    queries = statements(connection)
    seed_positions = [index for index, query in enumerate(queries) if "insert into highlight_seeds" in query]
    highlight_positions = [index for index, query in enumerate(queries) if "insert into highlights " in query
                           or "insert into highlights\n" in query or "insert into highlights (" in query]
    assert seed_positions and highlight_positions and min(seed_positions) < min(highlight_positions)
    assert any("timeline_frames_5s" in query for query in queries)
    assert any("update sessions" in query and "highlights_finalized" in query
               and "expected_clips" in query for query in queries)
    persisted = str(connection.execute.call_args_list)
    for field in ("run_start_sec", "seed_sec", "expansion_mode", "head_version", "FINALIZING"):
        assert field in persisted
    assert any("pipeline_metrics" in query for query in queries)
    assert any(key.startswith("analytics/metrics/") for _, key in store.objects)
    assert (BUCKET, session_transcript_jsonl_key(SESSION)) in store.objects
    events = [HighlightsReadyEvent.model_validate_json(payload) for topic, _, payload in producer.records
              if topic == settings().kafka_topic_highlights_ready]
    assert any(event.is_final_batch and event.total_highlights_emitted == 1 for event in events)
    assert any(topic == settings().kafka_topic_highlights_seeds for topic, _, _ in producer.records)


def test_ac8_sink_zero_highlight_finalization_updates_expected_clips_zero():
    sink, connection, _, producer = capture_sink()
    sink.write_step_output(step(state(), ready(final=True)))
    final = [HighlightsReadyEvent.model_validate_json(payload) for topic, _, payload in producer.records
             if topic == settings().kafka_topic_highlights_ready]
    assert len(final) == 1 and final[0].total_highlights_emitted == 0
    assert any("highlights_finalized" in query for query in statements(connection))


def test_ac8_sink_fanout_result_persists_segment_then_emits_frames_and_metrics():
    sink, connection, store, producer = capture_sink()
    event = media()
    store.objects[BUCKET, event.audio_flac_uri.split(f"{BUCKET}/")[1]] = b"synthetic-flac"
    result = api("feature_fanout", "process_media_segment")(
        event, settings=settings(), stt_provider=Speech(), model_client=Models(), s3_client=store,
    )
    sink.write_fanout_result(result, segment_event=event)
    assert any("media_segments" in query for query in statements(connection))
    emitted = [FramesReadyEvent.model_validate_json(payload) for topic, _, payload in producer.records
               if topic == settings().kafka_topic_frames_ready]
    assert {item.modality for item in emitted} == {"stt", "encode"}
    assert any(key.startswith("analytics/metrics/") for _, key in store.objects)


def test_ac8_microbatch_callback_writes_each_output_and_one_metric_via_declared_sink_port():
    callback = api("sinks", "process_stateful_microbatch")
    output = step(state(), ready(final=True))
    sink = MagicMock(spec=["write_step_output", "record_microbatch_metric"])
    count = callback([output], sink=sink, batch_id=7, duration_ms=19, kafka_lag=3)
    sink.write_step_output.assert_called_once_with(output)
    sink.record_microbatch_metric.assert_called_once()
    metric = sink.record_microbatch_metric.call_args.kwargs
    assert metric["duration_ms"] == 19 and metric["kafka_lag"] == 3
    assert metric["items_processed"] == count and count > 0


def test_ac8_sink_dlq_and_microbatch_metrics_publish_only_claim_check_payloads():
    sink, connection, store, producer = capture_sink()
    dead = PipelineDlqEvent(session_id=SESSION, stage="feature_encode", segment_index=0,
                            error_code="PERMANENT", error_message="contract failure",
                            original_payload={"features_uri": uri(features_prefix(SESSION))})
    sink.publish_dlq(dead)
    sink.record_microbatch_metric(duration_ms=12, kafka_lag=2, items_processed=4, session_id=SESSION)
    published = [PipelineDlqEvent.model_validate_json(payload) for topic, _, payload in producer.records
                 if topic == settings().kafka_topic_dlq]
    assert [item.original_payload for item in published] == [dead.original_payload]
    assert any("pipeline_metrics" in query for query in statements(connection))
    assert any(key.startswith("analytics/metrics/") for _, key in store.objects)


def test_ac9_runtime_config_defaults_and_environment_overrides(monkeypatch):
    names = {
        "SPARK_MAX_OFFSETS_PER_TRIGGER": "17", "SPARK_STARTING_OFFSETS": "latest",
        "MODEL_REQUEST_TIMEOUT_SEC": "4", "MODEL_MAX_RETRIES": "2",
        "SPARK_COMPLETED_STATE_TTL_SEC": "90", "SPARK_STALLED_STATE_TTL_SEC": "180",
        "SEGMENT_JOIN_TIMEOUT_SEC": "11", "DEPLOYMENT_MODE": "embedded_ai",
    }
    for name in names:
        monkeypatch.delenv(name, raising=False)
    runtime = api("streaming_job", "SparkRuntimeConfig")
    defaults = runtime.from_env(settings())
    assert defaults.segment_join_timeout_sec == 30
    assert defaults.completed_state_ttl_sec == 3600
    assert defaults.stalled_state_ttl_sec == 86400
    for name, value in names.items():
        monkeypatch.setenv(name, value)
    actual = runtime.from_env(settings())
    assert actual.max_offsets_per_trigger == 17
    assert actual.starting_offsets == "latest"
    assert actual.completed_state_ttl_sec == 90 and actual.stalled_state_ttl_sec == 180
    assert actual.segment_join_timeout_sec == 11
    assert actual.deployment_mode == "embedded_ai"


def test_ac9_pipeline_config_matches_declared_algorithm_defaults():
    config = api("interval_decoder", "PipelineConfig")()
    values = asdict(config)
    assert {name: values[name] for name in (
        "frame_sec", "seed_threshold", "run_gap_frames", "run_min_frames", "run_max_frames",
        "lookahead_sec", "segment_join_timeout_sec", "embedding_dim",
    )} == {"frame_sec": 5, "seed_threshold": 0.5, "run_gap_frames": 2, "run_min_frames": 3,
           "run_max_frames": 12, "lookahead_sec": 195, "segment_join_timeout_sec": 30,
           "embedding_dim": 768}
    assert api("interval_decoder", "PipelineConfig").from_settings(settings()).frame_sec == 5


def test_ac3_next_timeout_schedules_join_deadline_before_stalled_ttl():
    current = state()
    step(current, ready()[:1], now_ms=100)
    timeout = current.next_timeout_ms(100, completed_ttl_sec=3600, stalled_ttl_sec=86400)
    assert 0 < timeout <= 30100


def test_ac11_spark_packaging_pins_offline_kafka_jars_python311_and_spark358():
    dockerfile = (ROOT / "serving/spark/Dockerfile").read_text()
    assert "apache/spark:3.5.8" in dockerfile
    assert "python3.11" in dockerfile
    assert "spark-sql-kafka-0-10_2.12" in dockerfile
    assert "spark-token-provider-kafka-0-10_2.12" in dockerfile
