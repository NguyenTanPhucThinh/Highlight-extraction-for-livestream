"""Independent Phase 2 recovery checks against the declared Spark DI ports."""

import json

import pytest
from phase4_fixtures import Features, Models, api, highlights, ready, state, step


@pytest.mark.parametrize("missing_modality", ["stt", "encode"])
def test_partial_join_checkpoint_preserves_original_timeout_deadline(missing_modality):
    current, models = state(), Models()
    available = [event for event in ready() if event.modality != missing_modality]
    assert step(current, available, models, now_ms=100).timeline_frames == []
    restored = api("interval_decoder", "SessionStreamState").from_json(current.to_json())
    assert step(restored, [], models, now_ms=30099).timeline_frames == []
    output = step(restored, [], models, now_ms=30100)
    assert [frame.frame_index for frame in output.timeline_frames] == [0, 1]
    assert restored.next_segment_index == 1
    assert len(models.predict_requests) == 1
    missing_flag = "has_text" if missing_modality == "stt" else "has_image"
    sibling_flag = "has_image" if missing_modality == "stt" else "has_text"
    assert all(not getattr(frame, missing_flag) for frame in models.predict_requests[0].frames)
    assert all(getattr(frame, sibling_flag) for frame in models.predict_requests[0].frames)


@pytest.mark.parametrize("missing_modality", ["stt", "encode"])
def test_late_modality_after_timeout_cannot_rewrite_finalized_frames(missing_modality):
    current, models = state(), Models()
    events = ready()
    available = [event for event in events if event.modality != missing_modality]
    late = [event for event in events if event.modality == missing_modality]
    step(current, available, models, now_ms=100)
    output = step(current, [], models, now_ms=30100)
    assert len(output.timeline_frames) == 2
    before = json.loads(current.to_json())
    late_output = step(current, late, models, now_ms=30101)
    after = json.loads(current.to_json())
    assert late_output.timeline_frames == []
    assert late_output.seed_events == []
    assert late_output.highlights_ready_events == []
    for field in ("img_sum", "img_count", "df_count", "online_zscore", "total_highlights_emitted"):
        assert after[field] == before[field]
    assert len(models.predict_requests) == 1


@pytest.mark.parametrize("missing_images", [(), (5,)])
def test_pending_seed_checkpoint_preserves_exact_expansion_snapshot(missing_images):
    scores = {index: 0.9 for index in range(3)}
    loader = Features(missing=missing_images)
    restored_models, direct_models = Models(scores), Models(scores)
    current, direct = state(), state()
    prefix = [event for index in range(10) for event in ready(index)]
    prefix_output = step(current, prefix, restored_models, loader)
    assert len(prefix_output.seed_events) == 1
    assert restored_models.expand_requests == []
    restored = api("interval_decoder", "SessionStreamState").from_json(current.to_json())
    suffix = [event for index in range(10, 25) for event in ready(index, final=index == 24)]
    restored_output = step(restored, suffix, restored_models, loader)
    direct_output = step(direct, prefix + suffix, direct_models, loader)
    assert len(restored_models.expand_requests) == len(direct_models.expand_requests) == 1
    assert restored_models.expand_requests[0].model_dump() == direct_models.expand_requests[0].model_dump()
    assert restored_models.expand_requests[0].total_frames == 39
    assert [item.model_dump() for item in highlights([restored_output])] == [
        item.model_dump() for item in highlights([direct_output])
    ]
    assert restored_output.expected_clips == direct_output.expected_clips == 1


def test_f1_reverse_direction_learned_first_writer_survives_expand_timeout_on_replay():
    """If learned expansion committed before crash, replay during /v1/expand outage must keep learned span."""
    from serving.common.events import HighlightItem, HighlightSegmentRef
    from serving.spark.interval_decoder import ResolvedSeedDecision
    from serving.spark.model_client import ModelClientError

    scores = {0: 0.9, 1: 0.9, 2: 0.9}
    prefix = [event for index in range(20) for event in ready(index)]
    current = state()
    prefix_out = step(current, prefix, Models(scores))
    seed_id = prefix_out.seed_events[0].seed_id
    checkpoint = current.to_json()

    learned_models = Models(scores, spans={2: (0.0, 100.0)})
    attempt1_state = api("interval_decoder", "SessionStreamState").from_json(checkpoint)
    attempt1_out = step(attempt1_state, ready(20), learned_models)
    first_item = highlights([attempt1_out])[0]
    assert (first_item.start_sec, first_item.end_sec, first_item.expansion_mode) == (0.0, 100.0, "learned")

    committed = {
        seed_id: ResolvedSeedDecision(
            status="EXPANDED",
            highlight=HighlightItem.model_validate(first_item.model_dump()),
            batch_seq=attempt1_out.highlights_ready_events[0].batch_seq,
        ),
    }
    assert first_item.segments
    assert isinstance(first_item.segments[0], HighlightSegmentRef)

    outage_models = Models(scores, expand_error=ModelClientError("service unavailable", retryable=True))
    retried_state = api("interval_decoder", "SessionStreamState").from_json(checkpoint)
    retried_out = retried_state.process_events(
        ready(20),
        model_client=outage_models,
        feature_loader=Features(),
        now_ms=0,
        resolved_seed_lookup=committed.get,
    )
    retried_item = highlights([retried_out])[0]
    assert outage_models.expand_requests == []
    assert retried_item.highlight_id == first_item.highlight_id
    assert (retried_item.start_sec, retried_item.end_sec, retried_item.expansion_mode) == (0.0, 100.0, "learned")
    assert retried_state.last_emitted_end_sec == 100.0
    assert retried_state.total_highlights_emitted == 1


def test_f2_df_lt_4_noise_eviction_preserves_all_recurring_df4_terms_and_legacy_checkpoint():
    """Single-frame df<4 noise over 3 hours is evicted ahead of recurring df>=4 vocabulary."""
    from serving.common.stt import TranscriptSegment

    cfg = api("interval_decoder", "PipelineConfig")(max_df_vocab_size=256)
    stream = api("interval_decoder", "SessionStreamState")(ready()[0].session_id, cfg)

    # Every segment introduces unique tokens within a narrow 1s window inside [start+4, start+5]
    # and shares recurring product keywords every 10 segments (df >= 4).
    all_transcripts: dict[int, list[TranscriptSegment]] = {}
    for seg_idx in range(300):
        start_sec = seg_idx * 10.0
        unique_noise = " ".join(f"noise_{seg_idx}_{k}" for k in range(8))
        recurring = "kem chong nang uv" if seg_idx % 10 == 0 else ""
        text_body = f"{recurring} {unique_noise}".strip()
        all_transcripts[seg_idx] = [
            TranscriptSegment(start_sec=start_sec + 4.0, end_sec=start_sec + 5.0, text=text_body),
        ]

    def loader(stt_event, encode_event):
        event = stt_event if stt_event is not None else encode_event
        return Features(transcripts=all_transcripts[event.segment_index])(stt_event, encode_event)

    for seg_idx in range(300):
        step(stream, ready(seg_idx, final=seg_idx == 299), loader=loader)
        assert len(stream.df_count) <= 256
        assert len(stream.df_last_seen) <= 256

    for recurring_term in ("kem", "chong", "nang", "uv", "kem chong", "chong nang", "nang uv"):
        assert recurring_term in stream.df_count
        assert stream.df_count[recurring_term] >= 4

    # Legacy checkpoint JSON without df_last_seen must deserialize cleanly and prune safely.
    payload = json.loads(stream.to_json())
    payload.pop("df_last_seen", None)
    legacy_restored = api("interval_decoder", "SessionStreamState").from_json(json.dumps(payload), cfg)
    legacy_restored._prune_df_vocab()
    assert len(legacy_restored.df_count) <= 256
