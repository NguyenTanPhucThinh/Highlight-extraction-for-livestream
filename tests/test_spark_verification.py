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
