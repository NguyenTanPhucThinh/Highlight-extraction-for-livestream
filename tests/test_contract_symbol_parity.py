"""Phase 2 contract parity checks for canonical v2.0 event model symbols."""

from __future__ import annotations

from uuid import NAMESPACE_URL, uuid5

from serving.common import events

SESSION_ID = "9f11a4f4-31be-450b-8c7e-1234567890ab"
SEED_ID = str(uuid5(NAMESPACE_URL, f"seed:{SESSION_ID}:90:92"))
HIGHLIGHT_ID = str(uuid5(NAMESPACE_URL, f"highlight:{SESSION_ID}:400000:600000"))

SHOPPING_SNAPSHOT = {
    "product_id": "1729401234",
    "title": "Ao thun cotton form rong",
    "price_text": "99.000d",
    "pinned_at_sec": 12.4,
}
SHOPPING_SNAPSHOT_AT_START = SHOPPING_SNAPSHOT | {"pinned_at_sec": 395.2}

FRAME_5S = {
    "frame_index": 4,
    "frame_entry": "frame_000004.jpg",
    "comments_count": 14,
    "sales_keywords_count": 6,
    "likes_count": 120,
    "gift_diamonds": 10,
    "shares_count": 2,
    "follows_count": 1,
    "joins_count": 8,
    "viewer_count": 540,
    "shopping_events_count": 1,
    "has_chat": True,
}

MEDIA_SEGMENT_PAYLOAD = {
    "source_mode": "live",
    "ws_status": "CONNECTED",
    "segment_index": 2,
    "is_final_segment": False,
    "actual_start_sec": 20.04,
    "actual_end_sec": 30.08,
    "audio_start_sec": 18.04,
    "audio_end_sec": 30.08,
    "audio_overlap_sec": 2.0,
    "sample_rate_hz": 16000,
    "video_ts_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/segments/seg_00002.ts",
    "audio_flac_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/audio/seg_00002.flac",
    "frames_tar_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/frames/seg_00002_frames.tar",
    "events_jsonl_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/events/seg_00002.jsonl",
    "active_shopping_snapshot": SHOPPING_SNAPSHOT,
    "frames_5s": [FRAME_5S],
}

HIGHLIGHT_SEGMENT_REF = {
    "segment_index": 40,
    "actual_start_sec": 399.8,
    "actual_end_sec": 409.9,
    "video_ts_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/segments/seg_00040.ts",
    "frames_tar_uri": f"s3://highlight-lake/sessions/{SESSION_ID}/frames/seg_00040_frames.tar",
}

HIGHLIGHTS_READY_PAYLOAD = {
    "batch_seq": 0,
    "is_final_batch": False,
    "finalized_until_sec": 675.0,
    "total_highlights_emitted": 1,
    "highlights": [
        {
            "highlight_id": HIGHLIGHT_ID,
            "source_seed_id": SEED_ID,
            "run_start_sec": 450.0,
            "seed_sec": 480.0,
            "start_sec": 400.0,
            "end_sec": 600.0,
            "confidence": 0.87,
            "expansion_mode": "learned",
            "head_version": "thu-nghiem-2026-12-28",
            "active_shopping_snapshot_at_start": SHOPPING_SNAPSHOT_AT_START,
            "segments": [HIGHLIGHT_SEGMENT_REF],
        }
    ],
}


def test_active_shopping_snapshot_canonical_model_is_used_by_event_contracts():
    snapshot_cls = events.ActiveShoppingSnapshot
    snapshot = snapshot_cls.model_validate(SHOPPING_SNAPSHOT)
    assert snapshot.product_id == SHOPPING_SNAPSHOT["product_id"]
    assert snapshot.pinned_at_sec == SHOPPING_SNAPSHOT["pinned_at_sec"]
    assert snapshot_cls.model_validate_json(snapshot.model_dump_json()) == snapshot

    media = events.MediaSegmentEvent.model_validate({"session_id": SESSION_ID, **MEDIA_SEGMENT_PAYLOAD})
    assert isinstance(media.active_shopping_snapshot, snapshot_cls)
    assert media.active_shopping_snapshot == snapshot

    highlights = events.HighlightsReadyEvent.model_validate({"session_id": SESSION_ID, **HIGHLIGHTS_READY_PAYLOAD})
    highlight_snapshot = highlights.highlights[0].active_shopping_snapshot_at_start
    assert isinstance(highlight_snapshot, snapshot_cls)
    assert highlight_snapshot.product_id == SHOPPING_SNAPSHOT_AT_START["product_id"]


def test_highlight_segment_ref_canonical_model_is_used_by_highlight_item():
    segment_cls = events.HighlightSegmentRef
    segment = segment_cls.model_validate(HIGHLIGHT_SEGMENT_REF)
    assert segment.segment_index == HIGHLIGHT_SEGMENT_REF["segment_index"]
    assert segment.video_ts_uri == HIGHLIGHT_SEGMENT_REF["video_ts_uri"]
    assert segment_cls.model_validate_json(segment.model_dump_json()) == segment

    highlights = events.HighlightsReadyEvent.model_validate({"session_id": SESSION_ID, **HIGHLIGHTS_READY_PAYLOAD})
    highlight_segment = highlights.highlights[0].segments[0]
    assert isinstance(highlight_segment, segment_cls)
    assert highlight_segment == segment
