"""Regression coverage for v2 contract edge cases found during review."""

from __future__ import annotations

from unittest.mock import Mock
from uuid import NAMESPACE_URL, uuid5

import pytest
from pydantic import ValidationError

from serving.common import events, kafka

SESSION_ID = "9f11a4f4-31be-450b-8c7e-1234567890ab"
SEED_ID = str(uuid5(NAMESPACE_URL, f"seed:{SESSION_ID}:90:96"))
HIGHLIGHT_ID = str(uuid5(NAMESPACE_URL, f"highlight:{SESSION_ID}:400000:600000"))


def _highlights_ready_payload(end_sec: float) -> dict[str, object]:
    return {
        "session_id": SESSION_ID,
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
                "end_sec": end_sec,
                "confidence": 0.87,
                "expansion_mode": "learned",
                "head_version": "v1",
            }
        ],
    }


def test_make_highlight_id_rejects_finite_timestamp_millisecond_overflow():
    with pytest.raises(ValueError, match="milliseconds"):
        events.make_highlight_id(SESSION_ID, 0.0, 1e308)


def test_highlights_ready_rejects_finite_timestamp_millisecond_overflow():
    with pytest.raises(ValidationError, match="milliseconds"):
        events.HighlightsReadyEvent.model_validate(_highlights_ready_payload(1e308))


@pytest.mark.parametrize(
    "mutation",
    [
        {"session_id": "NOT-A-UUID"},
        {"schema_version": "1.0"},
        {"error_message": ""},
    ],
)
def test_publish_event_revalidates_mutated_event_before_produce(mutation):
    valid = events.PipelineDlqEvent.model_validate(
        {
            "session_id": SESSION_ID,
            "stage": "vlm_enrich",
            "error_code": "VLM_TIMEOUT",
            "error_message": "VLM provider timed out",
        }
    )
    invalid = valid.model_copy(update=mutation)
    producer = Mock()

    with pytest.raises(ValidationError):
        kafka.publish_event(producer, kafka.TOPIC_PIPELINE_DLQ, SESSION_ID, invalid)

    producer.produce.assert_not_called()
    producer.poll.assert_not_called()
