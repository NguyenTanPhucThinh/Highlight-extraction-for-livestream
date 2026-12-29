"""Public speech-to-text provider selection and canonical contracts."""

from .contracts import STTProvider, STTRequest, STTResponse
from .factory import create_stt_provider
from .hallucination_filter import (
    HallucinationFilterConfig,
    HallucinationFilterResult,
    filter_hallucinated_segments,
    prepare_segment_transcripts,
    serialize_segments_jsonl,
)

__all__ = [
    "STTProvider", "STTRequest", "STTResponse", "create_stt_provider", "HallucinationFilterConfig",
    "HallucinationFilterResult", "filter_hallucinated_segments", "prepare_segment_transcripts",
    "serialize_segments_jsonl",
]
