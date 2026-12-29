"""Offline Vietnamese e-commerce transcripts for local and CI use."""

from hashlib import sha256

from ..contracts import STTRequest, STTResponse, TranscriptSegment
from ..grouping import audio_duration_sec

_CUES = (
    "Chốt đơn ngay để nhận mã giảm giá hôm nay!",
    "Flash sale, mua một tặng một trong hôm nay!",
    "Ưu đãi đặc biệt, miễn phí vận chuyển cho đơn này!",
)


class MockSTTProvider:
    """Return repeatable speech with both neutral chatter and highlight cues."""

    name = "mock"

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Generate chunk-local speech without calling an external service."""
        digest = sha256(f"{request.session_id}:{request.segment_index}".encode()).digest()
        texts = (
            "Xin chào mọi người, hôm nay mình lên sóng sớm.",
            _CUES[digest[0] % len(_CUES)],
            "Mình đọc bình luận của mọi người một chút nhé.",
        )
        duration = audio_duration_sec(request.audio_bytes)
        span = 12.0 if duration is None else min(duration, 12.0)
        return STTResponse(provider=self.name, language=request.language, latency_ms=0, segments=[
            TranscriptSegment(start_sec=span * start, end_sec=span * end, text=text, confidence=0.95)
            for (start, end), text in zip(((0, 0.25), (0.30, 0.65), (0.70, 1)), texts, strict=True)
            if span > 0
        ])
