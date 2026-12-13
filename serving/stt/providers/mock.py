"""Offline Vietnamese e-commerce transcripts for local and CI use."""

import io
import wave
from hashlib import sha256

from ..contracts import STTRequest, STTResponse, TranscriptSegment

_CUES = (
    "Chốt đơn ngay để nhận mã giảm giá hôm nay!",
    "Flash sale, mua một tặng một trong hôm nay!",
    "Ưu đãi đặc biệt, miễn phí vận chuyển cho đơn này!",
)


def _duration(audio: bytes) -> float | None:
    if audio.startswith(b"fLaC") and len(audio) >= 26 and audio[4] & 0x7F == 0:
        stream = int.from_bytes(audio[18:26], "big")
        sample_rate, samples = stream >> 44, stream & ((1 << 36) - 1)
        if sample_rate and samples:
            return samples / sample_rate
    if audio.startswith(b"RIFF"):
        try:
            with wave.open(io.BytesIO(audio), "rb") as reader:
                return reader.getnframes() / reader.getframerate()
        except (wave.Error, EOFError):
            return None
    return None


class MockSTTProvider:
    """Return repeatable speech with both neutral chatter and highlight cues."""

    name = "mock"

    def transcribe(self, request: STTRequest) -> STTResponse:
        """Generate chunk-local speech without calling an external service."""
        digest = sha256(f"{request.job_id}:{request.chunk_index}".encode()).digest()
        texts = (
            "Xin chào mọi người, hôm nay mình lên sóng sớm.",
            _CUES[digest[0] % len(_CUES)],
            "Mình đọc bình luận của mọi người một chút nhé.",
        )
        duration = _duration(request.audio_bytes)
        span = 9.0 if duration is None else min(duration, 9.0)
        return STTResponse(provider=self.name, language="vi", latency_ms=0, segments=[
            TranscriptSegment(start_sec=span * start, end_sec=span * end, text=text, confidence=0.95)
            for (start, end), text in zip(((0, 0.25), (0.30, 0.65), (0.70, 1)), texts, strict=True)
            if span > 0
        ])
