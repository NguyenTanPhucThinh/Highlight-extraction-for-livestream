"""Public speech-to-text provider selection and canonical contracts."""

from .contracts import STTProvider, STTRequest, STTResponse
from .factory import create_stt_provider

__all__ = ["STTProvider", "STTRequest", "STTResponse", "create_stt_provider"]
