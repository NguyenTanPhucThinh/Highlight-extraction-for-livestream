"""Pluggable post-clip VLM adapters and async Pipeline 3 enrichment worker."""

from serving.common.stt import VLMKeyframeInput

from .contracts import (
    HighlightEvidenceItem,
    HighlightExplanation,
    VLMConfigurationError,
    VLMError,
    VLMExtractRequest,
    VLMExtractResponse,
    VLMProvider,
    VLMRetryableError,
)
from .keyframes import select_keyframes
from .providers import GeminiVLMProvider, MockVLMProvider, OpenAICompatibleVLMProvider, create_vlm_provider
from .throttling import TokenBucket
from .worker import VLMWorker

__all__ = [
    "GeminiVLMProvider",
    "HighlightEvidenceItem",
    "HighlightExplanation",
    "MockVLMProvider",
    "OpenAICompatibleVLMProvider",
    "TokenBucket",
    "VLMConfigurationError",
    "VLMError",
    "VLMExtractRequest",
    "VLMExtractResponse",
    "VLMKeyframeInput",
    "VLMProvider",
    "VLMRetryableError",
    "VLMWorker",
    "create_vlm_provider",
    "select_keyframes",
]
