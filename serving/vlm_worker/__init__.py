"""Pluggable post-clip VLM adapters and async Pipeline 3 enrichment worker."""

from serving.common.stt import VLMKeyframeInput

from .contracts import (
    HighlightEvidenceItem,
    HighlightExplanation,
    HighlightExplanationProvider,
    HighlightExplanationRequest,
    HighlightExplanationResponse,
    VLMConfigurationError,
    VLMError,
    VLMExtractRequest,
    VLMExtractResponse,
    VLMProvider,
    VLMRetryableError,
)
from .keyframes import select_keyframes
from .providers import (
    GeminiExplanationLLMProvider,
    GeminiVLMProvider,
    MockExplanationLLMProvider,
    MockVLMProvider,
    OpenAICompatibleExplanationLLMProvider,
    OpenAICompatibleVLMProvider,
    create_explanation_provider,
    create_vlm_provider,
)
from .throttling import TokenBucket
from .worker import VLMWorker

__all__ = [
    "GeminiExplanationLLMProvider",
    "GeminiVLMProvider",
    "HighlightEvidenceItem",
    "HighlightExplanation",
    "HighlightExplanationProvider",
    "HighlightExplanationRequest",
    "HighlightExplanationResponse",
    "MockExplanationLLMProvider",
    "MockVLMProvider",
    "OpenAICompatibleExplanationLLMProvider",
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
    "create_explanation_provider",
    "create_vlm_provider",
    "select_keyframes",
]
