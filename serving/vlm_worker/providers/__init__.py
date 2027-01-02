"""Isolated commercial and local post-clip VLM and explanation LLM provider implementations."""

import httpx

from serving.common.config import Settings, get_settings

from ..contracts import VLMProvider
from .explanation import (
    GeminiExplanationLLMProvider,
    MockExplanationLLMProvider,
    OpenAICompatibleExplanationLLMProvider,
    create_explanation_provider,
)
from .gemini import GeminiVLMProvider
from .mock import MockVLMProvider
from .openai_compatible import OpenAICompatibleVLMProvider

__all__ = [
    "GeminiExplanationLLMProvider",
    "GeminiVLMProvider",
    "MockExplanationLLMProvider",
    "MockVLMProvider",
    "OpenAICompatibleExplanationLLMProvider",
    "OpenAICompatibleVLMProvider",
    "create_explanation_provider",
    "create_vlm_provider",
]


def create_vlm_provider(settings: Settings | None = None, *, http_client: httpx.Client | None = None) -> VLMProvider:
    """Select a provider without substituting mocks for missing commercial credentials."""
    settings = settings or get_settings()
    if settings.vlm_provider == "mock":
        return MockVLMProvider()
    provider = GeminiVLMProvider if settings.vlm_provider == "gemini" else OpenAICompatibleVLMProvider
    url = settings.vlm_base_url
    if settings.vlm_provider == "gemini" and not url:
        url = "https://generativelanguage.googleapis.com/v1beta"
    return provider(
        api_key=settings.vlm_api_key,
        base_url=url,
        model=settings.vlm_model,
        timeout_sec=settings.vlm_timeout_sec,
        http_client=http_client,
    )
