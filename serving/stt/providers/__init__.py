"""Built-in STT adapters, isolated from their callers' runtime dependencies."""

from .azure import AzureSTTProvider
from .deepgram import DeepgramSTTProvider
from .google import GoogleSTTProvider
from .mock import MockSTTProvider

__all__ = ["AzureSTTProvider", "DeepgramSTTProvider", "GoogleSTTProvider", "MockSTTProvider"]
