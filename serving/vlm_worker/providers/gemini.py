"""Gemini multimodal JSON extraction adapter."""

import base64
from time import perf_counter
from urllib.parse import quote

from serving.common.stt import VLMExtractRequest, VLMExtractResponse

from ..contracts import HTTPVLMProvider, VLMError, product_prompt, structured_response


class GeminiVLMProvider(HTTPVLMProvider):
    """Send keyframes and product context to a Gemini generateContent endpoint."""

    name = "gemini"

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Parse structured output without leaking request or response bodies on errors."""
        started = perf_counter()
        parts = [{"text": product_prompt(request)}] + [
            {"inline_data": {"mime_type": frame.mime_type, "data": base64.b64encode(frame.image_bytes).decode("ascii")}}
            for frame in request.keyframes
        ]
        data = self._post(f"{self._base_url}/models/{quote(self._model, safe='')}:generateContent",
                          {"contents": [{"role": "user", "parts": parts}],
                           "generationConfig": {"responseMimeType": "application/json", "temperature": 0}},
                          {"x-goog-api-key": self._key})
        try:
            text = "".join(part.get("text", "") for part in data["candidates"][0]["content"]["parts"])
        except (KeyError, TypeError, IndexError):
            raise VLMError("Gemini response is missing structured product content") from None
        return structured_response(text, request, provider=self.name, model=self._model, started=started)
