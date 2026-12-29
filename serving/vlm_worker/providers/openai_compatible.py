"""OpenAI-compatible multimodal chat completions product adapter."""

import base64
from time import perf_counter

from serving.common.stt import VLMExtractRequest, VLMExtractResponse

from ..contracts import HTTPVLMProvider, VLMError, product_prompt, structured_response


class OpenAICompatibleVLMProvider(HTTPVLMProvider):
    """Use the configured provider's chat-completions JSON interface."""

    name = "openai_compatible"

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Include all supplied images, transcript, and shopping snapshots in one call."""
        started = perf_counter()
        content = [{"type": "text", "text": product_prompt(request)}] + [
            {"type": "image_url", "image_url": {
                "url": f"data:{frame.mime_type};base64,{base64.b64encode(frame.image_bytes).decode('ascii')}"}}
            for frame in request.keyframes
        ]
        data = self._post(f"{self._base_url}/chat/completions",
                          {"model": self._model, "messages": [{"role": "user", "content": content}],
                           "temperature": 0, "response_format": {"type": "json_object"}},
                          {"Authorization": f"Bearer {self._key}"})
        try:
            text = data["choices"][0]["message"]["content"]
            if not isinstance(text, str):
                raise TypeError("expected text")
        except (KeyError, TypeError, IndexError):
            raise VLMError("VLM response is missing structured product content") from None
        return structured_response(text, request, provider=self.name, model=self._model, started=started)
