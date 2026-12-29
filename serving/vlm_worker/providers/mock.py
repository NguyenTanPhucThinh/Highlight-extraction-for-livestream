"""Deterministic product enrichment from shopping context and Vietnamese text."""

import re
from collections.abc import Iterator
from typing import Any

from serving.common.stt import VLMExtractRequest, VLMExtractResponse


def _objects(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from _objects(child)


class MockVLMProvider:
    """Prioritize flat or nested shopping snapshots before transcript heuristics."""

    name = "mock"

    def __init__(self, model: str = "mock-vlm-v1") -> None:
        self.model = model

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Return a repeatable response whose selected frame belongs to the request."""
        title = None
        price = None
        for snapshot in request.shopping_snapshots:
            for value in _objects(snapshot):
                candidate = value.get("title") or value.get("product_name") or value.get("productName")
                if title is None and isinstance(candidate, str) and candidate.strip():
                    title = candidate.strip()
                candidate_price = value.get("price_text") or value.get("priceText")
                if price is None and isinstance(candidate_price, str) and candidate_price.strip():
                    price = candidate_price.strip()
        snapshot_title = title is not None
        if title is None:
            title = (re.split(r"\b(?:giá|gia|chỉ|chi)\b|\d+\s*[kK₫]", request.transcript, maxsplit=1)[0]
                     .strip(" .,!?\n") or None)
        if price is None:
            match = re.search(r"\d[\d.,]*\s*(?:k|nghìn|ngàn|đồng|₫|vnd)\b", request.transcript, re.IGNORECASE)
            price = match[0] if match else None
        promo = re.search(r"(?:miễn phí|giảm giá|mua một tặng một|ưu đãi)[^.!?]*", request.transcript, re.IGNORECASE)
        return VLMExtractResponse(provider=self.name, model=self.model, latency_ms=0, product_name=title,
                                  price_text=price, promo_text=promo[0] if promo else None,
                                  product_confidence=0.95 if snapshot_title else (0.6 if title else 0.0),
                                  best_frame_index=request.keyframes[0].frame_index)
