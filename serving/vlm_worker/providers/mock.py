"""Deterministic Step 1 visual/product enrichment from observed clip context."""

import re
from collections.abc import Iterator
from typing import Any

from serving.common.stt import (
    VLMExtractRequest,
    VLMExtractResponse,
)


def _objects(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from _objects(child)
    elif isinstance(value, list):
        for child in value:
            yield from _objects(child)


def _select_best_frame(request: VLMExtractRequest) -> int:
    ctx = request.boundary_context
    if isinstance(ctx, dict):
        target_frame: float | None = None
        seed_frame = ctx.get("seed_frame")
        seed_sec = ctx.get("seed_sec")
        if isinstance(seed_frame, int) and not isinstance(seed_frame, bool):
            target_frame = float(seed_frame)
        elif isinstance(seed_sec, (int, float)) and not isinstance(seed_sec, bool):
            target_frame = float(seed_sec) / 5.0
        if target_frame is not None:
            return min(
                request.keyframes,
                key=lambda kf: (abs(kf.frame_index - target_frame), kf.frame_index),
            ).frame_index
    return request.keyframes[0].frame_index


class MockVLMProvider:
    """Prioritize flat or nested shopping snapshots before transcript heuristics."""

    name = "mock"

    def __init__(self, model: str = "mock-vlm-v1") -> None:
        self.model = model

    def extract_product(self, request: VLMExtractRequest) -> VLMExtractResponse:
        """Return deterministic Step 1 product fields and visual_summary without explanation."""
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
            raw_title = (
                re.split(r"\b(?:giá|gia|chỉ|chi)\b|\d+\s*[kK₫]", request.transcript, maxsplit=1)[0]
                .strip(" .,!?\n")
            )
            first_sentence = re.split(r"[.!?]", raw_title, maxsplit=1)[0].strip(" .,!?\n")
            if len(first_sentence) > 80:
                clipped = first_sentence[:80].rsplit(" ", 1)[0].strip(" .,!?\n")
                first_sentence = clipped or first_sentence[:80].strip(" .,!?\n")
            title = first_sentence or None
        if price is None:
            match = re.search(r"\d[\d.,]*\s*(?:k|nghìn|ngàn|đồng|₫|vnd)\b", request.transcript, re.IGNORECASE)
            price = match[0] if match else None
        promo = re.search(
            r"(?:miễn phí|giảm giá|mua một tặng một|ưu đãi|freeship)[^.!?]*",
            request.transcript,
            re.IGNORECASE,
        )
        promo_text = promo[0] if promo else None
        product_confidence = 0.95 if snapshot_title else (0.6 if title else 0.0)
        best_frame_index = _select_best_frame(request)

        summary_parts: list[str] = []
        if title:
            summary_parts.append(f"Host presents '{title}' in keyframes")
        else:
            summary_parts.append("Host presents livestream segment in keyframes")
        if price:
            summary_parts.append(f"price overlay {price}")
        if promo_text:
            summary_parts.append(f"promo callout '{promo_text}'")
        visual_summary = (
            f"Keyframes [{request.keyframes[0].frame_index}..{request.keyframes[-1].frame_index}] "
            f"(best_frame={best_frame_index}): " + ", ".join(summary_parts) + "."
        )

        return VLMExtractResponse(
            provider=self.name,
            model=self.model,
            latency_ms=0,
            product_name=title,
            price_text=price,
            promo_text=promo_text,
            product_confidence=product_confidence,
            best_frame_index=best_frame_index,
            visual_summary=visual_summary,
            explanation=None,
        )
