"""Deterministic product enrichment and grounded explanation from observed clip context."""

import re
from collections.abc import Iterator
from typing import Any

from serving.common.stt import (
    HighlightEvidenceItem,
    HighlightExplanation,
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


def _clamp_ts(ts: float, win_start: float, win_end: float) -> float:
    return min(win_end, max(win_start, ts))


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
        """Return a deterministic, grounded product + explanation response."""
        title = None
        price = None
        pinned_at_sec: float | None = None
        for snapshot in request.shopping_snapshots:
            for value in _objects(snapshot):
                candidate = value.get("title") or value.get("product_name") or value.get("productName")
                if title is None and isinstance(candidate, str) and candidate.strip():
                    title = candidate.strip()
                candidate_price = value.get("price_text") or value.get("priceText")
                if price is None and isinstance(candidate_price, str) and candidate_price.strip():
                    price = candidate_price.strip()
                candidate_pin = value.get("pinned_at_sec")
                if (
                    pinned_at_sec is None
                    and isinstance(candidate_pin, (int, float))
                    and not isinstance(candidate_pin, bool)
                ):
                    pinned_at_sec = float(candidate_pin)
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

        win_start = float(request.clip_start_sec if request.clip_start_sec is not None else request.start_sec)
        win_end = float(request.clip_end_sec if request.clip_end_sec is not None else request.end_sec)
        if win_end < win_start:
            win_start, win_end = float(request.start_sec), float(request.end_sec)

        evidence: list[HighlightEvidenceItem] = []
        uncertainties: list[str] = []

        segments = [
            seg
            for seg in (request.transcript_segments or [])
            if isinstance(seg, dict) and str(seg.get("text") or "").strip()
        ]
        if segments:
            first_seg = segments[0]
            seg_ts = first_seg.get("start_sec", win_start)
            raw_seg_ts = (
                float(seg_ts)
                if isinstance(seg_ts, (int, float)) and not isinstance(seg_ts, bool)
                else win_start
            )
            ts = _clamp_ts(raw_seg_ts, win_start, win_end)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="transcript",
                    timestamp_sec=ts,
                    quote=str(first_seg["text"]).strip()[:160],
                    label="speech_excerpt",
                )
            )
        elif request.transcript.strip():
            evidence.append(
                HighlightEvidenceItem(
                    source_type="transcript",
                    timestamp_sec=win_start,
                    quote=request.transcript.strip()[:160],
                    label="speech_excerpt",
                )
            )
        else:
            uncertainties.append("Transcript is empty for this clip window.")

        if request.shopping_snapshots and (title or price):
            snap_ts = _clamp_ts(pinned_at_sec if pinned_at_sec is not None else win_start, win_start, win_end)
            snap_quote = " - ".join(part for part in (title, price) if part)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="shopping",
                    timestamp_sec=snap_ts,
                    quote=snap_quote,
                    label="pinned_product",
                )
            )
        else:
            uncertainties.append("No pinned shopping snapshot available for this clip window.")

        stats = request.interaction_stats
        if isinstance(stats, dict) and stats:
            raw_peak = stats.get("peak_timestamp_sec", win_start)
            peak_val = (
                float(raw_peak)
                if isinstance(raw_peak, (int, float)) and not isinstance(raw_peak, bool)
                else win_start
            )
            peak_ts = _clamp_ts(peak_val, win_start, win_end)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="interaction",
                    timestamp_sec=peak_ts,
                    quote=(
                        f"comments={int(stats.get('comments_count') or 0)}, "
                        f"sales_keywords={int(stats.get('sales_keywords_count') or 0)}, "
                        f"peak_viewers={int(stats.get('peak_viewer_count') or 0)}"
                    ),
                    label="engagement_peak",
                )
            )
        else:
            uncertainties.append("5-second interaction statistics are unavailable.")

        ctx = request.boundary_context
        if not isinstance(ctx, dict) or not ctx:
            uncertainties.append("Seed and expansion boundary metadata are unavailable.")

        if not evidence:
            kf_ts = _clamp_ts(float(best_frame_index) * 5.0, win_start, win_end)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="keyframe",
                    timestamp_sec=kf_ts,
                    quote=f"Selected keyframe index {best_frame_index} in window [{win_start:.1f}s, {win_end:.1f}s]",
                    label="best_frame",
                )
            )

        lower_text = f"{request.transcript} {promo_text or ''}".lower()
        flash_tokens = ("flash", "deal", "freeship", "miễn phí", "ưu đãi", "giam soc", "giảm sốc")
        if any(tok in lower_text for tok in flash_tokens):
            highlight_type = "flash_deal"
        elif price or any(tok in lower_text for tok in ("giảm", "giam", "chỉ còn", "chi con")):
            highlight_type = "price_drop"
        elif isinstance(stats, dict) and int(stats.get("comments_count") or 0) > 0:
            highlight_type = "viewer_qna"
        else:
            highlight_type = "host_peak"

        if title and price:
            summary = f"Observed {title} offered at {price} during {win_start:.1f}s-{win_end:.1f}s."
        elif title:
            summary = f"Observed pitch for {title} during {win_start:.1f}s-{win_end:.1f}s."
        else:
            summary = (
                f"Observed livestream highlight window {win_start:.1f}s-{win_end:.1f}s "
                f"around keyframe {best_frame_index}."
            )

        reason_parts: list[str] = []
        if isinstance(stats, dict) and stats:
            reason_parts.append(
                f"{int(stats.get('comments_count') or 0)} comments and "
                f"{int(stats.get('sales_keywords_count') or 0)} sales keywords recorded"
            )
        if promo_text:
            reason_parts.append(f"promo signal '{promo_text}'")
        elif price:
            reason_parts.append(f"price signal '{price}'")
        if isinstance(ctx, dict) and ctx.get("expansion_mode"):
            reason_parts.append(f"{ctx['expansion_mode']} boundary expansion around seed_sec={ctx.get('seed_sec')}")
        special_reason = (
            "Highlight supported by " + "; ".join(reason_parts) + "."
            if reason_parts
            else (
                f"Selected keyframe {best_frame_index} within [{win_start:.1f}s, {win_end:.1f}s] "
                "with limited auxiliary signals."
            )
        )

        boundary_start = None
        boundary_end = None
        if isinstance(ctx, dict) and ctx:
            mode = ctx.get("expansion_mode", "unknown")
            seed_sec = ctx.get("seed_sec")
            boundary_start = f"Clip starts at {win_start:.1f}s via {mode} expansion from seed at {seed_sec}s."
            boundary_end = f"Clip ends at {win_end:.1f}s via {mode} expansion from seed at {seed_sec}s."

        expl_conf = product_confidence
        ctx_conf = ctx.get("confidence") if isinstance(ctx, dict) else None
        if isinstance(ctx_conf, (int, float)) and not isinstance(ctx_conf, bool):
            expl_conf = max(0.0, min(1.0, float(ctx_conf)))

        explanation = HighlightExplanation(
            highlight_type=highlight_type,
            summary=summary,
            special_reason=special_reason,
            call_to_action=promo_text,
            evidence=evidence,
            boundary_reason_start=boundary_start,
            boundary_reason_end=boundary_end,
            uncertainties=uncertainties,
            confidence=expl_conf,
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
            explanation=explanation,
        )
