"""Isolated Step 2 text-only explanation LLM providers and factory."""

from __future__ import annotations

from time import perf_counter
from typing import Any
from urllib.parse import quote

import httpx

from serving.common.config import Settings, get_settings
from serving.common.stt import (
    HighlightEvidenceItem,
    HighlightExplanation,
    HighlightExplanationProvider,
    HighlightExplanationRequest,
    HighlightExplanationResponse,
)

from ..contracts import (
    HTTPVLMProvider,
    VLMError,
    _clip_window_bounds,
    explanation_prompt,
    structured_explanation_response,
)

__all__ = [
    "GeminiExplanationLLMProvider",
    "MockExplanationLLMProvider",
    "OpenAICompatibleExplanationLLMProvider",
    "create_explanation_provider",
]


def _clamp_ts(ts: float, win_start: float, win_end: float) -> float:
    return min(win_end, max(win_start, ts))


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        return int(value)
    return default


def _extract_pinned_sec(snapshots: list[dict[str, object]]) -> float | None:
    for snap in snapshots:
        raw = snap.get("pinned_at_sec")
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            return float(raw)
    return None


class MockExplanationLLMProvider:
    """Deterministic Vietnamese highlight explanation generator grounded in clip context."""

    name = "mock"

    def __init__(self, model: str = "mock-explanation-v1") -> None:
        self.model = model

    def explain(self, request: HighlightExplanationRequest) -> HighlightExplanationResponse:
        """Build a deterministic Vietnamese HighlightExplanation from Step 1 and clip context."""
        win_start, win_end = _clip_window_bounds(request)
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
            evidence.append(
                HighlightEvidenceItem(
                    source_type="transcript",
                    timestamp_sec=_clamp_ts(raw_seg_ts, win_start, win_end),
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
            uncertainties.append("Chưa có phụ đề lời nói trong khung thời gian clip.")

        if request.visual_summary and request.visual_summary.strip():
            kf_ts = _clamp_ts(float(request.best_frame_index) * 5.0, win_start, win_end)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="keyframe",
                    timestamp_sec=kf_ts,
                    quote=request.visual_summary.strip()[:160],
                    label="visual_summary",
                )
            )
        else:
            uncertainties.append("Thiếu mô tả hình ảnh (visual_summary) từ bước trích xuất VLM.")

        if request.shopping_snapshots and (request.product_name or request.price_text):
            pinned_sec = _extract_pinned_sec(request.shopping_snapshots)
            snap_ts = _clamp_ts(pinned_sec if pinned_sec is not None else win_start, win_start, win_end)
            snap_quote = " - ".join(part for part in (request.product_name, request.price_text) if part)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="shopping",
                    timestamp_sec=snap_ts,
                    quote=snap_quote,
                    label="pinned_product",
                )
            )
        else:
            uncertainties.append("Không có dữ liệu sản phẩm ghim giỏ hàng trong khung thời gian clip.")

        stats = request.interaction_stats
        if isinstance(stats, dict) and stats:
            raw_peak = stats.get("peak_timestamp_sec", win_start)
            peak_val = (
                float(raw_peak)
                if isinstance(raw_peak, (int, float)) and not isinstance(raw_peak, bool)
                else win_start
            )
            evidence.append(
                HighlightEvidenceItem(
                    source_type="interaction",
                    timestamp_sec=_clamp_ts(peak_val, win_start, win_end),
                    quote=(
                        f"binh_luan={_as_int(stats.get('comments_count'))}, "
                        f"tu_khoa_mua={_as_int(stats.get('sales_keywords_count'))}, "
                        f"nguoi_xem_cao_nhat={_as_int(stats.get('peak_viewer_count'))}"
                    ),
                    label="engagement_peak",
                )
            )
        else:
            uncertainties.append("Thiếu thống kê tương tác 5 giây cho đoạn highlight.")

        ctx = request.boundary_context
        if not isinstance(ctx, dict) or not ctx:
            uncertainties.append("Thiếu thông tin seed và ranh giới mở rộng của highlight.")

        if not evidence:
            kf_ts = _clamp_ts(float(request.best_frame_index) * 5.0, win_start, win_end)
            evidence.append(
                HighlightEvidenceItem(
                    source_type="keyframe",
                    timestamp_sec=kf_ts,
                    quote=(
                        f"Khung hình đại diện {request.best_frame_index} "
                        f"trong đoạn [{win_start:.1f}s, {win_end:.1f}s]"
                    ),
                    label="best_frame",
                )
            )

        lower_text = f"{request.transcript} {request.promo_text or ''} {request.visual_summary or ''}".lower()
        flash_tokens = ("flash", "deal", "freeship", "miễn phí", "ưu đãi", "giam soc", "giảm sốc")
        if any(tok in lower_text for tok in flash_tokens):
            highlight_type = "flash_deal"
        elif request.price_text or any(tok in lower_text for tok in ("giảm", "giam", "chỉ còn", "chi con")):
            highlight_type = "price_drop"
        elif isinstance(stats, dict) and _as_int(stats.get("comments_count")) > 0:
            highlight_type = "viewer_qna"
        else:
            highlight_type = "host_peak"

        product_label = request.product_name or "sản phẩm"
        if request.product_name and request.price_text:
            summary = (
                f"Phân đoạn nổi bật giới thiệu {request.product_name} với mức giá {request.price_text} "
                f"trong khung {win_start:.1f}s-{win_end:.1f}s."
            )
        elif request.product_name:
            summary = (
                f"Phân đoạn nổi bật tập trung giới thiệu {request.product_name} "
                f"trong khung {win_start:.1f}s-{win_end:.1f}s."
            )
        else:
            summary = (
                f"Phân đoạn cao trào livestream từ {win_start:.1f}s đến {win_end:.1f}s "
                f"xoay quanh khung hình {request.best_frame_index}."
            )
        if request.visual_summary and request.visual_summary.strip():
            summary = f"{summary} Hình ảnh ghi nhận: {request.visual_summary.strip()}"

        reasons: list[str] = []
        if isinstance(stats, dict) and stats:
            reasons.append(
                f"ghi nhận {_as_int(stats.get('comments_count'))} bình luận và "
                f"{_as_int(stats.get('sales_keywords_count'))} từ khóa chốt đơn"
            )
        if request.promo_text:
            reasons.append(f"có ưu đãi '{request.promo_text}'")
        elif request.price_text:
            reasons.append(f"nhấn mạnh giá bán {request.price_text}")
        if request.visual_summary and request.visual_summary.strip():
            reasons.append("hình ảnh thể hiện rõ sản phẩm và thao tác của host")
        if isinstance(ctx, dict) and ctx.get("expansion_mode"):
            reasons.append(f"mở rộng biên theo chế độ {ctx['expansion_mode']} quanh seed_sec={ctx.get('seed_sec')}")

        special_reason = (
            f"Đoạn clip đáng chú ý vì giới thiệu {product_label}: " + "; ".join(reasons) + "."
            if reasons
            else (
                f"Đoạn clip chọn lọc quanh khung hình {request.best_frame_index} "
                f"[{win_start:.1f}s, {win_end:.1f}s] dù dữ liệu phụ trợ còn hạn chế."
            )
        )

        call_to_action = request.promo_text
        if call_to_action is None and (request.product_name or request.price_text):
            call_to_action = "Xem chi tiết sản phẩm và chốt đơn ngay trong giỏ hàng."

        boundary_start = None
        boundary_end = None
        if isinstance(ctx, dict) and ctx:
            mode = ctx.get("expansion_mode", "unknown")
            seed_sec = ctx.get("seed_sec")
            boundary_start = f"Clip bắt đầu tại {win_start:.1f}s theo mở rộng {mode} từ điểm seed {seed_sec}s."
            boundary_end = f"Clip kết thúc tại {win_end:.1f}s theo mở rộng {mode} từ điểm seed {seed_sec}s."

        expl_conf = request.product_confidence
        ctx_conf = ctx.get("confidence") if isinstance(ctx, dict) else None
        if isinstance(ctx_conf, (int, float)) and not isinstance(ctx_conf, bool):
            expl_conf = max(0.0, min(1.0, float(ctx_conf)))

        explanation = HighlightExplanation(
            highlight_type=highlight_type,
            summary=summary,
            special_reason=special_reason,
            call_to_action=call_to_action,
            evidence=evidence,
            boundary_reason_start=boundary_start,
            boundary_reason_end=boundary_end,
            uncertainties=uncertainties,
            confidence=expl_conf,
        )
        return HighlightExplanationResponse(
            provider=self.name,
            model=self.model,
            latency_ms=0,
            explanation=explanation,
        )


class OpenAICompatibleExplanationLLMProvider(HTTPVLMProvider):
    """Text-only OpenAI-compatible chat-completions adapter for Step 2 Vietnamese explanations."""

    name = "openai_compatible"

    def explain(self, request: HighlightExplanationRequest) -> HighlightExplanationResponse:
        """Send text-only structured JSON prompt to /chat/completions and parse explanation."""
        started = perf_counter()
        data = self._post(
            f"{self._base_url}/chat/completions",
            {
                "model": self._model,
                "messages": [{"role": "user", "content": explanation_prompt(request)}],
                "temperature": 0,
                "response_format": {"type": "json_object"},
            },
            {"Authorization": f"Bearer {self._key}"},
        )
        try:
            text = data["choices"][0]["message"]["content"]
            if not isinstance(text, str):
                raise TypeError("expected text")
        except (KeyError, TypeError, IndexError):
            raise VLMError("Explanation LLM response is missing structured content") from None
        return structured_explanation_response(
            text,
            request,
            provider=self.name,
            model=self._model,
            started=started,
        )


class GeminiExplanationLLMProvider(HTTPVLMProvider):
    """Text-only Gemini generateContent adapter for Step 2 Vietnamese explanations."""

    name = "gemini"

    def explain(self, request: HighlightExplanationRequest) -> HighlightExplanationResponse:
        """Send text-only JSON prompt to Gemini generateContent without image attachments."""
        started = perf_counter()
        data = self._post(
            f"{self._base_url}/models/{quote(self._model, safe='')}:generateContent",
            {
                "contents": [{"role": "user", "parts": [{"text": explanation_prompt(request)}]}],
                "generationConfig": {"responseMimeType": "application/json", "temperature": 0},
            },
            {"x-goog-api-key": self._key},
        )
        try:
            text = "".join(part.get("text", "") for part in data["candidates"][0]["content"]["parts"])
        except (KeyError, TypeError, IndexError):
            raise VLMError("Gemini explanation response is missing structured content") from None
        return structured_explanation_response(
            text,
            request,
            provider=self.name,
            model=self._model,
            started=started,
        )


def create_explanation_provider(
    settings: Settings | None = None,
    *,
    http_client: httpx.Client | None = None,
) -> HighlightExplanationProvider | None:
    """Select Step 2 explanation provider or return None when disabled."""
    settings = settings or get_settings()
    if settings.explanation_llm_provider == "disabled":
        return None
    if settings.explanation_llm_provider == "mock":
        return MockExplanationLLMProvider()
    provider = (
        GeminiExplanationLLMProvider
        if settings.explanation_llm_provider == "gemini"
        else OpenAICompatibleExplanationLLMProvider
    )
    url = settings.explanation_llm_base_url
    if settings.explanation_llm_provider == "gemini" and not url:
        url = "https://generativelanguage.googleapis.com/v1beta"
    return provider(
        api_key=settings.explanation_llm_api_key,
        base_url=url,
        model=settings.explanation_llm_model,
        timeout_sec=settings.explanation_llm_timeout_sec,
        http_client=http_client,
    )
