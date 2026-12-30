import { useCallback, useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { ClipReviewPayload, SessionDetail, SessionProgressResponse } from '../../shared/api/types';
import type {
  ClipCutSseEvent,
  ClipEnrichedSseEvent,
  ClipReviewedSseEvent,
} from '../sessions/useSessionStream';

export function useSessionDetail(
  sessionId: string,
  revision: number,
  clipEnrichedEvents: ClipEnrichedSseEvent[],
  clipCutEvents: ClipCutSseEvent[],
  clipReviewedEvents: ClipReviewedSseEvent[] = [],
) {
  const [session, setSession] = useState<SessionDetail>();
  const [progress, setProgress] = useState<SessionProgressResponse | null>(null);
  const [error, setError] = useState('');
  const [retry, setRetry] = useState(0);
  const controllerRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);
  const queuedRef = useRef(false);

  const load = useCallback(async () => {
    if (inFlightRef.current) {
      queuedRef.current = true;
      return;
    }
    const controller = controllerRef.current;
    if (!controller || controller.signal.aborted) return;
    inFlightRef.current = true;
    try {
      do {
        queuedRef.current = false;
        try {
          const [detailResult, progressResult] = await Promise.all([
            api.session(sessionId, controller.signal),
            api.getSessionProgress(sessionId, controller.signal).catch(() => null),
          ]);
          if (!controller.signal.aborted) {
            setSession(detailResult);
            setProgress(progressResult);
            setError('');
          }
        } catch (reason) {
          if (!controller.signal.aborted) setError(errorMessage(reason));
        }
      } while (queuedRef.current && !controller.signal.aborted);
    } finally {
      inFlightRef.current = false;
    }
  }, [sessionId]);

  useEffect(() => {
    const controller = new AbortController();
    controllerRef.current = controller;
    inFlightRef.current = false;
    queuedRef.current = false;
    return () => {
      controller.abort();
      controllerRef.current = null;
      inFlightRef.current = false;
      queuedRef.current = false;
    };
  }, [sessionId]);

  useEffect(() => {
    void load();
  }, [revision, retry, load]);

  useEffect(() => {
    const matchingCut = clipCutEvents.filter(item => item.session_id === sessionId);
    const matchingEnriched = clipEnrichedEvents.filter(item => item.session_id === sessionId);
    const matchingReviewed = clipReviewedEvents.filter(item => item.session_id === sessionId);
    if (!matchingCut.length && !matchingEnriched.length && !matchingReviewed.length) return;

    setSession(current => {
      if (!current) return current;
      const highlights = current.highlights.map(highlight => {
        let nextClip = highlight.clip;
        const cut = matchingCut.find(item => item.highlight_id === highlight.highlight_id);
        if (cut && !nextClip) {
          nextClip = {
            clip_id: cut.clip_id,
            cut_status: cut.cut_status ?? 'READY',
            cut_error: null,
            cut_mode: 'stream_copy',
            actual_start_sec: highlight.start_sec,
            actual_end_sec: highlight.end_sec,
            duration_sec: highlight.end_sec - highlight.start_sec,
            file_size_bytes: null,
            cut_latency_ms: null,
            stream_url: cut.stream_url ?? `/api/v1/clips/${cut.clip_id}/stream`,
            download_url: cut.download_url ?? `/api/v1/clips/${cut.clip_id}/download`,
            vlm_status: cut.vlm_status ?? 'PENDING',
            vlm_model: null,
            vlm_latency_ms: null,
            vlm_error: null,
            review_status: 'UNREVIEWED',
            review_note: null,
            reviewed_at: null,
            product: null,
            explanation: null,
            confidence_breakdown: null,
          };
        }
        const enriched = matchingEnriched.find(
          item => item.highlight_id === highlight.highlight_id || (nextClip && item.clip_id === nextClip.clip_id),
        );
        if (enriched && nextClip) {
          nextClip = {
            ...nextClip,
            vlm_status: enriched.vlm_status,
            vlm_error: enriched.vlm_status === 'READY' ? null : nextClip.vlm_error,
            product:
              enriched.vlm_status === 'READY'
                ? {
                    product_name: enriched.product_name ?? nextClip.product?.product_name ?? null,
                    price_text: enriched.price_text ?? nextClip.product?.price_text ?? null,
                    promo_text: enriched.promo_text ?? nextClip.product?.promo_text ?? null,
                    product_confidence: nextClip.product?.product_confidence ?? null,
                    best_frame_index: nextClip.product?.best_frame_index ?? null,
                    image_url: enriched.image_url ?? `/api/v1/clips/${nextClip.clip_id}/product-image`,
                  }
                : null,
          };
        }
        const reviewed = matchingReviewed.find(item => nextClip && item.clip_id === nextClip.clip_id);
        if (reviewed && nextClip) {
          nextClip = {
            ...nextClip,
            review_status: reviewed.review_status,
            review_note: reviewed.review_note !== undefined ? reviewed.review_note : nextClip.review_note,
            reviewed_at: reviewed.reviewed_at !== undefined ? reviewed.reviewed_at : nextClip.reviewed_at,
          };
        }
        return nextClip === highlight.clip ? highlight : { ...highlight, clip: nextClip };
      });
      return { ...current, highlights };
    });
  }, [sessionId, clipCutEvents, clipEnrichedEvents, clipReviewedEvents]);

  const updateClipReview = useCallback(async (clipId: string, payload: ClipReviewPayload) => {
    const result = await api.reviewClip(clipId, payload);
    setSession(current => {
      if (!current) return current;
      return {
        ...current,
        highlights: current.highlights.map(highlight => {
          if (highlight.clip?.clip_id !== clipId) return highlight;
          return {
            ...highlight,
            clip: {
              ...highlight.clip,
              review_status: result.review_status,
              review_note: result.review_note,
              reviewed_at: result.reviewed_at,
            },
          };
        }),
      };
    });
    return result;
  }, []);

  const retryClipVlm = useCallback(async (clipId: string) => {
    const result = await api.retryClipVlm(clipId);
    setSession(current => {
      if (!current) return current;
      return {
        ...current,
        highlights: current.highlights.map(highlight => {
          if (highlight.clip?.clip_id !== clipId) return highlight;
          return {
            ...highlight,
            clip: {
              ...highlight.clip,
              vlm_status: result.vlm_status,
              vlm_error: null,
            },
          };
        }),
      };
    });
    setProgress(current => {
      if (!current) return current;
      return {
        ...current,
        retryable_items: current.retryable_items.filter(
          item => !(item.target_type === 'clip_vlm' && item.target_id === clipId),
        ),
      };
    });
    return result;
  }, []);

  return {
    session,
    progress,
    error,
    reload: useCallback(() => setRetry(value => value + 1), []),
    updateClipReview,
    retryClipVlm,
  };
}
