import { useCallback, useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { SessionDetail } from '../../shared/api/types';
import type { ClipCutSseEvent, ClipEnrichedSseEvent } from '../sessions/useSessionStream';

export function useSessionDetail(
  sessionId: string,
  revision: number,
  clipEnrichedEvents: ClipEnrichedSseEvent[],
  clipCutEvents: ClipCutSseEvent[],
) {
  const [session, setSession] = useState<SessionDetail>();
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
          const result = await api.session(sessionId, controller.signal);
          if (!controller.signal.aborted) {
            setSession(result);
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
    if (!matchingCut.length && !matchingEnriched.length) return;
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
          };
        }
        const enriched = matchingEnriched.find(
          item => item.highlight_id === highlight.highlight_id || (nextClip && item.clip_id === nextClip.clip_id),
        );
        if (enriched && nextClip) {
          nextClip = {
            ...nextClip,
            vlm_status: enriched.vlm_status,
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
        return nextClip === highlight.clip ? highlight : { ...highlight, clip: nextClip };
      });
      return { ...current, highlights };
    });
  }, [sessionId, clipCutEvents, clipEnrichedEvents]);

  return { session, error, reload: useCallback(() => setRetry(value => value + 1), []) };
}
