import type {
  DlqPreviewItem,
  OperatorLogItem,
  OperatorRetryRequest,
  TraceSpanItem,
} from '../../shared/api/types';

export function resolveSpanRetryTarget(span: TraceSpanItem): OperatorRetryRequest | null {
  if (span.status !== 'FAILED' && span.status !== 'RETRYING') {
    return null;
  }
  if (span.stage === 'vlm_enrich') {
    return {
      target_type: 'clip_vlm',
      target_id: span.entity_id,
      session_id: span.session_id,
    };
  }
  if (span.stage === 'clip_cut') {
    const highlightId = span.metadata_json.highlight_id;
    return {
      target_type: 'clip_cut',
      target_id: typeof highlightId === 'string' && highlightId ? highlightId : span.entity_id,
      session_id: span.session_id,
    };
  }
  if (span.stage === 'collect_segment' || span.stage === 'stt_api' || span.stage === 'feature_encode') {
    const segmentId = span.metadata_json.segment_id;
    return {
      target_type: 'segment_stage',
      target_id: typeof segmentId === 'string' && segmentId ? segmentId : span.entity_id,
      session_id: span.session_id,
    };
  }
  return {
    target_type: 'dlq_item',
    target_id: String(span.trace_id),
    session_id: span.session_id,
  };
}

export function resolveLogRetryTarget(item: OperatorLogItem): OperatorRetryRequest | null {
  if (item.status !== 'FAILED' && item.level !== 'error') {
    return null;
  }
  if (item.stage === 'vlm_enrich' && item.entity_id) {
    return {
      target_type: 'clip_vlm',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  if (item.stage === 'clip_cut') {
    if (item.entity_type === 'highlight' && item.entity_id) {
      return {
        target_type: 'clip_cut',
        target_id: item.entity_id,
        session_id: item.session_id ?? undefined,
      };
    }
    if (item.id.startsWith('trace-') && item.entity_type !== 'seed') {
      const traceId = item.id.slice('trace-'.length);
      if (/^\d+$/.test(traceId)) {
        return {
          target_type: 'dlq_item',
          target_id: traceId,
          session_id: item.session_id ?? undefined,
        };
      }
    }
    return null;
  }
  if (
    (item.stage === 'collect_segment' || item.stage === 'stt_api' || item.stage === 'feature_encode') &&
    item.entity_id
  ) {
    return {
      target_type: 'segment_stage',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  if (item.id.startsWith('trace-')) {
    const traceId = item.id.slice('trace-'.length);
    if (/^\d+$/.test(traceId)) {
      return {
        target_type: 'dlq_item',
        target_id: traceId,
        session_id: item.session_id ?? undefined,
      };
    }
  }
  return null;
}

export function resolveDlqRetryTarget(item: DlqPreviewItem): OperatorRetryRequest | null {
  if (item.source_stage === 'vlm_enrich' && item.entity_id) {
    return {
      target_type: 'clip_vlm',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  if (item.source_stage === 'clip_cut' && item.entity_id) {
    return {
      target_type: 'clip_cut',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  if (
    (item.source_stage === 'collect_segment' ||
      item.source_stage === 'stt_api' ||
      item.source_stage === 'feature_encode') &&
    item.entity_id
  ) {
    return {
      target_type: 'segment_stage',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  if (item.entity_id && /^\d+$/.test(item.entity_id)) {
    return {
      target_type: 'dlq_item',
      target_id: item.entity_id,
      session_id: item.session_id ?? undefined,
    };
  }
  return null;
}

export function formatSafeValue(value: unknown): string {
  if (value === null || value === undefined) return 'none';
  if (typeof value === 'string') return value || 'empty';
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (Array.isArray(value)) return value.map(item => formatSafeValue(item)).join(', ') || 'none';
  try {
    return JSON.stringify(value);
  } catch {
    return 'unserializable';
  }
}

export function formatMs(value: number | null | undefined): string {
  if (value === null || value === undefined || !Number.isFinite(value)) return 'unavailable';
  return `${Math.round(value).toLocaleString()} ms`;
}
