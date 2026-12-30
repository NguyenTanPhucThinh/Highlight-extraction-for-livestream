import type { ChannelLiveStatus, SeedStatus, SessionStatus } from '../api/types';

export function timestamp(seconds: number) {
  const tenths = Math.round(Math.max(seconds, 0) * 10);
  const pieces = [Math.floor(tenths / 36000), Math.floor(tenths / 600) % 60, Math.floor(tenths / 10) % 60];
  return pieces.map(piece => String(piece).padStart(2, '0')).join(':') + `.${tenths % 10}`;
}

export const dateLabel = (value: string) =>
  new Intl.DateTimeFormat(undefined, {
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  }).format(new Date(value));

export const byteLabel = (value: number) =>
  value >= 1024 * 1024 * 1024
    ? `${(value / (1024 * 1024 * 1024)).toFixed(2)} GB`
    : value >= 1024 * 1024
      ? `${(value / (1024 * 1024)).toFixed(1)} MB`
      : `${Math.max(1, Math.round(value / 1024))} KB`;

export function clockTime(seconds: number): string {
  const total = Number.isFinite(seconds) ? Math.max(0, Math.floor(seconds)) : 0;
  const hrs = Math.floor(total / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;
  if (hrs > 0) {
    return `${hrs}:${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
  }
  return `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
}

export function timeRange(startSec: number, endSec: number): string {
  return `${clockTime(startSec)} - ${clockTime(endSec)}`;
}

export function durationLabel(seconds: number | null): string {
  if (seconds === null || !Number.isFinite(seconds)) return 'In progress';
  const total = Math.max(0, Math.round(seconds));
  const hrs = Math.floor(total / 3600);
  const mins = Math.floor((total % 3600) / 60);
  const secs = total % 60;
  if (hrs > 0) return mins > 0 ? `${hrs}h ${mins}m` : `${hrs}h`;
  if (mins > 0) return secs > 0 ? `${mins}m ${secs}s` : `${mins}m`;
  return `${secs}s`;
}

export function expiryCountdown(expiresAt: string | null): string {
  if (!expiresAt) return 'Pending';
  const targetMs = Date.parse(expiresAt);
  if (Number.isNaN(targetMs)) return 'Expired';
  const diffMs = targetMs - Date.now();
  if (diffMs <= 0) return 'Expired';
  const totalMinutes = Math.floor(diffMs / 60_000);
  if (totalMinutes < 1) return 'Expires in <1m';
  const hours = Math.floor(totalMinutes / 60);
  const mins = totalMinutes % 60;
  if (hours > 0) return `Expires in ${hours}h ${mins}m`;
  return `Expires in ${mins}m`;
}

function titleCaseWords(raw: string): string {
  return raw
    .trim()
    .replaceAll('_', ' ')
    .replaceAll('-', ' ')
    .split(/\s+/)
    .filter(Boolean)
    .map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase())
    .join(' ');
}

const SKIP_REASON_LABELS: Record<string, string> = {
  concurrency_cap: 'Concurrency cap',
  concurrency_limit_reached: 'Concurrency cap',
  max_concurrent_recordings: 'Concurrency cap',
  offline: 'Offline',
  disabled: 'Disabled',
  cooldown: 'Cooling down after error',
  error_cooldown: 'Cooling down after error',
  backoff: 'Cooling down after error',
  connection_error: 'Connection error',
  poll_error: 'Connection error',
  error: 'Connection error',
};

export function formatSkipReason(
  skipReason: string | null,
  liveStatus?: ChannelLiveStatus,
  enabled?: boolean,
): string | null {
  if (skipReason && skipReason.trim()) {
    const normalized = skipReason.trim().toLowerCase();
    return SKIP_REASON_LABELS[normalized] ?? titleCaseWords(skipReason);
  }
  if (enabled === false) return 'Disabled';
  if (liveStatus === 'ERROR') return 'Connection error';
  if (liveStatus === 'OFFLINE') return 'Offline';
  return null;
}

const SESSION_STATUS_LABELS: Record<SessionStatus, string> = {
  RECORDING: 'Recording Live',
  STREAMING: 'Processing Stream',
  FINALIZING: 'Finalizing Shorts',
  READY: 'Ready',
  PARTIAL: 'Partially Ready',
  FAILED: 'Failed',
};

export function formatSessionStatus(status: SessionStatus): string {
  return SESSION_STATUS_LABELS[status] ?? titleCaseWords(status);
}

const HIGHLIGHT_TYPE_LABELS: Record<string, string> = {
  flash_deal: 'Flash Deal',
  price_drop: 'Price Drop',
  demo_proof: 'Demo Proof',
  bundle_offer: 'Bundle Offer',
  scarcity_urgency: 'Scarcity / Urgency',
  viewer_qa: 'Viewer Q&A',
  host_peak: 'Host Peak',
};

export function formatHighlightType(type: string): string {
  const normalized = type.trim().toLowerCase();
  return HIGHLIGHT_TYPE_LABELS[normalized] ?? titleCaseWords(type);
}

export function formatSeedStatus(status: SeedStatus, coveredByRank?: number | null): string {
  switch (status) {
    case 'EXPANDED':
      return 'Expanded into highlight';
    case 'SKIPPED_COVERED':
      return coveredByRank != null
        ? `Skipped - covered by Highlight #${coveredByRank}`
        : 'Skipped - covered by another highlight';
    case 'DROPPED_SHORT':
      return 'Skipped - too short';
    case 'PENDING':
      return 'Waiting for expansion';
  }
}
