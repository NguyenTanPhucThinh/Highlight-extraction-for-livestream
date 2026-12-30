import type {
  ChannelLiveStatus,
  ChannelPriority,
  ClipCutStatus,
  ClipReviewStatus,
  ClipVlmStatus,
  ExpansionMode,
  ExportStatus,
  LineageStepStatus,
  OperatorHealthStatus,
  OperatorLogLevel,
  SeedStatus,
  SessionStatus,
  TraceStatus,
  UploadStatus,
} from '../api/types';
import { cn } from '../lib/utils';

export type ConfidenceTier = 'high_confidence' | 'medium_confidence' | 'low_confidence';

export type BadgeStatus =
  | ChannelLiveStatus
  | ChannelPriority
  | SessionStatus
  | SeedStatus
  | ClipCutStatus
  | ClipVlmStatus
  | ClipReviewStatus
  | UploadStatus
  | ExportStatus
  | ExpansionMode
  | ConfidenceTier
  | OperatorHealthStatus
  | TraceStatus
  | LineageStepStatus
  | OperatorLogLevel
  | 'ok'
  | 'error'
  | 'MISSING';

function paletteFor(status: BadgeStatus): string {
  switch (status) {
    case 'APPROVED':
    case 'high_confidence':
      return 'bg-confidence-high-bg text-confidence-high';
    case 'medium_confidence':
    case 'RETRYING':
    case 'degraded':
    case 'warn':
      return 'bg-confidence-medium-bg text-confidence-medium';
    case 'REJECTED':
    case 'low_confidence':
      return 'bg-confidence-low-bg text-confidence-low';
    case 'UNREVIEWED':
    case 'idle':
    case 'SKIPPED':
      return 'bg-review-unreviewed-bg text-review-unreviewed';
    case 'READY':
    case 'ok':
    case 'EXPANDED':
    case 'COMPLETED':
    case 'SUCCEEDED':
      return 'bg-green-50 text-green-800';
    case 'FAILED':
    case 'error':
    case 'ERROR':
    case 'LIVE':
    case 'RECORDING':
    case 'ABORTED':
      return 'bg-red-50 text-red-800';
    case 'learned':
    case 'UPLOADING':
    case 'BUILDING':
    case 'RUNNING':
    case 'info':
      return 'bg-blue-50 text-blue-800';
    case 'high':
      return 'bg-amber-50 text-amber-900';
    case 'normal':
      return 'bg-slate-100 text-slate-700';
    case 'low':
    case 'OFFLINE':
    case 'fixed':
    case 'SKIPPED_COVERED':
    case 'DROPPED_SHORT':
    case 'EXPIRED':
    case 'QUEUED':
    case 'MISSING':
      return 'bg-slate-100 text-slate-700';
    default:
      return 'bg-amber-50 text-amber-800';
  }
}

function defaultLabel(status: BadgeStatus): string {
  if (status === 'high_confidence') return 'High';
  if (status === 'medium_confidence') return 'Medium';
  if (status === 'low_confidence') return 'Low';
  return status.toLowerCase().replaceAll('_', ' ');
}

export function Badge({
  status,
  label,
  className,
}: {
  status: BadgeStatus;
  label?: string;
  className?: string;
}) {
  const text = label ?? defaultLabel(status);
  return (
    <span
      className={cn(
        'inline-flex items-center gap-1.5 whitespace-nowrap rounded-full px-2 py-1 text-xs font-semibold capitalize',
        paletteFor(status),
        className,
      )}
    >
      <span className="size-1.5 shrink-0 rounded-full bg-current" />
      {text}
    </span>
  );
}
