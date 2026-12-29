import type {
  ChannelLiveStatus,
  ClipCutStatus,
  ClipVlmStatus,
  ExpansionMode,
  SeedStatus,
  SessionStatus,
} from '../api/types';
import { cn } from '../lib/utils';

type BadgeStatus =
  | ChannelLiveStatus
  | SessionStatus
  | SeedStatus
  | ClipCutStatus
  | ClipVlmStatus
  | ExpansionMode
  | 'ok'
  | 'error';

export function Badge({ status, label }: { status: BadgeStatus; label?: string }) {
  const palette =
    status === 'READY' || status === 'ok' || status === 'EXPANDED'
      ? 'bg-green-50 text-green-800'
      : status === 'FAILED' || status === 'error' || status === 'ERROR' || status === 'LIVE' || status === 'RECORDING'
        ? 'bg-red-50 text-red-800'
        : status === 'learned'
          ? 'bg-blue-50 text-blue-800'
          : status === 'OFFLINE' || status === 'fixed' || status === 'SKIPPED_COVERED' || status === 'DROPPED_SHORT'
            ? 'bg-slate-100 text-slate-700'
            : 'bg-amber-50 text-amber-800';
  const text = label ?? status.toLowerCase().replaceAll('_', ' ');
  return (
    <span className={cn('inline-flex items-center gap-1.5 rounded-full px-2 py-1 text-xs font-semibold capitalize', palette)}>
      <span className="size-1.5 rounded-full bg-current" />
      {text}
    </span>
  );
}
