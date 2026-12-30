import { useId } from 'react';
import { cn } from '../lib/utils';

export interface LiveCutMarkProps {
  size?: number;
  className?: string;
}

export interface LiveCutWordmarkProps {
  collapsed?: boolean;
  className?: string;
}

export function LiveCutMark({ size = 32, className }: LiveCutMarkProps) {
  const uid = useId().replace(/:/g, '');
  const gradId = `livecut-grad-${uid}`;
  const accentId = `livecut-accent-${uid}`;

  return (
    <svg
      xmlns="http://www.w3.org/2000/svg"
      viewBox="0 0 32 32"
      width={size}
      height={size}
      fill="none"
      aria-hidden="true"
      focusable="false"
      className={cn('shrink-0', className)}
    >
      <defs>
        <linearGradient id={gradId} x1="6" y1="26" x2="26" y2="6" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#2563EB" />
          <stop offset="50%" stopColor="#4F46E5" />
          <stop offset="100%" stopColor="#38BDF8" />
        </linearGradient>
        <linearGradient id={accentId} x1="15" y1="20" x2="27" y2="6" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#4F46E5" />
          <stop offset="100%" stopColor="#38BDF8" />
        </linearGradient>
      </defs>
      <rect x="1.5" y="1.5" width="29" height="29" rx="7.5" fill="#0f172a" stroke="#334155" strokeWidth="1.25" />
      <path d="M9 8.5L17.5 13.2L11.65 22L9 23.5V8.5Z" fill={`url(#${gradId})`} />
      <path d="M19.2 14.15L22.5 16L15.3 20L19.2 14.15Z" fill={`url(#${accentId})`} />
      <path
        d="M19.4 9.7A5.5 5.5 0 0 1 23 12.7"
        stroke="#38BDF8"
        strokeWidth="2.1"
        strokeLinecap="round"
      />
      <path
        d="M20.4 6.1A9.2 9.2 0 0 1 26.6 11.9"
        stroke={`url(#${accentId})`}
        strokeWidth="2.1"
        strokeLinecap="round"
      />
    </svg>
  );
}

export function LiveCutWordmark({ collapsed = false, className }: LiveCutWordmarkProps) {
  return (
    <span className={cn('inline-flex min-w-0 items-center gap-2.5', className)}>
      <LiveCutMark size={32} />
      {!collapsed && (
        <span className="flex min-w-0 flex-col leading-none">
          <span className="truncate text-sm font-bold tracking-tight text-white">LiveCut</span>
          <span className="truncate text-[10px] font-semibold tracking-[0.18em] text-sky-400 uppercase">STUDIO</span>
        </span>
      )}
    </span>
  );
}
