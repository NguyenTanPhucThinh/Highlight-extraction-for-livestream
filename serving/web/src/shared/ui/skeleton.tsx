import type { ReactNode } from 'react';
import { cn } from '../lib/utils';
import { Card } from './card';

export function Skeleton({ className }: { className?: string }) {
  return <div aria-hidden="true" className={cn('animate-pulse rounded-md bg-slate-200/80', className)} />;
}

export function TableRowsSkeleton({
  rows = 4,
  columns = 4,
  asTableRows = false,
  label = 'Loading table rows...',
  testId = 'skeleton-table-rows',
  className,
}: {
  rows?: number;
  columns?: number;
  asTableRows?: boolean;
  label?: string;
  testId?: string;
  className?: string;
}) {
  if (asTableRows) {
    return (
      <>
        {Array.from({ length: rows }).map((_, rowIdx) => (
          <tr
            key={rowIdx}
            data-testid={rowIdx === 0 ? testId : undefined}
            className="border-b border-line last:border-b-0"
          >
            {Array.from({ length: columns }).map((__, colIdx) => (
              <td key={colIdx} className="px-3 py-3">
                {rowIdx === 0 && colIdx === 0 && (
                  <span role="status" aria-label={label} className="sr-only">
                    {label}
                  </span>
                )}
                <Skeleton className={colIdx === 0 ? 'h-4 w-40 max-w-full' : 'h-4 w-24 max-w-full'} />
              </td>
            ))}
          </tr>
        ))}
      </>
    );
  }

  return (
    <Card role="status" aria-label={label} data-testid={testId} className={cn('space-y-3', className)}>
      <span className="sr-only">{label}</span>
      <div className="flex items-center justify-between gap-3 border-b border-line pb-2.5">
        <Skeleton className="h-4 w-36" />
        <Skeleton className="h-4 w-20" />
      </div>
      <div className="divide-y divide-line">
        {Array.from({ length: rows }).map((_, rowIdx) => (
          <div key={rowIdx} className="grid gap-3 py-3 sm:grid-cols-4">
            {Array.from({ length: columns }).map((__, colIdx) => (
              <Skeleton
                key={colIdx}
                className={colIdx === 0 ? 'h-4 w-full max-w-[14rem]' : 'h-4 w-full max-w-[8rem]'}
              />
            ))}
          </div>
        ))}
      </div>
    </Card>
  );
}

export function CardGridSkeleton({
  cards = 6,
  columnsClassName = 'sm:grid-cols-2 lg:grid-cols-3',
  label = 'Loading cards...',
  testId = 'skeleton-card-grid',
  className,
}: {
  cards?: number;
  columnsClassName?: string;
  label?: string;
  testId?: string;
  className?: string;
}) {
  return (
    <div
      role="status"
      aria-label={label}
      data-testid={testId}
      className={cn('grid gap-4', columnsClassName, className)}
    >
      <span className="sr-only">{label}</span>
      {Array.from({ length: cards }).map((_, idx) => (
        <Card key={idx} className="space-y-3">
          <div className="flex items-center justify-between gap-2">
            <Skeleton className="h-4 w-28" />
            <Skeleton className="h-5 w-16 rounded-full" />
          </div>
          <Skeleton className="h-4 w-3/4" />
          <div className="grid grid-cols-2 gap-2 pt-1">
            <Skeleton className="h-8 w-full" />
            <Skeleton className="h-8 w-full" />
          </div>
        </Card>
      ))}
    </div>
  );
}

export function FunnelSkeleton({
  stages = 7,
  label = 'Loading stage funnel...',
  testId = 'skeleton-funnel',
}: {
  stages?: number;
  label?: string;
  testId?: string;
}) {
  return (
    <Card role="status" aria-label={label} data-testid={testId} className="space-y-3">
      <span className="sr-only">{label}</span>
      <div className="flex items-center justify-between gap-2">
        <Skeleton className="h-5 w-44" />
        <Skeleton className="h-4 w-24" />
      </div>
      <div className="grid gap-2 sm:grid-cols-2 md:grid-cols-4 lg:grid-cols-7">
        {Array.from({ length: stages }).map((_, idx) => (
          <div key={idx} className="space-y-2 rounded-lg border border-line bg-canvas/50 p-3">
            <div className="flex items-center justify-between gap-2">
              <Skeleton className="h-3.5 w-16" />
              <Skeleton className="h-4 w-10 rounded-full" />
            </div>
            <Skeleton className="h-5 w-14" />
            <Skeleton className="h-3 w-20" />
          </div>
        ))}
      </div>
    </Card>
  );
}

export function WaterfallSkeleton({
  rows = 6,
  label = 'Loading trace waterfall...',
  testId = 'skeleton-waterfall',
  headerSlot,
}: {
  rows?: number;
  label?: string;
  testId?: string;
  headerSlot?: ReactNode;
}) {
  return (
    <Card role="status" aria-label={label} data-testid={testId} className="space-y-3">
      <span className="sr-only">{label}</span>
      {headerSlot ?? (
        <div className="flex items-center justify-between gap-3">
          <Skeleton className="h-5 w-48" />
          <Skeleton className="h-4 w-32" />
        </div>
      )}
      <div className="divide-y divide-line">
        {Array.from({ length: rows }).map((_, idx) => (
          <div
            key={idx}
            className="grid grid-cols-1 gap-2 py-2.5 md:grid-cols-[15rem_minmax(12rem,1fr)_12rem] md:items-center md:gap-3"
          >
            <div className="space-y-1.5">
              <div className="flex items-center gap-2">
                <Skeleton className="h-3.5 w-24" />
                <Skeleton className="h-4 w-16 rounded-full" />
              </div>
              <Skeleton className="h-3 w-36" />
            </div>
            <Skeleton className="h-6 w-full" />
            <div className="space-y-1 md:ml-auto md:w-36">
              <Skeleton className="h-3.5 w-24 md:ml-auto" />
              <Skeleton className="h-3 w-32 md:ml-auto" />
            </div>
          </div>
        ))}
      </div>
    </Card>
  );
}

export function DetailPageSkeleton({
  label = 'Loading page details...',
  testId = 'skeleton-detail-page',
}: {
  label?: string;
  testId?: string;
}) {
  return (
    <div role="status" aria-label={label} data-testid={testId} className="page-stack">
      <span className="sr-only">{label}</span>
      <Card className="space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="space-y-2">
            <Skeleton className="h-3.5 w-28" />
            <Skeleton className="h-7 w-64 max-w-full" />
          </div>
          <div className="flex items-center gap-2">
            <Skeleton className="h-11 w-32" />
            <Skeleton className="h-11 w-28" />
          </div>
        </div>
        <Skeleton className="h-4 w-full max-w-xl" />
      </Card>

      <Card className="space-y-3">
        <Skeleton className="h-5 w-44" />
        <Skeleton className="h-10 w-full" />
      </Card>

      <div className="grid min-w-0 gap-5 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
        <Card className="space-y-3">
          <Skeleton className="aspect-video w-full" />
          <Skeleton className="h-5 w-48" />
          <Skeleton className="h-4 w-full" />
        </Card>
        <Card className="space-y-3">
          <Skeleton className="h-5 w-40" />
          <Skeleton className="h-16 w-full" />
          <Skeleton className="h-16 w-full" />
          <Skeleton className="h-16 w-full" />
        </Card>
      </div>
    </div>
  );
}
