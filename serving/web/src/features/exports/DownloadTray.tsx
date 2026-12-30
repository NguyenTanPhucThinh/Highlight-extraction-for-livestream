import {
  Archive,
  CheckCircle2,
  ChevronDown,
  ChevronUp,
  Download,
  Film,
  RotateCw,
  X,
} from 'lucide-react';
import { byteLabel } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Progress } from '../../shared/ui/progress';
import { useDownloadTray, type DownloadTrayItem } from './DownloadTrayContext';

function buildHeaderSummary(items: DownloadTrayItem[]): string {
  const activeCount = items.filter(
    item =>
      item.status === 'PENDING' ||
      item.status === 'BUILDING' ||
      item.status === 'DOWNLOADING',
  ).length;
  const failedCount = items.filter(item => item.status === 'FAILED').length;
  const completeCount = items.filter(
    item => item.status === 'READY' || item.status === 'DOWNLOADED',
  ).length;

  if (activeCount > 0) {
    return `Preparing ${activeCount} download${activeCount === 1 ? '' : 's'}...`;
  }
  if (failedCount > 0 && completeCount === 0) {
    return `${failedCount} download${failedCount === 1 ? '' : 's'} failed`;
  }
  if (failedCount > 0) {
    return `${completeCount} complete, ${failedCount} failed`;
  }
  return `${completeCount} download${completeCount === 1 ? '' : 's'} complete`;
}

function itemStatusText(item: DownloadTrayItem): string {
  switch (item.status) {
    case 'PENDING':
      return 'Preparing...';
    case 'BUILDING':
      return item.totalClips && item.totalClips > 0
        ? `Zipping ${item.processedClips ?? 0} of ${item.totalClips} clips...`
        : 'Zipping clips...';
    case 'READY':
      return item.fileSizeBytes ? `Ready - Downloaded (${byteLabel(item.fileSizeBytes)})` : 'Ready - Downloaded';
    case 'DOWNLOADING':
      return 'Downloading...';
    case 'DOWNLOADED':
      return 'Downloaded';
    case 'FAILED':
      return item.errorMessage || 'Download failed';
  }
}

export function DownloadTray() {
  const {
    items,
    collapsed,
    open,
    setCollapsed,
    closeTray,
    retryItem,
    dismissItem,
    downloadAgain,
  } = useDownloadTray();

  if (!open || items.length === 0) {
    return null;
  }

  const summary = buildHeaderSummary(items);

  return (
    <section
      role="region"
      aria-label="Downloads"
      data-testid="download-tray"
      className="fixed bottom-4 right-4 z-40 w-[min(360px,calc(100vw-2rem))] overflow-hidden rounded-xl border border-line bg-surface shadow-2xl"
    >
      <div className="flex items-center justify-between gap-2 bg-slate-900 px-3.5 py-2 text-white">
        <p className="min-w-0 truncate text-sm font-semibold">{summary}</p>
        <div className="flex shrink-0 items-center">
          <button
            type="button"
            onClick={() => setCollapsed(!collapsed)}
            aria-label={collapsed ? 'Expand downloads' : 'Collapse downloads'}
            aria-expanded={!collapsed}
            className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-200 transition-colors hover:bg-slate-800 hover:text-white"
          >
            {collapsed ? (
              <ChevronUp size={18} aria-hidden="true" />
            ) : (
              <ChevronDown size={18} aria-hidden="true" />
            )}
          </button>
          <button
            type="button"
            onClick={closeTray}
            aria-label="Close downloads"
            className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-200 transition-colors hover:bg-slate-800 hover:text-white"
          >
            <X size={18} aria-hidden="true" />
          </button>
        </div>
      </div>

      {!collapsed && (
        <ul className="max-h-72 divide-y divide-line overflow-y-auto bg-surface">
          {items.map(item => {
            const isActive = item.status === 'PENDING' || item.status === 'BUILDING';
            const isComplete = item.status === 'READY' || item.status === 'DOWNLOADED';
            const isFailed = item.status === 'FAILED';
            const pct =
              item.totalClips && item.totalClips > 0
                ? Math.min(100, Math.round(((item.processedClips ?? 0) / item.totalClips) * 100))
                : 0;

            return (
              <li
                key={item.id}
                data-testid="download-tray-item"
                className="flex min-w-0 items-start justify-between gap-2 px-3.5 py-3"
              >
                <div className="flex min-w-0 flex-1 items-start gap-2.5">
                  <span
                    className={cn(
                      'mt-0.5 grid size-8 shrink-0 place-items-center rounded-lg',
                      isFailed
                        ? 'bg-red-50 text-red-700'
                        : isComplete
                          ? 'bg-green-50 text-ready'
                          : 'bg-blue-50 text-accent',
                    )}
                  >
                    {item.kind === 'zip' ? (
                      <Archive size={16} aria-hidden="true" />
                    ) : (
                      <Film size={16} aria-hidden="true" />
                    )}
                  </span>

                  <div className="min-w-0 flex-1 space-y-1">
                    <p className="truncate text-sm font-medium text-ink" title={item.label}>
                      {item.label}
                    </p>
                    <p
                      className={cn(
                        'flex items-center gap-1 text-xs',
                        isFailed ? 'text-red-700 [overflow-wrap:anywhere]' : 'text-muted',
                      )}
                    >
                      {isComplete && (
                        <CheckCircle2 size={13} className="shrink-0 text-ready" aria-hidden="true" />
                      )}
                      <span className="min-w-0">{itemStatusText(item)}</span>
                    </p>

                    {isActive && (
                      item.status === 'PENDING' ? (
                        <div
                          aria-label={`${item.label} preparing`}
                          className="h-1.5 w-full overflow-hidden rounded-full bg-slate-100"
                        >
                          <div className="h-full w-2/3 animate-pulse rounded-full bg-accent/75" />
                        </div>
                      ) : (
                        <Progress
                          value={pct}
                          aria-label={`${item.label} progress`}
                          className="h-1.5"
                        />
                      )
                    )}
                  </div>
                </div>

                <div className="flex shrink-0 items-center">
                  {isFailed && item.kind === 'zip' && item.payload && (
                    <button
                      type="button"
                      onClick={() => void retryItem(item.id)}
                      className="inline-flex min-h-11 items-center gap-1 rounded-lg px-2 text-xs font-semibold text-accent hover:bg-blue-50"
                    >
                      <RotateCw size={13} aria-hidden="true" />
                      Retry
                    </button>
                  )}

                  {isComplete && item.downloadUrl && (
                    <button
                      type="button"
                      onClick={() => downloadAgain(item.id)}
                      aria-label={`Download ${item.label} again`}
                      title="Download again"
                      className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-muted hover:bg-slate-100 hover:text-ink"
                    >
                      <Download size={16} aria-hidden="true" />
                    </button>
                  )}

                  <button
                    type="button"
                    onClick={() => dismissItem(item.id)}
                    aria-label={`Dismiss ${item.label}`}
                    title="Dismiss"
                    className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-muted hover:bg-slate-100 hover:text-ink"
                  >
                    <X size={15} aria-hidden="true" />
                  </button>
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
