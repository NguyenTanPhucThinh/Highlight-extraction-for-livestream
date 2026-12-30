import { Download, SlidersHorizontal, X } from 'lucide-react';
import { Button } from '../../shared/ui/button';

export function LibraryActionBar({
  statusLabel,
  primaryLabel,
  showClear,
  onClear,
  onDirectDownload,
  onOpenOptions,
}: {
  statusLabel: string;
  primaryLabel: string;
  showClear: boolean;
  onClear: () => void;
  onDirectDownload: () => void;
  onOpenOptions: () => void;
}) {
  return (
    <div
      data-testid="library-export-bar"
      className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-blue-200 bg-surface p-3 shadow-xs"
    >
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <span className={showClear ? 'font-semibold text-ink' : 'text-muted'}>{statusLabel}</span>
        {showClear && (
          <Button type="button" variant="ghost" onClick={onClear}>
            <X size={14} aria-hidden="true" />
            Clear Selection
          </Button>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <Button type="button" variant="outline" onClick={onOpenOptions}>
          <SlidersHorizontal size={15} aria-hidden="true" />
          Download with options...
        </Button>
        <Button type="button" onClick={onDirectDownload}>
          <Download size={15} aria-hidden="true" />
          {primaryLabel}
        </Button>
      </div>
    </div>
  );
}
