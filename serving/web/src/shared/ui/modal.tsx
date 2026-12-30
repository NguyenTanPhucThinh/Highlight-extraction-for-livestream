import { X } from 'lucide-react';
import { useEffect, useId, type ReactNode } from 'react';
import { cn } from '../lib/utils';
import { Button } from './button';

export function Modal({
  open,
  onClose,
  title,
  description,
  variant = 'dialog',
  dataTestId,
  className,
  children,
}: {
  open: boolean;
  onClose: () => void;
  title: string;
  description?: string;
  variant?: 'dialog' | 'drawer';
  dataTestId?: string;
  className?: string;
  children: ReactNode;
}) {
  const titleId = useId();
  const descriptionId = useId();

  useEffect(() => {
    if (!open) return;
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        event.stopPropagation();
        onClose();
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [open, onClose]);

  if (!open) return null;

  const isDrawer = variant === 'drawer';

  return (
    <div
      className={cn(
        'fixed inset-0 z-50 bg-slate-950/50 backdrop-blur-[1px]',
        isDrawer ? 'flex justify-end' : 'flex items-center justify-center p-4',
      )}
      onClick={event => {
        if (event.target === event.currentTarget) {
          onClose();
        }
      }}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        aria-describedby={description ? descriptionId : undefined}
        data-testid={dataTestId}
        className={cn(
          'flex min-w-0 flex-col bg-surface text-ink shadow-xl',
          isDrawer
            ? 'h-full w-full max-w-xl border-l border-line'
            : 'max-h-[90vh] w-full max-w-2xl rounded-xl border border-line',
          className,
        )}
      >
        <div className="flex items-start justify-between gap-3 border-b border-line px-4 py-3.5 sm:px-6">
          <div className="min-w-0">
            <h2 id={titleId} className="text-lg font-semibold text-ink">
              {title}
            </h2>
            {description && (
              <p id={descriptionId} className="mt-0.5 text-sm text-muted">
                {description}
              </p>
            )}
          </div>
          <Button
            type="button"
            variant="ghost"
            className="min-h-11 min-w-11 shrink-0 px-2"
            aria-label="Close"
            onClick={onClose}
          >
            <X size={18} aria-hidden="true" />
          </Button>
        </div>
        <div className="min-h-0 flex-1 overflow-y-auto px-4 py-4 sm:px-6">{children}</div>
      </div>
    </div>
  );
}
