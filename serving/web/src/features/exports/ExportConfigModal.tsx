import { Archive, ArrowRight, CheckCircle2 } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { ExportJobSummary, ExportScope } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Modal } from '../../shared/ui/modal';

export function ExportConfigModal({
  open,
  onClose,
  scope,
  sessionId,
  channelId,
  clipIds,
  targetLabel,
  onCreated,
}: {
  open: boolean;
  onClose: () => void;
  scope: ExportScope;
  sessionId?: string;
  channelId?: string;
  clipIds?: string[];
  targetLabel: string;
  onCreated?: (job: ExportJobSummary) => void;
}) {
  const [includeRejected, setIncludeRejected] = useState(false);
  const [includeThumbnails, setIncludeThumbnails] = useState(true);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  const [createdJob, setCreatedJob] = useState<ExportJobSummary | null>(null);

  useEffect(() => {
    if (open) {
      setIncludeRejected(false);
      setIncludeThumbnails(true);
      setSubmitting(false);
      setError('');
      setCreatedJob(null);
    }
  }, [open]);

  async function handleSubmit(event: React.FormEvent) {
    event.preventDefault();
    setSubmitting(true);
    setError('');
    try {
      const job = await api.createExportJob({
        scope,
        session_id: scope === 'session' ? sessionId ?? null : null,
        channel_id: scope === 'channel' ? channelId ?? null : null,
        clip_ids: scope === 'selected' ? clipIds ?? [] : undefined,
        include_rejected: includeRejected,
        include_thumbnails: includeThumbnails,
      });
      setCreatedJob(job);
      onCreated?.(job);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Modal
      open={open}
      onClose={onClose}
      title="Export Shorts Archive (.zip)"
      description={`Prepare an async ZIP download for ${targetLabel}.`}
      dataTestId="export-config-modal"
    >
      {createdJob ? (
        <div className="space-y-4">
          <div className="flex items-start gap-3 rounded-lg border border-green-200 bg-green-50 p-4 text-sm text-green-900">
            <CheckCircle2 size={18} className="mt-0.5 shrink-0 text-ready" aria-hidden="true" />
            <div className="space-y-1">
              <p className="font-semibold">Export queued</p>
              <p className="text-xs text-green-800">
                Building your ZIP archive ({createdJob.total_clips} shorts). You can track progress and download it from
                Downloads.
              </p>
            </div>
          </div>
          <div className="flex flex-wrap justify-end gap-2">
            <Button type="button" variant="outline" onClick={onClose}>
              Stay Here
            </Button>
            <Button asChild>
              <Link to="/exports" onClick={onClose}>
                Go to Downloads
                <ArrowRight size={15} aria-hidden="true" />
              </Link>
            </Button>
          </div>
        </div>
      ) : (
        <form className="space-y-4" onSubmit={event => void handleSubmit(event)}>
          <div className="space-y-2 rounded-lg border border-line bg-canvas/50 p-3">
            <label className="flex min-h-11 cursor-pointer items-center gap-3 text-sm text-ink">
              <input
                type="checkbox"
                className="size-4 accent-accent"
                checked={includeRejected}
                onChange={event => setIncludeRejected(event.target.checked)}
              />
              <div>
                <span className="font-medium">Include rejected shorts</span>
                <p className="text-xs text-muted">Keep clips marked as Rejected out of the archive by default.</p>
              </div>
            </label>

            <label className="flex min-h-11 cursor-pointer items-center gap-3 text-sm text-ink">
              <input
                type="checkbox"
                className="size-4 accent-accent"
                checked={includeThumbnails}
                onChange={event => setIncludeThumbnails(event.target.checked)}
              />
              <div>
                <span className="font-medium">Include product thumbnails</span>
                <p className="text-xs text-muted">Bundle detected product keyframe images alongside MP4 files.</p>
              </div>
            </label>
          </div>

          {error && (
            <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
              {error}
            </p>
          )}

          <div className="flex flex-wrap justify-end gap-2">
            <Button type="button" variant="outline" onClick={onClose} disabled={submitting}>
              Cancel
            </Button>
            <Button type="submit" disabled={submitting}>
              <Archive size={15} aria-hidden="true" />
              {submitting ? 'Starting Export...' : 'Start ZIP Export'}
            </Button>
          </div>
        </form>
      )}
    </Modal>
  );
}
