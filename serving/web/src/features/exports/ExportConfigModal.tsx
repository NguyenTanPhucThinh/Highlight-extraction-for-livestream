import { Archive } from 'lucide-react';
import { useEffect, useState } from 'react';
import type { ExportScope } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Modal } from '../../shared/ui/modal';
import { useDownloadTray } from './DownloadTrayContext';

export function ExportConfigModal({
  open,
  onClose,
  scope,
  sessionId,
  channelId,
  clipIds,
  targetLabel,
}: {
  open: boolean;
  onClose: () => void;
  scope: ExportScope;
  sessionId?: string;
  channelId?: string;
  clipIds?: string[];
  targetLabel: string;
}) {
  const { startZipDownload } = useDownloadTray();
  const [includeRejected, setIncludeRejected] = useState(false);
  const [includeThumbnails, setIncludeThumbnails] = useState(true);

  useEffect(() => {
    if (open) {
      setIncludeRejected(false);
      setIncludeThumbnails(true);
    }
  }, [open]);

  function handleSubmit(event: React.FormEvent) {
    event.preventDefault();
    void startZipDownload(
      {
        scope,
        session_id: scope === 'session' ? sessionId ?? null : null,
        channel_id: scope === 'channel' ? channelId ?? null : null,
        clip_ids: scope === 'selected' ? clipIds ?? [] : undefined,
        include_rejected: includeRejected,
        include_thumbnails: includeThumbnails,
      },
      targetLabel,
    );
    onClose();
  }

  return (
    <Modal
      open={open}
      onClose={onClose}
      title="Export Shorts Archive (.zip)"
      description={`Prepare an async ZIP download for ${targetLabel}.`}
      dataTestId="export-config-modal"
    >
      <form className="space-y-4" onSubmit={handleSubmit}>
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

        <div className="flex flex-wrap justify-end gap-2">
          <Button type="button" variant="outline" onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit">
            <Archive size={15} aria-hidden="true" />
            Start ZIP Export
          </Button>
        </div>
      </form>
    </Modal>
  );
}
