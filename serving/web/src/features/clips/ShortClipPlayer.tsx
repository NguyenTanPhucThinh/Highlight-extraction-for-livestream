import { AlertTriangle, Download, Film } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { HighlightWithClip } from '../../shared/api/types';
import { byteLabel, timestamp } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ShortClipPlayer({ highlight }: { highlight?: HighlightWithClip }) {
  const clip = highlight?.clip;
  const cutReady = clip?.cut_status === 'READY' && Boolean(clip.stream_url);
  const cutFailed = clip?.cut_status === 'FAILED';

  return (
    <Card className="space-y-3" aria-labelledby="player-heading">
      <div className="surface-heading">
        <div className="flex flex-wrap items-center gap-2">
          <h2 id="player-heading">{highlight ? `Highlight #${highlight.rank}` : 'Short clip player'}</h2>
          {highlight && <Badge status={highlight.expansion_mode} />}
        </div>
        {cutReady && clip?.download_url && (
          <Button asChild variant="outline">
            <a data-testid="clip-download-link" href={apiUrl(clip.download_url)}>
              <Download size={16} />
              Download MP4
            </a>
          </Button>
        )}
      </div>

      {cutFailed ? (
        <div
          role="status"
          data-testid="clip-cut-failed"
          className="grid min-h-44 content-center justify-items-center gap-2 rounded-lg border border-red-200 bg-red-50 p-4 text-center text-sm text-red-900"
        >
          <AlertTriangle size={24} aria-hidden="true" />
          <p className="font-semibold">Clip cutting failed</p>
          <p className="text-xs text-red-700">{clip.cut_error || 'Zero-edit concat cutter could not extract this clip.'}</p>
        </div>
      ) : highlight && clip?.cut_status === 'READY' && clip.stream_url ? (
        <>
          <video
            key={clip.clip_id}
            data-testid="short-clip-video"
            aria-label={`Highlight #${highlight.rank} clip`}
            className="aspect-video max-h-[26rem] w-full rounded-lg bg-slate-950"
            controls
            playsInline
            preload="metadata"
            src={apiUrl(clip.stream_url)}
          />
          <p className="numeric text-xs text-muted">
            {clip.actual_start_sec != null && clip.actual_end_sec != null
              ? `${timestamp(clip.actual_start_sec)} to ${timestamp(clip.actual_end_sec)}`
              : `${timestamp(highlight.start_sec)} to ${timestamp(highlight.end_sec)}`}
            {clip.file_size_bytes != null ? ` · ${byteLabel(clip.file_size_bytes)}` : ''}
            {clip.cut_mode ? ` · ${clip.cut_mode.replaceAll('_', ' ')}` : ''}
          </p>
        </>
      ) : (
        <div className="grid min-h-44 content-center justify-items-center gap-3 rounded-lg bg-slate-100 p-4 text-center text-sm text-muted">
          <Film size={24} aria-hidden="true" />
          {highlight ? 'The clip is still being cut.' : 'Select a highlight to play its clip.'}
        </div>
      )}
    </Card>
  );
}
