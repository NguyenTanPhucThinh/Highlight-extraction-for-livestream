import { AlertTriangle, Download, Film } from 'lucide-react';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { apiUrl } from '../../shared/api/client';
import type { HighlightWithClip } from '../../shared/api/types';
import { byteLabel, clockTime, durationLabel, timeRange } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ShortClipPlayer({
  highlight,
  seekRequest,
  headerBadge,
}: {
  highlight?: HighlightWithClip;
  seekRequest?: { sec: number; nonce: number } | null;
  headerBadge?: ReactNode;
}) {
  const videoRef = useRef<HTMLVideoElement>(null);
  const [lastSeekSec, setLastSeekSec] = useState<number | null>(null);
  const clip = highlight?.clip;
  const clipId = clip?.clip_id;
  const cutReady = clip?.cut_status === 'READY' && Boolean(clip.stream_url);
  const cutFailed = clip?.cut_status === 'FAILED';

  useEffect(() => {
    setLastSeekSec(null);
  }, [clipId]);

  useEffect(() => {
    if (!seekRequest || !highlight || !clip || clip.cut_status !== 'READY') return;
    const baseStart = clip.actual_start_sec ?? highlight.start_sec;
    let offset = Math.max(0, seekRequest.sec - baseStart);
    const maxDuration =
      clip.duration_sec ??
      (clip.actual_end_sec != null && clip.actual_start_sec != null
        ? clip.actual_end_sec - clip.actual_start_sec
        : highlight.end_sec - highlight.start_sec);
    if (maxDuration > 0) {
      offset = Math.min(offset, maxDuration);
    }
    const videoEl = videoRef.current;
    if (videoEl) {
      try {
        videoEl.currentTime = offset;
      } catch {
        // Ignore seek errors when media metadata is not yet loaded in test environments.
      }
    }
    setLastSeekSec(seekRequest.sec);
  }, [seekRequest, highlight, clip]);

  const startSec = clip?.actual_start_sec ?? highlight?.start_sec ?? 0;
  const endSec = clip?.actual_end_sec ?? highlight?.end_sec ?? 0;
  const clipDuration = clip?.duration_sec ?? (highlight ? highlight.end_sec - highlight.start_sec : null);

  return (
    <Card className="space-y-3" aria-labelledby="player-heading">
      <div className="surface-heading">
        <div className="flex flex-wrap items-center gap-2">
          <h2 id="player-heading">{highlight ? `Highlight #${highlight.rank}` : 'Short clip player'}</h2>
          {highlight && (
            <Badge
              status={highlight.expansion_mode}
              label={highlight.expansion_mode === 'learned' ? 'Smart boundaries' : 'Standard window'}
            />
          )}
          {headerBadge}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {lastSeekSec !== null && (
            <span
              data-testid="seek-indicator"
              className="numeric rounded-full bg-blue-50 px-2.5 py-1 text-xs font-medium text-blue-800"
            >
              Jumped to {clockTime(lastSeekSec)}
            </span>
          )}
          {cutReady && clip?.download_url && (
            <Button asChild variant="outline">
              <a data-testid="clip-download-link" href={apiUrl(clip.download_url)}>
                <Download size={16} />
                Download MP4
              </a>
            </Button>
          )}
        </div>
      </div>

      {cutFailed ? (
        <div
          role="status"
          data-testid="clip-cut-failed"
          className="grid min-h-44 content-center justify-items-center gap-2 rounded-lg border border-red-200 bg-red-50 p-4 text-center text-sm text-red-900"
        >
          <AlertTriangle size={24} aria-hidden="true" />
          <p className="font-semibold">Clip cutting failed</p>
          <p className="text-xs text-red-700">{clip.cut_error || 'Unable to extract video clip for this highlight.'}</p>
        </div>
      ) : highlight && clip?.cut_status === 'READY' && clip.stream_url ? (
        <>
          <video
            ref={videoRef}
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
            {timeRange(startSec, endSec)}
            {clipDuration != null ? ` · ${durationLabel(clipDuration)}` : ''}
            {clip.file_size_bytes != null ? ` · ${byteLabel(clip.file_size_bytes)}` : ''}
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
