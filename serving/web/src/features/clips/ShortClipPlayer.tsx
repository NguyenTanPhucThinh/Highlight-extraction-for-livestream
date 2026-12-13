import { Download, Film } from 'lucide-react';
import { apiUrl } from '../../shared/api/client';
import type { Highlight } from '../../shared/api/types';
import { byteLabel, timestamp } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ShortClipPlayer({ highlight }: { highlight?: Highlight }) {
  const clip = highlight?.clip;
  return <Card className="space-y-3" aria-labelledby="player-heading">
    <div className="surface-heading">
      <h2 id="player-heading">{highlight ? `Highlight #${highlight.rank}` : 'Short clip player'}</h2>
      {clip && <Button asChild variant="outline"><a data-testid="clip-download-link" href={apiUrl(clip.download_url)}><Download size={16} />Download MP4</a></Button>}
    </div>
    {clip ? <>
      <video key={clip.clip_id} data-testid="short-clip-player" aria-label={`Highlight #${highlight?.rank} clip`}
        className="aspect-video max-h-[26rem] w-full rounded-lg bg-slate-950" controls playsInline preload="metadata" src={apiUrl(clip.stream_url)} />
      <p className="numeric text-xs text-muted">{timestamp(clip.actual_start_sec)} to {timestamp(clip.actual_end_sec)} · {byteLabel(clip.file_size_bytes)} · {clip.cut_mode.replaceAll('_', ' ')}</p>
    </> : <div className="grid min-h-44 content-center justify-items-center gap-3 rounded-lg bg-slate-100 p-4 text-center text-sm text-muted">
      <Film size={24} aria-hidden="true" />{highlight ? 'The clip is still being cut.' : 'Select a highlight to play its clip.'}
    </div>}
  </Card>;
}
