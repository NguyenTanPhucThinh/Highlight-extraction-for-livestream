import { UploadCloud } from 'lucide-react';
import { useState } from 'react';
import { byteLabel } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Progress } from '../../shared/ui/progress';
import type { useParallelUpload } from './useParallelUpload';

export function BatchUploadDropzone({ items, addFiles, retry, clear }: ReturnType<typeof useParallelUpload>) {
  const [dragging, setDragging] = useState(false);
  return <Card aria-labelledby="upload-heading" className="space-y-4">
    <div className="surface-heading">
      <h2 id="upload-heading">Upload recordings</h2>
      {items.some(item => item.phase === 'Complete' || item.phase === 'Failed') && <Button variant="ghost" onClick={clear}>Clear finished</Button>}
    </div>
    <div className={cn('relative grid justify-items-center gap-2 rounded-lg border border-dashed border-blue-300 bg-blue-50/60 px-4 py-7 text-center focus-within:ring-2 focus-within:ring-accent', dragging && 'border-accent bg-blue-100')}
      onDragOver={event => { event.preventDefault(); setDragging(true); }}
      onDragLeave={() => setDragging(false)}
      onDrop={event => { event.preventDefault(); setDragging(false); addFiles(event.dataTransfer.files); }}>
      <UploadCloud className="text-accent" size={26} aria-hidden="true" />
      <p className="font-semibold">Drop MP4 videos here</p>
      <p className="text-sm text-muted">Or select files to upload in parallel.</p>
      <label className="relative mt-1 inline-flex min-h-11 cursor-pointer items-center rounded-lg bg-accent px-4 text-sm font-semibold text-white hover:bg-blue-700">
        Select MP4 videos
        <input type="file" multiple accept=".mp4,video/mp4" aria-label="Select MP4 videos" data-testid="upload-file-input"
          className="absolute inset-0 h-full w-full cursor-pointer opacity-0"
          onChange={event => { if (event.target.files) addFiles(event.target.files); event.target.value = ''; }} />
      </label>
    </div>
    {items.length > 0 && <ul className="divide-y divide-line rounded-lg border border-line px-3">
      {items.map(item => <li key={item.id} className="flex items-center gap-3 py-3">
        <div className="min-w-0 flex-1 space-y-1.5">
          <div className="flex flex-wrap items-baseline justify-between gap-x-2 text-sm">
            <span className="font-medium [overflow-wrap:anywhere]">{item.file.name}</span>
            <span className="numeric text-xs text-muted">{item.percent}%</span>
          </div>
          <Progress data-testid="upload-item" aria-label={`Upload ${item.file.name}`} value={item.percent} />
          <p className={cn('text-xs text-muted', item.phase === 'Failed' && 'text-red-700')}>
            {byteLabel(item.file.size)} · {item.phase}{item.message ? `: ${item.message}` : ''}
          </p>
        </div>
        {item.phase === 'Failed' && item.message !== 'Choose a non-empty MP4 video.' && <Button variant="outline" onClick={() => void retry(item)}>Retry</Button>}
      </li>)}
    </ul>}
  </Card>;
}
