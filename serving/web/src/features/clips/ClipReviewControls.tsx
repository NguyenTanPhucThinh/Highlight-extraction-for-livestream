import { Check, Download, ExternalLink, X } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { apiUrl, errorMessage } from '../../shared/api/client';
import type { ClipReviewPayload, ClipReviewStatus, ClipSummary } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

function reviewStatusLabel(status: ClipReviewStatus): string {
  switch (status) {
    case 'APPROVED':
      return 'Approved';
    case 'REJECTED':
      return 'Rejected';
    case 'UNREVIEWED':
      return 'Unreviewed';
  }
}

export function ClipReviewControls({
  clip,
  sessionId,
  rank,
  selectedForZip,
  onToggleSelectZip,
  onUpdateReview,
}: {
  clip: ClipSummary;
  sessionId?: string;
  rank: number;
  selectedForZip: boolean;
  onToggleSelectZip: (clipId: string) => void;
  onUpdateReview: (clipId: string, payload: ClipReviewPayload) => Promise<unknown>;
}) {
  const [note, setNote] = useState(clip.review_note ?? '');
  const [saving, setSaving] = useState(false);
  const [feedback, setFeedback] = useState('');
  const [error, setError] = useState('');

  useEffect(() => {
    setNote(clip.review_note ?? '');
    setFeedback('');
    setError('');
  }, [clip.clip_id, clip.review_note]);

  async function submitDecision(nextStatus: ClipReviewStatus, message: string) {
    setSaving(true);
    setError('');
    setFeedback('');
    try {
      await onUpdateReview(clip.clip_id, {
        review_status: nextStatus,
        review_note: note.trim() || null,
      });
      setFeedback(message);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSaving(false);
    }
  }

  const isApproved = clip.review_status === 'APPROVED';
  const isRejected = clip.review_status === 'REJECTED';

  return (
    <Card data-testid="clip-review-controls" className="space-y-3">
      <div className="surface-heading">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-base font-semibold">Curation & Export Actions</h2>
          <Badge status={clip.review_status} label={reviewStatusLabel(clip.review_status)} />
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {clip.cut_status === 'READY' && (
            <label className="inline-flex min-h-11 cursor-pointer items-center gap-2 rounded-lg border border-line bg-canvas px-3 text-xs font-medium text-ink">
              <input
                type="checkbox"
                className="size-4 accent-accent"
                checked={selectedForZip}
                onChange={() => onToggleSelectZip(clip.clip_id)}
              />
              <span>Select for ZIP</span>
            </label>
          )}
          {clip.cut_status === 'READY' && clip.download_url && (
            <Button asChild variant="outline">
              <a href={apiUrl(clip.download_url)} aria-label={`Download highlight #${rank} MP4`}>
                <Download size={15} aria-hidden="true" />
                Download MP4
              </a>
            </Button>
          )}
          {sessionId && (
            <Button asChild variant="outline">
              <Link
                data-testid="clip-inspect-trace-link"
                to={`/operator/sessions/${sessionId}/trace?entity_id=${encodeURIComponent(clip.clip_id)}&entity_type=clip`}
              >
                <ExternalLink size={15} aria-hidden="true" />
                Inspect in Operator Trace
              </Link>
            </Button>
          )}
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <Button
          type="button"
          data-testid="approve-clip-btn"
          variant={isApproved ? 'primary' : 'outline'}
          aria-pressed={isApproved}
          disabled={saving}
          className={cn(isApproved && 'bg-ready hover:bg-green-700')}
          onClick={() =>
            void submitDecision(isApproved ? 'UNREVIEWED' : 'APPROVED', isApproved ? 'Marked unreviewed' : 'Approved')
          }
        >
          <Check size={16} aria-hidden="true" />
          Approve
        </Button>

        <Button
          type="button"
          data-testid="reject-clip-btn"
          variant={isRejected ? 'danger' : 'outline'}
          aria-pressed={isRejected}
          disabled={saving}
          className={cn(isRejected && 'bg-failed text-white hover:bg-red-700')}
          onClick={() =>
            void submitDecision(isRejected ? 'UNREVIEWED' : 'REJECTED', isRejected ? 'Marked unreviewed' : 'Rejected')
          }
        >
          <X size={16} aria-hidden="true" />
          Reject
        </Button>
      </div>

      <form
        className="flex flex-wrap items-center gap-2"
        onSubmit={event => {
          event.preventDefault();
          void submitDecision(clip.review_status, 'Note saved');
        }}
      >
        <input
          type="text"
          aria-label="Reviewer note"
          placeholder="Add a curator note (e.g. strong hook, check audio)..."
          value={note}
          onChange={event => setNote(event.target.value)}
          className="field min-w-0 flex-1"
        />
        <Button type="submit" variant="outline" disabled={saving}>
          Save Note
        </Button>
      </form>

      {feedback && (
        <p role="status" className="text-xs font-medium text-ready">
          {feedback}
        </p>
      )}
      {error && (
        <p role="alert" className="text-xs text-red-700">
          {error}
        </p>
      )}
    </Card>
  );
}
