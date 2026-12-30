import { Activity, ArrowLeft, Wrench } from 'lucide-react';
import { Link, useParams } from 'react-router-dom';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function OperatorPlaceholderPage({
  title,
  scope,
}: {
  title: string;
  scope: string;
}) {
  const { sessionId } = useParams();

  return (
    <div className="page-stack" data-testid="operator-placeholder-page">
      <div className="page-heading border-l-operator">
        <p className="eyebrow text-operator">System Operations</p>
        <h1>{title}</h1>
        <p className="mt-1 text-sm text-muted">{scope}</p>
      </div>

      <Card className="space-y-4">
        <div className="flex items-start gap-3">
          <span className="grid size-10 shrink-0 place-items-center rounded-lg bg-purple-50 text-operator">
            <Wrench size={18} aria-hidden="true" />
          </span>
          <div className="min-w-0 space-y-1">
            <h2 className="text-base font-semibold">Scheduled for Phase 6 Operator Diagnostics</h2>
            <p className="text-sm text-muted">
              This diagnostic view is wired in Operator Mode and will surface detailed runtime traces, topic offsets,
              and targeted retry controls in the next phase.
            </p>
            {sessionId && (
              <p className="numeric text-xs text-muted">
                Target session: <span className="font-semibold text-ink">{sessionId}</span>
              </p>
            )}
          </div>
        </div>

        <div className="flex flex-wrap gap-2">
          {sessionId ? (
            <Button asChild variant="outline">
              <Link to={`/sessions/${sessionId}`}>
                <ArrowLeft size={16} aria-hidden="true" />
                Back to session
              </Link>
            </Button>
          ) : (
            <Button asChild variant="outline">
              <Link to="/">
                <ArrowLeft size={16} aria-hidden="true" />
                Back to Live Overview
              </Link>
            </Button>
          )}
          <Button asChild>
            <Link to="/operator/telemetry">
              <Activity size={16} aria-hidden="true" />
              Open System Telemetry
            </Link>
          </Button>
        </div>
      </Card>
    </div>
  );
}
