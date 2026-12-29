import { Activity, Clapperboard, LayoutDashboard } from 'lucide-react';
import type { ReactNode } from 'react';
import { Link, NavLink } from 'react-router-dom';
import { cn } from '../lib/utils';

const connectionLabel = { connecting: 'Connecting SSE', live: 'Live SSE', polling: 'Polling' };

export function AppShell({
  children,
  connection,
  apiStatus,
}: {
  children: ReactNode;
  connection: keyof typeof connectionLabel;
  apiStatus: string;
}) {
  return (
    <>
      <header className="border-b border-line bg-surface">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-x-6 px-4 py-2 sm:px-8">
          <Link to="/" className="flex min-h-11 items-center gap-2.5 text-sm font-semibold">
            <span className="grid size-8 place-items-center rounded-lg bg-ink text-white">
              <Clapperboard size={17} />
            </span>
            Highlight Workspace
          </Link>
          <nav aria-label="Main navigation" className="flex gap-1">
            {[
              { path: '/', label: 'Workspace', Icon: LayoutDashboard },
              { path: '/telemetry', label: 'Telemetry', Icon: Activity },
            ].map(({ path, label, Icon }) => (
              <NavLink
                key={path}
                to={path}
                end
                className={({ isActive }) =>
                  cn(
                    'inline-flex min-h-11 items-center gap-2 rounded-lg px-3 text-sm font-medium',
                    isActive ? 'bg-blue-50 text-blue-800' : 'text-muted hover:bg-slate-50',
                  )
                }
              >
                <Icon size={16} aria-hidden="true" />
                {label}
              </NavLink>
            ))}
          </nav>
          <div className="flex flex-wrap gap-2 text-xs font-medium text-muted" role="status">
            <span className="rounded-full border border-line px-2.5 py-1">{connectionLabel[connection]}</span>
            <span className="rounded-full border border-line px-2.5 py-1">{apiStatus}</span>
          </div>
        </div>
      </header>
      <main className="mx-auto max-w-7xl px-4 py-6 sm:px-8 sm:py-8">{children}</main>
    </>
  );
}
