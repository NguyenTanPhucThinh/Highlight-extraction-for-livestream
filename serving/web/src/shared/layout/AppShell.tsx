import {
  Activity,
  ChevronLeft,
  ChevronRight,
  Clapperboard,
  Download,
  Film,
  GitBranch,
  LayoutDashboard,
  ListVideo,
  Menu,
  Network,
  Radio,
  ScrollText,
  Server,
  ShieldAlert,
  Upload,
  Waypoints,
  X,
} from 'lucide-react';
import { useEffect, useState, type ReactNode } from 'react';
import { Link, NavLink, useLocation } from 'react-router-dom';
import { cn } from '../lib/utils';
import { Button } from '../ui/button';

export const OPERATOR_MODE_STORAGE_KEY = 'workspace.operatorMode';

const connectionLabel = { connecting: 'Connecting SSE', live: 'Live SSE', polling: 'Polling' };

const userNavItems = [
  { path: '/', label: 'Live Overview', Icon: LayoutDashboard, end: true },
  { path: '/channels', label: 'Watched Channels', Icon: Radio, end: false },
  { path: '/sessions', label: 'Livestream Sessions', Icon: ListVideo, end: false },
  { path: '/library', label: 'Shorts Library', Icon: Film, end: false },
  { path: '/exports', label: 'Downloads', Icon: Download, end: false },
];

const operatorNavItems = [
  { path: '/operator', label: 'Operator Overview', Icon: ShieldAlert, end: true },
  { path: '/operator/dataflow', label: 'Data Flow', Icon: GitBranch, end: false },
  { path: '/operator/trace', label: 'Session Trace', Icon: Waypoints, end: false },
  { path: '/operator/kafka', label: 'Brokers & Queues', Icon: Network, end: false },
  { path: '/operator/services', label: 'Services & Models', Icon: Server, end: false },
  { path: '/operator/telemetry', label: 'Telemetry', Icon: Activity, end: false },
  { path: '/operator/logs', label: 'Logs & Alerts', Icon: ScrollText, end: false },
];

function isOperatorPath(pathname: string): boolean {
  return pathname === '/telemetry' || pathname.startsWith('/operator');
}

function readStoredOperatorMode(): boolean {
  try {
    return window.localStorage.getItem(OPERATOR_MODE_STORAGE_KEY) === 'true';
  } catch {
    return false;
  }
}

function writeStoredOperatorMode(enabled: boolean): void {
  try {
    window.localStorage.setItem(OPERATOR_MODE_STORAGE_KEY, String(enabled));
  } catch {
    // Ignore storage quota or private-browsing errors.
  }
}

export function AppShell({
  children,
  connection,
  apiStatus,
  onOpenUploadDrawer,
}: {
  children: ReactNode;
  connection: keyof typeof connectionLabel;
  apiStatus: string;
  onOpenUploadDrawer?: () => void;
}) {
  const location = useLocation();
  const routeForcesOperator = isOperatorPath(location.pathname);

  const [operatorMode, setOperatorMode] = useState<boolean>(() => readStoredOperatorMode() || routeForcesOperator);
  const [collapsed, setCollapsed] = useState(false);
  const [mobileOpen, setMobileOpen] = useState(false);

  useEffect(() => {
    if (routeForcesOperator) {
      setOperatorMode(true);
      writeStoredOperatorMode(true);
    }
  }, [routeForcesOperator]);

  useEffect(() => {
    if (!mobileOpen) return;
    const handleKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setMobileOpen(false);
    };
    window.addEventListener('keydown', handleKey);
    return () => window.removeEventListener('keydown', handleKey);
  }, [mobileOpen]);

  function handleToggleOperatorMode() {
    const next = !operatorMode;
    setOperatorMode(next);
    writeStoredOperatorMode(next);
  }

  return (
    <div className="flex min-h-screen min-w-0 bg-canvas text-ink">
      {mobileOpen && (
        <div
          aria-hidden="true"
          className="fixed inset-0 z-30 bg-slate-950/50 lg:hidden"
          onClick={() => setMobileOpen(false)}
        />
      )}

      <aside
        data-testid="app-sidebar"
        className={cn(
          'fixed inset-y-0 left-0 z-40 flex shrink-0 flex-col bg-sidebar text-slate-100 transition-all duration-200 lg:static lg:translate-x-0',
          mobileOpen ? 'translate-x-0' : '-translate-x-full',
          collapsed ? 'w-[260px] lg:w-[76px]' : 'w-[260px]',
        )}
      >
        <div className="flex h-14 items-center justify-between gap-2 border-b border-slate-800 px-3">
          <Link
            to="/"
            onClick={() => setMobileOpen(false)}
            className="flex min-h-11 min-w-0 items-center gap-2.5 text-sm font-semibold text-white"
          >
            <span className="grid size-8 shrink-0 place-items-center rounded-lg bg-accent text-white">
              <Clapperboard size={17} aria-hidden="true" />
            </span>
            {!collapsed && <span className="truncate">Highlight Workspace</span>}
          </Link>
          <button
            type="button"
            className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-400 hover:bg-sidebar-active hover:text-white lg:hidden"
            aria-label="Close navigation menu"
            onClick={() => setMobileOpen(false)}
          >
            <X size={18} aria-hidden="true" />
          </button>
          <button
            type="button"
            className="hidden min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-400 hover:bg-sidebar-active hover:text-white lg:inline-flex"
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            onClick={() => setCollapsed(value => !value)}
          >
            {collapsed ? <ChevronRight size={16} aria-hidden="true" /> : <ChevronLeft size={16} aria-hidden="true" />}
          </button>
        </div>

        <nav aria-label="Main navigation" className="flex flex-1 flex-col gap-5 overflow-y-auto px-3 py-4">
          <div className="space-y-1.5">
            {!collapsed && (
              <p className="px-2.5 text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                LIVESTREAM EXTRACTION
              </p>
            )}
            <ul className="space-y-1">
              {userNavItems.map(({ path, label, Icon, end }) => (
                <li key={path}>
                  <NavLink
                    to={path}
                    end={end}
                    onClick={() => setMobileOpen(false)}
                    title={collapsed ? label : undefined}
                    className={({ isActive }) =>
                      cn(
                        'flex min-h-11 items-center gap-3 rounded-lg px-2.5 text-sm font-medium transition-colors',
                        isActive
                          ? 'bg-sidebar-active text-white ring-1 ring-slate-700'
                          : 'text-slate-300 hover:bg-sidebar-active/70 hover:text-white',
                      )
                    }
                  >
                    <Icon size={17} className="shrink-0" aria-hidden="true" />
                    {!collapsed && <span className="truncate">{label}</span>}
                  </NavLink>
                </li>
              ))}
            </ul>
            {onOpenUploadDrawer && (
              <div className="pt-2">
                <button
                  type="button"
                  data-testid="open-upload-drawer-btn"
                  onClick={() => {
                    setMobileOpen(false);
                    onOpenUploadDrawer();
                  }}
                  title={collapsed ? 'Import Existing Video' : undefined}
                  className={cn(
                    'flex min-h-11 w-full items-center gap-2.5 rounded-lg border border-slate-700 bg-sidebar-active/60 px-2.5 text-sm font-medium text-slate-200 transition-colors hover:border-slate-500 hover:bg-sidebar-active hover:text-white',
                    collapsed && 'justify-center px-0',
                  )}
                >
                  <Upload size={16} className="shrink-0 text-blue-400" aria-hidden="true" />
                  {!collapsed && <span className="truncate">Import Existing Video</span>}
                </button>
              </div>
            )}
          </div>

          <div className="space-y-2 border-t border-slate-800 pt-4">
            <div className="flex items-center justify-between gap-2 px-2">
              {!collapsed && (
                <span className="text-[11px] font-semibold tracking-wider text-slate-400 uppercase">
                  SYSTEM OPERATIONS
                </span>
              )}
              <button
                type="button"
                role="switch"
                aria-checked={operatorMode}
                aria-label="Operator Mode"
                data-testid="operator-mode-toggle"
                onClick={handleToggleOperatorMode}
                title="Toggle Operator Mode"
                className={cn(
                  'relative inline-flex h-6 w-11 shrink-0 items-center rounded-full border border-transparent transition-colors',
                  operatorMode ? 'bg-operator' : 'bg-slate-700',
                )}
              >
                <span
                  className={cn(
                    'inline-block size-4 rounded-full bg-white transition-transform',
                    operatorMode ? 'translate-x-6' : 'translate-x-1',
                  )}
                />
              </button>
            </div>

            {operatorMode && (
              <ul className="space-y-1">
                {operatorNavItems.map(({ path, label, Icon, end }) => (
                  <li key={path}>
                    <NavLink
                      to={path}
                      end={end}
                      onClick={() => setMobileOpen(false)}
                      title={collapsed ? label : undefined}
                      className={({ isActive }) => {
                        const telemetryAliasActive = path === '/operator/telemetry' && location.pathname === '/telemetry';
                        const active = isActive || telemetryAliasActive;
                        return cn(
                          'flex min-h-11 items-center gap-3 rounded-lg border-l-2 px-2.5 text-sm font-medium transition-colors',
                          active
                            ? 'border-operator bg-sidebar-active text-white'
                            : 'border-transparent text-slate-300 hover:bg-sidebar-active/70 hover:text-white',
                        );
                      }}
                    >
                      <Icon
                        size={17}
                        className={cn('shrink-0', operatorMode ? 'text-purple-300' : '')}
                        aria-hidden="true"
                      />
                      {!collapsed && <span className="truncate">{label}</span>}
                    </NavLink>
                  </li>
                ))}
              </ul>
            )}
          </div>
        </nav>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 border-b border-line bg-surface/95 backdrop-blur-sm">
          <div className="mx-auto flex min-h-14 max-w-7xl items-center justify-between gap-2 px-3 py-1.5 sm:h-14 sm:gap-3 sm:px-8 sm:py-0">
            <div className="flex shrink-0 items-center gap-1.5 sm:gap-2">
              <Button
                type="button"
                variant="ghost"
                className="min-h-11 min-w-11 px-2 lg:hidden"
                aria-label="Open navigation menu"
                onClick={() => setMobileOpen(true)}
              >
                <Menu size={20} aria-hidden="true" />
              </Button>
              <span className="whitespace-nowrap text-sm font-semibold text-ink lg:hidden">Highlight Workspace</span>
            </div>

            <div className="flex min-w-0 flex-wrap items-center justify-end gap-1.5 sm:gap-2">
              <div
                className="flex min-w-0 flex-wrap items-center justify-end gap-1.5 text-[11px] font-medium text-muted sm:gap-2 sm:text-xs"
                role="status"
              >
                <span className="whitespace-nowrap rounded-full border border-line bg-canvas px-2 py-0.5 sm:px-2.5 sm:py-1">
                  {connectionLabel[connection]}
                </span>
                <span className="whitespace-nowrap rounded-full border border-line bg-canvas px-2 py-0.5 sm:px-2.5 sm:py-1">
                  {apiStatus}
                </span>
              </div>
              {onOpenUploadDrawer && (
                <Button
                  type="button"
                  variant="outline"
                  className="hidden min-h-11 sm:inline-flex"
                  onClick={onOpenUploadDrawer}
                >
                  <Upload size={15} aria-hidden="true" />
                  Import Existing Video
                </Button>
              )}
            </div>
          </div>
        </header>

        <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-6 sm:px-8 sm:py-8">{children}</main>
      </div>
    </div>
  );
}
