import {
  Activity,
  ChevronLeft,
  ChevronRight,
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
import { LiveCutMark, LiveCutWordmark } from '../ui/LiveCutLogo';
import { Button } from '../ui/button';

export const OPERATOR_MODE_STORAGE_KEY = 'workspace.operatorMode';

const connectionLabel = { connecting: 'Connecting SSE', live: 'Live SSE', polling: 'Polling' };

const userNavItems = [
  { path: '/', label: 'Live Overview', Icon: LayoutDashboard, end: true },
  { path: '/channels', label: 'Watched Channels', Icon: Radio, end: false },
  { path: '/sessions', label: 'Livestream Sessions', Icon: ListVideo, end: false },
  { path: '/library', label: 'Shorts Library', Icon: Film, end: false },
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

function connectionDotClass(connection: keyof typeof connectionLabel): string {
  if (connection === 'live') return 'bg-emerald-400';
  if (connection === 'connecting') return 'bg-amber-400';
  return 'bg-slate-400';
}

function apiDotClass(apiStatus: string): string {
  if (apiStatus === 'API healthy') return 'bg-emerald-400';
  if (apiStatus === 'API unavailable') return 'bg-red-400';
  return 'bg-amber-400';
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
          'fixed inset-y-0 left-0 z-40 flex h-dvh shrink-0 flex-col bg-sidebar text-slate-100 transition-all duration-200 lg:sticky lg:top-0 lg:h-screen lg:overflow-hidden lg:translate-x-0',
          mobileOpen ? 'translate-x-0' : '-translate-x-full',
          collapsed ? 'w-[260px] lg:w-[76px]' : 'w-[260px]',
        )}
      >
        <div
          className={cn(
            'shrink-0 border-b border-slate-800',
            collapsed
              ? 'flex h-16 items-center justify-between gap-2 px-3 lg:h-auto lg:flex-col lg:items-center lg:gap-2 lg:px-2 lg:py-3'
              : 'flex h-16 items-center justify-between gap-2 px-3',
          )}
        >
          <Link
            to="/"
            data-testid="sidebar-brand-link"
            aria-label="LiveCut"
            onClick={() => setMobileOpen(false)}
            className={cn(
              'flex min-h-11 min-w-0 items-center',
              collapsed && 'lg:w-full lg:justify-center',
            )}
          >
            <LiveCutWordmark collapsed={collapsed} />
          </Link>
          <button
            type="button"
            className="inline-flex min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-400 hover:bg-sidebar-active hover:text-white lg:hidden"
            aria-label="Close navigation menu"
            onClick={() => setMobileOpen(false)}
          >
            <X size={18} aria-hidden="true" />
          </button>
          {collapsed ? (
            <button
              type="button"
              className="hidden h-11 w-11 items-center justify-center rounded-lg border border-slate-700/80 bg-sidebar-active/50 text-slate-300 hover:bg-sidebar-active hover:text-white lg:inline-flex"
              aria-label="Expand sidebar"
              onClick={() => setCollapsed(false)}
            >
              <ChevronRight size={16} aria-hidden="true" />
            </button>
          ) : (
            <button
              type="button"
              className="hidden min-h-11 min-w-11 items-center justify-center rounded-lg text-slate-400 hover:bg-sidebar-active hover:text-white lg:inline-flex"
              aria-label="Collapse sidebar"
              onClick={() => setCollapsed(true)}
            >
              <ChevronLeft size={16} aria-hidden="true" />
            </button>
          )}
        </div>

        <nav
          aria-label="Main navigation"
          className={cn('min-h-0 flex flex-1 flex-col gap-5 overflow-y-auto px-3 py-4', collapsed && 'lg:px-2')}
        >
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
                    aria-label={collapsed ? label : undefined}
                    className={({ isActive }) =>
                      cn(
                        'flex min-h-11 items-center gap-3 rounded-lg px-2.5 text-sm font-medium transition-colors',
                        collapsed && 'justify-center px-0',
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
                  aria-label={collapsed ? 'Import Existing Video' : undefined}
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
            <div className={cn('flex items-center justify-between gap-2 px-2', collapsed && 'justify-center px-0')}>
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
                      aria-label={collapsed ? label : undefined}
                      className={({ isActive }) => {
                        const telemetryAliasActive = path === '/operator/telemetry' && location.pathname === '/telemetry';
                        const active = isActive || telemetryAliasActive;
                        return cn(
                          'flex min-h-11 items-center gap-3 rounded-lg border-l-2 px-2.5 text-sm font-medium transition-colors',
                          collapsed && 'justify-center border-l-0 px-0',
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

        <div
          role="status"
          data-testid="sidebar-status-footer"
          className={cn(
            'shrink-0 border-t border-slate-800',
            collapsed ? 'flex flex-col items-center gap-2 px-2 py-3' : 'space-y-1.5 px-3 py-3',
          )}
        >
          <div
            className={cn('flex items-center gap-2 text-xs font-medium text-slate-300', collapsed && 'justify-center')}
            title={connectionLabel[connection]}
            aria-label={connectionLabel[connection]}
          >
            <span className={cn('size-2 shrink-0 rounded-full', connectionDotClass(connection))} aria-hidden="true" />
            {!collapsed && <span className="truncate">{connectionLabel[connection]}</span>}
          </div>
          <div
            className={cn('flex items-center gap-2 text-xs font-medium text-slate-300', collapsed && 'justify-center')}
            title={apiStatus}
            aria-label={apiStatus}
          >
            <span className={cn('size-2 shrink-0 rounded-full', apiDotClass(apiStatus))} aria-hidden="true" />
            {!collapsed && <span className="truncate">{apiStatus}</span>}
          </div>
        </div>
      </aside>

      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex h-12 items-center justify-between border-b border-line bg-surface/95 px-3 backdrop-blur-sm lg:hidden">
          <div className="flex min-w-0 items-center gap-2">
            <Button
              type="button"
              variant="ghost"
              className="min-h-11 min-w-11 px-2"
              aria-label="Open navigation menu"
              onClick={() => setMobileOpen(true)}
            >
              <Menu size={20} aria-hidden="true" />
            </Button>
            <Link to="/" className="flex min-w-0 items-center gap-2 text-sm font-bold tracking-tight text-ink">
              <LiveCutMark size={28} />
              <span className="truncate">LiveCut</span>
            </Link>
          </div>

          {onOpenUploadDrawer && (
            <Button
              type="button"
              variant="ghost"
              data-testid="mobile-upload-drawer-btn"
              className="min-h-11 min-w-11 px-2"
              aria-label="Import Existing Video"
              onClick={onOpenUploadDrawer}
            >
              <Upload size={18} aria-hidden="true" />
            </Button>
          )}
        </header>

        <main className="mx-auto w-full max-w-7xl flex-1 px-4 py-6 sm:px-8 sm:py-8">{children}</main>
      </div>
    </div>
  );
}
