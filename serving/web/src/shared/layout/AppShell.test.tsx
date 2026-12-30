import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { AppShell, OPERATOR_MODE_STORAGE_KEY } from './AppShell';

function createMemoryStorage(): Storage {
  const store = new Map<string, string>();
  return {
    get length() {
      return store.size;
    },
    clear() {
      store.clear();
    },
    getItem(key: string) {
      return store.get(key) ?? null;
    },
    key(index: number) {
      return Array.from(store.keys())[index] ?? null;
    },
    removeItem(key: string) {
      store.delete(key);
    },
    setItem(key: string, value: string) {
      store.set(key, String(value));
    },
  };
}

describe('AppShell', () => {
  beforeEach(() => {
    vi.stubGlobal('localStorage', createMemoryStorage());
  });

  it('renders LiveCut branding, unique SVG gradient IDs, sticky sidebar, removes Downloads, and toggles Operator Mode', async () => {
    const user = userEvent.setup();
    const onOpenUpload = vi.fn();

    const { container } = render(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="live" apiStatus="API healthy" onOpenUploadDrawer={onOpenUpload}>
          <div>Main Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    const sidebar = screen.getByTestId('app-sidebar');
    expect(sidebar.className).toContain('lg:sticky');
    expect(sidebar.className).toContain('lg:top-0');
    expect(sidebar.className).toContain('lg:h-screen');
    expect(sidebar.className).toContain('lg:overflow-hidden');
    expect(sidebar.className).toContain('h-dvh');

    const nav = within(sidebar).getByRole('navigation', { name: 'Main navigation' });
    expect(nav.className).toContain('min-h-0');
    expect(nav.className).toContain('flex-1');
    expect(nav.className).toContain('overflow-y-auto');

    const brandLink = within(sidebar).getByTestId('sidebar-brand-link');
    expect(within(brandLink).getByText('LiveCut')).toBeInTheDocument();
    expect(within(brandLink).getByText('STUDIO')).toBeInTheDocument();

    const gradientIds = Array.from(container.querySelectorAll('linearGradient')).map(el => el.getAttribute('id'));
    expect(gradientIds.length).toBeGreaterThanOrEqual(2);
    expect(new Set(gradientIds).size).toBe(gradientIds.length);

    const header = container.querySelector('header');
    expect(header).not.toBeNull();
    expect(header!.className).toContain('lg:hidden');
    expect(within(header!).getByRole('button', { name: 'Open navigation menu' })).toBeInTheDocument();
    expect(within(header!).getByTestId('mobile-upload-drawer-btn')).toHaveAttribute(
      'aria-label',
      'Import Existing Video',
    );
    expect(within(header!).queryByText('Import Existing Video')).not.toBeInTheDocument();

    expect(within(sidebar).getByText('LIVESTREAM EXTRACTION')).toBeInTheDocument();
    expect(within(sidebar).getByRole('link', { name: 'Live Overview' })).toHaveAttribute('href', '/');
    expect(within(sidebar).getByRole('link', { name: 'Watched Channels' })).toHaveAttribute('href', '/channels');
    expect(within(sidebar).getByRole('link', { name: 'Livestream Sessions' })).toHaveAttribute('href', '/sessions');
    expect(within(sidebar).getByRole('link', { name: 'Shorts Library' })).toHaveAttribute('href', '/library');
    expect(within(sidebar).queryByRole('link', { name: 'Downloads' })).not.toBeInTheDocument();

    const toggle = screen.getByTestId('operator-mode-toggle');
    expect(toggle).toHaveAttribute('aria-checked', 'false');
    expect(within(sidebar).queryByRole('link', { name: 'Operator Overview' })).not.toBeInTheDocument();

    await user.click(toggle);
    expect(toggle).toHaveAttribute('aria-checked', 'true');
    expect(window.localStorage.getItem(OPERATOR_MODE_STORAGE_KEY)).toBe('true');

    for (const label of [
      'Operator Overview',
      'Data Flow',
      'Session Trace',
      'Brokers & Queues',
      'Services & Models',
      'Telemetry',
      'Logs & Alerts',
    ]) {
      expect(within(sidebar).getByRole('link', { name: label })).toBeInTheDocument();
    }

    await user.click(screen.getByTestId('open-upload-drawer-btn'));
    expect(onOpenUpload).toHaveBeenCalledTimes(1);

    await user.click(screen.getByTestId('mobile-upload-drawer-btn'));
    expect(onOpenUpload).toHaveBeenCalledTimes(2);
  });

  it('supports collapsing and expanding the sidebar with pinned footer dots', async () => {
    const user = userEvent.setup();

    render(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="live" apiStatus="API healthy" onOpenUploadDrawer={vi.fn()}>
          <div>Main Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    const sidebar = screen.getByTestId('app-sidebar');
    const brandBar = within(sidebar).getByTestId('sidebar-brand-bar');
    const footer = within(sidebar).getByTestId('sidebar-status-footer');
    expect(brandBar.className).toContain('h-16');
    expect(footer).toHaveAttribute('role', 'status');
    expect(footer.className).toContain('shrink-0');
    expect(footer.className).toContain('border-t');
    expect(within(footer).getByText('Live SSE')).toBeInTheDocument();
    expect(within(footer).getByText('API healthy')).toBeInTheDocument();

    const collapseToggle = within(sidebar).getByTestId('sidebar-collapse-toggle');
    expect(collapseToggle).toHaveAccessibleName('Collapse sidebar');
    expect(collapseToggle).toHaveTextContent('Collapse sidebar');
    expect(collapseToggle.compareDocumentPosition(footer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    await user.click(collapseToggle);

    expect(sidebar.className).toContain('lg:w-[76px]');
    expect(brandBar.className).toContain('h-16');
    expect(brandBar.className).not.toContain('lg:h-auto');
    expect(within(sidebar).queryByText('STUDIO')).not.toBeInTheDocument();
    expect(within(sidebar).queryByText('LIVESTREAM EXTRACTION')).not.toBeInTheDocument();

    const expandButton = within(sidebar).getByTestId('sidebar-collapse-toggle');
    expect(expandButton).toHaveAccessibleName('Expand sidebar');
    expect(expandButton.className).toContain('h-11');
    expect(expandButton.className).toContain('w-11');
    expect(expandButton.compareDocumentPosition(footer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();

    expect(within(footer).queryByText('Live SSE')).not.toBeInTheDocument();
    expect(within(footer).queryByText('API healthy')).not.toBeInTheDocument();
    expect(within(footer).getByLabelText('Live SSE')).toHaveAttribute('title', 'Live SSE');
    expect(within(footer).getByLabelText('API healthy')).toHaveAttribute('title', 'API healthy');

    await user.click(expandButton);
    expect(sidebar.className).not.toContain('lg:w-[76px]');
    expect(brandBar.className).toContain('h-16');
    expect(within(sidebar).getByText('STUDIO')).toBeInTheDocument();
    expect(within(footer).getByText('Live SSE')).toBeInTheDocument();
  });

  it('renders connection and API health dots across all status states', () => {
    const { rerender } = render(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="connecting" apiStatus="API degraded">
          <div>Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    let footer = screen.getByTestId('sidebar-status-footer');
    expect(within(footer).getByText('Connecting SSE')).toBeInTheDocument();
    expect(within(footer).getByText('API degraded')).toBeInTheDocument();
    expect(footer.querySelectorAll('.bg-amber-400')).toHaveLength(2);

    rerender(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="polling" apiStatus="API unavailable">
          <div>Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    footer = screen.getByTestId('sidebar-status-footer');
    expect(within(footer).getByText('Polling')).toBeInTheDocument();
    expect(within(footer).getByText('API unavailable')).toBeInTheDocument();
    expect(footer.querySelectorAll('.bg-slate-400')).toHaveLength(1);
    expect(footer.querySelectorAll('.bg-red-400')).toHaveLength(1);

    rerender(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="live" apiStatus="Checking API">
          <div>Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    footer = screen.getByTestId('sidebar-status-footer');
    expect(within(footer).getByText('Live SSE')).toBeInTheDocument();
    expect(within(footer).getByText('Checking API')).toBeInTheDocument();
    expect(footer.querySelectorAll('.bg-emerald-400')).toHaveLength(1);
    expect(footer.querySelectorAll('.bg-amber-400')).toHaveLength(1);
  });

  it('auto-reveals SYSTEM OPERATIONS when navigating directly to /operator/* or /telemetry', () => {
    render(
      <MemoryRouter initialEntries={['/operator/dataflow']}>
        <AppShell connection="live" apiStatus="API healthy">
          <div>Operator Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    const toggle = screen.getByTestId('operator-mode-toggle');
    expect(toggle).toHaveAttribute('aria-checked', 'true');
    expect(window.localStorage.getItem(OPERATOR_MODE_STORAGE_KEY)).toBe('true');
    expect(screen.getByRole('link', { name: 'Data Flow' })).toBeInTheDocument();
  });

  it('auto-reveals SYSTEM OPERATIONS on /telemetry route', () => {
    render(
      <MemoryRouter initialEntries={['/telemetry']}>
        <AppShell connection="polling" apiStatus="API degraded">
          <div>Telemetry Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    expect(screen.getByTestId('operator-mode-toggle')).toHaveAttribute('aria-checked', 'true');
    expect(screen.getByRole('link', { name: 'Telemetry' })).toBeInTheDocument();
  });
});
