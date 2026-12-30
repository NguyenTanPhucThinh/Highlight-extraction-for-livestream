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

  it('renders LIVESTREAM EXTRACTION links, hides SYSTEM OPERATIONS by default, and toggles + persists Operator Mode', async () => {
    const user = userEvent.setup();
    const onOpenUpload = vi.fn();

    render(
      <MemoryRouter initialEntries={['/']}>
        <AppShell connection="live" apiStatus="API healthy" onOpenUploadDrawer={onOpenUpload}>
          <div>Main Content</div>
        </AppShell>
      </MemoryRouter>,
    );

    const sidebar = screen.getByTestId('app-sidebar');
    expect(within(sidebar).getByText('LIVESTREAM EXTRACTION')).toBeInTheDocument();
    expect(within(sidebar).getByRole('link', { name: 'Live Overview' })).toHaveAttribute('href', '/');
    expect(within(sidebar).getByRole('link', { name: 'Watched Channels' })).toHaveAttribute('href', '/channels');
    expect(within(sidebar).getByRole('link', { name: 'Livestream Sessions' })).toHaveAttribute('href', '/sessions');
    expect(within(sidebar).getByRole('link', { name: 'Shorts Library' })).toHaveAttribute('href', '/library');
    expect(within(sidebar).getByRole('link', { name: 'Downloads' })).toHaveAttribute('href', '/exports');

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
    expect(onOpenUpload).toHaveBeenCalledOnce();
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
