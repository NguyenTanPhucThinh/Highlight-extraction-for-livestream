import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { sessionDetail } from '../../test/fixtures';
import { SessionsListPage } from './SessionsListPage';

afterEach(() => {
  vi.restoreAllMocks();
});

describe('SessionsListPage', () => {
  it('loads 20 sessions via 21-item lookahead, supports Load more, and resets offset on status filter change', async () => {
    const user = userEvent.setup();
    const firstPage = Array.from({ length: 21 }, (_, idx) => ({
      ...sessionDetail,
      session_id: `session-${idx + 1}`,
      room_title: `Live Room #${idx + 1}`,
    }));
    const secondPage = [
      {
        ...sessionDetail,
        session_id: 'session-21',
        room_title: 'Live Room #21',
      },
    ];
    const failedPage = [
      {
        ...sessionDetail,
        session_id: 'failed-session-1',
        room_title: 'Failed Room #1',
        status: 'FAILED' as const,
      },
    ];

    const sessionsSpy = vi
      .spyOn(api, 'sessions')
      .mockResolvedValueOnce(firstPage)
      .mockResolvedValueOnce(secondPage)
      .mockResolvedValueOnce(failedPage);

    render(
      <MemoryRouter>
        <SessionsListPage />
      </MemoryRouter>,
    );

    expect(await screen.findByText('Showing 20 sessions')).toBeInTheDocument();
    expect(sessionsSpy).toHaveBeenNthCalledWith(1, { status: undefined, limit: 21, offset: 0 }, expect.any(AbortSignal));

    await user.click(screen.getByTestId('load-more-sessions'));
    expect(sessionsSpy).toHaveBeenNthCalledWith(2, { status: undefined, limit: 21, offset: 20 });
    expect(await screen.findByText('Showing 21 sessions')).toBeInTheDocument();
    expect(screen.queryByTestId('load-more-sessions')).not.toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText('Filter by status'), 'failed');
    expect(sessionsSpy).toHaveBeenNthCalledWith(3, { status: 'FAILED', limit: 21, offset: 0 }, expect.any(AbortSignal));
    expect(await screen.findByText('Showing 1 sessions')).toBeInTheDocument();
  });

  it('renders TableRowsSkeleton while loading initial sessions without plain Loading... text', async () => {
    let resolveSessions!: (val: (typeof sessionDetail)[]) => void;
    const pending = new Promise<(typeof sessionDetail)[]>(resolve => {
      resolveSessions = resolve;
    });
    vi.spyOn(api, 'sessions').mockReturnValueOnce(pending);

    render(
      <MemoryRouter>
        <SessionsListPage />
      </MemoryRouter>,
    );

    expect(screen.getByRole('status', { name: /Loading sessions/i })).toBeInTheDocument();
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument();

    resolveSessions([sessionDetail]);
    expect(await screen.findByText('Showing 1 sessions')).toBeInTheDocument();
  });
});
