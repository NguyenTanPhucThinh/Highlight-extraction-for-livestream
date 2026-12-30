import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import type { ExportJobSummary } from '../../shared/api/types';
import type { ExportSseEvent } from '../sessions/useSessionStream';
import { DownloadTray } from './DownloadTray';
import { DownloadTrayProvider, useDownloadTray } from './DownloadTrayContext';
import { ExportConfigModal } from './ExportConfigModal';

function Harness({
  onModalClose = vi.fn(),
  showModal = false,
}: {
  onModalClose?: () => void;
  showModal?: boolean;
}) {
  const { startZipDownload, startDirectFileDownload } = useDownloadTray();
  return (
    <div>
      <button
        type="button"
        onClick={() =>
          void startZipDownload(
            {
              scope: 'channel',
              channel_id: 'unassigned',
              include_rejected: false,
              include_thumbnails: false,
            },
            'Unassigned Uploads',
          )
        }
      >
        Start ZIP
      </button>
      <button
        type="button"
        onClick={() =>
          startDirectFileDownload('/api/v1/clips/clip-1/download', 'Highlight #1.mp4')
        }
      >
        Start MP4
      </button>
      <button
        type="button"
        onClick={() =>
          startDirectFileDownload('javascript:alert(1)', 'Unsafe file')
        }
      >
        Unsafe URL
      </button>
      <ExportConfigModal
        open={showModal}
        onClose={onModalClose}
        scope="session"
        sessionId="session-99"
        targetLabel="Flash sale session"
      />
      <DownloadTray />
    </div>
  );
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe('DownloadTray', () => {
  it('tracks ZIP lifecycle via SSE, auto-downloads exactly once on READY, supports collapse/dismiss/close', async () => {
    const user = userEvent.setup();
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    const pendingJob: ExportJobSummary = {
      job_id: 'job-sse-1',
      scope: 'channel',
      status: 'PENDING',
      total_clips: 4,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:00:00Z',
    };

    vi.spyOn(api, 'createExportJob').mockResolvedValue(pendingJob);
    vi.spyOn(api, 'getExportJob').mockResolvedValue(pendingJob);

    const { rerender } = render(
      <DownloadTrayProvider exportEvents={[]}>
        <Harness />
      </DownloadTrayProvider>,
    );

    expect(screen.queryByTestId('download-tray')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Start ZIP' }));
    const tray = await screen.findByTestId('download-tray');
    expect(tray).toHaveTextContent('Preparing 1 download...');
    expect(tray).toHaveTextContent('Unassigned Uploads');
    expect(tray).toHaveTextContent('Preparing...');

    const buildingEvent: ExportSseEvent = {
      job_id: 'job-sse-1',
      scope: 'channel',
      status: 'BUILDING',
      total_clips: 4,
      processed_clips: 2,
    };
    rerender(
      <DownloadTrayProvider exportEvents={[buildingEvent]}>
        <Harness />
      </DownloadTrayProvider>,
    );

    expect(tray).toHaveTextContent('Zipping 2 of 4 clips...');
    expect(within(tray).getByRole('progressbar')).toHaveAttribute('value', '50');
    expect(clickSpy).not.toHaveBeenCalled();

    const readyEvent: ExportSseEvent = {
      job_id: 'job-sse-1',
      scope: 'channel',
      status: 'READY',
      total_clips: 4,
      processed_clips: 4,
      file_size_bytes: 2 * 1024 * 1024,
      download_url: '/api/v1/exports/job-sse-1/download',
    };
    rerender(
      <DownloadTrayProvider exportEvents={[readyEvent]}>
        <Harness />
      </DownloadTrayProvider>,
    );

    await waitFor(() => expect(clickSpy).toHaveBeenCalledTimes(1));
    expect(tray).toHaveTextContent('1 download complete');
    expect(tray).toHaveTextContent('Ready - Downloaded (2.0 MB)');

    // Duplicate READY SSE event does NOT double-download
    rerender(
      <DownloadTrayProvider exportEvents={[{ ...readyEvent }]}>
        <Harness />
      </DownloadTrayProvider>,
    );
    expect(clickSpy).toHaveBeenCalledTimes(1);

    // Manual "Download again" works
    await user.click(within(tray).getByRole('button', { name: 'Download Unassigned Uploads again' }));
    expect(clickSpy).toHaveBeenCalledTimes(2);

    // Collapse & expand
    const collapseBtn = within(tray).getByRole('button', { name: 'Collapse downloads' });
    await user.click(collapseBtn);
    expect(within(tray).queryByTestId('download-tray-item')).not.toBeInTheDocument();
    await user.click(within(tray).getByRole('button', { name: 'Expand downloads' }));
    expect(within(tray).getByTestId('download-tray-item')).toBeInTheDocument();

    // Close tray
    await user.click(within(tray).getByRole('button', { name: 'Close downloads' }));
    expect(screen.queryByTestId('download-tray')).not.toBeInTheDocument();
  });

  it('falls back to 1500ms polling when SSE does not emit and triggers single auto-download', async () => {
    vi.useFakeTimers();
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});

    const pendingJob: ExportJobSummary = {
      job_id: 'job-poll-1',
      scope: 'channel',
      status: 'PENDING',
      total_clips: 2,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:00:00Z',
    };
    const readyJob: ExportJobSummary = {
      ...pendingJob,
      status: 'READY',
      processed_clips: 2,
      file_size_bytes: 512_000,
      download_url: '/api/v1/exports/job-poll-1/download',
    };

    vi.spyOn(api, 'createExportJob').mockResolvedValue(pendingJob);
    const getJobSpy = vi.spyOn(api, 'getExportJob').mockResolvedValue(readyJob);

    render(
      <DownloadTrayProvider>
        <Harness />
      </DownloadTrayProvider>,
    );

    await act(async () => {
      screen.getByRole('button', { name: 'Start ZIP' }).click();
    });

    expect(screen.getByTestId('download-tray')).toHaveTextContent('Preparing...');

    await act(async () => {
      await vi.advanceTimersByTimeAsync(1550);
    });

    expect(getJobSpy).toHaveBeenCalledWith('job-poll-1', expect.any(AbortSignal));
    expect(screen.getByTestId('download-tray')).toHaveTextContent('Ready - Downloaded (500 KB)');
    expect(clickSpy).toHaveBeenCalledTimes(1);
  });

  it('tracks direct MP4 downloads, retries failed ZIP jobs, and closes ExportConfigModal on submit', async () => {
    const user = userEvent.setup();
    const clickSpy = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
    const onModalClose = vi.fn();

    const createSpy = vi
      .spyOn(api, 'createExportJob')
      .mockRejectedValueOnce(new Error('Storage temporarily offline'))
      .mockResolvedValueOnce({
        job_id: 'job-retry-1',
        scope: 'channel',
        status: 'READY',
        total_clips: 1,
        processed_clips: 1,
        file_size_bytes: 120_000,
        include_thumbnails: false,
        include_rejected: false,
        download_url: '/api/v1/exports/job-retry-1/download',
        error_message: null,
        expires_at: null,
        created_at: '2026-12-30T10:00:00Z',
      })
      .mockResolvedValueOnce({
        job_id: 'job-modal-1',
        scope: 'session',
        status: 'PENDING',
        total_clips: 3,
        processed_clips: 0,
        file_size_bytes: null,
        include_thumbnails: true,
        include_rejected: false,
        download_url: null,
        error_message: null,
        expires_at: null,
        created_at: '2026-12-30T10:00:00Z',
      });

    render(
      <DownloadTrayProvider>
        <Harness showModal onModalClose={onModalClose} />
      </DownloadTrayProvider>,
    );

    // 1. Direct MP4 download (and reject unsafe URL schemes)
    await user.click(screen.getByRole('button', { name: 'Unsafe URL' }));
    expect(clickSpy).not.toHaveBeenCalled();
    expect(screen.queryByTestId('download-tray')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Start MP4' }));
    const tray = await screen.findByTestId('download-tray');
    expect(tray).toHaveTextContent('Highlight #1.mp4');
    expect(tray).toHaveTextContent('Downloaded');
    expect(clickSpy).toHaveBeenCalledTimes(1);

    // 2. Failed ZIP + Retry
    await user.click(screen.getByRole('button', { name: 'Start ZIP' }));
    expect(tray).toHaveTextContent('Storage temporarily offline');
    expect(tray).toHaveTextContent('1 complete, 1 failed');

    await user.click(within(tray).getByRole('button', { name: 'Retry' }));
    await waitFor(() => expect(tray).toHaveTextContent('Ready - Downloaded (117 KB)'));
    expect(createSpy).toHaveBeenCalledTimes(2);
    expect(clickSpy).toHaveBeenCalledTimes(2);

    // 3. ExportConfigModal submits via tray and closes cleanly
    const modal = screen.getByTestId('export-config-modal');
    await user.click(within(modal).getByRole('button', { name: 'Start ZIP Export' }));
    expect(onModalClose).toHaveBeenCalledTimes(1);
    expect(createSpy).toHaveBeenLastCalledWith({
      scope: 'session',
      session_id: 'session-99',
      channel_id: null,
      clip_ids: undefined,
      include_rejected: false,
      include_thumbnails: true,
    });
    expect(tray).toHaveTextContent('Flash sale session');
  });
});
