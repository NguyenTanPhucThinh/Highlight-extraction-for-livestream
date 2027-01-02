import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation, useNavigate } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { libraryChannels, libraryClips, librarySessions } from '../../test/fixtures';
import { DownloadTray } from '../exports/DownloadTray';
import { DownloadTrayProvider } from '../exports/DownloadTrayContext';
import { LibraryPage } from './LibraryPage';

function renderLibrary() {
  return render(
    <MemoryRouter>
      <DownloadTrayProvider>
        <LibraryPage />
        <DownloadTray />
      </DownloadTrayProvider>
    </MemoryRouter>,
  );
}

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

beforeEach(() => {
  vi.stubGlobal('localStorage', createMemoryStorage());
  vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => {});
});

afterEach(() => {
  vi.restoreAllMocks();
});

describe('LibraryPage', () => {
  it('defaults to Drive table list view, supports Grid toggle + localStorage, 1-click folder/clip downloads, Unassigned ZIP, and cross-library filters', async () => {
    const user = userEvent.setup();
    const channelsWithUnassigned = [
      ...libraryChannels,
      {
        channel_id: 'unassigned',
        unique_id: 'unassigned',
        display_name: null,
        priority: 'normal' as const,
        group_name: null,
        live_status: 'OFFLINE' as const,
        session_count: 1,
        clip_count: 1,
        approved_count: 0,
        latest_session_id: 'upload-session-1',
        latest_session_at: '2026-12-29T11:00:00Z',
      },
    ];

    vi.spyOn(api, 'getLibraryChannels').mockResolvedValue(channelsWithUnassigned);
    const getSessionsSpy = vi.spyOn(api, 'getLibraryChannelSessions').mockResolvedValue(librarySessions);
    const searchClipsSpy = vi.spyOn(api, 'searchLibraryClips').mockResolvedValue({
      items: libraryClips,
      total: libraryClips.length,
      limit: 60,
      offset: 0,
    });
    const reviewSpy = vi.spyOn(api, 'reviewClip').mockResolvedValue({
      clip_id: libraryClips[0].clip_id,
      review_status: 'REJECTED',
      review_note: libraryClips[0].review_note,
      reviewed_at: '2026-12-30T10:30:00Z',
    });
    const exportSpy = vi.spyOn(api, 'createExportJob').mockResolvedValue({
      job_id: 'export-job-1',
      scope: 'channel',
      status: 'PENDING',
      total_clips: 1,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:30:00Z',
    });
    vi.spyOn(api, 'getExportJob').mockResolvedValue({
      job_id: 'export-job-1',
      scope: 'channel',
      status: 'PENDING',
      total_clips: 1,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:30:00Z',
    });

    renderLibrary();

    // Level 1: Default Drive List table including Unassigned Uploads without live_status badges
    const channelList = await screen.findByTestId('library-channel-list');
    expect(channelList).toHaveTextContent('Main Shop Live');
    expect(channelList).toHaveTextContent('Unassigned Uploads');
    expect(within(channelList).queryAllByText(/^(Recording|Live|Offline|Error)$/i)).toHaveLength(0);
    const viewToggle = screen.getByTestId('library-view-toggle');
    expect(within(viewToggle).getByRole('button', { name: 'List' })).toHaveAttribute('aria-pressed', 'true');

    // Toggle to Grid mode and verify localStorage persistence + zero live_status badges
    await user.click(within(viewToggle).getByRole('button', { name: 'Grid' }));
    expect(window.localStorage.getItem('library.viewMode')).toBe('grid');
    const channelGrid = await screen.findByTestId('library-channel-grid');
    expect(channelGrid).toHaveTextContent('Main Shop Live');
    expect(within(channelGrid).queryAllByText(/^(Recording|Live|Offline|Error)$/i)).toHaveLength(0);
    await user.click(within(viewToggle).getByRole('button', { name: 'List' }));
    expect(window.localStorage.getItem('library.viewMode')).toBe('list');
    await screen.findByTestId('library-channel-list');

    // 1-click Unassigned Uploads ZIP download WITHOUT drilling into Level 2
    await user.click(screen.getByRole('button', { name: 'Download Unassigned Uploads ZIP' }));
    expect(exportSpy).toHaveBeenCalledWith({
      scope: 'channel',
      channel_id: 'unassigned',
      include_rejected: false,
      include_thumbnails: false,
    });
    expect(getSessionsSpy).not.toHaveBeenCalled();
    const tray = await screen.findByTestId('download-tray');
    expect(tray).toHaveTextContent('Unassigned Uploads');

    // Drill down to Level 2: Sessions inside Main Shop Live
    await user.click(screen.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`));
    expect(getSessionsSpy).toHaveBeenCalledWith(
      libraryChannels[0].channel_id,
      { limit: 21, offset: 0 },
      expect.any(AbortSignal),
    );
    const sessionList = await screen.findByTestId('library-session-list');
    expect(sessionList).toHaveTextContent('Flash sale cotton tees');
    expect(sessionList).toHaveTextContent('Ao thun cotton form rong');
    expect(
      within(sessionList).queryAllByText(
        /^(Recording Live|Processing Stream|Finalizing Shorts|Ready|Partially Ready|Failed|Streaming)$/i,
      ),
    ).toHaveLength(0);

    // Action bar shows Download Channel (.zip) and Download with options...
    const actionBar = screen.getByTestId('library-export-bar');
    expect(actionBar).toHaveTextContent('Download Channel (.zip)');
    expect(actionBar).toHaveTextContent('Download with options...');

    // Drill down to Level 3: Shorts Drive table inside session
    await user.click(within(sessionList).getByTestId(`session-folder-${librarySessions[0].session_id}`));
    expect(searchClipsSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        channel_id: libraryChannels[0].channel_id,
        session_id: librarySessions[0].session_id,
        sort: 'newest',
      }),
      expect.any(AbortSignal),
    );

    const clipList = await screen.findByTestId('library-clip-list');
    expect(clipList).toHaveTextContent('Ao thun cotton form rong');
    expect(clipList).toHaveTextContent('99.000d');
    expect(within(clipList).getByRole('columnheader', { name: 'Review' })).toBeInTheDocument();
    expect(within(clipList).queryByRole('columnheader', { name: 'Status' })).not.toBeInTheDocument();
    expect(within(clipList).queryAllByText(/^AI\s+(Ready|Pending|Failed)$/i)).toHaveLength(0);
    expect(within(clipList).getByText('Approved')).toBeInTheDocument();

    // Direct MP4 download records in DownloadTray
    await user.click(within(clipList).getByRole('button', { name: 'Download Ao thun cotton form rong MP4' }));
    expect(tray).toHaveTextContent('Ao thun cotton form rong.mp4');
    expect(tray).toHaveTextContent('Downloaded');

    // Inline preview modal (zero system status badges, preserves summary, reason & review actions)
    await user.click(within(clipList).getByRole('button', { name: 'Preview' }));
    const previewModal = screen.getByTestId('clip-preview-modal');
    expect(within(previewModal).getByTestId('preview-modal-video')).toBeInTheDocument();
    expect(previewModal).toHaveTextContent('Flash Deal');
    expect(previewModal).toHaveTextContent(libraryClips[0].explanation!.summary);
    expect(previewModal).toHaveTextContent(libraryClips[0].explanation!.special_reason);
    expect(within(previewModal).getByRole('button', { name: /Approve/i })).toBeInTheDocument();
    expect(within(previewModal).getByRole('button', { name: /Reject/i })).toBeInTheDocument();
    expect(
      within(previewModal).queryAllByText(/^(AI Ready|AI Pending|AI Failed|Cut Ready|Recording|Streaming)$/i),
    ).toHaveLength(0);
    await user.click(within(previewModal).getByRole('button', { name: 'Close' }));

    // Quick Reject toggle
    await user.click(within(clipList).getByRole('button', { name: /Reject Ao thun cotton form rong/i }));
    expect(reviewSpy).toHaveBeenCalledWith(libraryClips[0].clip_id, {
      review_status: 'REJECTED',
      review_note: 'Strong flash deal hook',
    });

    // Select clip checkbox -> 1-click Download Selected (.zip) + Download with options...
    await user.click(within(clipList).getByRole('checkbox', { name: /Select Ao thun cotton form rong/i }));
    expect(screen.getByTestId('library-export-bar')).toHaveTextContent('1 short selected');
    await user.click(within(screen.getByTestId('library-export-bar')).getByRole('button', { name: 'Download with options...' }));

    const exportModal = screen.getByTestId('export-config-modal');
    const includeRejected = within(exportModal).getByLabelText(/Include rejected shorts/i) as HTMLInputElement;
    expect(includeRejected.checked).toBe(false);
    await user.click(within(exportModal).getByRole('button', { name: 'Start ZIP Export' }));

    expect(exportSpy).toHaveBeenLastCalledWith({
      scope: 'selected',
      session_id: null,
      channel_id: null,
      clip_ids: [libraryClips[0].clip_id],
      include_rejected: false,
      include_thumbnails: true,
    });
    expect(screen.queryByTestId('export-config-modal')).not.toBeInTheDocument();

    // 1-click Download Selected (.zip)
    await user.click(within(screen.getByTestId('library-export-bar')).getByRole('button', { name: 'Download Selected (.zip)' }));
    expect(exportSpy).toHaveBeenLastCalledWith({
      scope: 'selected',
      clip_ids: [libraryClips[0].clip_id],
      include_rejected: false,
      include_thumbnails: false,
    });

    // Breadcrumb back to All Channels and apply cross-library filters
    const breadcrumb = screen.getByRole('navigation', { name: 'Library breadcrumb' });
    await user.click(within(breadcrumb).getByRole('button', { name: 'All Channels' }));
    await screen.findByTestId('library-channel-list');

    const filterBar = screen.getByTestId('cross-library-filter-bar');
    const filtersToggle = within(filterBar).getByRole('button', { name: /Filters/i });
    expect(filtersToggle).toHaveAttribute('aria-expanded', 'false');
    await user.click(filtersToggle);
    expect(filtersToggle).toHaveAttribute('aria-expanded', 'true');
    expect(within(filterBar).queryByLabelText(/AI Details/i)).not.toBeInTheDocument();
    expect(within(filterBar).queryByText(/AI Details/i)).not.toBeInTheDocument();
    expect(filterBar.innerHTML).toContain('lg:grid-cols-5');
    expect(filterBar.innerHTML).not.toContain('lg:grid-cols-6');

    await user.type(within(filterBar).getByLabelText('Search shorts'), 'cotton');
    await user.selectOptions(within(filterBar).getByLabelText('Review status'), 'APPROVED');
    await user.selectOptions(within(filterBar).getByLabelText('Highlight type'), 'flash_deal');
    await user.selectOptions(within(filterBar).getByLabelText('Minimum confidence'), '0.8');
    await user.selectOptions(within(filterBar).getByLabelText('Sort shorts'), 'confidence');
    expect(filtersToggle).toHaveTextContent('4');

    expect(searchClipsSpy).toHaveBeenLastCalledWith(
      expect.objectContaining({
        q: 'cotton',
        review_status: 'APPROVED',
        highlight_type: 'flash_deal',
        min_confidence: 0.8,
        sort: 'confidence',
        limit: 24,
        offset: 0,
      }),
      expect.any(AbortSignal),
    );
    expect(searchClipsSpy.mock.calls.at(-1)?.[0]).not.toHaveProperty('vlm_status');
  });

  it('paginates Level 2 sessions (batch 20 via 21 lookahead) and Level 3 shorts (batch 24) with Load more', async () => {
    const user = userEvent.setup();
    const twentyOneSessions = Array.from({ length: 21 }, (_, idx) => ({
      ...librarySessions[0],
      session_id: `sess-${idx + 1}`,
      room_title: `Session #${idx + 1}`,
    }));
    const twentyFourClips = Array.from({ length: 24 }, (_, idx) => ({
      ...libraryClips[0],
      clip_id: `clip-${idx + 1}`,
      rank: idx + 1,
    }));

    vi.spyOn(api, 'getLibraryChannels').mockResolvedValue(libraryChannels);
    const getSessionsSpy = vi
      .spyOn(api, 'getLibraryChannelSessions')
      .mockResolvedValueOnce(twentyOneSessions)
      .mockResolvedValueOnce([
        {
          ...librarySessions[0],
          session_id: 'sess-21',
          room_title: 'Session #21',
        },
      ]);
    const searchClipsSpy = vi
      .spyOn(api, 'searchLibraryClips')
      .mockResolvedValueOnce({
        items: twentyFourClips,
        total: 25,
        limit: 24,
        offset: 0,
      })
      .mockResolvedValueOnce({
        items: [{ ...libraryClips[0], clip_id: 'clip-25', rank: 25 }],
        total: 25,
        limit: 24,
        offset: 24,
      });

    renderLibrary();

    await user.click(await screen.findByTestId(`channel-folder-${libraryChannels[0].channel_id}`));
    expect(await screen.findByText('Showing 20 sessions')).toBeInTheDocument();
    await user.click(screen.getByTestId('load-more-library-sessions'));
    expect(getSessionsSpy).toHaveBeenLastCalledWith(libraryChannels[0].channel_id, { limit: 21, offset: 20 });
    expect(await screen.findByText('Showing 21 sessions')).toBeInTheDocument();
    expect(screen.queryByTestId('load-more-library-sessions')).not.toBeInTheDocument();

    await user.click(screen.getByTestId('session-folder-sess-1'));
    expect(await screen.findByText('Showing 24 of 25 shorts')).toBeInTheDocument();
    await user.click(screen.getByTestId('load-more-library-clips'));
    expect(searchClipsSpy).toHaveBeenLastCalledWith(
      expect.objectContaining({ session_id: 'sess-1', limit: 24, offset: 24 }),
    );
    expect(await screen.findByText('Showing 25 of 25 shorts')).toBeInTheDocument();
    expect(screen.queryByTestId('load-more-library-clips')).not.toBeInTheDocument();
  });

  it('renders skeletons while library channels load without plain Loading... text', async () => {
    let resolveChannels!: (val: typeof libraryChannels) => void;
    const pending = new Promise<typeof libraryChannels>(resolve => {
      resolveChannels = resolve;
    });
    vi.spyOn(api, 'getLibraryChannels').mockReturnValueOnce(pending);

    renderLibrary();

    expect(screen.getByRole('status', { name: /Loading channels/i })).toBeInTheDocument();
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument();

    resolveChannels(libraryChannels);
    expect(await screen.findByTestId('library-channel-list')).toBeInTheDocument();
  });

  it('strips all system status badges in Grid mode across Levels 1-3 and shows finished-archive empty copy', async () => {
    const user = userEvent.setup();
    window.localStorage.setItem('library.viewMode', 'grid');

    const diverseChannels = [
      { ...libraryChannels[0], live_status: 'RECORDING' as const },
      { ...libraryChannels[0], channel_id: 'chan-live', unique_id: 'live_shop', display_name: 'Live Shop', live_status: 'LIVE' as const },
      { ...libraryChannels[0], channel_id: 'chan-off', unique_id: 'off_shop', display_name: 'Offline Shop', live_status: 'OFFLINE' as const },
      { ...libraryChannels[0], channel_id: 'chan-err', unique_id: 'err_shop', display_name: 'Error Shop', live_status: 'ERROR' as const },
    ];
    const diverseSessions = [
      { ...librarySessions[0], session_id: 's-stream', room_title: 'Stream Session', status: 'STREAMING' as const },
      { ...librarySessions[0], session_id: 's-rec', room_title: 'Rec Session', status: 'RECORDING' as const },
      { ...librarySessions[0], session_id: 's-fin', room_title: 'Fin Session', status: 'FINALIZING' as const },
      { ...librarySessions[0], session_id: 's-ready', room_title: 'Ready Session', status: 'READY' as const },
      { ...librarySessions[0], session_id: 's-part', room_title: 'Partial Session', status: 'PARTIAL' as const },
      { ...librarySessions[0], session_id: 's-fail', room_title: 'Failed Session', status: 'FAILED' as const },
    ];
    const diverseClips = [
      { ...libraryClips[0], clip_id: 'c-app', review_status: 'APPROVED' as const, vlm_status: 'READY' as const },
      { ...libraryClips[0], clip_id: 'c-rej', review_status: 'REJECTED' as const, vlm_status: 'PENDING' as const },
      { ...libraryClips[0], clip_id: 'c-unrev', review_status: 'UNREVIEWED' as const, vlm_status: 'FAILED' as const },
    ];

    vi.spyOn(api, 'getLibraryChannels')
      .mockResolvedValueOnce(diverseChannels)
      .mockResolvedValueOnce([]);
    vi.spyOn(api, 'getLibraryChannelSessions').mockResolvedValue(diverseSessions);
    vi.spyOn(api, 'searchLibraryClips').mockResolvedValue({
      items: diverseClips,
      total: diverseClips.length,
      limit: 60,
      offset: 0,
    });

    const firstRender = renderLibrary();

    const channelGrid = await screen.findByTestId('library-channel-grid');
    expect(channelGrid).toHaveTextContent('Live Shop');
    expect(within(channelGrid).queryAllByText(/^(Recording|Live|Offline|Error)$/i)).toHaveLength(0);

    await user.click(screen.getByTestId(`channel-folder-${diverseChannels[0].channel_id}`));
    const sessionGrid = await screen.findByTestId('library-session-grid');
    expect(sessionGrid).toHaveTextContent('Stream Session');
    expect(
      within(sessionGrid).queryAllByText(
        /^(Recording Live|Processing Stream|Finalizing Shorts|Ready|Partially Ready|Failed|Streaming)$/i,
      ),
    ).toHaveLength(0);

    await user.click(within(sessionGrid).getByTestId('session-folder-s-stream'));
    const clipGrid = await screen.findByTestId('library-clip-grid');
    expect(within(clipGrid).queryAllByText(/^AI\s+(Ready|Pending|Failed)$/i)).toHaveLength(0);
    expect(within(clipGrid).getByText('Approved')).toBeInTheDocument();
    expect(within(clipGrid).getByText('Rejected')).toBeInTheDocument();
    expect(within(clipGrid).getByText('Unreviewed')).toBeInTheDocument();

    firstRender.unmount();

    // Empty library copy reflects pure finished-shorts archive
    renderLibrary();
    expect(await screen.findByText(/No completed shorts in the library yet/i)).toBeInTheDocument();
    expect(screen.getByText(/Livestream Sessions/i)).toBeInTheDocument();
  });

  it('uses nested URL routes for folder navigation, browser back history, and deep links', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'getLibraryChannels').mockResolvedValue(libraryChannels);
    vi.spyOn(api, 'getLibraryChannelSessions').mockResolvedValue(librarySessions);
    vi.spyOn(api, 'searchLibraryClips').mockResolvedValue({
      items: libraryClips,
      total: libraryClips.length,
      limit: 24,
      offset: 0,
    });

    function LocationProbe() {
      const location = useLocation();
      const navigate = useNavigate();
      return (
        <div>
          <span data-testid="current-path">{location.pathname}</span>
          <button type="button" onClick={() => navigate(-1)}>
            Browser Back
          </button>
        </div>
      );
    }

    const firstRender = render(
      <MemoryRouter initialEntries={['/sessions', '/library']} initialIndex={1}>
        <DownloadTrayProvider>
          <LocationProbe />
          <Routes>
            <Route path="/sessions" element={<div>Sessions View</div>} />
            <Route path="/library" element={<LibraryPage />} />
            <Route path="/library/channels/:channelId" element={<LibraryPage />} />
            <Route path="/library/channels/:channelId/sessions/:sessionId" element={<LibraryPage />} />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    expect(screen.getByTestId('current-path')).toHaveTextContent('/library');
    await user.click(await screen.findByTestId(`channel-folder-${libraryChannels[0].channel_id}`));
    expect(screen.getByTestId('current-path')).toHaveTextContent(
      `/library/channels/${libraryChannels[0].channel_id}`,
    );
    expect(await screen.findByTestId('library-session-list')).toBeInTheDocument();

    await user.click(screen.getByTestId(`session-folder-${librarySessions[0].session_id}`));
    expect(screen.getByTestId('current-path')).toHaveTextContent(
      `/library/channels/${libraryChannels[0].channel_id}/sessions/${librarySessions[0].session_id}`,
    );
    expect(await screen.findByTestId('library-clip-list')).toBeInTheDocument();

    // Browser Back: Level 3 -> Level 2 -> Level 1 -> /sessions
    await user.click(screen.getByRole('button', { name: 'Browser Back' }));
    expect(screen.getByTestId('current-path')).toHaveTextContent(
      `/library/channels/${libraryChannels[0].channel_id}`,
    );
    expect(await screen.findByTestId('library-session-list')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Browser Back' }));
    expect(screen.getByTestId('current-path')).toHaveTextContent('/library');
    expect(await screen.findByTestId('library-channel-list')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Browser Back' }));
    expect(screen.getByTestId('current-path')).toHaveTextContent('/sessions');
    expect(screen.getByText('Sessions View')).toBeInTheDocument();

    firstRender.unmount();

    // Direct deep-link mount at Level 3 loads clips and breadcrumb directly
    render(
      <MemoryRouter
        initialEntries={[
          `/library/channels/${libraryChannels[0].channel_id}/sessions/${librarySessions[0].session_id}`,
        ]}
      >
        <DownloadTrayProvider>
          <LibraryPage />
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    expect(await screen.findByTestId('library-clip-list')).toBeInTheDocument();
    const breadcrumb = screen.getByRole('navigation', { name: 'Library breadcrumb' });
    expect(within(breadcrumb).getByRole('button', { name: 'Main Shop Live' })).toBeInTheDocument();
    expect(within(breadcrumb).getByText('Flash sale cotton tees')).toBeInTheDocument();
  });
});
