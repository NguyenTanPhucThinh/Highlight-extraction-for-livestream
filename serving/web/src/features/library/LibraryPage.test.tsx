import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { libraryChannels, libraryClips, librarySessions } from '../../test/fixtures';
import { LibraryPage } from './LibraryPage';

describe('LibraryPage', () => {
  it('supports 3-level channel -> session -> clips drill-down, cross-library filters, inline preview, quick review, and ZIP export modal', async () => {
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
      job_id: 'export-selected-1',
      scope: 'selected',
      status: 'PENDING',
      total_clips: 1,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: true,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:30:00Z',
    });

    render(
      <MemoryRouter>
        <LibraryPage />
      </MemoryRouter>,
    );

    // Level 1: Channel folders including Unassigned Uploads
    const channelGrid = await screen.findByTestId('library-channel-grid');
    expect(channelGrid).toHaveTextContent('Main Shop Live');
    expect(channelGrid).toHaveTextContent('Unassigned Uploads');

    // Drill down to Level 2: Sessions inside Main Shop Live
    await user.click(screen.getByTestId(`channel-folder-${libraryChannels[0].channel_id}`));
    expect(getSessionsSpy).toHaveBeenCalledWith(libraryChannels[0].channel_id, { limit: 100 }, expect.any(AbortSignal));
    const sessionList = await screen.findByTestId('library-session-list');
    expect(sessionList).toHaveTextContent('Flash sale cotton tees');
    expect(sessionList).toHaveTextContent('Ao thun cotton form rong');

    // Sticky bar shows Export Channel (.zip)
    expect(screen.getByTestId('library-export-bar')).toHaveTextContent('Export Channel (.zip)');

    // Drill down to Level 3: Shorts grid inside session
    await user.click(within(sessionList).getByRole('button', { name: /Open Shorts/i }));
    expect(searchClipsSpy).toHaveBeenCalledWith(
      expect.objectContaining({
        channel_id: libraryChannels[0].channel_id,
        session_id: librarySessions[0].session_id,
        sort: 'newest',
      }),
      expect.any(AbortSignal),
    );

    const clipGrid = await screen.findByTestId('library-clip-grid');
    expect(clipGrid).toHaveTextContent('Ao thun cotton form rong');
    expect(clipGrid).toHaveTextContent('99.000d');

    // Inline preview modal
    await user.click(within(clipGrid).getByRole('button', { name: 'Preview' }));
    const previewModal = screen.getByTestId('clip-preview-modal');
    expect(within(previewModal).getByTestId('preview-modal-video')).toBeInTheDocument();
    expect(previewModal).toHaveTextContent('Flash Deal');
    await user.click(within(previewModal).getByRole('button', { name: 'Close' }));

    // Quick Reject toggle on clip card
    await user.click(within(clipGrid).getByRole('button', { name: /Reject Ao thun cotton form rong/i }));
    expect(reviewSpy).toHaveBeenCalledWith(libraryClips[0].clip_id, {
      review_status: 'REJECTED',
      review_note: 'Strong flash deal hook',
    });

    // Select clip checkbox and open Export Selected (.zip) modal
    await user.click(within(clipGrid).getByRole('checkbox', { name: /Select Ao thun cotton form rong/i }));
    const exportBar = screen.getByTestId('library-export-bar');
    expect(exportBar).toHaveTextContent('1 short selected');
    await user.click(within(exportBar).getByRole('button', { name: 'Export Selected (.zip)' }));

    const exportModal = screen.getByTestId('export-config-modal');
    const includeRejected = within(exportModal).getByLabelText(/Include rejected shorts/i) as HTMLInputElement;
    expect(includeRejected.checked).toBe(false);
    await user.click(within(exportModal).getByRole('button', { name: 'Start ZIP Export' }));

    expect(exportSpy).toHaveBeenCalledWith({
      scope: 'selected',
      session_id: null,
      channel_id: null,
      clip_ids: [libraryClips[0].clip_id],
      include_rejected: false,
      include_thumbnails: true,
    });
    await user.click(within(exportModal).getByRole('button', { name: 'Stay Here' }));

    // Breadcrumb back to All Channels and apply cross-library filters
    const breadcrumb = screen.getByRole('navigation', { name: 'Library breadcrumb' });
    await user.click(within(breadcrumb).getByRole('button', { name: 'All Channels' }));
    await screen.findByTestId('library-channel-grid');

    const filterBar = screen.getByTestId('cross-library-filter-bar');
    const filtersToggle = within(filterBar).getByRole('button', { name: /Filters/i });
    expect(filtersToggle).toHaveAttribute('aria-expanded', 'false');
    await user.click(filtersToggle);
    expect(filtersToggle).toHaveAttribute('aria-expanded', 'true');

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
      }),
      expect.any(AbortSignal),
    );
  });
});
