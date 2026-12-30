import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { channels, collectorSettings } from '../../test/fixtures';
import { ChannelsPage } from './ChannelsPage';

describe('ChannelsPage', () => {
  it('supports single add, bulk add modal, priority/group filtering & editing, skip reason badges, and concurrency cap', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'channels').mockResolvedValue([
      ...channels,
      {
        ...channels[1],
        channel_id: '22222222-3333-4444-8555-888888888888',
        unique_id: 'cooldown_shop',
        display_name: 'Cooldown Shop',
        group_name: 'beauty',
        priority: 'low',
        skip_reason: 'BACKOFF',
      },
    ]);
    vi.spyOn(api, 'getCollectorSettings').mockResolvedValue(collectorSettings);
    const updateSettings = vi.spyOn(api, 'updateCollectorSettings').mockResolvedValue({
      max_concurrent_recordings: 5,
      source: 'database',
      updated_at: '2026-12-30T10:00:00Z',
    });
    const createChannel = vi.spyOn(api, 'createChannel').mockResolvedValue({
      ...channels[1],
      channel_id: '22222222-3333-4444-8555-999999999999',
      unique_id: 'new_live',
      display_name: 'New Live',
      priority: 'high',
      group_name: 'skincare',
      skip_reason: null,
    });
    const updateChannel = vi.spyOn(api, 'updateChannel').mockResolvedValue({
      ...channels[1],
      priority: 'high',
    });
    const bulkAdd = vi.spyOn(api, 'bulkAddChannels').mockResolvedValue({
      created_count: 1,
      updated_count: 0,
      skipped_count: 1,
      invalid_count: 1,
      results: [
        { input: '@fresh_shop', unique_id: 'fresh_shop', status: 'created', channel: channels[0], error: null },
        {
          input: '@shop_live',
          unique_id: 'shop_live',
          status: 'skipped',
          channel: null,
          error: 'Channel @shop_live is already watched.',
        },
        {
          input: 'https://example.com/@bad',
          unique_id: null,
          status: 'invalid',
          channel: null,
          error: 'URL must belong to tiktok.com',
        },
      ],
    });

    render(
      <MemoryRouter>
        <ChannelsPage />
      </MemoryRouter>,
    );

    expect(await screen.findByText('@shop_live')).toBeInTheDocument();
    expect(screen.getByText('Concurrency cap')).toBeInTheDocument();
    expect(screen.getByText('Cooling down after error')).toBeInTheDocument();

    // Update runtime concurrency limit
    const capInput = screen.getByTestId('collector-concurrency-control');
    await user.clear(capInput);
    await user.type(capInput, '5');
    await user.click(screen.getByRole('button', { name: 'Save Limit' }));
    expect(updateSettings).toHaveBeenCalledWith({ max_concurrent_recordings: 5 });
    expect(await screen.findByText('Custom override')).toBeInTheDocument();

    // Filter by group
    await user.selectOptions(screen.getByLabelText('Filter by group'), 'beauty');
    expect(screen.getByText('@shop_live')).toBeInTheDocument();
    expect(screen.queryByText('@fashion_corner')).not.toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText('Filter by group'), 'all');

    // Inline priority update
    await user.selectOptions(screen.getByLabelText('Priority for @fashion_corner'), 'high');
    expect(updateChannel).toHaveBeenCalledWith(channels[1].channel_id, { priority: 'high' });

    // Single channel add with priority & group
    const addForm = screen.getByTestId('add-channel-form');
    await user.type(within(addForm).getByLabelText('TikTok @handle or LIVE URL'), '@new_live');
    await user.type(within(addForm).getByLabelText('Display name'), 'New Live');
    await user.selectOptions(within(addForm).getByLabelText('Priority'), 'high');
    await user.type(within(addForm).getByLabelText('Group'), 'skincare');
    await user.click(within(addForm).getByRole('button', { name: 'Add channel' }));
    expect(createChannel).toHaveBeenCalledWith({
      unique_id: '@new_live',
      display_name: 'New Live',
      priority: 'high',
      group_name: 'skincare',
      poll_interval_sec: 30,
      enabled: true,
    });
    expect(await screen.findByText('@new_live')).toBeInTheDocument();

    // Bulk add modal
    await user.click(screen.getByTestId('open-bulk-channels-btn'));
    const modal = screen.getByTestId('bulk-channels-modal');
    await user.type(
      within(modal).getByLabelText(/Channel handles or LIVE URLs/),
      '@fresh_shop\n@shop_live\nhttps://example.com/@bad',
    );
    await user.selectOptions(within(modal).getByLabelText('If already watched'), 'skip');
    await user.click(within(modal).getByRole('button', { name: 'Import Channels' }));
    expect(bulkAdd).toHaveBeenCalled();

    const results = await within(modal).findByTestId('bulk-channels-results');
    expect(results).toHaveTextContent('Created: 1');
    expect(results).toHaveTextContent('Skipped: 1');
    expect(results).toHaveTextContent('Invalid: 1');
    expect(results).toHaveTextContent('URL must belong to tiktok.com');
  });

  it('rejects out-of-range concurrency limits and supports channel toggle and delete', async () => {
    const user = userEvent.setup();
    vi.spyOn(api, 'channels').mockResolvedValue(channels);
    vi.spyOn(api, 'getCollectorSettings').mockResolvedValue(collectorSettings);
    const updateSettings = vi.spyOn(api, 'updateCollectorSettings');
    const updateChannel = vi.spyOn(api, 'updateChannel').mockResolvedValue({
      ...channels[0],
      enabled: false,
    });
    const deleteChannel = vi.spyOn(api, 'deleteChannel').mockResolvedValue({
      channel_id: channels[1].channel_id,
      deleted: true,
    });

    render(
      <MemoryRouter>
        <ChannelsPage />
      </MemoryRouter>,
    );

    expect(await screen.findByText('@shop_live')).toBeInTheDocument();

    // Isolated negative boundary test: 65 exceeds max 64
    const capInput = screen.getByTestId('collector-concurrency-control');
    await user.clear(capInput);
    await user.type(capInput, '65');
    await user.click(screen.getByRole('button', { name: 'Save Limit' }));
    expect(updateSettings).not.toHaveBeenCalled();

    // Toggle channel enabled/paused and delete channel
    await user.click(screen.getByRole('button', { name: 'Pause @shop_live' }));
    expect(updateChannel).toHaveBeenCalledWith(channels[0].channel_id, { enabled: false });

    await user.click(screen.getByRole('button', { name: 'Remove @fashion_corner' }));
    expect(deleteChannel).toHaveBeenCalledWith(channels[1].channel_id);
  });
});
