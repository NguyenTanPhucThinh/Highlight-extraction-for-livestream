import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { exportJobs } from '../../test/fixtures';
import { ExportsPage } from './ExportsPage';

describe('ExportsPage', () => {
  it('renders export jobs, progress, options, expiry countdown, Download ZIP, expandable errors, and Delete action', async () => {
    const user = userEvent.setup();
    const buildingJob = {
      ...exportJobs[0],
      job_id: 'f1234567-89ab-4cde-8012-112233445577',
      scope: 'selected' as const,
      status: 'BUILDING' as const,
      total_clips: 4,
      processed_clips: 2,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: true,
      download_url: null,
    };
    const failedJob = {
      ...exportJobs[0],
      job_id: 'a1234567-89ab-4cde-8012-112233445588',
      scope: 'channel' as const,
      status: 'FAILED' as const,
      total_clips: 3,
      processed_clips: 1,
      file_size_bytes: null,
      include_thumbnails: true,
      include_rejected: false,
      download_url: null,
      error_message: 'MinIO bucket write timed out during archive upload.',
    };

    vi.spyOn(api, 'listExportJobs').mockResolvedValue([exportJobs[0], buildingJob, failedJob]);
    const deleteSpy = vi.spyOn(api, 'deleteExportJob').mockResolvedValue({
      job_id: failedJob.job_id,
      deleted: true,
    });

    render(
      <MemoryRouter>
        <ExportsPage />
      </MemoryRouter>,
    );

    const list = await screen.findByTestId('exports-list');
    const cards = within(list).getAllByTestId('export-job-card');
    expect(cards).toHaveLength(3);

    // Ready job
    expect(cards[0]).toHaveTextContent('Full session');
    expect(cards[0]).toHaveTextContent('Ready');
    expect(cards[0]).toHaveTextContent('2 / 2 shorts packaged');
    expect(cards[0]).toHaveTextContent('With thumbnails');
    expect(cards[0]).toHaveTextContent('Expires in');
    expect(within(cards[0]).getByRole('link', { name: /Download ZIP/i })).toHaveAttribute(
      'href',
      `/api/v1/exports/${exportJobs[0].job_id}/download`,
    );

    // Building job
    expect(cards[1]).toHaveTextContent('Selected shorts');
    expect(cards[1]).toHaveTextContent('Building ZIP');
    expect(cards[1]).toHaveTextContent('Calculating...');
    expect(cards[1]).toHaveTextContent('Includes rejected');
    expect(within(cards[1]).queryByRole('link', { name: /Download ZIP/i })).not.toBeInTheDocument();

    // Failed job with expandable error details + Delete
    expect(cards[2]).toHaveTextContent('Channel archive');
    expect(cards[2]).toHaveTextContent('Failed');
    await user.click(within(cards[2]).getByText('View error details'));
    expect(cards[2]).toHaveTextContent('MinIO bucket write timed out during archive upload.');

    await user.click(within(cards[2]).getByRole('button', { name: `Delete export ${failedJob.job_id}` }));
    expect(deleteSpy).toHaveBeenCalledWith(failedJob.job_id);
    expect(within(list).getAllByTestId('export-job-card')).toHaveLength(2);
  });
});
