import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { job } from '../../test/fixtures';
import { JobDetailPage } from './JobDetailPage';

it('selects timeline clips, displays pending cuts, and searches the transcript', async () => {
  const user = userEvent.setup();
  vi.spyOn(api, 'job').mockResolvedValue(job);
  render(<MemoryRouter initialEntries={[`/jobs/${job.job_id}`]}><Routes>
    <Route path="/jobs/:jobId" element={<JobDetailPage />} />
  </Routes></MemoryRouter>);
  const clip = job.highlights[0].clip!;
  expect(await screen.findByTestId('short-clip-player')).toHaveAttribute('src', clip.stream_url);
  expect(screen.getByTestId('clip-download-link')).toHaveAttribute('href', clip.download_url);
  const pending = screen.getByRole('button', { name: /Highlight #2 at/ });
  await user.click(pending);
  expect(pending).toHaveAttribute('aria-pressed', 'true');
  expect(screen.getByText('The clip is still being cut.')).toBeInTheDocument();
  expect(screen.queryByTestId('short-clip-player')).not.toBeInTheDocument();
  await user.type(screen.getByRole('searchbox', { name: 'Search transcript' }), 'demonstrate');
  expect(screen.getByText(job.transcript_segments[1].text)).toBeInTheDocument();
  expect(screen.queryByText(job.transcript_segments[0].text)).not.toBeInTheDocument();
  await user.click(screen.getByRole('button', { name: /Highlight #1 at/ }));
  expect(screen.getByTestId('short-clip-player')).toHaveAttribute('controls');
});
