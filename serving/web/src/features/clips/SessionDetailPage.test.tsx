import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { sessionDetail } from '../../test/fixtures';
import { SessionDetailPage } from './SessionDetailPage';

it('renders 5s timeline, seeds, 2-phase VLM enrichment without remounting video, and failed cut fallback', async () => {
  const user = userEvent.setup();
  const pendingOnly = {
    ...sessionDetail,
    highlights: [
      {
        ...sessionDetail.highlights[1],
        highlight_id: 'first',
        rank: 1,
        source_seed_id: 'seed-1',
      },
      {
        ...sessionDetail.highlights[0],
        highlight_id: 'failed-hl',
        rank: 2,
        clip: {
          ...sessionDetail.highlights[0].clip!,
          clip_id: 'failed-clip-id',
          cut_status: 'FAILED' as const,
          cut_error: 'CutTimeoutError',
          stream_url: null,
          download_url: null,
          vlm_status: 'FAILED' as const,
          product: null,
        },
      },
    ],
  };

  vi.spyOn(api, 'session').mockResolvedValue(pendingOnly);

  const { rerender } = render(
    <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
      <Routes>
        <Route path="/sessions/:sessionId" element={<SessionDetailPage />} />
      </Routes>
    </MemoryRouter>,
  );

  const videoEl = await screen.findByTestId('short-clip-video');
  const pendingClip = pendingOnly.highlights[0].clip!;
  expect(videoEl).toHaveAttribute('src', pendingClip.stream_url);
  expect(screen.getByTestId('five-second-timeline')).toBeInTheDocument();
  expect(screen.getByTestId('probe-window-overlay')).toBeInTheDocument();
  expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent(/Enriching product name, price, and promo/i);

  // Phase 2 SSE clip_enriched arrives: product metadata updates in place WITHOUT remounting <video>
  rerender(
    <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
      <Routes>
        <Route
          path="/sessions/:sessionId"
          element={
            <SessionDetailPage
              clipEnrichedEvents={[
                {
                  session_id: sessionDetail.session_id,
                  clip_id: pendingClip.clip_id,
                  highlight_id: 'first',
                  vlm_status: 'READY',
                  product_name: 'Kem chong nang SPF50',
                  price_text: '249.000d',
                  promo_text: 'Tang mini size',
                  image_url: `/api/v1/clips/${pendingClip.clip_id}/product-image`,
                },
              ]}
            />
          }
        />
      </Routes>
    </MemoryRouter>,
  );

  expect(screen.getByTestId('short-clip-video')).toBe(videoEl);
  expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('Kem chong nang SPF50');
  expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('249.000d');
  expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('Tang mini size');

  // Switch to failed-cut highlight -> clean fallback without <video> or download link
  await user.click(screen.getByRole('button', { name: 'Select highlight #2' }));
  expect(screen.getByTestId('clip-cut-failed')).toHaveTextContent('Clip cutting failed');
  expect(screen.queryByTestId('short-clip-video')).not.toBeInTheDocument();
  expect(screen.queryByTestId('clip-download-link')).not.toBeInTheDocument();
});
