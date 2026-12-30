import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { sessionDetail, sessionProgress } from '../../test/fixtures';
import { DownloadTray } from '../exports/DownloadTray';
import { DownloadTrayProvider } from '../exports/DownloadTrayContext';
import { SessionDetailPage } from './SessionDetailPage';

afterEach(() => {
  vi.restoreAllMocks();
});

describe('SessionDetailPage', () => {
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
            explanation: null,
          },
        },
      ],
    };

    vi.spyOn(api, 'session').mockResolvedValue(pendingOnly);
    vi.spyOn(api, 'getSessionProgress').mockRejectedValue(new Error('Progress endpoint unavailable'));

    const { rerender } = render(
      <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
        <DownloadTrayProvider>
          <Routes>
            <Route path="/sessions/:sessionId" element={<SessionDetailPage />} />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    const videoEl = (await screen.findByTestId('short-clip-video')) as HTMLVideoElement;
    const pendingClip = pendingOnly.highlights[0].clip!;
    expect(videoEl).toHaveAttribute('src', pendingClip.stream_url);
    expect(screen.getByTestId('five-second-timeline')).toBeInTheDocument();
    expect(screen.getByTestId('probe-window-overlay')).toBeInTheDocument();
    expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent(/Enriching product name, price, and promo/i);
    expect(screen.getByTestId('highlight-explanation-card')).toHaveTextContent(
      'Highlight explanation is being generated...',
    );

    // Phase 2 SSE clip_enriched and clip.reviewed arrive: metadata updates in place WITHOUT remounting <video>
    rerender(
      <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
        <DownloadTrayProvider>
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
                  clipReviewedEvents={[
                    {
                      session_id: sessionDetail.session_id,
                      clip_id: pendingClip.clip_id,
                      review_status: 'APPROVED',
                      review_note: 'Reviewed via SSE',
                      reviewed_at: '2026-12-30T10:15:00Z',
                    },
                  ]}
                />
              }
            />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    expect(screen.getByTestId('short-clip-video')).toBe(videoEl);
    expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('Kem chong nang SPF50');
    expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('249.000d');
    expect(screen.getByTestId('clip-vlm-card')).toHaveTextContent('Tang mini size');
    expect(screen.getByTestId('approve-clip-btn')).toHaveAttribute('aria-pressed', 'true');

    // Switch to failed-cut highlight -> clean fallback without <video> or download link
    await user.click(screen.getByRole('button', { name: 'Select highlight #2' }));
    expect(screen.getByTestId('clip-cut-failed')).toHaveTextContent('Clip cutting failed');
    expect(screen.queryByTestId('short-clip-video')).not.toBeInTheDocument();
    expect(screen.queryByTestId('clip-download-link')).not.toBeInTheDocument();
  });

  it('renders stage progress, engagement summary, explanation evidence seek, confidence popover, review controls, VLM retry, and session ZIP modal', async () => {
    const user = userEvent.setup();
    const enrichedDetail = {
      ...sessionDetail,
      seeds: [
        ...sessionDetail.seeds,
        {
          seed_id: 'seed-covered',
          run_start_frame: 5,
          run_end_frame: 7,
          seed_frame: 7,
          seed_sec: 35,
          run_frame_count: 3,
          confidence: 0.72,
          model_version: 'model2-v1',
          status: 'SKIPPED_COVERED' as const,
          created_at: sessionDetail.started_at,
        },
      ],
      highlights: [
        {
          ...sessionDetail.highlights[0],
          clip: {
            ...sessionDetail.highlights[0].clip!,
            explanation: {
              ...sessionDetail.highlights[0].clip!.explanation!,
              uncertainties: ['Audio overlaps slightly with background music'],
            },
          },
        },
        {
          ...sessionDetail.highlights[1],
          clip: {
            ...sessionDetail.highlights[1].clip!,
            vlm_status: 'FAILED' as const,
            vlm_error: 'Timeout contacting VLM provider',
          },
        },
      ],
    };

    const progressWithRetry = {
      ...sessionProgress,
      latest_error: 'One clip timed out during AI enrichment.',
      retryable_items: [
        {
          target_type: 'clip_vlm' as const,
          target_id: enrichedDetail.highlights[1].clip!.clip_id,
          stage: 'vlm',
          error: 'Timeout contacting VLM provider',
        },
      ],
    };

    vi.spyOn(api, 'session').mockResolvedValue(enrichedDetail);
    vi.spyOn(api, 'getSessionProgress').mockResolvedValue(progressWithRetry);
    const reviewSpy = vi.spyOn(api, 'reviewClip').mockResolvedValue({
      clip_id: enrichedDetail.highlights[0].clip!.clip_id,
      review_status: 'APPROVED',
      review_note: 'Great pricing moment',
      reviewed_at: '2026-12-30T10:20:00Z',
    });
    const retryVlmSpy = vi.spyOn(api, 'retryClipVlm').mockResolvedValue({
      clip_id: enrichedDetail.highlights[1].clip!.clip_id,
      vlm_status: 'PENDING',
      queued: true,
    });
    const createExportSpy = vi.spyOn(api, 'createExportJob').mockResolvedValue({
      job_id: 'export-session-1',
      scope: 'session',
      status: 'PENDING',
      total_clips: 2,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: true,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:20:00Z',
    });
    vi.spyOn(api, 'getExportJob').mockResolvedValue({
      job_id: 'export-session-1',
      scope: 'session',
      status: 'PENDING',
      total_clips: 2,
      processed_clips: 0,
      file_size_bytes: null,
      include_thumbnails: false,
      include_rejected: false,
      download_url: null,
      error_message: null,
      expires_at: null,
      created_at: '2026-12-30T10:20:00Z',
    });

    render(
      <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
        <DownloadTrayProvider>
          <Routes>
            <Route path="/sessions/:sessionId" element={<SessionDetailPage />} />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    // Header engagement summary + Operator Trace deep links (session + clip level)
    const engagement = await screen.findByTestId('session-engagement-summary');
    expect(engagement).toHaveTextContent('610');
    expect(engagement).toHaveTextContent('220');
    expect(screen.getAllByRole('link', { name: /Inspect in Operator Trace/i })[0]).toHaveAttribute(
      'href',
      `/operator/sessions/${sessionDetail.session_id}/trace`,
    );
    expect(screen.getByTestId('clip-inspect-trace-link')).toHaveAttribute(
      'href',
      `/operator/sessions/${sessionDetail.session_id}/trace?view=highlight&clip_id=${enrichedDetail.highlights[0].clip!.clip_id}`,
    );

    // Stage-by-stage progress panel
    const stagePanel = screen.getByTestId('session-stage-progress');
    expect(stagePanel).toHaveTextContent('Capture & Segmenting');
    expect(stagePanel).toHaveTextContent('Product & Highlight AI');
    expect(stagePanel).toHaveTextContent('9s behind live');
    expect(stagePanel).toHaveTextContent('4.5x live speed');
    expect(stagePanel).toHaveTextContent('One clip timed out during AI enrichment.');

    // Human-readable seed status
    expect(screen.getByText('Skipped - covered by Highlight #1')).toBeInTheDocument();

    // Why This Highlight + clickable evidence chip seeking <video> + Uncertainties
    const explanationCard = screen.getByTestId('highlight-explanation-card');
    expect(explanationCard).toHaveTextContent('Flash Deal');
    expect(explanationCard).toHaveTextContent('Audio overlaps slightly with background music');
    const videoEl = screen.getByTestId('short-clip-video') as HTMLVideoElement;
    await user.click(within(explanationCard).getByTestId('evidence-chip'));
    expect(videoEl.currentTime).toBe(12); // 22s evidence - 10s clip actual_start_sec
    expect(screen.getByTestId('seek-indicator')).toHaveTextContent('Jumped to 00:22');

    // Confidence tier badge + calculation popover
    await user.click(screen.getByTestId('confidence-badge-btn'));
    const popover = screen.getByTestId('confidence-popover');
    expect(popover).toHaveTextContent('89% (min 55%)');
    expect(popover).toHaveTextContent('Learned');
    expect(popover).toHaveTextContent('94%');
    expect(popover).toHaveTextContent('Highest combined multimodal peak score and product clarity');

    // Review controls: note + Approve
    const reviewControls = screen.getByTestId('clip-review-controls');
    await user.type(within(reviewControls).getByLabelText('Reviewer note'), 'Great pricing moment');
    await user.click(within(reviewControls).getByTestId('approve-clip-btn'));
    expect(reviewSpy).toHaveBeenCalledWith(enrichedDetail.highlights[0].clip!.clip_id, {
      review_status: 'APPROVED',
      review_note: 'Great pricing moment',
    });

    // Switch to highlight #2 (FAILED VLM) and click Retry AI Details
    await user.click(screen.getByRole('button', { name: 'Select highlight #2' }));
    await user.click(within(screen.getByTestId('clip-vlm-card')).getByTestId('retry-vlm-btn'));
    expect(retryVlmSpy).toHaveBeenCalledWith(enrichedDetail.highlights[1].clip!.clip_id);
    expect(screen.getByTestId('highlight-explanation-card')).toHaveTextContent(
      'Highlight explanation is being generated...',
    );

    // Direct Download Session ZIP opens floating DownloadTray without modal
    await user.click(screen.getByRole('button', { name: 'Download Session ZIP' }));
    expect(createExportSpy).toHaveBeenCalledWith({
      scope: 'session',
      session_id: sessionDetail.session_id,
      include_rejected: false,
      include_thumbnails: false,
    });
    const tray = await screen.findByTestId('download-tray');
    expect(tray).toHaveTextContent('@shop_live session');
    expect(screen.queryByTestId('export-config-modal')).not.toBeInTheDocument();
  });

  it('displays explicit No data available when engagement metrics are all null', async () => {
    vi.spyOn(api, 'session').mockResolvedValue(sessionDetail);
    vi.spyOn(api, 'getSessionProgress').mockResolvedValue({
      ...sessionProgress,
      engagement_summary: {
        viewer_peak: null,
        likes_total: null,
        comments_total: null,
        gifts_total: null,
        shopping_events_total: null,
      },
    });

    render(
      <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
        <DownloadTrayProvider>
          <Routes>
            <Route path="/sessions/:sessionId" element={<SessionDetailPage />} />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    const engagement = await screen.findByTestId('session-engagement-summary');
    expect(engagement).toHaveTextContent('No data available');
  });

  it('renders DetailPageSkeleton while session details load without plain Loading... text', async () => {
    let resolveDetail!: (val: typeof sessionDetail) => void;
    const pending = new Promise<typeof sessionDetail>(resolve => {
      resolveDetail = resolve;
    });
    vi.spyOn(api, 'session').mockReturnValueOnce(pending);
    vi.spyOn(api, 'getSessionProgress').mockResolvedValue(sessionProgress);

    render(
      <MemoryRouter initialEntries={[`/sessions/${sessionDetail.session_id}`]}>
        <DownloadTrayProvider>
          <Routes>
            <Route path="/sessions/:sessionId" element={<SessionDetailPage />} />
          </Routes>
          <DownloadTray />
        </DownloadTrayProvider>
      </MemoryRouter>,
    );

    expect(screen.getByRole('status', { name: /Loading session/i })).toBeInTheDocument();
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument();

    resolveDetail(sessionDetail);
    expect(await screen.findByTestId('session-detail-view')).toBeInTheDocument();
  });
});
