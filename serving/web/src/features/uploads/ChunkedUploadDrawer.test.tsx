import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { api } from '../../shared/api/client';
import { channels } from '../../test/fixtures';
import { CHUNK_SIZE_BYTES, ChunkedUploadDrawer, MAX_UPLOAD_BYTES } from './ChunkedUploadDrawer';

describe('ChunkedUploadDrawer', () => {
  it('contains zero server filesystem path inputs and validates extensions and 2 GiB cap', async () => {
    const user = userEvent.setup({ applyAccept: false });
    render(
      <MemoryRouter>
        <ChunkedUploadDrawer open onClose={() => {}} channels={channels} />
      </MemoryRouter>,
    );

    const drawer = screen.getByTestId('chunked-upload-drawer');
    expect(drawer).not.toHaveTextContent('REPLAY_DATA_DIR');
    expect(screen.queryByLabelText(/source path/i)).not.toBeInTheDocument();

    const videoInput = screen.getByLabelText('Primary MP4 video file') as HTMLInputElement;
    const badVideo = new File(['not-mp4'], 'recording.mov', { type: 'video/quicktime' });
    await user.upload(videoInput, badVideo);
    expect(await screen.findByRole('alert')).toHaveTextContent('Primary video file must be an .mp4 recording.');

    const oversized = new File(['x'], 'huge.mp4', { type: 'video/mp4' });
    Object.defineProperty(oversized, 'size', { value: MAX_UPLOAD_BYTES + 1 });
    await user.upload(videoInput, oversized);
    expect(await screen.findByRole('alert')).toHaveTextContent('exceeds the 2 GiB maximum upload size');

    // Isolated negative sidecar validation: events file must be .jsonl or .json
    const badSidecar = new File(['bad'], 'events.txt', { type: 'text/plain' });
    await user.upload(screen.getByLabelText('Chat Events (events.jsonl)'), badSidecar);
    expect(await screen.findByRole('alert')).toHaveTextContent(/jsonl|json/i);
  });

  it('uploads video chunks and optional sidecars sequentially and redirects to the new session', async () => {
    const user = userEvent.setup();
    const onClose = vi.fn();
    const onUploaded = vi.fn();

    const initUpload = vi.spyOn(api, 'initUpload').mockResolvedValue({
      upload_id: 'up-123',
      channel_id: channels[0].channel_id,
      status: 'INITIATED',
      chunk_size_bytes: 5,
      total_parts: 2,
      total_bytes: 8,
      bytes_received: 0,
      minio_prefix: 'uploads/up-123/',
      expires_at: '2027-01-01T00:00:00Z',
    });
    const uploadPart = vi.spyOn(api, 'uploadPart').mockImplementation(async (uploadId, partNumber, fileRole, body) => {
      const size = body instanceof Blob ? body.size : body.byteLength;
      return {
        upload_id: uploadId,
        file_role: fileRole,
        part_number: partNumber,
        part_bytes: size,
        etag: `etag-${fileRole}-${partNumber}`,
        bytes_received: size,
        total_bytes: 8,
        status: 'UPLOADING',
      };
    });
    const completeUpload = vi.spyOn(api, 'completeUpload').mockResolvedValue({
      upload_id: 'up-123',
      status: 'COMPLETED',
      session_id: 'sess-new-1',
    });

    render(
      <MemoryRouter initialEntries={['/sessions']}>
        <Routes>
          <Route
            path="/sessions"
            element={<ChunkedUploadDrawer open onClose={onClose} channels={channels} onUploaded={onUploaded} />}
          />
          <Route path="/sessions/:sessionId" element={<div data-testid="session-redirect-target">Redirected</div>} />
        </Routes>
      </MemoryRouter>,
    );

    await user.selectOptions(screen.getByLabelText('Channel attribution'), channels[0].channel_id);
    const mp4 = new File([new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8])], 'live_demo.mp4', { type: 'video/mp4' });
    const events = new File(['{"event":"chat"}\n'], 'events.jsonl', { type: 'application/x-ndjson' });
    await user.upload(screen.getByLabelText('Primary MP4 video file'), mp4);
    await user.upload(screen.getByLabelText('Chat Events (events.jsonl)'), events);

    await user.click(screen.getByRole('button', { name: 'Start Upload' }));

    await waitFor(() => {
      expect(screen.getByTestId('session-redirect-target')).toBeInTheDocument();
    });

    expect(initUpload).toHaveBeenCalledWith({
      channel_id: channels[0].channel_id,
      total_bytes: 8,
      chunk_size_bytes: CHUNK_SIZE_BYTES,
      files: {
        video_filename: 'live_demo.mp4',
        events_filename: 'events.jsonl',
        transcript_filename: null,
        metadata_filename: null,
      },
    });
    expect(uploadPart).toHaveBeenCalledTimes(3);
    expect(uploadPart.mock.calls[0].slice(0, 3)).toEqual(['up-123', 1, 'video']);
    expect(uploadPart.mock.calls[1].slice(0, 3)).toEqual(['up-123', 2, 'video']);
    expect(uploadPart.mock.calls[2].slice(0, 3)).toEqual(['up-123', 1, 'events']);
    expect(completeUpload).toHaveBeenCalledWith('up-123');
    expect(onUploaded).toHaveBeenCalledWith('sess-new-1');
    expect(onClose).toHaveBeenCalled();
  });

  it('supports Pause and Resume skipping already-uploaded parts', async () => {
    const user = userEvent.setup();
    let releaseFirstPart!: () => void;
    const firstPartGate = new Promise<void>(resolve => {
      releaseFirstPart = resolve;
    });

    vi.spyOn(api, 'initUpload').mockResolvedValue({
      upload_id: 'up-pause-1',
      channel_id: null,
      status: 'INITIATED',
      chunk_size_bytes: 5,
      total_parts: 2,
      total_bytes: 10,
      bytes_received: 0,
      minio_prefix: 'uploads/up-pause-1/',
      expires_at: '2027-01-01T00:00:00Z',
    });

    const uploadPart = vi.spyOn(api, 'uploadPart').mockImplementation(async (uploadId, partNumber, fileRole, body) => {
      if (partNumber === 1) {
        await firstPartGate;
      }
      const size = body instanceof Blob ? body.size : body.byteLength;
      return {
        upload_id: uploadId,
        file_role: fileRole,
        part_number: partNumber,
        part_bytes: size,
        etag: `etag-${partNumber}`,
        bytes_received: size,
        total_bytes: 10,
        status: 'UPLOADING',
      };
    });

    const getUploadStatus = vi.spyOn(api, 'getUploadStatus').mockResolvedValue({
      upload_id: 'up-pause-1',
      channel_id: null,
      status: 'UPLOADING',
      bytes_received: 5,
      total_bytes: 10,
      received_parts: [1],
      sidecars_received: [],
      session_id: null,
      error_message: null,
      expires_at: '2027-01-01T00:00:00Z',
      created_at: '2026-12-30T00:00:00Z',
      updated_at: '2026-12-30T00:00:00Z',
    });

    const completeUpload = vi.spyOn(api, 'completeUpload').mockResolvedValue({
      upload_id: 'up-pause-1',
      status: 'COMPLETED',
      session_id: 'sess-resumed',
    });

    render(
      <MemoryRouter>
        <ChunkedUploadDrawer open onClose={() => {}} channels={channels} />
      </MemoryRouter>,
    );

    const mp4 = new File([new Uint8Array(10)], 'pause_test.mp4', { type: 'video/mp4' });
    await user.upload(screen.getByLabelText('Primary MP4 video file'), mp4);
    await user.click(screen.getByRole('button', { name: 'Start Upload' }));

    const pauseBtn = await screen.findByRole('button', { name: 'Pause' });
    await user.click(pauseBtn);
    releaseFirstPart();

    expect(await screen.findByRole('button', { name: 'Resume' })).toBeInTheDocument();
    expect(uploadPart).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole('button', { name: 'Resume' }));
    await waitFor(() => {
      expect(getUploadStatus).toHaveBeenCalledWith('up-pause-1');
      expect(completeUpload).toHaveBeenCalledWith('up-pause-1');
    });
    expect(uploadPart).toHaveBeenCalledTimes(2);
    expect(uploadPart.mock.calls[1].slice(0, 3)).toEqual(['up-pause-1', 2, 'video']);
  });

  it('calls abortUpload when Cancel is clicked during an active upload', async () => {
    const user = userEvent.setup();
    let releasePart!: () => void;
    const partGate = new Promise<void>(resolve => {
      releasePart = resolve;
    });

    vi.spyOn(api, 'initUpload').mockResolvedValue({
      upload_id: 'up-cancel-1',
      channel_id: null,
      status: 'INITIATED',
      chunk_size_bytes: 5,
      total_parts: 2,
      total_bytes: 10,
      bytes_received: 0,
      minio_prefix: 'uploads/up-cancel-1/',
      expires_at: '2027-01-01T00:00:00Z',
    });

    vi.spyOn(api, 'uploadPart').mockImplementation(async (uploadId, partNumber, fileRole, body) => {
      await partGate;
      const size = body instanceof Blob ? body.size : body.byteLength;
      return {
        upload_id: uploadId,
        file_role: fileRole,
        part_number: partNumber,
        part_bytes: size,
        etag: `etag-${partNumber}`,
        bytes_received: size,
        total_bytes: 10,
        status: 'UPLOADING',
      };
    });

    const abortUpload = vi.spyOn(api, 'abortUpload').mockResolvedValue({
      upload_id: 'up-cancel-1',
      status: 'ABORTED',
      deleted_objects: 1,
    });

    render(
      <MemoryRouter>
        <ChunkedUploadDrawer open onClose={() => {}} channels={channels} />
      </MemoryRouter>,
    );

    const mp4 = new File([new Uint8Array(10)], 'cancel_test.mp4', { type: 'video/mp4' });
    await user.upload(screen.getByLabelText('Primary MP4 video file'), mp4);
    await user.click(screen.getByRole('button', { name: 'Start Upload' }));

    const cancelBtn = await screen.findByRole('button', { name: 'Cancel' });
    await user.click(cancelBtn);
    releasePart();

    await waitFor(() => {
      expect(abortUpload).toHaveBeenCalledWith('up-cancel-1');
    });
  });

  it('resets stale uploadId and error phase when clearing or replacing the video file after a chunk failure', async () => {
    const user = userEvent.setup();
    const initUpload = vi
      .spyOn(api, 'initUpload')
      .mockResolvedValueOnce({
        upload_id: 'up-failed-1',
        channel_id: null,
        status: 'INITIATED',
        chunk_size_bytes: 5,
        total_parts: 2,
        total_bytes: 10,
        bytes_received: 0,
        minio_prefix: 'uploads/up-failed-1/',
        expires_at: '2027-01-01T00:00:00Z',
      })
      .mockResolvedValueOnce({
        upload_id: 'up-fresh-2',
        channel_id: null,
        status: 'INITIATED',
        chunk_size_bytes: 6,
        total_parts: 1,
        total_bytes: 6,
        bytes_received: 0,
        minio_prefix: 'uploads/up-fresh-2/',
        expires_at: '2027-01-01T00:00:00Z',
      });

    vi.spyOn(api, 'uploadPart')
      .mockRejectedValueOnce(new Error('Network chunk failure'))
      .mockResolvedValueOnce({
        upload_id: 'up-fresh-2',
        file_role: 'video',
        part_number: 1,
        part_bytes: 6,
        etag: 'etag-fresh',
        bytes_received: 6,
        total_bytes: 6,
        status: 'UPLOADING',
      });

    const completeUpload = vi.spyOn(api, 'completeUpload').mockResolvedValue({
      upload_id: 'up-fresh-2',
      status: 'COMPLETED',
      session_id: 'sess-fresh-2',
    });

    render(
      <MemoryRouter>
        <ChunkedUploadDrawer open onClose={() => {}} channels={channels} />
      </MemoryRouter>,
    );

    const videoInput = screen.getByLabelText('Primary MP4 video file');
    const firstFile = new File([new Uint8Array(10)], 'first.mp4', { type: 'video/mp4' });
    await user.upload(videoInput, firstFile);
    await user.click(screen.getByRole('button', { name: 'Start Upload' }));

    expect(await screen.findByRole('alert')).toHaveTextContent('Network chunk failure');
    expect(screen.getByRole('button', { name: 'Retry Upload' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Cancel Upload' })).toBeInTheDocument();

    // Clearing the video file resets uploadId, error banner, and phase back to idle
    await user.click(screen.getByRole('button', { name: 'Clear' }));
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Cancel Upload' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Start Upload' })).toBeDisabled();

    // Uploading a replacement file starts a fresh upload instead of resuming the stale uploadId
    const secondFile = new File([new Uint8Array(6)], 'replacement.mp4', { type: 'video/mp4' });
    await user.upload(videoInput, secondFile);
    expect(screen.getByRole('button', { name: 'Start Upload' })).toBeEnabled();
    await user.click(screen.getByRole('button', { name: 'Start Upload' }));

    await waitFor(() => {
      expect(initUpload).toHaveBeenCalledTimes(2);
      expect(completeUpload).toHaveBeenCalledWith('up-fresh-2');
    });
  });
});
