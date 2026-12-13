import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { expect, it, vi } from 'vitest';
import { api, putUpload } from '../../shared/api/client';
import { BatchUploadDropzone } from './BatchUploadDropzone';
import { useParallelUpload } from './useParallelUpload';

vi.mock('../../shared/api/client', async importOriginal => ({ ...await importOriginal<typeof import('../../shared/api/client')>(),
  api: { initUpload: vi.fn(), completeUpload: vi.fn() }, putUpload: vi.fn(),
}));

it('uploads in parallel, reports individual progress, and retries confirmation without reuploading', async () => {
  const user = userEvent.setup();
  const uploaded = vi.fn();
  const pending = new Map<string, { finish: () => void; progress: (percent: number) => void }>();
  vi.mocked(api.initUpload).mockImplementation(async file => ({
    job_id: file.name, upload_url: `/put/${file.name}`, required_headers: {}, method: 'PUT',
  }));
  vi.mocked(putUpload).mockImplementation((_instructions, file, progress) => new Promise(resolve => {
    pending.set(file.name, { finish: resolve, progress });
  }));
  vi.mocked(api.completeUpload).mockRejectedValueOnce(new Error('Confirmation delayed')).mockResolvedValue({});
  function Subject() { return <BatchUploadDropzone {...useParallelUpload(uploaded)} />; }
  render(<Subject />);
  await user.upload(screen.getByLabelText('Select MP4 videos'), [
    new File(['one'], 'one.mp4', { type: 'video/mp4' }), new File(['two'], 'two.mp4', { type: 'video/mp4' }),
  ]);
  await waitFor(() => expect(pending.size).toBe(2));
  expect(api.completeUpload).not.toHaveBeenCalled();
  act(() => { pending.get('two.mp4')?.progress(67); });
  expect(screen.getByRole('progressbar', { name: 'Upload two.mp4' })).toHaveAttribute('value', '67');
  expect(screen.getByRole('progressbar', { name: 'Upload one.mp4' })).toHaveAttribute('value', '0');
  await act(async () => { pending.get('two.mp4')?.finish(); });
  expect(screen.getByText(/Confirmation delayed/)).toBeInTheDocument();
  await user.click(screen.getByRole('button', { name: 'Retry' }));
  await act(async () => { pending.get('one.mp4')?.finish(); });
  expect(api.completeUpload).toHaveBeenNthCalledWith(1, 'two.mp4', 'two.mp4');
  expect(api.completeUpload).toHaveBeenNthCalledWith(2, 'two.mp4', 'two.mp4');
  expect(api.completeUpload).toHaveBeenNthCalledWith(3, 'one.mp4', 'one.mp4');
  expect(putUpload).toHaveBeenCalledTimes(2);
  expect(uploaded).toHaveBeenCalledTimes(2);
  await user.click(screen.getByRole('button', { name: 'Clear finished' }));
  expect(screen.queryByRole('progressbar')).not.toBeInTheDocument();
});
