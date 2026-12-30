import { CheckCircle2, FileText, Film, Pause, Play, Trash2, Upload, XCircle } from 'lucide-react';
import { useEffect, useRef, useState, type DragEvent } from 'react';
import { useNavigate } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { ChannelSummary, UploadFileRole } from '../../shared/api/types';
import { byteLabel, durationLabel } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { Modal } from '../../shared/ui/modal';
import { Progress } from '../../shared/ui/progress';

export const CHUNK_SIZE_BYTES = 8 * 1024 * 1024;
export const MAX_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024;

type UploadPhase = 'idle' | 'uploading' | 'paused' | 'completing' | 'error';

function hasExtension(filename: string, extensions: string[]): boolean {
  const lower = filename.trim().toLowerCase();
  return extensions.some(ext => lower.endsWith(ext));
}

export function ChunkedUploadDrawer({
  open,
  onClose,
  channels: channelsProp,
  onUploaded,
}: {
  open: boolean;
  onClose: () => void;
  channels?: ChannelSummary[];
  onUploaded?: (sessionId: string) => void;
}) {
  const navigate = useNavigate();
  const [channels, setChannels] = useState<ChannelSummary[]>(channelsProp ?? []);
  const [selectedChannelId, setSelectedChannelId] = useState('');

  const [videoFile, setVideoFile] = useState<File | null>(null);
  const [videoDurationSec, setVideoDurationSec] = useState<number | null>(null);
  const [eventsFile, setEventsFile] = useState<File | null>(null);
  const [transcriptFile, setTranscriptFile] = useState<File | null>(null);
  const [metadataFile, setMetadataFile] = useState<File | null>(null);

  const [dragActive, setDragActive] = useState(false);
  const [phase, setPhase] = useState<UploadPhase>('idle');
  const [error, setError] = useState('');

  const [uploadId, setUploadId] = useState<string | null>(null);
  const [totalParts, setTotalParts] = useState(0);
  const [chunkSizeBytes, setChunkSizeBytes] = useState(CHUNK_SIZE_BYTES);
  const [uploadedParts, setUploadedParts] = useState<number[]>([]);
  const [uploadedSidecars, setUploadedSidecars] = useState<UploadFileRole[]>([]);
  const [videoBytesUploaded, setVideoBytesUploaded] = useState(0);
  const [sidecarBytesUploaded, setSidecarBytesUploaded] = useState(0);

  const abortRef = useRef<AbortController | null>(null);
  const videoInputRef = useRef<HTMLInputElement | null>(null);
  const pauseRequestedRef = useRef(false);
  const cancelRequestedRef = useRef(false);

  useEffect(() => {
    if (channelsProp) {
      setChannels(channelsProp);
    }
  }, [channelsProp]);

  useEffect(() => {
    if (!open || channelsProp) return;
    const controller = new AbortController();
    api
      .channels(controller.signal)
      .then(rows => {
        if (!controller.signal.aborted) setChannels(rows);
      })
      .catch(() => {});
    return () => controller.abort();
  }, [open, channelsProp]);

  useEffect(() => {
    if (!videoFile || typeof URL.createObjectURL !== 'function') {
      setVideoDurationSec(null);
      return;
    }
    const objectUrl = URL.createObjectURL(videoFile);
    const probe = document.createElement('video');
    probe.preload = 'metadata';
    probe.onloadedmetadata = () => {
      if (Number.isFinite(probe.duration) && probe.duration > 0) {
        setVideoDurationSec(probe.duration);
      }
      URL.revokeObjectURL(objectUrl);
    };
    probe.onerror = () => {
      URL.revokeObjectURL(objectUrl);
    };
    probe.src = objectUrl;
    return () => {
      probe.onloadedmetadata = null;
      probe.onerror = null;
      URL.revokeObjectURL(objectUrl);
    };
  }, [videoFile]);

  function resetUploadSessionState() {
    setPhase('idle');
    setError('');
    setUploadId(null);
    setTotalParts(0);
    setChunkSizeBytes(CHUNK_SIZE_BYTES);
    setUploadedParts([]);
    setUploadedSidecars([]);
    setVideoBytesUploaded(0);
    setSidecarBytesUploaded(0);
  }

  function clearVideoFile() {
    if (phase === 'uploading' || phase === 'completing' || phase === 'paused') return;
    setVideoFile(null);
    setVideoDurationSec(null);
    if (videoInputRef.current) {
      videoInputRef.current.value = '';
    }
    resetUploadSessionState();
  }

  function resetAll() {
    abortRef.current?.abort();
    abortRef.current = null;
    pauseRequestedRef.current = false;
    cancelRequestedRef.current = false;
    setVideoFile(null);
    setVideoDurationSec(null);
    if (videoInputRef.current) {
      videoInputRef.current.value = '';
    }
    setEventsFile(null);
    setTranscriptFile(null);
    setMetadataFile(null);
    resetUploadSessionState();
  }

  function validateAndAssignFile(role: UploadFileRole, file: File | null) {
    if (!file || phase === 'uploading' || phase === 'completing' || phase === 'paused') return;
    setError('');
    if (role === 'video') {
      if (!hasExtension(file.name, ['.mp4'])) {
        setError('Primary video file must be an .mp4 recording.');
        return;
      }
      if (file.size <= 0) {
        setError('Selected video file is empty.');
        return;
      }
      if (file.size > MAX_UPLOAD_BYTES) {
        setError('Video file exceeds the 2 GiB maximum upload size.');
        return;
      }
      setVideoFile(file);
      resetUploadSessionState();
      return;
    }
    if (role === 'events') {
      if (!hasExtension(file.name, ['.jsonl'])) {
        setError('Chat events file must use the .jsonl extension.');
        return;
      }
      setEventsFile(file);
      return;
    }
    if (role === 'transcript') {
      if (!hasExtension(file.name, ['.json', '.jsonl'])) {
        setError('Transcript file must use the .json or .jsonl extension.');
        return;
      }
      setTranscriptFile(file);
      return;
    }
    if (!hasExtension(file.name, ['.json'])) {
      setError('Session metadata file must use the .json extension.');
      return;
    }
    setMetadataFile(file);
  }

  function handleDrop(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    setDragActive(false);
    if (phase === 'uploading' || phase === 'completing' || phase === 'paused') return;
    const files = Array.from(event.dataTransfer.files);
    for (const file of files) {
      const lower = file.name.toLowerCase();
      if (lower.endsWith('.mp4')) {
        validateAndAssignFile('video', file);
      } else if (lower.includes('transcript') && (lower.endsWith('.json') || lower.endsWith('.jsonl'))) {
        validateAndAssignFile('transcript', file);
      } else if (lower.endsWith('.jsonl')) {
        validateAndAssignFile('events', file);
      } else if (lower.endsWith('.json')) {
        validateAndAssignFile('metadata', file);
      } else {
        setError(`Unsupported file "${file.name}". Drop an .mp4 video or .jsonl / .json sidecar.`);
      }
    }
  }

  async function executeUploadSequence({
    activeUploadId,
    activeChunkSize,
    activeTotalParts,
    initialParts,
    initialSidecars,
  }: {
    activeUploadId: string;
    activeChunkSize: number;
    activeTotalParts: number;
    initialParts: number[];
    initialSidecars: UploadFileRole[];
  }) {
    if (!videoFile) return;
    pauseRequestedRef.current = false;
    cancelRequestedRef.current = false;
    const controller = new AbortController();
    abortRef.current = controller;
    setPhase('uploading');
    setError('');

    const completedParts = new Set<number>(initialParts);
    const completedSidecars = new Set<UploadFileRole>(initialSidecars);

    const sidecarEntries: Array<{ role: UploadFileRole; file: File }> = [];
    if (eventsFile) sidecarEntries.push({ role: 'events', file: eventsFile });
    if (transcriptFile) sidecarEntries.push({ role: 'transcript', file: transcriptFile });
    if (metadataFile) sidecarEntries.push({ role: 'metadata', file: metadataFile });

    const computeCompletedVideoBytes = () => {
      let bytes = 0;
      for (const part of completedParts) {
        const start = (part - 1) * activeChunkSize;
        const end = Math.min(videoFile.size, part * activeChunkSize);
        bytes += Math.max(0, end - start);
      }
      return bytes;
    };

    const computeCompletedSidecarBytes = () => {
      let bytes = 0;
      for (const entry of sidecarEntries) {
        if (completedSidecars.has(entry.role)) bytes += entry.file.size;
      }
      return bytes;
    };

    setVideoBytesUploaded(computeCompletedVideoBytes());
    setSidecarBytesUploaded(computeCompletedSidecarBytes());

    try {
      for (let partNumber = 1; partNumber <= activeTotalParts; partNumber += 1) {
        if (completedParts.has(partNumber)) continue;
        if (pauseRequestedRef.current || cancelRequestedRef.current || controller.signal.aborted) {
          if (!cancelRequestedRef.current) setPhase('paused');
          return;
        }
        const start = (partNumber - 1) * activeChunkSize;
        const end = Math.min(videoFile.size, partNumber * activeChunkSize);
        const chunk = videoFile.slice(start, end);
        const baseBytes = computeCompletedVideoBytes();

        await api.uploadPart(activeUploadId, partNumber, 'video', chunk, {
          signal: controller.signal,
          onProgress: loaded => {
            setVideoBytesUploaded(Math.min(videoFile.size, baseBytes + loaded));
          },
        });

        completedParts.add(partNumber);
        setUploadedParts([...completedParts]);
        setVideoBytesUploaded(computeCompletedVideoBytes());

        if (pauseRequestedRef.current || cancelRequestedRef.current || controller.signal.aborted) {
          if (!cancelRequestedRef.current) setPhase('paused');
          return;
        }
      }

      for (const entry of sidecarEntries) {
        if (completedSidecars.has(entry.role)) continue;
        if (pauseRequestedRef.current || cancelRequestedRef.current || controller.signal.aborted) {
          if (!cancelRequestedRef.current) setPhase('paused');
          return;
        }
        const baseSidecarBytes = computeCompletedSidecarBytes();
        await api.uploadPart(activeUploadId, 1, entry.role, entry.file, {
          signal: controller.signal,
          onProgress: loaded => {
            setSidecarBytesUploaded(baseSidecarBytes + loaded);
          },
        });
        completedSidecars.add(entry.role);
        setUploadedSidecars([...completedSidecars]);
        setSidecarBytesUploaded(computeCompletedSidecarBytes());
      }

      if (pauseRequestedRef.current || cancelRequestedRef.current || controller.signal.aborted) {
        if (!cancelRequestedRef.current) setPhase('paused');
        return;
      }

      setPhase('completing');
      const result = await api.completeUpload(activeUploadId);
      resetAll();
      onClose();
      onUploaded?.(result.session_id);
      navigate(`/sessions/${result.session_id}`);
    } catch (reason) {
      if (cancelRequestedRef.current) return;
      if (pauseRequestedRef.current || (reason instanceof Error && reason.name === 'AbortError')) {
        setPhase('paused');
        return;
      }
      setPhase('error');
      setError(errorMessage(reason));
    }
  }

  async function handleStart() {
    if (!videoFile) {
      setError('Select a required .mp4 video file before starting the upload.');
      return;
    }
    setError('');
    setPhase('uploading');
    try {
      const init = await api.initUpload({
        channel_id: selectedChannelId || null,
        total_bytes: videoFile.size,
        chunk_size_bytes: CHUNK_SIZE_BYTES,
        files: {
          video_filename: videoFile.name,
          events_filename: eventsFile?.name ?? null,
          transcript_filename: transcriptFile?.name ?? null,
          metadata_filename: metadataFile?.name ?? null,
        },
      });
      setUploadId(init.upload_id);
      setTotalParts(init.total_parts);
      setChunkSizeBytes(init.chunk_size_bytes);
      setUploadedParts([]);
      setUploadedSidecars([]);
      await executeUploadSequence({
        activeUploadId: init.upload_id,
        activeChunkSize: init.chunk_size_bytes,
        activeTotalParts: init.total_parts,
        initialParts: [],
        initialSidecars: [],
      });
    } catch (reason) {
      setPhase('error');
      setError(errorMessage(reason));
    }
  }

  function handlePause() {
    pauseRequestedRef.current = true;
    abortRef.current?.abort();
    setPhase('paused');
  }

  async function handleResume() {
    if (!uploadId || !videoFile) return;
    setError('');
    setPhase('uploading');
    try {
      const status = await api.getUploadStatus(uploadId);
      setUploadedParts(status.received_parts);
      setUploadedSidecars(status.sidecars_received);
      const effectiveTotalParts = totalParts || Math.max(1, Math.ceil(videoFile.size / chunkSizeBytes));
      await executeUploadSequence({
        activeUploadId: uploadId,
        activeChunkSize: chunkSizeBytes,
        activeTotalParts: effectiveTotalParts,
        initialParts: status.received_parts,
        initialSidecars: status.sidecars_received,
      });
    } catch (reason) {
      setPhase('error');
      setError(errorMessage(reason));
    }
  }

  async function handleCancel() {
    cancelRequestedRef.current = true;
    abortRef.current?.abort();
    const targetUploadId = uploadId;
    if (targetUploadId) {
      try {
        await api.abortUpload(targetUploadId);
      } catch {
        // Ignore cleanup errors if already aborted/expired.
      }
    }
    resetAll();
  }

  const totalSidecarBytes = (eventsFile?.size ?? 0) + (transcriptFile?.size ?? 0) + (metadataFile?.size ?? 0);
  const totalBytes = (videoFile?.size ?? 0) + totalSidecarBytes;
  const uploadedTotalBytes = videoBytesUploaded + sidecarBytesUploaded;
  const totalPercent = totalBytes > 0 ? Math.min(100, Math.round((uploadedTotalBytes / totalBytes) * 100)) : 0;
  const videoPercent = videoFile && videoFile.size > 0 ? Math.min(100, Math.round((videoBytesUploaded / videoFile.size) * 100)) : 0;
  const isLocked = phase === 'uploading' || phase === 'completing';

  return (
    <Modal
      open={open}
      onClose={onClose}
      variant="drawer"
      title="Import Existing Video"
      description="Upload a recorded livestream MP4 and optional sidecar files directly from your computer."
      dataTestId="chunked-upload-drawer"
    >
      <div className="space-y-5">
        <label className="grid gap-1 text-xs font-medium text-muted">
          Channel attribution
          <select
            aria-label="Channel attribution"
            className="field"
            value={selectedChannelId}
            onChange={event => setSelectedChannelId(event.target.value)}
            disabled={isLocked || phase === 'paused'}
          >
            <option value="">Unassigned Uploads</option>
            {channels.map(channel => (
              <option key={channel.channel_id} value={channel.channel_id}>
                @{channel.unique_id}
                {channel.display_name ? ` (${channel.display_name})` : ''}
              </option>
            ))}
          </select>
        </label>

        <div
          data-testid="upload-dropzone"
          onDragOver={event => {
            event.preventDefault();
            setDragActive(true);
          }}
          onDragLeave={() => setDragActive(false)}
          onDrop={handleDrop}
          className={`rounded-xl border-2 border-dashed p-5 text-center transition-colors ${
            dragActive ? 'border-accent bg-blue-50/60' : 'border-line bg-canvas'
          }`}
        >
          <Upload size={22} className="mx-auto text-accent" aria-hidden="true" />
          <p className="mt-2 text-sm font-semibold text-ink">Drag and drop files here</p>
          <p className="mt-1 text-xs text-muted">
            Required: .mp4 video (up to 2 GiB). Optional: events.jsonl, transcript.jsonl, session.json.
          </p>
        </div>

        <div className="space-y-3">
          <div className="rounded-lg border border-line bg-surface p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <Film size={16} className="text-accent" aria-hidden="true" />
                <span className="text-sm font-semibold">Livestream Video (.mp4)</span>
                <span className="rounded-full bg-blue-50 px-2 py-0.5 text-[11px] font-semibold text-blue-800">
                  Required
                </span>
              </div>
              {videoFile && !isLocked && phase !== 'paused' && (
                <button
                  type="button"
                  className="inline-flex min-h-11 items-center gap-1 text-xs font-medium text-muted hover:text-red-700"
                  onClick={clearVideoFile}
                >
                  <Trash2 size={13} aria-hidden="true" /> Clear
                </button>
              )}
            </div>
            <label className="mt-2 block text-xs text-muted">
              <span className="sr-only">Choose MP4 video file</span>
              <input
                ref={videoInputRef}
                type="file"
                aria-label="Primary MP4 video file"
                accept=".mp4,video/mp4"
                disabled={isLocked || phase === 'paused'}
                onChange={event => validateAndAssignFile('video', event.target.files?.[0] ?? null)}
                className="block w-full text-xs text-muted file:mr-3 file:min-h-11 file:rounded-lg file:border file:border-line file:bg-canvas file:px-3 file:text-xs file:font-semibold file:text-ink"
              />
            </label>
            {videoFile && (
              <div className="mt-2 space-y-1.5 text-xs">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="font-medium text-ink [overflow-wrap:anywhere]">{videoFile.name}</span>
                  <span className="numeric text-muted">
                    {byteLabel(videoFile.size)}
                    {videoDurationSec !== null ? ` - ${durationLabel(videoDurationSec)}` : ''}
                  </span>
                </div>
                {(phase !== 'idle' || uploadedParts.length > 0) && (
                  <div className="space-y-1">
                    <Progress value={videoPercent} aria-label="Video upload progress" />
                    <p className="numeric text-[11px] text-muted">
                      {uploadedParts.length}/{totalParts || 1} parts ({videoPercent}%)
                    </p>
                  </div>
                )}
              </div>
            )}
          </div>

          {(
            [
              {
                role: 'events' as const,
                label: 'Chat Events (events.jsonl)',
                accept: '.jsonl',
                file: eventsFile,
                clear: () => setEventsFile(null),
              },
              {
                role: 'transcript' as const,
                label: 'Transcript (transcript.jsonl / .json)',
                accept: '.json,.jsonl',
                file: transcriptFile,
                clear: () => setTranscriptFile(null),
              },
              {
                role: 'metadata' as const,
                label: 'Session Metadata (session.json)',
                accept: '.json',
                file: metadataFile,
                clear: () => setMetadataFile(null),
              },
            ] as const
          ).map(item => (
            <div key={item.role} className="rounded-lg border border-line bg-surface p-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <FileText size={15} className="text-muted" aria-hidden="true" />
                  <span className="text-xs font-semibold text-ink">{item.label}</span>
                  <span className="rounded-full bg-slate-100 px-2 py-0.5 text-[11px] font-medium text-muted">
                    Optional
                  </span>
                </div>
                {item.file && !isLocked && phase !== 'paused' && (
                  <button
                    type="button"
                    className="inline-flex min-h-11 items-center gap-1 text-xs font-medium text-muted hover:text-red-700"
                    onClick={item.clear}
                  >
                    <Trash2 size={13} aria-hidden="true" /> Clear
                  </button>
                )}
              </div>
              <input
                type="file"
                aria-label={item.label}
                accept={item.accept}
                disabled={isLocked || phase === 'paused'}
                onChange={event => validateAndAssignFile(item.role, event.target.files?.[0] ?? null)}
                className="mt-2 block w-full text-xs text-muted file:mr-3 file:min-h-11 file:rounded-lg file:border file:border-line file:bg-canvas file:px-3 file:text-xs file:font-semibold file:text-ink"
              />
              {item.file && (
                <div className="mt-1.5 flex items-center justify-between text-xs text-muted">
                  <span className="truncate font-medium text-ink">{item.file.name}</span>
                  <span className="numeric flex items-center gap-1">
                    {byteLabel(item.file.size)}
                    {uploadedSidecars.includes(item.role) && (
                      <CheckCircle2 size={13} className="text-ready" aria-label="Uploaded" />
                    )}
                  </span>
                </div>
              )}
            </div>
          ))}
        </div>

        {(phase !== 'idle' || uploadedParts.length > 0) && (
          <div className="space-y-1.5 rounded-lg border border-line bg-canvas p-3" data-testid="upload-total-progress">
            <div className="flex items-center justify-between text-xs font-semibold">
              <span>
                {phase === 'completing'
                  ? 'Finalizing upload and starting extraction...'
                  : phase === 'paused'
                    ? 'Upload paused'
                    : 'Total upload progress'}
              </span>
              <span className="numeric">{totalPercent}%</span>
            </div>
            <Progress value={totalPercent} aria-label="Total upload progress" />
            <p className="numeric text-[11px] text-muted">
              {byteLabel(uploadedTotalBytes)} of {byteLabel(totalBytes)}
            </p>
          </div>
        )}

        {error && (
          <p role="alert" className="rounded-lg bg-red-50 px-3 py-2 text-xs text-red-800">
            {error}
          </p>
        )}

        <div className="flex flex-wrap items-center justify-end gap-2 border-t border-line pt-4">
          {phase === 'idle' || phase === 'error' ? (
            <>
              {uploadId && (
                <Button type="button" variant="outline" onClick={() => void handleCancel()}>
                  <XCircle size={15} aria-hidden="true" />
                  Cancel Upload
                </Button>
              )}
              <Button
                type="button"
                onClick={() => void (uploadId && phase === 'error' ? handleResume() : handleStart())}
                disabled={!videoFile}
              >
                <Upload size={15} aria-hidden="true" />
                {uploadId && phase === 'error' ? 'Retry Upload' : 'Start Upload'}
              </Button>
            </>
          ) : null}

          {phase === 'uploading' && (
            <>
              <Button type="button" variant="outline" onClick={handlePause}>
                <Pause size={15} aria-hidden="true" />
                Pause
              </Button>
              <Button type="button" variant="danger" onClick={() => void handleCancel()}>
                <XCircle size={15} aria-hidden="true" />
                Cancel
              </Button>
            </>
          )}

          {phase === 'paused' && (
            <>
              <Button type="button" variant="danger" onClick={() => void handleCancel()}>
                <XCircle size={15} aria-hidden="true" />
                Cancel
              </Button>
              <Button type="button" onClick={() => void handleResume()}>
                <Play size={15} aria-hidden="true" />
                Resume
              </Button>
            </>
          )}

          {phase === 'completing' && (
            <Button type="button" disabled>
              Finalizing...
            </Button>
          )}
        </div>
      </div>
    </Modal>
  );
}
