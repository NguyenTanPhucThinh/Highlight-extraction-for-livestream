import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { api, apiUrl, errorMessage } from '../../shared/api/client';
import type { ExportCreatePayload, ExportJobSummary } from '../../shared/api/types';
import type { ExportSseEvent } from '../sessions/useSessionStream';

export type DownloadTrayItemKind = 'zip' | 'file';

export type DownloadTrayItemStatus =
  | 'PENDING'
  | 'BUILDING'
  | 'READY'
  | 'FAILED'
  | 'DOWNLOADING'
  | 'DOWNLOADED';

export interface DownloadTrayItem {
  id: string;
  kind: DownloadTrayItemKind;
  label: string;
  status: DownloadTrayItemStatus;
  jobId?: string;
  payload?: ExportCreatePayload;
  totalClips?: number;
  processedClips?: number;
  fileSizeBytes?: number | null;
  downloadUrl?: string | null;
  errorMessage?: string | null;
  createdAt: number;
}

export interface DownloadTrayContextValue {
  items: DownloadTrayItem[];
  collapsed: boolean;
  open: boolean;
  setCollapsed: (collapsed: boolean) => void;
  closeTray: () => void;
  startZipDownload: (payload: ExportCreatePayload, label: string) => Promise<void>;
  startDirectFileDownload: (url: string, label: string) => void;
  retryItem: (id: string) => Promise<void>;
  dismissItem: (id: string) => void;
  downloadAgain: (id: string) => void;
}

const DownloadTrayContext = createContext<DownloadTrayContextValue | null>(null);

const POLL_INTERVAL_MS = 1500;

function makeTrayId(prefix: 'zip' | 'file'): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `${prefix}-${crypto.randomUUID()}`;
  }
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
}

function resolveDownloadUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (!trimmed) return '';
  if (/^https?:\/\//i.test(trimmed) || trimmed.startsWith('blob:')) {
    return trimmed;
  }
  if (trimmed.startsWith('/') && !trimmed.startsWith('//')) {
    return apiUrl(trimmed);
  }
  return '';
}

function triggerBrowserDownload(rawUrl: string): void {
  const href = resolveDownloadUrl(rawUrl);
  if (!href || typeof document === 'undefined') return;
  const anchor = document.createElement('a');
  anchor.href = href;
  anchor.setAttribute('download', '');
  anchor.style.display = 'none';
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
}

function mapJobToPatch(job: ExportJobSummary): Partial<DownloadTrayItem> {
  const status: DownloadTrayItemStatus = job.status === 'EXPIRED' ? 'FAILED' : job.status;
  const fallbackUrl = status === 'READY' ? `/api/v1/exports/${job.job_id}/download` : null;
  return {
    jobId: job.job_id,
    status,
    totalClips: job.total_clips,
    processedClips: job.processed_clips,
    fileSizeBytes: job.file_size_bytes,
    downloadUrl: job.download_url ?? fallbackUrl,
    errorMessage:
      job.status === 'EXPIRED'
        ? 'Export link expired. Retry to rebuild.'
        : (job.error_message ?? null),
  };
}

export function DownloadTrayProvider({
  children,
  exportEvents = [],
}: {
  children: ReactNode;
  exportEvents?: ExportSseEvent[];
}) {
  const [items, setItems] = useState<DownloadTrayItem[]>([]);
  const [collapsed, setCollapsed] = useState(false);
  const [open, setOpen] = useState(false);
  const autoTriggeredJobsRef = useRef<Set<string>>(new Set());

  const enqueueAndTrackZip = useCallback(
    async (itemId: string, payload: ExportCreatePayload) => {
      try {
        const job = await api.createExportJob(payload);
        const patch = mapJobToPatch(job);
        setItems(current =>
          current.map(item => (item.id === itemId ? { ...item, ...patch } : item)),
        );
      } catch (reason) {
        setItems(current =>
          current.map(item =>
            item.id === itemId
              ? {
                  ...item,
                  status: 'FAILED',
                  errorMessage: errorMessage(reason),
                }
              : item,
          ),
        );
      }
    },
    [],
  );

  const startZipDownload = useCallback(
    async (payload: ExportCreatePayload, label: string) => {
      const id = makeTrayId('zip');
      const cleanLabel = label.trim() || 'Highlights archive (.zip)';
      const newItem: DownloadTrayItem = {
        id,
        kind: 'zip',
        label: cleanLabel,
        status: 'PENDING',
        payload,
        totalClips: 0,
        processedClips: 0,
        fileSizeBytes: null,
        downloadUrl: null,
        errorMessage: null,
        createdAt: Date.now(),
      };
      setItems(current => [newItem, ...current]);
      setOpen(true);
      setCollapsed(false);
      await enqueueAndTrackZip(id, payload);
    },
    [enqueueAndTrackZip],
  );

  const startDirectFileDownload = useCallback((url: string, label: string) => {
    const trimmed = url.trim();
    if (!resolveDownloadUrl(trimmed)) return;
    const id = makeTrayId('file');
    const cleanLabel = label.trim() || 'Highlight short (.mp4)';
    triggerBrowserDownload(trimmed);
    const newItem: DownloadTrayItem = {
      id,
      kind: 'file',
      label: cleanLabel,
      status: 'DOWNLOADED',
      downloadUrl: trimmed,
      createdAt: Date.now(),
    };
    setItems(current => [newItem, ...current]);
    setOpen(true);
    setCollapsed(false);
  }, []);

  const retryItem = useCallback(
    async (id: string) => {
      const target = items.find(item => item.id === id);
      if (!target || target.kind !== 'zip' || !target.payload) return;
      setItems(current =>
        current.map(item =>
          item.id === id
            ? {
                ...item,
                status: 'PENDING',
                jobId: undefined,
                totalClips: 0,
                processedClips: 0,
                fileSizeBytes: null,
                downloadUrl: null,
                errorMessage: null,
              }
            : item,
        ),
      );
      setOpen(true);
      setCollapsed(false);
      await enqueueAndTrackZip(id, target.payload);
    },
    [enqueueAndTrackZip, items],
  );

  const dismissItem = useCallback((id: string) => {
    setItems(current => {
      const next = current.filter(item => item.id !== id);
      if (next.length === 0) {
        setOpen(false);
      }
      return next;
    });
  }, []);

  const downloadAgain = useCallback(
    (id: string) => {
      const target = items.find(item => item.id === id);
      if (!target?.downloadUrl) return;
      triggerBrowserDownload(target.downloadUrl);
    },
    [items],
  );

  const closeTray = useCallback(() => {
    setOpen(false);
    setItems([]);
  }, []);

  // Synchronize live SSE export.progress / export.ready events into tracked items
  useEffect(() => {
    if (!exportEvents.length) return;
    setItems(current => {
      let changed = false;
      const next = current.map(item => {
        if (item.kind !== 'zip' || !item.jobId) return item;
        const matching = exportEvents.filter(event => event.job_id === item.jobId);
        if (!matching.length) return item;
        const latest = matching[matching.length - 1];
        changed = true;
        const nextStatus: DownloadTrayItemStatus =
          latest.status === 'EXPIRED' ? 'FAILED' : latest.status;
        const nextUrl =
          latest.download_url ??
          item.downloadUrl ??
          (nextStatus === 'READY' ? `/api/v1/exports/${item.jobId}/download` : null);
        return {
          ...item,
          status: nextStatus,
          totalClips: latest.total_clips ?? item.totalClips,
          processedClips: latest.processed_clips ?? item.processedClips,
          fileSizeBytes: latest.file_size_bytes ?? item.fileSizeBytes,
          downloadUrl: nextUrl,
          errorMessage:
            nextStatus === 'FAILED'
              ? (latest.error_message ?? item.errorMessage ?? 'Export failed.')
              : (latest.error_message ?? item.errorMessage),
        };
      });
      return changed ? next : current;
    });
  }, [exportEvents]);

  // 1500ms polling fallback while any tracked ZIP job is PENDING or BUILDING
  const activeJobIds = useMemo(
    () =>
      items
        .filter(
          (item): item is DownloadTrayItem & { jobId: string } =>
            item.kind === 'zip' &&
            Boolean(item.jobId) &&
            (item.status === 'PENDING' || item.status === 'BUILDING'),
        )
        .map(item => item.jobId),
    [items],
  );
  const activeJobsKey = activeJobIds.join(',');

  useEffect(() => {
    if (!activeJobsKey) return;
    const jobIds = activeJobsKey.split(',');
    const controller = new AbortController();

    const pollOnce = async () => {
      const results = await Promise.allSettled(
        jobIds.map(jobId => api.getExportJob(jobId, controller.signal)),
      );
      if (controller.signal.aborted) return;

      const byJobId = new Map<string, ExportJobSummary>();
      for (const result of results) {
        if (result.status === 'fulfilled') {
          byJobId.set(result.value.job_id, result.value);
        }
      }
      if (byJobId.size === 0) return;

      setItems(current =>
        current.map(item => {
          if (!item.jobId) return item;
          const job = byJobId.get(item.jobId);
          if (!job) return item;
          return { ...item, ...mapJobToPatch(job) };
        }),
      );
    };

    const timer = window.setInterval(() => {
      void pollOnce();
    }, POLL_INTERVAL_MS);

    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [activeJobsKey]);

  // Auto-trigger browser download once per READY job ID
  useEffect(() => {
    for (const item of items) {
      if (
        item.kind === 'zip' &&
        item.status === 'READY' &&
        item.jobId &&
        item.downloadUrl &&
        !autoTriggeredJobsRef.current.has(item.jobId)
      ) {
        autoTriggeredJobsRef.current.add(item.jobId);
        triggerBrowserDownload(item.downloadUrl);
      }
    }
  }, [items]);

  const value = useMemo<DownloadTrayContextValue>(
    () => ({
      items,
      collapsed,
      open,
      setCollapsed,
      closeTray,
      startZipDownload,
      startDirectFileDownload,
      retryItem,
      dismissItem,
      downloadAgain,
    }),
    [
      items,
      collapsed,
      open,
      closeTray,
      startZipDownload,
      startDirectFileDownload,
      retryItem,
      dismissItem,
      downloadAgain,
    ],
  );

  return <DownloadTrayContext.Provider value={value}>{children}</DownloadTrayContext.Provider>;
}

export function useDownloadTray(): DownloadTrayContextValue {
  const context = useContext(DownloadTrayContext);
  if (!context) {
    throw new Error('useDownloadTray must be used within a DownloadTrayProvider');
  }
  return context;
}
