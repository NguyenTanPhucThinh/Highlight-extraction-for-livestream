import { ChevronRight, LayoutGrid, List } from 'lucide-react';
import { useState } from 'react';
import type { ExportScope } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { useDownloadTray } from '../exports/DownloadTrayContext';
import { ExportConfigModal } from '../exports/ExportConfigModal';
import { ChannelFolderGrid } from './ChannelFolderGrid';
import { ClipPreviewModal } from './ClipPreviewModal';
import { CrossLibraryFilterBar, DEFAULT_LIBRARY_FILTERS } from './CrossLibraryFilterBar';
import { LibraryActionBar } from './LibraryActionBar';
import { LibraryClipGrid } from './LibraryClipGrid';
import {
  channelDisplayLabel,
  readStoredViewMode,
  resolveLibraryActionTarget,
  sessionDisplayLabel,
  writeStoredViewMode,
  type LibraryViewMode,
} from './libraryHelpers';
import { SessionFolderList } from './SessionFolderList';
import { useLibraryExplorer } from './useLibraryExplorer';

export function LibraryPage() {
  const { startZipDownload, startDirectFileDownload } = useDownloadTray();
  const {
    channels,
    sessions,
    hasMoreSessions,
    loadingMoreSessions,
    loadMoreSessions,
    clips,
    totalClips,
    hasMoreClips,
    loadingMoreClips,
    loadMoreClips,
    selectedChannel,
    setSelectedChannel,
    selectedSession,
    setSelectedSession,
    filters,
    setFilters,
    filterActive,
    pendingChannels,
    pendingSessions,
    pendingClips,
    error,
    selectedClipIds,
    toggleSelectClip,
    clearSelection,
    previewClip,
    setPreviewClip,
    busyClipId,
    handleQuickReview,
  } = useLibraryExplorer();

  const [viewMode, setViewMode] = useState<LibraryViewMode>(readStoredViewMode);
  const [exportModal, setExportModal] = useState<{
    open: boolean;
    scope: ExportScope;
    channelId?: string;
    sessionId?: string;
    targetLabel: string;
  }>({ open: false, scope: 'selected', targetLabel: '' });

  function updateViewMode(next: LibraryViewMode) {
    setViewMode(next);
    writeStoredViewMode(next);
  }

  const channelLabel = selectedChannel ? channelDisplayLabel(selectedChannel) : '';
  const sessionLabel = selectedSession ? sessionDisplayLabel(selectedSession) : '';
  const activeBarTarget = resolveLibraryActionTarget({
    selectedClipIds,
    selectedChannel,
    selectedSession,
    filterActive,
  });

  return (
    <div className="page-stack" data-testid="library-explorer">
      <div className="page-heading flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          <p className="eyebrow">Livestream Extraction</p>
          <h1>Shorts Library</h1>
          <p className="mt-1 text-sm text-muted">
            Browse completed shorts by channel and session, or search across your finished archive.
          </p>
        </div>

        <div
          data-testid="library-view-toggle"
          role="group"
          aria-label="Library view mode"
          className="inline-flex shrink-0 rounded-lg border border-line bg-surface p-0.5 shadow-xs"
        >
          {(['list', 'grid'] as const).map(mode => {
            const Icon = mode === 'list' ? List : LayoutGrid;
            return (
              <button
                key={mode}
                type="button"
                aria-pressed={viewMode === mode}
                onClick={() => updateViewMode(mode)}
                className={cn(
                  'inline-flex min-h-11 items-center gap-1.5 rounded-md px-3 text-xs font-semibold transition-colors',
                  viewMode === mode ? 'bg-slate-900 text-white' : 'text-muted hover:text-ink',
                )}
              >
                <Icon size={15} aria-hidden="true" />
                {mode === 'list' ? 'List' : 'Grid'}
              </button>
            );
          })}
        </div>
      </div>

      <CrossLibraryFilterBar
        filters={filters}
        channels={channels}
        onChange={next => setFilters(next)}
        onClear={() => setFilters(DEFAULT_LIBRARY_FILTERS)}
      />

      <nav aria-label="Library breadcrumb" className="flex flex-wrap items-center gap-1 text-sm">
        <button
          type="button"
          onClick={() => {
            setSelectedChannel(null);
            setSelectedSession(null);
            setFilters(DEFAULT_LIBRARY_FILTERS);
          }}
          className="inline-flex min-h-11 items-center rounded-md px-2 font-medium text-accent hover:bg-blue-50"
        >
          All Channels
        </button>

        {selectedChannel && (
          <>
            <ChevronRight size={15} className="text-muted" aria-hidden="true" />
            <button
              type="button"
              onClick={() => setSelectedSession(null)}
              className="inline-flex min-h-11 items-center rounded-md px-2 font-medium text-accent hover:bg-blue-50"
            >
              {channelLabel}
            </button>
          </>
        )}

        {selectedSession && (
          <>
            <ChevronRight size={15} className="text-muted" aria-hidden="true" />
            <span className="px-2 font-semibold text-ink">{sessionLabel}</span>
          </>
        )}

        {filterActive && (
          <>
            <ChevronRight size={15} className="text-muted" aria-hidden="true" />
            <span className="px-2 font-semibold text-ink">Search Results</span>
          </>
        )}
      </nav>

      {activeBarTarget && (
        <LibraryActionBar
          statusLabel={activeBarTarget.statusLabel}
          primaryLabel={activeBarTarget.primaryLabel}
          showClear={activeBarTarget.showClear}
          onClear={clearSelection}
          onDirectDownload={() => void startZipDownload(activeBarTarget.payload, activeBarTarget.targetLabel)}
          onOpenOptions={() =>
            setExportModal({
              open: true,
              scope: activeBarTarget.scope,
              channelId: activeBarTarget.channelId,
              sessionId: activeBarTarget.sessionId,
              targetLabel: activeBarTarget.targetLabel,
            })
          }
        />
      )}

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      {selectedSession || filterActive ? (
        <LibraryClipGrid
          clips={clips}
          total={totalClips}
          pending={pendingClips}
          hasMore={hasMoreClips}
          loadingMore={loadingMoreClips}
          onLoadMore={() => void loadMoreClips()}
          viewMode={viewMode}
          selectedClipIds={selectedClipIds}
          busyClipId={busyClipId}
          onToggleSelectClip={toggleSelectClip}
          onPreviewClip={setPreviewClip}
          onQuickReview={(clip, status) => void handleQuickReview(clip, status)}
          onDirectDownloadClip={clip => {
            if (!clip.download_url) return;
            const clipTitle = clip.product?.product_name || `Highlight #${clip.rank}`;
            startDirectFileDownload(clip.download_url, `${clipTitle}.mp4`);
          }}
        />
      ) : selectedChannel ? (
        <SessionFolderList
          sessions={sessions}
          pending={pendingSessions}
          hasMore={hasMoreSessions}
          loadingMore={loadingMoreSessions}
          onLoadMore={() => void loadMoreSessions()}
          viewMode={viewMode}
          onSelectSession={session => setSelectedSession(session)}
          onDirectDownloadSession={session =>
            void startZipDownload(
              {
                scope: 'session',
                session_id: session.session_id,
                include_rejected: false,
                include_thumbnails: false,
              },
              sessionDisplayLabel(session),
            )
          }
          onOpenSessionOptions={session =>
            setExportModal({
              open: true,
              scope: 'session',
              sessionId: session.session_id,
              targetLabel: sessionDisplayLabel(session),
            })
          }
        />
      ) : (
        <ChannelFolderGrid
          channels={channels}
          pending={pendingChannels}
          viewMode={viewMode}
          onSelectChannel={channel => {
            setSelectedChannel(channel);
            setSelectedSession(null);
          }}
          onDirectDownloadChannel={channel =>
            void startZipDownload(
              {
                scope: 'channel',
                channel_id: channel.channel_id,
                include_rejected: false,
                include_thumbnails: false,
              },
              channelDisplayLabel(channel),
            )
          }
          onOpenChannelOptions={channel =>
            setExportModal({
              open: true,
              scope: 'channel',
              channelId: channel.channel_id,
              targetLabel: channelDisplayLabel(channel),
            })
          }
        />
      )}

      <ClipPreviewModal
        clip={previewClip}
        busy={previewClip !== null && busyClipId === previewClip.clip_id}
        onClose={() => setPreviewClip(null)}
        onQuickReview={(clip, status) => void handleQuickReview(clip, status)}
      />

      <ExportConfigModal
        open={exportModal.open}
        onClose={() => setExportModal(current => ({ ...current, open: false }))}
        scope={exportModal.scope}
        channelId={exportModal.channelId}
        sessionId={exportModal.sessionId}
        clipIds={selectedClipIds}
        targetLabel={exportModal.targetLabel}
      />
    </div>
  );
}
