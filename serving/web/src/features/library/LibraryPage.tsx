import { Archive, ChevronRight, X } from 'lucide-react';
import { useState } from 'react';
import type { ExportScope } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Button } from '../../shared/ui/button';
import { ExportConfigModal } from '../exports/ExportConfigModal';
import { ChannelFolderGrid } from './ChannelFolderGrid';
import { ClipPreviewModal } from './ClipPreviewModal';
import { CrossLibraryFilterBar, DEFAULT_LIBRARY_FILTERS } from './CrossLibraryFilterBar';
import { LibraryClipGrid } from './LibraryClipGrid';
import { SessionFolderList } from './SessionFolderList';
import { useLibraryExplorer } from './useLibraryExplorer';

export function LibraryPage() {
  const {
    channels,
    sessions,
    clips,
    totalClips,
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

  const [exportModal, setExportModal] = useState<{
    open: boolean;
    scope: ExportScope;
    channelId?: string;
    sessionId?: string;
    targetLabel: string;
  }>({ open: false, scope: 'selected', targetLabel: '' });

  const channelLabel = selectedChannel
    ? selectedChannel.channel_id === 'unassigned'
      ? 'Unassigned Uploads'
      : selectedChannel.display_name || `@${selectedChannel.unique_id}`
    : '';

  const showChannelExportBar =
    Boolean(selectedChannel && selectedChannel.channel_id !== 'unassigned') || selectedClipIds.length > 0;

  return (
    <div className={cn('page-stack', selectedClipIds.length > 0 ? 'pb-20' : 'lg:pb-20')} data-testid="library-explorer">
      <div className="page-heading">
        <p className="eyebrow">Livestream Extraction</p>
        <h1>Shorts Library</h1>
        <p className="mt-1 text-sm text-muted">
          Browse extracted shorts by channel and session, or search across your entire catalog.
        </p>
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
            <span className="px-2 font-semibold text-ink">
              {selectedSession.room_title || dateLabel(selectedSession.started_at)}
            </span>
          </>
        )}

        {filterActive && (
          <>
            <ChevronRight size={15} className="text-muted" aria-hidden="true" />
            <span className="px-2 font-semibold text-ink">Search Results</span>
          </>
        )}
      </nav>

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
          selectedClipIds={selectedClipIds}
          busyClipId={busyClipId}
          onToggleSelectClip={toggleSelectClip}
          onPreviewClip={setPreviewClip}
          onQuickReview={(clip, status) => void handleQuickReview(clip, status)}
        />
      ) : selectedChannel ? (
        <SessionFolderList
          sessions={sessions}
          pending={pendingSessions}
          onSelectSession={session => setSelectedSession(session)}
          onExportSession={session =>
            setExportModal({
              open: true,
              scope: 'session',
              sessionId: session.session_id,
              targetLabel: session.room_title || dateLabel(session.started_at),
            })
          }
        />
      ) : (
        <ChannelFolderGrid
          channels={channels}
          pending={pendingChannels}
          onSelectChannel={channel => {
            setSelectedChannel(channel);
            setSelectedSession(null);
          }}
          onExportChannel={channel =>
            setExportModal({
              open: true,
              scope: 'channel',
              channelId: channel.channel_id,
              targetLabel: channel.display_name || `@${channel.unique_id}`,
            })
          }
        />
      )}

      {showChannelExportBar && (
        <div
          data-testid="library-export-bar"
          className={cn(
            'flex flex-wrap items-center justify-between gap-3 rounded-xl border border-blue-200 bg-surface/95 p-3 backdrop-blur-sm',
            selectedClipIds.length > 0
              ? 'sticky bottom-4 z-20 shadow-lg'
              : 'shadow-sm lg:sticky lg:bottom-4 lg:z-20 lg:shadow-lg',
          )}
        >
          <div className="flex flex-wrap items-center gap-3 text-sm">
            {selectedClipIds.length > 0 ? (
              <span className="font-semibold text-ink">
                {selectedClipIds.length} short{selectedClipIds.length === 1 ? '' : 's'} selected
              </span>
            ) : (
              <span className="text-muted">Viewing {channelLabel}</span>
            )}
            {selectedClipIds.length > 0 && (
              <Button type="button" variant="ghost" onClick={clearSelection}>
                <X size={14} aria-hidden="true" />
                Clear Selection
              </Button>
            )}
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {selectedChannel && selectedChannel.channel_id !== 'unassigned' && (
              <Button
                type="button"
                variant="outline"
                onClick={() =>
                  setExportModal({
                    open: true,
                    scope: 'channel',
                    channelId: selectedChannel.channel_id,
                    targetLabel: channelLabel,
                  })
                }
              >
                <Archive size={15} aria-hidden="true" />
                Export Channel (.zip)
              </Button>
            )}
            {selectedClipIds.length > 0 && (
              <Button
                type="button"
                onClick={() =>
                  setExportModal({
                    open: true,
                    scope: 'selected',
                    targetLabel: `${selectedClipIds.length} selected short${selectedClipIds.length === 1 ? '' : 's'}`,
                  })
                }
              >
                <Archive size={15} aria-hidden="true" />
                Export Selected (.zip)
              </Button>
            )}
          </div>
        </div>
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
