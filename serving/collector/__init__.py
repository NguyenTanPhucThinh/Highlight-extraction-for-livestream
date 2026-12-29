"""Live collection and deterministic replay for Tier 0A."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .recorder import RollingSegmentRecorder
from .sync import EventSynchronizer
from .tiktok import TikTokLiveAdapter
from .watcher import ChannelWatcher

if TYPE_CHECKING:
    from .replay import LiveReplayRunner

__all__ = [
    "ChannelWatcher",
    "EventSynchronizer",
    "LiveReplayRunner",
    "RollingSegmentRecorder",
    "TikTokLiveAdapter",
]

def __getattr__(name: str) -> type[LiveReplayRunner]:
    """Load replay on demand so its module can also run as a CLI."""
    if name == "LiveReplayRunner":
        from .replay import LiveReplayRunner

        return LiveReplayRunner
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
