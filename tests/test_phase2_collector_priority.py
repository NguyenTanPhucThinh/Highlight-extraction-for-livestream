"""Phase 2 blind TDD Red tests for collector channel priority, runtime cap, and skip reasons."""

from __future__ import annotations

import importlib
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import Engine, create_engine, event, text

from serving.common.config import Settings
from serving.common.db import sqlite_compat_schema_statements


def _watcher_mod():
    return importlib.import_module("serving.collector.watcher")


def _worker_mod():
    return importlib.import_module("serving.collector.worker")


def _tiktok_mod():
    return importlib.import_module("serving.collector.tiktok")


@pytest.fixture
def db_engine(tmp_path: Path) -> Iterator[Engine]:
    engine = create_engine(f"sqlite:///{tmp_path / 'phase2_collector.sqlite'}")

    @event.listens_for(engine, "connect")
    def configure(connection, _record):
        connection.execute("PRAGMA foreign_keys=ON")

    with engine.begin() as conn:
        for stmt in sqlite_compat_schema_statements():
            conn.exec_driver_sql(stmt)
    yield engine
    engine.dispose()


def _insert_channel(
    engine: Engine,
    unique_id: str,
    *,
    priority: str = "normal",
    group_name: str | None = None,
    enabled: bool = True,
    live_status: str = "OFFLINE",
    last_checked_at: datetime | None = None,
) -> str:
    cid = str(uuid4())
    now_iso = datetime.now(UTC).isoformat()
    with engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO channels (
                    id, unique_id, display_name, enabled, priority, group_name,
                    live_status, poll_interval_sec, last_checked_at, created_at, updated_at
                )
                VALUES (
                    :id, :uid, :dn, :en, :pri, :grp,
                    :ls, 30, :lca, :now, :now
                )
            """),
            {
                "id": cid,
                "uid": unique_id,
                "dn": f"Channel {unique_id}",
                "en": enabled,
                "pri": priority,
                "grp": group_name,
                "ls": live_status,
                "lca": last_checked_at.isoformat() if last_checked_at else None,
                "now": now_iso,
            },
        )
    return cid


class _DummyS3:
    pass


class _DummyProducer:
    def produce(self, *_args, **_kwargs) -> None:
        return None

    def poll(self, _timeout: float = 0) -> int:
        return 0

    def flush(self, _timeout: float = 0) -> int:
        return 0


# ===========================================================================
# AC 6: Priority-Ordered Leasing SQL & SQLite/Postgres Parity
# ===========================================================================


def test_ac6_claim_channels_sql_orders_by_priority_and_preserves_skip_locked() -> None:
    watcher_mod = _watcher_mod()
    normalized = " ".join(watcher_mod.CLAIM_CHANNELS_SQL.upper().split())

    for token in (
        "SELECT",
        "FROM CHANNELS",
        "FOR UPDATE SKIP LOCKED",
        "ENABLED",
        "LEASE_EXPIRES_AT IS NULL",
        "LEASE_EXPIRES_AT",
        "NOW()",
        "LEASE_OWNER",
        "LIMIT",
        "CASE",
        "WHEN 'HIGH' THEN 1",
        "WHEN 'NORMAL' THEN 2",
        "ELSE 3",
        "LAST_CHECKED_AT NULLS FIRST",
    ):
        assert token in normalized, f"CLAIM_CHANNELS_SQL missing required token: {token}"


def test_ac6_postgres_channel_store_claims_by_priority_and_last_checked_on_sqlite(db_engine: Engine) -> None:
    watcher_mod = _watcher_mod()
    now = datetime.now(UTC)

    _insert_channel(db_engine, "low_oldest", priority="low", last_checked_at=now - timedelta(hours=3))
    _insert_channel(db_engine, "normal_null", priority="normal", last_checked_at=None)
    _insert_channel(
        db_engine,
        "high_newer",
        priority="high",
        group_name="beauty",
        last_checked_at=now - timedelta(hours=1),
    )
    _insert_channel(db_engine, "high_null", priority="high", group_name="vip", last_checked_at=None)
    _insert_channel(db_engine, "disabled_high", priority="high", enabled=False, last_checked_at=None)

    store = watcher_mod.PostgresChannelStore(db_engine)
    leases = store.claim_channels(lease_owner="collector-1", limit=4, lease_ttl_sec=90)

    assert [lease.unique_id for lease in leases] == ["high_null", "high_newer", "normal_null", "low_oldest"]
    assert leases[0].priority == "high"
    assert leases[0].group_name == "vip"
    assert leases[1].group_name == "beauty"
    assert leases[2].priority == "normal"
    assert leases[3].priority == "low"


# ===========================================================================
# AC 7: Runtime max_concurrent_recordings Reload & Fallback
# ===========================================================================


def test_ac7_store_reads_runtime_concurrency_cap_and_falls_back_on_invalid(db_engine: Engine) -> None:
    watcher_mod = _watcher_mod()
    store = watcher_mod.PostgresChannelStore(db_engine)
    if not hasattr(store, "get_max_concurrent_recordings"):
        pytest.fail("PostgresChannelStore.get_max_concurrent_recordings not implemented", pytrace=False)

    assert store.get_max_concurrent_recordings(default=2) == 2

    def _set_setting(val) -> None:
        with db_engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO system_settings (key, value_json, updated_at)
                    VALUES ('collector.max_concurrent_recordings', :val, CURRENT_TIMESTAMP)
                    ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json, updated_at = CURRENT_TIMESTAMP
                """),
                {"val": json.dumps(val)},
            )

    _set_setting(4)
    assert store.get_max_concurrent_recordings(default=2) == 4

    _set_setting({"max_concurrent_recordings": 5})
    assert store.get_max_concurrent_recordings(default=2) == 5

    for bad_val in (0, -1, 65, True, "bad", {"max_concurrent_recordings": 0}, {"max_concurrent_recordings": 99}):
        _set_setting(bad_val)
        assert store.get_max_concurrent_recordings(default=2) == 2


def test_ac7_watcher_reloads_runtime_cap_and_worker_executor_supports_increase(db_engine: Engine) -> None:
    watcher_mod = _watcher_mod()
    worker_mod = _worker_mod()

    for idx in range(1, 5):
        _insert_channel(db_engine, f"shop_{idx}", priority="high" if idx <= 2 else "normal")

    store = watcher_mod.PostgresChannelStore(db_engine)
    started: list[str] = []
    watcher = watcher_mod.ChannelWatcher(
        settings=Settings(_env_file=None, collector_max_concurrent_channels=2),
        store=store,
        session_runner=lambda lease, _sid: started.append(lease.unique_id),
        lease_owner="collector-dyn",
    )

    first_batch = watcher.poll_once()
    assert len(first_batch) == 2
    assert len(watcher.active_session_ids) == 2

    # Increase cap at runtime via system_settings
    with db_engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO system_settings (key, value_json, updated_at)
                VALUES ('collector.max_concurrent_recordings', '4', CURRENT_TIMESTAMP)
            """)
        )

    second_batch = watcher.poll_once()
    assert len(second_batch) == 2
    assert len(watcher.active_session_ids) == 4

    collector = worker_mod.CollectorWorker(
        Settings(_env_file=None, collector_max_concurrent_channels=2),
        db_engine,
        _DummyS3(),
        _DummyProducer(),
    )
    try:
        assert collector._executor._max_workers >= 64
    finally:
        collector._executor.shutdown(wait=False)


# ===========================================================================
# AC 8: Skip Reasons Lifecycle
# ===========================================================================


def test_ac8_skip_reasons_cover_all_six_states(db_engine: Engine) -> None:
    watcher_mod = _watcher_mod()
    tiktok_mod = _tiktok_mod()

    ch_high = _insert_channel(db_engine, "ch_high", priority="high", enabled=True)
    ch_low = _insert_channel(db_engine, "ch_low", priority="low", enabled=True)
    ch_disabled = _insert_channel(db_engine, "ch_disabled", priority="high", enabled=False)
    ch_backoff = _insert_channel(db_engine, "ch_backoff", priority="normal", enabled=True)
    ch_err = _insert_channel(db_engine, "ch_err", priority="normal", enabled=True)

    with db_engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO system_settings (key, value_json, updated_at)
                VALUES ('collector.max_concurrent_recordings', '1', CURRENT_TIMESTAMP)
            """)
        )

    now = [1000.0]
    store = watcher_mod.PostgresChannelStore(db_engine)
    watcher = watcher_mod.ChannelWatcher(
        settings=Settings(_env_file=None, collector_max_concurrent_channels=1),
        store=store,
        session_runner=lambda _lease, _sid: None,
        lease_owner="collector-skip",
        clock=lambda: now[0],
    )

    # Put ch_backoff into rate-limit cooldown before polling
    watcher.handle_channel_disconnect(ch_backoff, error=tiktok_mod.RateLimitBackoffError("429 rate limited"))

    claimed = watcher.poll_once()
    assert [lease.channel_id for lease, _sid in claimed] == [ch_high]

    def _skip_reason(cid: str) -> str | None:
        with db_engine.connect() as conn:
            return conn.execute(text("SELECT skip_reason FROM channels WHERE id = :id"), {"id": cid}).scalar_one()

    # 1. Recording / active lease -> NULL
    assert _skip_reason(ch_high) is None
    # 2. Deferred due to concurrency cap -> CONCURRENCY_LIMIT_REACHED
    assert _skip_reason(ch_low) == "CONCURRENCY_LIMIT_REACHED"
    # 3. Disabled -> DISABLED
    assert _skip_reason(ch_disabled) == "DISABLED"
    # 4. In retry backoff -> BACKOFF
    assert _skip_reason(ch_backoff) == "BACKOFF"

    # 5. Clean offline disconnect / release -> OFFLINE
    watcher.handle_channel_disconnect(ch_high)
    store.release_lease(channel_id=ch_high, lease_owner="collector-skip", live_status="OFFLINE")
    assert _skip_reason(ch_high) == "OFFLINE"

    # 6. Probe/connect error -> POLL_ERROR
    store.release_lease(
        channel_id=ch_err,
        lease_owner="collector-skip",
        live_status="ERROR",
        last_error="Webcast probe timeout",
    )
    assert _skip_reason(ch_err) == "POLL_ERROR"

    # Capacity frees up -> CONCURRENCY_LIMIT_REACHED clears to NULL when claimed
    with db_engine.begin() as conn:
        conn.execute(
            text("""
                UPDATE system_settings
                SET value_json = '5', updated_at = CURRENT_TIMESTAMP
                WHERE key = 'collector.max_concurrent_recordings'
            """)
        )
    reclaimed = watcher.poll_once()
    assert any(lease.channel_id == ch_low for lease, _sid in reclaimed)
    assert _skip_reason(ch_low) is None


def test_claim_channels_does_not_starve_expired_dead_collector_lease(db_engine: Engine) -> None:
    watcher_mod = _watcher_mod()
    normalized = " ".join(watcher_mod.CLAIM_CHANNELS_SQL.upper().split())
    assert "(LEASE_OWNER = :LEASE_OWNER) NULLS FIRST" not in normalized
    assert "CASE WHEN LEASE_OWNER = :LEASE_OWNER AND LEASE_EXPIRES_AT >= NOW() THEN 1 ELSE 0 END ASC" in normalized

    now = datetime.now(UTC)
    ch_expired = _insert_channel(
        db_engine,
        "expired_live",
        priority="normal",
        last_checked_at=now - timedelta(minutes=10),
    )
    _insert_channel(db_engine, "unleased_offline", priority="normal", last_checked_at=now - timedelta(minutes=1))
    with db_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE channels SET lease_owner = :owner, lease_expires_at = :exp WHERE id = :id"
            ),
            {
                "id": ch_expired,
                "owner": "dead-collector",
                "exp": (now - timedelta(minutes=2)).isoformat(),
            },
        )

    store = watcher_mod.PostgresChannelStore(db_engine)
    leases = store.claim_channels(lease_owner="new-collector", limit=1, lease_ttl_sec=90)
    assert [lease.unique_id for lease in leases] == ["expired_live"]
