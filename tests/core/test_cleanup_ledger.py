"""Offline safety checks for live and UI test cleanup."""

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, call

import httpx
import pytest
from e2e_live.harness.cleanup import CleanupLedger

from app.config import settings
from app.db.database import db_cursor


def response(status):
    return httpx.Response(status, request=httpx.Request("DELETE", "http://test.invalid/task"))


def seed_receipts(monkeypatch):
    monkeypatch.setenv("E2E_SENDER", "72")
    with db_cursor(commit=True) as cursor:
        cursor.execute("UPDATE tg_accounts SET user_id=72 WHERE is_default=1")
        cursor.execute(
            "INSERT INTO task_queue(id,status,account_id,task_type,created_at,updated_at) VALUES('ours','completed',1,'publish',0,0)"
        )
        cursor.executemany(
            """INSERT INTO publish_history (task_id,target_chat_id,tg_message_id,file_path,file_size,published_at)
               VALUES (?,?,?, ?,1,0)""",
            [
                ("ours", "chat", 101, "a"),
                ("other", "chat", 102, "b"),
                ("ours", "chat", 103, "c"),
                ("ours", "elsewhere", 104, "d"),
                ("ours", "chat", 99, "old"),
            ],
        )


async def test_only_confirmed_messages_deleted(tmp_path, monkeypatch):
    seed_receipts(monkeypatch)
    ledger = CleanupLedger(db_path=Path(settings.DB_PATH))
    ledger.register_dir(tmp_path / "owned")
    (tmp_path / "owned").mkdir()
    ledger.register_watermark("chat", 100)
    ledger.register_task("ours")
    ledger.register_message("chat", 101)
    api = MagicMock()
    api.post.return_value = response(409)
    api.delete.return_value = response(200)
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"
    await ledger.flush_async(api, reader)
    assert api.method_calls == [call.post("/api/tasks/ours/cancel"), call.delete("/api/tasks/ours")]
    reader.delete_messages.assert_awaited_once_with("entity", [101, 103])
    assert not (tmp_path / "owned").exists()


async def test_keep_messages_retires_tasks_and_retries_failed_delete(caplog, tmp_path):
    ledger = CleanupLedger(keep_messages=True, keep_dirs=True)
    kept = tmp_path / "kept"
    kept.mkdir()
    ledger.register_dir(kept)
    ledger.register_task("ours")
    ledger.register_message("chat", 101)
    api = MagicMock()
    api.post.return_value = response(200)
    api.delete.side_effect = [response(500), response(404)]
    reader = AsyncMock()
    await ledger.flush_async(api, reader)
    with pytest.raises(RuntimeError, match="ours"):
        ledger.check_finished()
    for _ in range(2):
        await ledger.flush_async(api, reader)
    ledger.check_finished()
    assert kept.exists()
    assert api.delete.call_count == 2
    assert "ours" in caplog.text
    reader.delete_messages.assert_not_awaited()


async def test_ui_cleanup_uses_only_registered_task_receipts(monkeypatch):
    from e2e_ui import test_ui_tasks as ui

    seed_receipts(monkeypatch)
    state = {"registry": ["ours"], "target_chat": "chat", "taskA": "ours", "taskB": "", "mark": 100, "owned_ids": set()}
    monkeypatch.setattr(ui, "_live_state", state)
    monkeypatch.setattr(ui, "_http_request_sync", lambda *args: (200, {"status": "completed"}))
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"
    reader.delete_messages.side_effect = [RuntimeError("disconnected"), None]
    with pytest.raises(RuntimeError, match="disconnected"):
        await ui._cleanup_live_tasks(reader, "chat", Path(settings.DB_PATH))
    from e2e_live.harness.evidence import evidence_dir

    db = Path(settings.DB_PATH)
    assert (db.parent / "retain").exists()
    import json

    pending = evidence_dir(db) / "pending.json"
    assert json.loads(pending.read_text())["messages"] == {"chat": [101, 103]}
    assert not state["registry"] and state["owned_ids"] == {101, 103}
    await ui._cleanup_live_tasks(reader, "chat", Path(settings.DB_PATH))
    reader.delete_messages.assert_awaited_with("entity", [101, 103])
    assert not state["owned_ids"]
    assert json.loads(pending.read_text())["messages"] == {}


def test_telethon_session_is_confined(tmp_dir):
    from telethon import TelegramClient

    with pytest.raises(ValueError, match="outside test sandbox"):
        TelegramClient(str(Path(tmp_dir) / ".." / "unowned"), 1, "dummy")
    from telethon.sessions import MemorySession

    assert isinstance(TelegramClient(MemorySession(), 1, "dummy").session, MemorySession)


def test_new_database_rejects_existing_directory(tmp_path, monkeypatch):
    from e2e_live.harness import scratch_env

    src = tmp_path / "source"
    src.mkdir()
    monkeypatch.setenv("E2E_LIVE_SOURCE_DATA_DIR", str(src))
    dest = tmp_path / "existing"
    dest.mkdir()
    sentinel = dest / "user.session"
    sentinel.write_bytes(b"owned elsewhere")
    with pytest.raises(FileExistsError):
        scratch_env.new_database(dest)
    assert sentinel.read_bytes() == b"owned elsewhere"


async def test_retry_discards_uncommitted_candidates(monkeypatch):
    from e2e_live.harness import cleanup

    seed_receipts(monkeypatch)
    ledger = CleanupLedger(db_path=Path(settings.DB_PATH))
    ledger.register_watermark("chat", 100)
    ledger.register_task("ours")
    api = MagicMock()
    api.post.return_value = response(409)
    api.delete.side_effect = [response(409), response(200)]
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"

    async def late_change(_):
        with db_cursor(commit=True) as cursor:
            cursor.execute("DELETE FROM publish_history WHERE tg_message_id=103")

    monkeypatch.setattr(cleanup.asyncio, "sleep", late_change)
    await ledger.flush_async(api, reader)
    ledger.check_finished()
    reader.delete_messages.assert_awaited_once_with("entity", [101])


async def test_ui_repeated_resolution_failure_preserves_retry_set(monkeypatch):
    from e2e_ui import test_ui_tasks as ui

    state = {"registry": [], "target_chat": "chat", "mark": 100, "owned_ids": {101}}
    monkeypatch.setattr(ui, "_live_state", state)
    reader = AsyncMock()
    reader.resolve_chat.side_effect = RuntimeError("resolution failed")
    db = Path(settings.DB_PATH)
    for _ in range(2):
        with pytest.raises(RuntimeError, match="resolution failed"):
            await ui._cleanup_live_tasks(reader, "chat", db)
    assert (db.parent / "retain").exists()
    assert state["owned_ids"] == {101}
    reader.delete_messages.assert_not_awaited()


@pytest.mark.parametrize("ui_mode", [False, True])
async def test_lost_delete_ack(monkeypatch, ui_mode):
    from e2e_ui import test_ui_tasks as ui

    seed_receipts(monkeypatch)
    db = Path(settings.DB_PATH)

    def lost(*args):
        with db_cursor(commit=True) as cur:
            cur.execute("UPDATE publish_history SET task_id=NULL WHERE task_id='ours'")
            cur.execute("DELETE FROM task_queue WHERE id='ours'")
        raise TimeoutError

    if ui_mode:
        monkeypatch.setattr(ui, "_http_request_sync", lost)
        with pytest.raises(TimeoutError):
            await ui._delete_task_row_async("ours", db, "chat", 100)
        monkeypatch.setattr(ui, "_http_request_sync", lambda *a: (404, {}))
        assert await ui._delete_task_row_async("ours", db, "chat", 100) == (True, "", [101, 103])
    else:
        api = MagicMock()
        api.post.return_value = response(404)
        api.delete.side_effect = lost
        ledger = CleanupLedger(db_path=db)
        ledger.register_watermark("chat", 100)
        ledger.register_task("ours")
        reader = AsyncMock()
        reader.resolve_chat.return_value = "entity"
        await ledger.flush_async(api, reader)
        reader.delete_messages.assert_not_awaited()
        api.delete.side_effect = None
        api.delete.return_value = response(404)
        await ledger.flush_async(api, reader)
        reader.delete_messages.assert_awaited_once_with("entity", [101, 103])
        ledger.check_finished()


async def test_unrelated_setup_cleanup():
    ledger = CleanupLedger()
    ledger.register_setup("peer", 1)
    ledger.register_setup("peer", 2)
    ledger.register_message("peer", 3)
    ledger.register_task("active", sources=[("peer", 1)])
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"
    await ledger.flush_async(reader=reader)
    reader.delete_messages.assert_awaited_once_with("entity", [2])
    with pytest.raises(RuntimeError, match="active"):
        ledger.check_finished()


def test_live_finalizer_reconciles_lost_ack_once(tmp_path, monkeypatch):
    from e2e_live import conftest as live

    from app.db.database import init_db

    db = tmp_path / "tg_service.db"
    monkeypatch.setattr(settings, "DB_PATH", str(db))
    init_db()
    seed_receipts(monkeypatch)
    api = MagicMock()
    api.post.return_value = response(409)
    api.get.return_value = response(404)

    def lose_reply(_):
        with db_cursor(commit=True) as cur:
            cur.execute("UPDATE publish_history SET task_id=NULL WHERE task_id='ours'")
            cur.execute("DELETE FROM task_queue WHERE id='ours'")
        raise httpx.ReadTimeout("lost reply")

    api.delete.side_effect = lose_reply
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"
    monkeypatch.setattr(live, "_reader_creds", lambda: (1, "dummy"))
    monkeypatch.setattr(live.tg_reader_mod, "TgReader", lambda *args: reader)
    server = MagicMock(spec=live.server_proc.LiveServer)
    server.data_dir = db.parent
    # Use the actual teardown generator with synthetic dependencies and no server startup.
    fixture = live.live_cleanup.__wrapped__(None, api, server, db.parent, "chat")
    ledger = next(fixture)
    ledger.register_watermark("chat", 100)
    ledger.register_task("ours")
    with pytest.raises(StopIteration):
        next(fixture)
    api.delete.assert_called_once()
    api.get.assert_called_once_with("/api/tasks/ours", timeout=5)
    reader.delete_messages.assert_awaited_once_with("entity", [101, 103])
    reader.aclose.assert_awaited_once()


@pytest.mark.parametrize("status", [403, 503])
async def test_uncertain_or_rejected_delete_keeps_live_task(monkeypatch, status):
    seed_receipts(monkeypatch)
    ledger = CleanupLedger(db_path=Path(settings.DB_PATH))
    ledger.register_watermark("chat", 100)
    ledger.register_task("ours")
    api = MagicMock()
    api.post.return_value = response(409)
    api.get.return_value = response(404)
    api.delete.return_value = response(status)
    reader = AsyncMock()
    await ledger.flush_async(api, reader)
    reader.delete_messages.assert_not_awaited()
    assert api.get.call_count == int(status == 503)
    with pytest.raises(RuntimeError, match="ours"):
        ledger.check_finished()


@pytest.mark.parametrize("ui_mode", [True, False])
async def test_retired_outputs_survive_unrelated_task_failure(monkeypatch, ui_mode):
    from e2e_ui import test_ui_tasks as ui

    seed_receipts(monkeypatch)
    db = Path(settings.DB_PATH)
    reader = AsyncMock()
    reader.resolve_chat.return_value = "entity"
    if ui_mode:
        state = {"registry": ["ours", "blocked"], "target_chat": "chat", "mark": 100, "owned_ids": set()}
        monkeypatch.setattr(ui, "_live_state", state)
        monkeypatch.setattr(ui, "_http_request_sync", lambda *args: (200, {"status": "completed"}))

        async def retire(tid, *args):
            return (True, "", [101, 103]) if tid == "ours" else (False, "blocked", [])

        monkeypatch.setattr(ui, "_delete_task_row_async", retire)
        with pytest.raises(RuntimeError, match="blocked"):
            await ui._cleanup_live_tasks(reader, "chat", db)
        assert state["registry"] == ["blocked"]
        assert not state["owned_ids"]
    else:
        ledger = CleanupLedger(db_path=db)
        ledger.register_watermark("chat", 100)
        ledger.register_task("ours")
        ledger.register_task("blocked")
        ledger.register_message("chat", 106, task_id="blocked")
        api = MagicMock()
        api.post.side_effect = [response(409), response(403)]
        api.delete.return_value = response(200)
        await ledger.flush_async(api, reader)
        with pytest.raises(RuntimeError, match="blocked"):
            ledger.check_finished()
    reader.delete_messages.assert_awaited_once_with("entity", [101, 103])


def test_source_dependency_and_ownership_conflict():
    from e2e_live.harness.cleanup import MessageOwners

    owners = MessageOwners()
    for mid in (1, 2, 3):
        owners.record("chat", mid, "done")
    owners.sources[("chat", 1)] = {"active"}
    owners.record("chat", 2, "another")
    assert owners.ready("chat", [1, 2, 3, 4], {"active"}, None) == [3]
