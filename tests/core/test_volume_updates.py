import asyncio

import pytest

from app.core import volume_updates as updates
from app.db import receipt_spool as spool
from app.db.database import db_immediate_tx
from app.db.volume_receipts import intent_key


@pytest.fixture(autouse=True)
def isolate_workers(monkeypatch):
    monkeypatch.setattr(updates, "_retries", {})
    monkeypatch.setattr(updates, "_writers", {})
    yield
    for _, timer in updates._retries.values():
        timer.cancel()


async def test_receipt_overflow_can_recover_without_losing_evidence(monkeypatch):
    received = set()
    unavailable = True

    def write(sender, rid, mid):
        if unavailable:
            raise OSError("database unavailable")
        received.add((sender, rid, mid))

    monkeypatch.setattr(updates, "record_update", write)
    observer = updates.VolumeUpdates()
    spool.save(41, "", tuple((rid, rid + 10) for rid in range(1, 2050)))
    await observer.persist(41, 2050, 2060)
    await observer.persist(42, 9000, 9001)
    assert len(spool.batch(41)) == spool.BATCH
    with pytest.raises(updates.StageAccountBusy):
        await updates.check_receipt_capacity(41)
    await updates.check_receipt_capacity(42)
    with pytest.raises(updates.StageAccountBusy):
        await updates.drain_receipts(41)
    unavailable = False
    with pytest.raises(updates.StageAccountBusy):
        await updates.drain_receipts(41)
    assert len(received) == spool.BATCH
    for _ in range((2050 + spool.BATCH - 1) // spool.BATCH):
        if not spool.batch(41):
            break
        await updates._start_replay(41)
    assert not spool.batch(41)
    assert received == {(41, rid, rid + 10) for rid in range(1, 2051)}
    await updates.check_receipt_capacity(41)
    assert spool.batch(42) == [(9000, 9001)]
    await updates.drain_receipts(42)
    assert (42, 9000, 9001) in received and not spool.batch(42)


async def test_background_retry_after_recovery(monkeypatch):
    def unavailable(*args):
        raise OSError

    monkeypatch.setattr(updates, "record_update", unavailable)
    await updates.VolumeUpdates().persist(41, 123, 456)
    received = []
    monkeypatch.setattr(updates, "record_update", lambda *args: received.append(args))
    done = asyncio.Event()
    loop = asyncio.get_running_loop()
    acknowledge = spool.acknowledge

    def notify(*args):
        acknowledge(*args)
        loop.call_soon_threadsafe(done.set)

    monkeypatch.setattr(spool, "acknowledge", notify)
    await asyncio.wait_for(done.wait(), 5)
    assert not spool.batch(41)
    assert received == [(41, 123, 456)]


async def test_failed_verification_requires_same_session_and_sender(monkeypatch):
    from telethon.tl.types import UpdateMessageID

    with db_immediate_tx() as cursor:
        cursor.execute(
            "INSERT INTO system_settings(key,value,category,updated_at) VALUES (?,?,'_internal',0)",
            (intent_key(41, 123), '{"mid":0}'),
        )
    received = []
    monkeypatch.setattr(updates, "record_update", lambda *args: received.append(args))
    observer = updates.VolumeUpdates()
    observer.verifying = (41, "original")
    await observer.receive(UpdateMessageID(456, 123))
    observer.quarantine()
    with pytest.raises(updates.StageAccountBusy):
        await updates.drain_receipts(41)
    for sender, scope in [(42, "original"), (41, "different")]:
        replacement = updates.VolumeUpdates()
        replacement.verifying = (sender, scope)
        await replacement.bind(sender)
    assert not received
    with pytest.raises(updates.StageAccountBusy):
        await updates.drain_receipts(41)
    retry = updates.VolumeUpdates()
    retry.verifying = (41, "original")
    await retry.bind(41)
    await updates.drain_receipts(41)
    assert received == [(41, 123, 456)]


async def test_failed_first_binding_does_not_transfer_early_receipts(monkeypatch):
    from unittest.mock import AsyncMock, Mock

    from telethon.tl.types import UpdateMessageID

    from app.core.client_manager import TelegramAccountClient

    received = []
    monkeypatch.setattr(updates, "record_update", lambda *args: received.append(args))
    observer = updates.VolumeUpdates()
    await observer.receive(UpdateMessageID(456, 123))
    observer.quarantine()
    await observer.bind(41)
    assert not received and not observer.early and not spool.path().exists()

    acc = TelegramAccountClient(
        account_id=9,
        account_name="first",
        phone="",
        session_file="first.session",
        api_id=1,
        api_hash="dummy",
        user_id=None,
    )
    client = Mock(
        is_connected=Mock(return_value=True),
        disconnect=AsyncMock(),
        is_user_authorized=AsyncMock(return_value=True),
    )
    client_observer = updates.observe_message_ids(client)

    async def fail_get_me():
        await client_observer.receive(UpdateMessageID(789, 321))
        raise RuntimeError("verify timeout")

    client.get_me = AsyncMock(side_effect=fail_get_me)
    acc.client = client
    await acc._verify_connection_locked(bounded=False)
    assert not client_observer.early and not spool.path().exists()
    await client_observer.bind(41)
    assert not received


def test_readonly_spool_handles_uninitialized_file_and_batches_lookup():
    spool.path().touch()
    assert spool.batch(41) == []
    assert not spool.full(41)
    assert spool.review_candidates(41, 1, 123) == []
    assert spool.review_candidates_map([(41, 1, 123)]) == {}
    spool.save(41, "1:old", ((123, 500),))
    spool.save(41, "2:other", ((123, 600),))
    spool.save(41, "unknown", ((456, 700),))
    mapped = spool.review_candidates_map([(41, 1, 123), (41, 1, 456), (41, 1, 999)])
    assert mapped == {
        (41, 1, 123): [("1:old", 500)],
        (41, 1, 456): [("unknown", 700)],
    }


def test_spool_reads_recover_hot_rollback_journal(tmp_path, monkeypatch):
    import shutil
    import sqlite3
    from contextlib import closing
    from unittest.mock import Mock

    src = tmp_path / "src.sqlite3"
    src_journal = tmp_path / "src.sqlite3-journal"
    with closing(sqlite3.connect(src)) as db:
        db.execute(
            "CREATE TABLE receipts (sender INTEGER, scope TEXT, rid INTEGER, mid INTEGER,"
            " PRIMARY KEY(sender, scope, rid, mid)) WITHOUT ROWID"
        )
        db.executemany("INSERT INTO receipts VALUES (41, '', ?, ?)", ((i, i + 10) for i in range(1, 500)))
        db.execute("INSERT INTO receipts VALUES (41, '1:old', 999, 1001)")
        db.commit()
        db.execute("PRAGMA cache_size = 1")
        db.execute("BEGIN IMMEDIATE")
        db.executemany("INSERT INTO receipts VALUES (41, '', ?, ?)", ((i, i + 10) for i in range(500, 1000)))
        assert src_journal.exists() and src_journal.stat().st_size > 0
        dst = spool.path()
        dst_journal = dst.with_name(f"{dst.name}-journal")
        shutil.copy2(src, dst)
        shutil.copy2(src_journal, dst_journal)
        db.rollback()

    chmods = Mock()
    monkeypatch.setattr(spool, "secure_file_permissions", chmods)
    assert len(spool.batch(41)) == spool.BATCH
    assert not dst_journal.exists()
    assert not spool.full(41)
    assert spool.review_candidates(41, 1, 999) == [("1:old", 1001)]
    assert spool.review_candidates_map([(41, 1, 999)]) == {(41, 1, 999): [("1:old", 1001)]}
    chmods.assert_not_called()
