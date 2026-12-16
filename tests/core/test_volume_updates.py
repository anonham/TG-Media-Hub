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
    while spool.batch(41):
        await updates._start_replay(41)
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
