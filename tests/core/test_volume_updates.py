import pytest

from app.core import volume_updates


async def test_receipt_overflow_can_recover_without_losing_evidence(monkeypatch):
    monkeypatch.setattr(volume_updates, "_failed", {})
    monkeypatch.setattr(volume_updates, "_writers", {})
    received = set()
    unavailable = True

    async def inline_thread(fn, *args):
        return fn(*args)

    def write(sender, rid, mid):
        if unavailable:
            raise OSError("database unavailable")
        received.add((sender, rid, mid))

    monkeypatch.setattr(volume_updates.asyncio, "to_thread", inline_thread)
    monkeypatch.setattr(volume_updates, "record_update", write)
    observer = volume_updates.VolumeUpdates()
    for rid in range(1, 2051):
        await observer.persist(41, rid, rid + 10)
    await observer.persist(42, 9000, 9001)
    assert len(volume_updates._failed[41]) == 2050
    with pytest.raises(volume_updates.StageAccountBusy):
        await volume_updates.drain_receipts(41)
    assert len(volume_updates._failed[41]) == 2050
    unavailable = False
    await volume_updates.drain_receipts(41)
    assert received == {(41, rid, rid + 10) for rid in range(1, 2051)}
    assert 41 not in volume_updates._failed
    assert volume_updates._failed[42] == {(9000, 9001)}
    await volume_updates.drain_receipts(42)
    assert (42, 9000, 9001) in received and not volume_updates._failed
