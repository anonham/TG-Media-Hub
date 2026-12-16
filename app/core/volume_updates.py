"""Install before connecting. Bind buffered updates only after account verification."""

import asyncio
import logging
from collections import deque
from typing import Any

from telethon import events
from telethon.tl import types

from app.db.volume_receipts import record_update
from app.db.volume_staging import StageAccountBusy

logger = logging.getLogger(__name__)


# Keep accepted writes alive across handler cancellation and session replacement.
_writers: dict[asyncio.Task[None], int] = {}
_failed: dict[int, set[tuple[int, int]]] = {}


async def drain_receipts(sender: int | None) -> None:
    """Called after disconnect, immediately before synchronous account removal."""
    if not sender:
        return
    retried = False
    while True:
        tasks = [task for task, owner in _writers.items() if owner == sender]
        if tasks:
            await asyncio.shield(asyncio.gather(*tasks))
            continue
        failed = _failed.get(sender)
        if not failed:
            return
        if retried or (0, 0) in failed:
            raise StageAccountBusy("账号仍有未写入的分卷回执，请检查数据库后重试")
        retried = True
        VolumeUpdates().schedule(sender, tuple(failed))


class VolumeUpdates:
    def __init__(self) -> None:
        self.sender: int | None = None
        self.drains: set[asyncio.Task[None]] = set()
        self.early: deque[tuple[int, int]] = deque(maxlen=2048)

    async def receive(self, update: types.UpdateMessageID) -> None:
        if not update.random_id or update.id <= 0:
            return
        if self.sender is None:
            self.early.append((update.random_id, update.id))
        else:
            await asyncio.shield(self.schedule(self.sender, ((update.random_id, update.id),)))

    def schedule(self, sender: int, batch: tuple[tuple[int, int], ...]) -> asyncio.Task[None]:
        task = asyncio.create_task(self._drain(sender, batch))
        _writers[task] = sender
        task.add_done_callback(_writers.__delitem__)
        self.drains.add(task)
        task.add_done_callback(self.drains.discard)
        return task

    async def persist(self, sender: int, rid: int, mid: int) -> None:
        try:
            await asyncio.to_thread(record_update, sender, rid, mid)
            if failed := _failed.get(sender):
                failed.discard((rid, mid))
                if not failed:
                    del _failed[sender]
        except Exception as exc:
            failed = _failed.setdefault(sender, set())
            # Bound memory even during a prolonged database outage. Never silently
            # authorize deletion if a failed write could not be queued for retry.
            failed.add((rid, mid) if len(failed) < 2048 else (0, 0))
            logger.warning("分卷映射写入失败，保留发送意图供回读 (%s)", type(exc).__name__)

    def start_drain(self, sender: int) -> None:
        self.sender = sender
        if self.early:
            batch = tuple(self.early)
            self.early.clear()
            self.schedule(sender, batch)

    async def _drain(self, sender: int, batch: tuple[tuple[int, int], ...]) -> None:
        for rid, mid in batch:
            await self.persist(sender, rid, mid)

    async def bind(self, sender: int) -> None:
        """Publishing must observe buffered updates even if an earlier waiter was cancelled."""
        self.start_drain(sender)
        if self.drains:
            await asyncio.shield(asyncio.gather(*self.drains))


def observe_message_ids(client: Any) -> VolumeUpdates:
    observer = getattr(client, "_volume_updates", None)
    if not isinstance(observer, VolumeUpdates):
        observer = VolumeUpdates()
        if callable(getattr(client, "add_event_handler", None)):
            client.add_event_handler(observer.receive, events.Raw(types.UpdateMessageID))
            client._volume_updates = observer
    return observer
