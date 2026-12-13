"""Install before connecting. Bind buffered updates only after account verification."""

import asyncio
import logging
from collections import deque
from typing import Any

from telethon import events
from telethon.tl import types

from app.db.volume_receipts import record_update

logger = logging.getLogger(__name__)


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
            await self.persist(self.sender, update.random_id, update.id)

    async def persist(self, sender: int, rid: int, mid: int) -> None:
        try:
            await asyncio.to_thread(record_update, sender, rid, mid)
        except Exception as exc:
            logger.warning("分卷映射写入失败，保留发送意图供回读 (%s)", type(exc).__name__)

    def start_drain(self, sender: int) -> None:
        self.sender = sender
        if self.early:
            batch = tuple(self.early)
            self.early.clear()
            task = asyncio.create_task(self._drain(sender, batch))
            self.drains.add(task)
            task.add_done_callback(self.drains.discard)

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
