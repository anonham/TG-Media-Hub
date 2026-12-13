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

    async def bind(self, sender: int) -> None:
        self.sender = sender
        while self.early:
            await self.persist(sender, *self.early.popleft())


def observe_message_ids(client: Any) -> VolumeUpdates:
    observer = getattr(client, "_volume_updates", None)
    if not isinstance(observer, VolumeUpdates):
        observer = VolumeUpdates()
        if callable(getattr(client, "add_event_handler", None)):
            client.add_event_handler(observer.receive, events.Raw(types.UpdateMessageID))
            client._volume_updates = observer
    return observer
