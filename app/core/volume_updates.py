"""Install before connecting. Bind buffered updates only after account verification."""

import asyncio
import hashlib
import logging
from collections import deque
from typing import Any

from telethon import events
from telethon.tl import types

from app.db import receipt_spool as spool
from app.db.volume_receipts import record_update
from app.db.volume_staging import StageAccountBusy

logger = logging.getLogger(__name__)


# Keep accepted writes alive across handler cancellation and session replacement.
_writers: dict[asyncio.Task[None], int] = {}
_retries: dict[int, tuple[asyncio.AbstractEventLoop, asyncio.TimerHandle]] = {}
_replaying: dict[int, asyncio.Task[None]] = {}
_blocked: dict[int, int] = {}


def session_scope(account: int, client: Any) -> str:
    key = getattr(getattr(getattr(client, "session", None), "auth_key", None), "key", None)
    if not isinstance(key, bytes) or not key:
        return f"{account}:manual"
    return f"{account}:{hashlib.sha256(key).hexdigest()}"


def _replay(sender: int) -> bool:
    pairs = spool.batch(sender)
    if not pairs:
        return False
    written = []
    try:
        for rid, mid in pairs:
            record_update(sender, rid, mid)
            written.append((rid, mid))
    finally:
        if written:
            spool.acknowledge(sender, written)
    return len(pairs) == spool.BATCH


def _retry(sender: int, delay: float = 1) -> None:
    loop = asyncio.get_running_loop()
    existing = _retries.get(sender)
    if existing and existing[0] is loop and not existing[1].cancelled():
        return

    def fire() -> None:
        _retries.pop(sender, None)
        if sender in _replaying:
            _retry(sender, delay)
        else:
            _start_replay(sender, delay)

    _retries[sender] = (loop, loop.call_later(delay, fire))


def _start_replay(sender: int, delay: float = 1) -> asyncio.Task[None]:
    async def run() -> None:
        try:
            if await asyncio.to_thread(_replay, sender):
                _retry(sender, 0.1)
        except Exception as exc:
            logger.warning("回执重试失败 (%s)", type(exc).__name__)
            _retry(sender, min(60, max(1, delay * 2)))
        finally:
            _replaying.pop(sender, None)

    if sender not in _replaying:
        _replaying[sender] = asyncio.create_task(run())
    return _replaying[sender]


async def check_receipt_capacity(sender: int) -> None:
    if sender in _blocked or await asyncio.to_thread(spool.full, sender):
        _retry(sender)
        raise StageAccountBusy("待写入回执过多，请检查数据库后重试")


async def drain_receipts(sender: int | None) -> None:
    """Retirement may attempt one batch. Leave larger backlogs to the retry worker."""
    if not sender:
        return
    if tasks := [task for task, owner in _writers.items() if owner == sender]:
        if sender in _blocked:
            raise StageAccountBusy("回执暂存不可用，请检查存储后重试")
        _, pending = await asyncio.wait(tasks, timeout=5)
        if pending:
            raise StageAccountBusy("分卷回执仍在写入，请稍后重试")
    if spool.path().exists():
        try:
            async with asyncio.timeout(5):
                await asyncio.shield(_start_replay(sender))
                busy = await asyncio.to_thread(spool.unresolved, sender)
        except Exception as exc:
            raise StageAccountBusy("回执核对暂不可用，请稍后重试") from exc
        if busy:
            raise StageAccountBusy("账号仍有未核实的分卷回执，请重连原会话或在私有暂存中处理回执冲突，再重试")
    # A late handler may have been accepted during an await above.
    if sender in _writers.values() or sender in _blocked:
        raise StageAccountBusy("分卷回执仍在写入，请稍后重试")


class VolumeUpdates:
    def __init__(self) -> None:
        self.sender: int | None = None
        self.verifying: tuple[int, str] | None = None
        self.drains: set[asyncio.Task[None]] = set()
        self.early: deque[tuple[int, int]] = deque(maxlen=2048)

    async def receive(self, update: types.UpdateMessageID) -> None:
        if not update.random_id or update.id <= 0:
            return
        if self.sender is None:
            if self.verifying and len(self.early) == self.early.maxlen:
                self.quarantine()
            self.early.append((update.random_id, update.id))
        else:
            await asyncio.shield(self.schedule(self.sender, ((update.random_id, update.id),)))

    def schedule(self, sender: int, batch: tuple[tuple[int, int], ...]) -> asyncio.Task[None]:
        return self._track(sender, asyncio.create_task(self._drain(sender, batch)))

    def _track(self, sender: int, task: asyncio.Task[None]) -> asyncio.Task[None]:
        _writers[task] = sender
        task.add_done_callback(_writers.__delitem__)
        self.drains.add(task)
        task.add_done_callback(self.drains.discard)
        return task

    async def persist(self, sender: int, rid: int, mid: int) -> None:
        try:
            await asyncio.to_thread(record_update, sender, rid, mid)
        except Exception as exc:
            logger.warning("分卷映射写入失败，暂存并重试 (%s)", type(exc).__name__)
            await self._save(sender, "", ((rid, mid),))

    async def _save(self, sender: int, scope: str, pairs: tuple[tuple[int, int], ...]) -> None:
        try:
            await asyncio.to_thread(spool.save, sender, scope, pairs)
        except Exception:
            logger.error("分卷回执暂存不可用，暂停发送")
            _blocked[sender] = _blocked.get(sender, 0) + 1
            try:
                while True:
                    await asyncio.sleep(5)
                    try:
                        await asyncio.to_thread(spool.save, sender, scope, pairs)
                        break
                    except Exception as exc:
                        logger.warning("回执暂存重试失败 (%s)", type(exc).__name__)
            finally:
                _blocked[sender] -= 1
                if not _blocked[sender]:
                    del _blocked[sender]
        if not scope:
            _retry(sender)

    def quarantine(self) -> None:
        if not self.verifying:
            # First binding failed. No established owner can claim these IDs.
            self.early.clear()
            return
        if self.early:
            sender, scope = self.verifying
            task = asyncio.create_task(self._save(sender, scope or "manual", tuple(self.early)))
            self._track(sender, task)
            self.early.clear()

    async def _recover(self, sender: int, scope: str, pending: tuple[asyncio.Task[None], ...]) -> None:
        if pending:
            await asyncio.gather(*pending)
        try:
            await asyncio.to_thread(spool.promote, sender, scope)
        except Exception as exc:
            logger.warning("隔离回执恢复失败，请重新连接 (%s)", type(exc).__name__)
        await asyncio.shield(_start_replay(sender))

    def start_drain(self, sender: int, *, verified_scope: str | None = None) -> None:
        if self.verifying and self.verifying[0] != sender:
            self.quarantine()
        self.sender = sender
        if self.verifying and self.verifying[0] == sender:
            scope = self.verifying[1] if verified_scope is None else verified_scope
            pending = tuple(task for task, owner in _writers.items() if owner == sender)
            if pending or spool.path().exists():
                self._track(sender, asyncio.create_task(self._recover(sender, scope, pending)))
        elif spool.path().exists():
            _retry(sender)
        self.verifying = None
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
