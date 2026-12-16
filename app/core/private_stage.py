"""Bounded Telegram operations for private fMP4 sources. No target writes or file uploads."""

import asyncio
import logging
import secrets
import time
from collections.abc import Callable, Coroutine
from typing import Any

from telethon import errors, utils
from telethon.tl import functions, types

from app.config import settings
from app.core.entity_resolver import parse_chat_identifier
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.core.volume_updates import check_receipt_capacity
from app.db import volume_receipts
from app.db import volume_staging as ledger
from app.db.account_repository import SystemSettingsRepository
from app.volume_plan import Record, digest

logger = logging.getLogger(__name__)
MAX_PER_FILE = 8


class SourceUnavailable(Exception):
    """A read or identity check failed. Never infer deletion from this."""


async def require_send_capacity(sender: int) -> None:
    try:
        await check_receipt_capacity(sender)
    except ledger.StageAccountBusy as exc:
        raise UploadPausedError(str(exc)) from exc


def configured(identity: Record) -> int:
    peer = settings.staging_peer()
    if (
        peer
        and identity.get("account")
        and str(identity["sender"]) == settings.PIKPAK_FMP4_STAGE_SENDER
        and peer != identity["peer"]
    ):
        return peer
    return 0


async def intent(task: str, plan: Record, v: Record, peer: int) -> Record:
    if shared := await asyncio.to_thread(ledger.reusable, v["binding"], peer):
        return shared
    identity = plan["identity"]
    dep = dict(task=task, token=plan["token"], volume=v["key"], confirmed=False)
    return dict(
        sender=identity["sender"],
        account=identity["account"],
        target=identity["peer"],
        peer=peer,
        media_id=v["media"]["id"],
        volume=v["key"],
        binding=v["binding"],
        origin=digest(dep),
        random_id=secrets.randbits(63) or 1,
        caption="#stage_" + secrets.token_hex(16),
        created=time.time(),
    )


def private_channel(channel: Any, peer: int) -> bool:
    if (
        not isinstance(channel, types.Channel)
        or utils.get_peer_id(channel) != peer
        or not channel.broadcast
        or any(
            getattr(channel, flag, False)
            for flag in ("username", "usernames", "left", "restricted", "min", "noforwards", "has_link", "megagroup")
        )
    ):
        return False
    rights = channel.admin_rights
    return bool(channel.creator or (rights and rights.post_messages and rights.delete_messages))


async def drain_write(write: Coroutine[Any, Any, Any]) -> asyncio.CancelledError | None:
    writer = asyncio.create_task(write)
    cancelled = None
    while True:
        try:
            await asyncio.shield(writer)
            return cancelled
        except asyncio.CancelledError as exc:
            if writer.cancelled():
                raise
            cancelled = exc
        except Exception as error:
            if cancelled is not None:
                raise cancelled from error
            raise


async def commit_decision(fn: Callable[..., Any], *args: Any) -> None:
    """Never release the review claim while a SQLite decision can still commit."""
    if cancelled := await drain_write(asyncio.to_thread(fn, *args)):
        raise cancelled


class Source:
    def __init__(self, client: Any, op: Record, check: Callable[[], None] = lambda: None):
        self.client = client
        self.op = op
        self.check = check
        self.peer: Any = None
        self.calls = 0

    async def save(self, **kwargs: Any) -> Record:
        return await asyncio.to_thread(ledger.update, self.op, **kwargs)

    async def rpc(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        self.check()
        self.calls += 1
        return await fn(*args, **kwargs)

    async def connect(self) -> None:
        op = self.op
        user = await self.rpc(self.client.get_me)
        if user.id != op["sender"] or getattr(user, "bot", False) or op["peer"] == op["target"]:
            raise SourceUnavailable("identity")
        channel = await self.rpc(self.client.get_entity, op["peer"])
        if not private_channel(channel, op["peer"]):
            raise SourceUnavailable("permission")
        self.peer = utils.get_input_peer(channel)

    def matches(self, msg: Any, mid: int = 0) -> bool:
        return bool(
            msg
            and getattr(msg, "id", 0) > 0
            and (not mid or msg.id == mid)
            and utils.get_peer_id(msg.peer_id) == self.op["peer"]
            and getattr(msg, "out", False)
            and msg.message == self.op["caption"]
            and not getattr(msg, "edit_date", None)
            and not getattr(msg, "fwd_from", None)
            and not getattr(msg, "noforwards", False)
            and getattr(getattr(msg, "document", None), "id", None) == self.op["media_id"]
        )

    async def exact(self, mid: int) -> Any:
        request = functions.channels.GetMessagesRequest(self.peer, [types.InputMessageID(mid)])
        result = await self.rpc(self.client, request)
        if len(result.messages) != 1:
            raise SourceUnavailable("unreadable")
        msg = result.messages[0]
        if (
            isinstance(msg, types.MessageEmpty)
            and msg.id == mid
            and (msg.peer_id is None or utils.get_peer_id(msg.peer_id) == self.op["peer"])
        ):
            return None
        if not self.matches(msg, mid):
            raise SourceUnavailable("identity")
        return msg

    async def finish_write(self, **changes: Any) -> asyncio.CancelledError | None:
        """Drain the SQLite writer through repeated cancellation before deciding whether to send."""
        return await drain_write(self.save(**changes))

    async def start_send(self) -> None:
        cancelled = await self.finish_write(expected="prepared", phase="sending")
        try:
            if cancelled:
                raise cancelled
            self.check()
        except (asyncio.CancelledError, UploadCancelledError, UploadPausedError):
            await self.finish_write(expected="sending", phase="prepared")
            raise

    async def check_new_destination(self) -> None:
        # Transit settings govern new posts only. Existing obligations stay pinned
        # to the original private channel and sender, even after reconfiguration.
        transit = await SystemSettingsRepository.get_str_async("transit_chat_id", settings.TRANSIT_CHAT_ID)
        parsed = parse_chat_identifier(transit)
        peer = self.op["peer"]
        if str(parsed).startswith("+"):
            # Check an invite without joining, importing, or logging it.
            result = await self.rpc(self.client, functions.messages.CheckChatInviteRequest(str(parsed)[1:]))
            chat = getattr(result, "chat", None)
            if not isinstance(chat, (types.Channel, types.Chat)):
                raise SourceUnavailable("identity")
            parsed = utils.get_peer_id(chat)
        elif isinstance(parsed, str) and parsed:
            # Resolve aliases before comparing them with the private channel.
            chat = await self.rpc(self.client.get_entity, parsed)
            if not isinstance(chat, (types.Channel, types.Chat)):
                raise SourceUnavailable("identity")
            parsed = utils.get_peer_id(chat)
        if str(parsed) in (str(peer), str(utils.resolve_id(peer)[0])):
            raise SourceUnavailable("identity")

    async def send(self, media: Any) -> None:
        await require_send_capacity(self.op["sender"])
        await self.check_new_destination()
        # Probe read access before creating an extra message. Only the prepared -> sending
        # winner can issue the RPC. After an ambiguous outcome we only ever read.
        await self.rpc(self.client.get_messages, self.peer, limit=1)
        op = self.op
        request = functions.messages.SendMediaRequest(self.peer, media, op["caption"], random_id=op["random_id"])
        self.check()
        await self.start_send()
        try:
            self.calls += 1
            result = await self.client(request)
        except (UploadCancelledError, UploadPausedError):
            raise
        except errors.RandomIdDuplicateError:
            return
        except (errors.BadRequestError, errors.ForbiddenError, errors.FloodError, errors.UnauthorizedError):
            try:
                await self.save(expected="sending", phase="rejected", problem="rejected")
            except Exception as error:
                logger.warning("暂存拒绝回执未写入，保留原意图 (%s)", type(error).__name__)
            raise
        except Exception:
            return
        for update in getattr(result, "updates", []):
            if isinstance(update, types.UpdateMessageID) and update.random_id == op["random_id"]:
                await commit_decision(volume_receipts.record_update, op["sender"], op["random_id"], update.id)

    async def candidates(self) -> list[Any]:
        recent = await self.rpc(self.client.get_messages, self.peer, limit=100)
        # A replaced, protected or edited candidate is evidence, never absence.
        return [
            msg
            for msg in recent
            if self.op["caption"] in (getattr(msg, "message", "") or "")
            or getattr(getattr(msg, "document", None), "id", None) == self.op["media_id"]
        ]

    async def reconcile(self, state: Record, version: str, selected: int | None) -> None:
        """Verify all known candidates. A manual selection alone never grants deletion rights."""
        async with asyncio.timeout(30):
            await self.connect()
            found = await self.rpc(self.client.get_messages, self.peer, search=self.op["caption"], limit=101)
            ids = ledger.candidates(state)
            if selected:
                ids.add(selected)
            for msg in [*found, *await self.candidates()]:
                if not self.matches(msg):
                    raise SourceUnavailable("identity")
                ids.add(msg.id)
            if len(found) > 100 or len(ids) > 100:
                raise SourceUnavailable("identity")
            checked = sorted(ids)
            live = [mid for mid in checked if await self.exact(mid)]
            if selected is None and not checked and not state.get("observed"):
                raise SourceUnavailable("unknown")
        await commit_decision(ledger.reconcile, self.op, version, selected, live, checked)

    async def release(self) -> None:
        async with asyncio.timeout(30):
            await self.connect()
            # A busy channel may have pushed the post out of the recent history window.
            if await self.candidates() or await self.rpc(
                self.client.get_messages, self.peer, search=self.op["caption"], limit=1
            ):
                raise SourceUnavailable("identity")
        await commit_decision(ledger.release, self.op)

    async def resolve(self, state: Record, reviewed: int | None) -> Any:
        mid = state["source"] or state["mid"]
        if state["mid"] < 0 or (state["mid"] and mid != state["mid"]):
            raise SourceUnavailable("identity")
        if reviewed and not mid:
            mid = reviewed
        if not mid:
            recent = await self.candidates()
            if not recent and state["phase"] == "released":
                current = await asyncio.to_thread(ledger.read, self.op)
                if current["phase"] != "released" or current["mid"] or current["source"]:
                    raise ledger.StageConflict("暂存映射已变化")
                return None
            if not recent:
                raise SourceUnavailable("unknown")
            if len(recent) != 1 or not self.matches(recent[0]):
                raise SourceUnavailable("identity")
            mid = recent[0].id
        msg = await self.exact(mid)
        if not msg:
            if not (state["mid"] or state["source"]):
                raise SourceUnavailable("unknown")
            await self.save(expected=state["phase"], phase="gone", problem="deleted", source=mid)
            return None
        await self.save(expected=state["phase"], phase="held", source=mid, problem="")
        return msg.document

    async def reverify(self, state: Record, reviewed: int | None) -> Any:
        try:
            return await self.resolve(state, reviewed)
        except ledger.StageConflict:
            # An overlapping read may have advanced the phase. Verify the winner once.
            fresh = await asyncio.to_thread(ledger.read, self.op)
            if fresh["phase"] == "gone":
                return None
            if fresh["phase"] not in ("sending", "held", "released"):
                raise
            return await self.resolve(fresh, reviewed)

    async def account_calls(self) -> None:
        try:
            await self.save(rpc=self.calls)
        except Exception as exc:
            logger.warning("暂存调用计数写入失败 (%s)", type(exc).__name__)
        logger.info("fMP4 private stage rpc=%d age_s=%d", self.calls, time.time() - self.op["created"])

    async def run(self, *, media: Any = None, cleanup: bool = False, reviewed: int | None = None) -> Any:
        op = self.op
        state = await asyncio.to_thread(ledger.read, op)
        if state["phase"] in ("gone", "rejected") or (state["phase"] == "prepared" and media is None):
            return None
        if cleanup and not ledger.pending(state):
            raise SourceUnavailable("dependency")
        try:
            async with asyncio.timeout(30):
                await self.connect()
                if state["phase"] == "prepared":
                    await self.send(media)
                    state = await asyncio.to_thread(ledger.read, op)
                doc = await self.reverify(state, reviewed)
                if cleanup and doc:
                    state = await asyncio.to_thread(ledger.read, op)
                    if not ledger.pending(state) or state["mid"] != state["source"]:
                        # A search match alone is insufficient authority to delete.
                        raise SourceUnavailable("unknown")
                    await self.rpc(self.client, functions.channels.DeleteMessagesRequest(self.peer, [state["source"]]))
                    if await self.exact(state["source"]):
                        raise SourceUnavailable("cleanup")
                    await self.save(expected="held", phase="gone", source=state["source"], problem="deleted")
                return doc
        except (UploadCancelledError, UploadPausedError, errors.FloodError, errors.UnauthorizedError):
            raise
        except Exception as exc:
            if cleanup and isinstance(exc, ledger.StageConflict):
                raise
            reason = exc.args[0] if isinstance(exc, SourceUnavailable) else "unreadable"
            if isinstance(exc, (errors.ForbiddenError, errors.ChannelPrivateError, errors.ChatAdminRequiredError)):
                reason = "permission"
            try:
                await self.save(expected=state["phase"], problem=reason)
            except ledger.StageConflict:
                logger.info("暂存状态已变化，未覆盖新回执")
            raise SourceUnavailable(reason) from None
        finally:
            await self.account_calls()
