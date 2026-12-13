"""Telegram operations for a durable volume. Upload, edit and send have different retry rules."""

import asyncio
import base64
import logging
import secrets
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from typing import Any, cast

from telethon import errors, events, utils
from telethon.tl import functions, types

from app.core.fmp4_transfer import TransferBudget
from app.core.pipeline.engines._common import _raise_if_control_signal
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.models import PublishContext
from app.core.pipeline.placeholder import load_static_poster
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.core.telethon_errors import is_telethon_retry_exhausted
from app.volume_plan import Record, card_binding, card_caption, discard_media

logger = logging.getLogger(__name__)
_EDIT_REFUSED = (
    errors.MessageIdInvalidError,
    errors.MessageEditTimeExpiredError,
    errors.MessageAuthorRequiredError,
    errors.ChatAdminRequiredError,
    errors.ForbiddenError,
)
_EXPIRED = (errors.FileReferenceExpiredError, errors.FileReferenceInvalidError, errors.FilerefUpgradeNeededError)
_CONTROL = (
    UploadCancelledError,
    UploadPausedError,
    errors.FloodError,
    errors.UnauthorizedError,
    errors.ForbiddenError,
    errors.ChatAdminRequiredError,
    errors.ChannelPrivateError,
    UnconfirmedPartError,
)


class PendingReceipt(UnconfirmedPartError):
    """The journal is intact, but the server response could not be verified."""


class RefreshUpload(Exception):
    """Telegram explicitly rejected an expired reference with no recoverable source."""


def reference(media: Any, source: int = 0) -> Record:
    return dict(
        id=media.id, access_hash=media.access_hash, ref=base64.b64encode(media.file_reference).decode(), source=source
    )


def input_media(ref: Record, photo: bool) -> Any:
    fields = (ref["id"], ref["access_hash"], base64.b64decode(ref["ref"]))
    if photo:
        return types.InputMediaPhoto(types.InputPhoto(*fields))
    return types.InputMediaDocument(types.InputDocument(*fields))


def link(peer: int, msg: int) -> str:
    return f"https://t.me/c/{utils.resolve_id(peer)[0]}/{msg}" if str(peer).startswith("-100") else ""


def _remember_update(cache: OrderedDict[int, int], update: types.UpdateMessageID) -> None:
    cache[update.random_id] = update.id
    cache.move_to_end(update.random_id)
    if len(cache) > 2048:
        cache.popitem(last=False)


def observe_message_ids(client: Any) -> OrderedDict[int, int]:
    # Keep a single handler for this authenticated client across reconnects.
    cache = getattr(client, "_volume_message_ids", None)
    if isinstance(cache, OrderedDict):
        return cache
    cache = OrderedDict()

    async def record(update: Any) -> None:
        _remember_update(cache, update)

    client.add_event_handler(record, events.Raw(types.UpdateMessageID))
    client._volume_message_ids = cache
    return cache


class VolumeDelivery:
    def __init__(
        self, client: Any, peer: Any, context: PublishContext, plan: Record, save: Callable[[], Awaitable[None]]
    ) -> None:
        self.client = client
        self.peer = peer
        self.context = context
        self.plan = plan
        self.save = save
        self.identity = plan["identity"]
        self.updates = observe_message_ids(client)

    async def upload(self, file: Any, kwargs: Record, name: str, transfer: TransferBudget | None = None) -> Record:
        """Assemble one confirmed input, including its already uploaded optional thumbnail."""
        attributes = [*kwargs.get("attributes", []), types.DocumentAttributeFilename(name)]
        uploaded = types.InputMediaUploadedDocument(file, "video/mp4", attributes, thumb=kwargs.get("thumb"))
        _raise_if_control_signal(self.context)
        if transfer:
            transfer.assembly_attempts += 1
            transfer.assembling = time.monotonic()
        try:
            result = await self.client(functions.messages.UploadMediaRequest(self.peer, uploaded))
        except (TimeoutError, ConnectionError, errors.ServerError, errors.TimedOutError, ValueError) as exc:
            # Telethon already retries the same request. No channel message exists to reconcile here.
            if isinstance(exc, ValueError) and not is_telethon_retry_exhausted(exc):
                raise
            raise UnconfirmedPartError("Telegram 媒体组装结果未知，已保留分卷计划，未发帖") from exc
        finally:
            if transfer:
                transfer.assembly_finished = time.monotonic()
        if not getattr(result, "document", None):
            raise UnconfirmedPartError("Telegram 媒体组装未返回文档，已保留分卷计划，未发帖")
        media = reference(result.document)
        if transfer:
            transfer.assembled = transfer.assembly_finished
        return media

    async def poster(self) -> Record:
        if self.plan.get("poster"):
            return cast(Record, self.plan["poster"])
        cache = self.context.volume_poster
        if not cache:
            data = load_static_poster()
            if not data:
                raise ValueError("占位海报不可用")
            file = await self.client.upload_file(data, file_name="placeholder.jpg")
            _raise_if_control_signal(self.context)
            result = await self.client(
                functions.messages.UploadMediaRequest(self.peer, types.InputMediaUploadedPhoto(file))
            )
            cache.update(reference(result.photo))
        self.plan["poster"] = dict(cache)
        return cast(Record, self.plan["poster"])

    def matches(self, msg: Any, op: Record) -> bool:
        if not msg or not getattr(msg, "id", 0) or (op["edit"] and msg.id != op["edit"]):
            return False
        media = getattr(msg, "photo" if op["kind"] == "card" else "document", None)
        return bool(
            getattr(media, "id", None) == op["media_id"]
            and msg.message == op["caption"]
            and utils.get_peer_id(msg.peer_id) == self.identity["peer"]
        )

    async def confirm(self, v: Record, msg: Any) -> None:
        op = v["pending"]
        if not self.matches(msg, op):
            raise UnconfirmedPartError()
        card = op["kind"] == "card"
        receipt = dict(
            id=msg.id,
            media_id=op["media_id"],
            link=link(op["peer"], msg.id),
            random_id=op["random_id"],
            caption=op["caption"],
        )
        v["card" if card else "message"] = receipt
        if card:
            receipt["binding"] = card_binding(self.plan, v, receipt)
            self.plan["poster"] = reference(msg.photo, msg.id)
            self.context.volume_poster.update(self.plan["poster"])
        else:
            receipt["binding"] = v["binding"]
            v.pop("gap", None)
            if msg.id == op["edit"]:
                v.pop("card", None)
        v.pop("card_due", None)
        v.pop("pending")
        v.pop("request", None)
        v.pop("append_only", None)
        try:
            await self.save()
        except UnconfirmedPartError:
            # The persisted state is still pending. Re-read the exact target before
            # retrying the write. Never compensate a local failure with a deletion.
            check = await self.client.get_messages(self.peer, ids=msg.id)
            if not self.matches(check, op):
                raise
            await self.save()

    async def recent_candidates(self, op: Record) -> list[Any]:
        # Bound both the read cost and the time spent blocking other volumes.
        cutoff = op["sent_at"] - 60
        candidates: list[Any] = []
        offset = 0
        async with asyncio.timeout(20):
            for _ in range(10):
                _raise_if_control_signal(self.context)
                kwargs = {"offset_id": offset} if offset else {}
                page = await self.client.get_messages(self.peer, limit=100, **kwargs)
                candidates.extend(page)
                if len(page) < 100:
                    return candidates
                oldest = page[-1]
                if getattr(oldest, "date", None) and oldest.date.timestamp() < cutoff:
                    return candidates
                if not oldest.id or (offset and oldest.id >= offset):
                    break
                offset = oldest.id
        # Reaching a scan limit is never evidence of absence.
        if not any(self.matches(msg, op) for msg in candidates):
            raise PendingReceipt("回执检索已达上限，请核对频道消息 ID")
        return candidates

    async def reconcile(self, v: Record, result: Any = None) -> None:
        op = v["pending"]
        # The persisted request was checked against the volume, account and
        # peer by validate(). Another volume may since have refreshed the poster.
        updates = getattr(result, "updates", [])
        for update in updates:
            if isinstance(update, types.UpdateMessageID) and update.random_id == op["random_id"]:
                _remember_update(self.updates, update)
        mid = op["edit"] or self.updates.get(op["random_id"]) or op.get("reviewed_id")
        for update in updates:
            message = getattr(update, "message", None)
            if message is not None and self.matches(message, op) and (not mid or message.id == mid):
                await self.confirm(v, message)
                return
        try:
            if mid:
                candidates = [await self.client.get_messages(self.peer, ids=mid)]
            else:
                # An uploaded document id, or the unique token on a shared poster, binds the operation.
                candidates = await self.recent_candidates(op)
            found = [msg for msg in candidates if self.matches(msg, op) and (not mid or msg.id == mid)]
        except _CONTROL:
            raise
        except Exception as exc:
            raise PendingReceipt() from exc
        if not found and "reviewed_id" in op and op["reviewed_id"] is None:
            await self.retry_reviewed(v, op, candidates)
            return
        if len(found) != 1:
            raise PendingReceipt(f"分卷 {v['key']} 回执待人工核对，已保留请求和媒体")
        await self.confirm(v, found[0])

    async def retry_reviewed(self, v: Record, op: Record, candidates: list[Any]) -> None:
        # A retry needs both explicit manual confirmation of absence and a fresh read.
        if op["edit"]:
            msg = candidates[0]
            if (
                msg
                and not isinstance(msg, types.MessageEmpty)
                and (
                    getattr(getattr(msg, "photo", None), "id", None) != v["card"]["media_id"]
                    or msg.message != v["card"]["caption"]
                )
            ):
                raise UnconfirmedPartError("原占位消息内容已变化，请人工核对")
        elif self.updates.get(op["random_id"]) or op["random_id"] != v.get("request", {}).get("id"):
            raise UnconfirmedPartError("原请求已有回执或请求标识冲突，请人工核对")
        if op["kind"] == "card":
            self.plan["poster"] = op["poster"]
        v.pop("pending")
        try:
            await self.deliver(v, op["caption"], card=op["kind"] == "card")
        except RefreshUpload:
            v.update(gap="媒体引用过期，需手动补传")
            await self.save()

    async def refresh(self, ref: Record, card: bool) -> bool:
        if not ref.get("source"):
            return False
        msg = await self.client.get_messages(self.peer, ids=ref["source"])
        obj = getattr(msg, "photo" if card else "document", None)
        if not obj or obj.id != ref["id"]:
            return False
        ref.update(reference(obj, msg.id))
        await self.save()
        return True

    async def prepare_request(self, v: Record, op: Record) -> None:
        op["sent_at"] = time.time()
        v["pending"] = op
        await self.save()
        try:
            _raise_if_control_signal(self.context)
        except (UploadCancelledError, UploadPausedError):
            v.pop("pending")
            await self.save()
            raise

    async def deliver(self, v: Record, caption: str, *, card: bool = False) -> None:
        if v.get("pending"):
            await self.reconcile(v)
            return
        _raise_if_control_signal(self.context)
        ref = await self.poster() if card else v["media"]
        edit = v.get("card", {}).get("id", 0)
        if v.get("append_only"):
            edit = 0
        kind = "card" if card else "video"
        refreshed = False
        while True:
            _raise_if_control_signal(self.context)
            request, rid = self.make_request(v, ref, card, kind, caption, edit)
            await self.prepare_request(
                v,
                dict(
                    sender=self.identity["sender"],
                    peer=self.identity["peer"],
                    key=v["key"],
                    media_id=ref["id"],
                    caption=caption,
                    kind=kind,
                    edit=edit,
                    random_id=rid,
                    **({"poster": dict(ref)} if card else {}),
                ),
            )
            try:
                result = await self.client(request)
            except (errors.RandomIdDuplicateError, errors.MessageNotModifiedError):
                await self.reconcile(v)
                return
            except (errors.BadRequestError, errors.ForbiddenError, errors.FloodError, errors.UnauthorizedError) as exc:
                v.pop("pending")
                if edit and isinstance(exc, _EDIT_REFUSED):
                    v["append_only"] = True
                await self.save()
                if edit and isinstance(exc, _EDIT_REFUSED):
                    edit = 0
                    continue
                if not isinstance(exc, _EXPIRED):
                    raise
                if not refreshed and await self.refresh(ref, card):
                    refreshed = True
                    continue
                if not card:
                    discard_media(v)
                    await self.save()
                    raise RefreshUpload from exc
                self.plan.pop("poster", None)
                self.context.volume_poster.clear()
                await self.save()
                if refreshed:
                    raise
                ref = await self.poster()
                refreshed = True
                continue
            except Exception:
                await self.reconcile(v)
                return
            await self.reconcile(v, result)
            return

    def make_request(
        self, v: Record, ref: Record, card: bool, kind: str, caption: str, edit: int
    ) -> tuple[Any, int | None]:
        media = input_media(ref, card)
        if edit:
            request = functions.messages.EditMessageRequest(self.peer, edit, message=caption, media=media)
            rid = None
        else:
            scope = [kind, caption, ref["id"], self.identity["peer"], self.identity["sender"]]
            if v.get("request", {}).get("scope") != scope:
                v["request"] = dict(scope=scope, id=secrets.randbits(63) or 1)
            request_state: Record = v["request"]
            rid = int(request_state["id"])
            request = functions.messages.SendMediaRequest(self.peer, media, caption, random_id=rid)
        return request, rid

    async def card(self, v: Record, children: list[Record]) -> None:
        caption = card_caption(self.plan, v, children)
        if v.get("card", {}).get("caption") == caption:
            return
        try:
            await self.deliver(v, caption, card=True)
        except PendingReceipt:
            return
        except _CONTROL:
            raise
        except Exception as exc:
            if v.get("pending"):
                raise UnconfirmedPartError() from exc
            logger.warning("分卷 %s 占位卡未发布 (%s)，保留卷账本", v["key"], type(exc).__name__)
