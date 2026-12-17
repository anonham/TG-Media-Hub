"""Telegram operations for a durable volume. Upload, edit and send have different retry rules."""

import asyncio
import base64
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from typing import Any, cast

from telethon import errors, utils
from telethon.tl import functions, types

from app.core import private_stage
from app.core.fmp4_transfer import TransferBudget
from app.core.pipeline.engines._common import _raise_if_control_signal
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.models import PublishContext
from app.core.pipeline.placeholder import load_static_poster
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.core.telethon_errors import is_telethon_retry_exhausted
from app.core.volume_updates import observe_message_ids
from app.db import volume_receipts, volume_staging
from app.volume_plan import (
    Record,
    card_binding,
    card_caption,
    coverage_errors,
    discard_media,
    media_binding,
    operation_binding,
    reference,
    reference_digest,
)

logger = logging.getLogger(__name__)
_EDIT_REFUSED = (
    errors.MessageIdInvalidError,
    errors.MessageEditTimeExpiredError,
    errors.MessageAuthorRequiredError,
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


class PendingAssembly(UnconfirmedPartError):
    """No message was sent. Only the original upload can be assembled again."""


class RefreshUpload(Exception):
    """Telegram explicitly rejected an expired reference with no recoverable source."""


def input_media(ref: Record, photo: bool) -> Any:
    fields = (ref["id"], ref["access_hash"], base64.b64decode(ref["ref"]))
    if photo:
        return types.InputMediaPhoto(types.InputPhoto(*fields))
    return types.InputMediaDocument(types.InputDocument(*fields))


def link(peer: int, msg: int) -> str:
    return f"https://t.me/c/{utils.resolve_id(peer)[0]}/{msg}" if str(peer).startswith("-100") else ""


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
            raise PendingAssembly("Telegram 媒体组装结果未知，已保留分卷计划，未发帖") from exc
        finally:
            if transfer:
                transfer.assembly_finished = time.monotonic()
        if not getattr(result, "document", None):
            raise PendingAssembly("Telegram 媒体组装未返回文档，已保留分卷计划，未发帖")
        # UploadMedia returns a fresh MessageMediaDocument, without a source
        # Message. Check forwarding restrictions on the actual channel/message.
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
            v.pop("waiting", None)
            v.pop("stage_rejected_ref", None)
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

        if not card and v.get("stage") and not v.get("stage_retired"):
            logger.info("fMP4 private stage delivered_without_reupload=1")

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
        raise PendingReceipt("回执检索已达上限，请核对频道消息 ID")

    async def receipt_id(self, op: Record, updates: list[Any]) -> int | None:
        if op["edit"]:
            return int(op["edit"])
        for update in updates:
            if isinstance(update, types.UpdateMessageID) and update.random_id == op["random_id"]:
                await asyncio.to_thread(volume_receipts.record_update, op["sender"], update.random_id, update.id)
        mapped = await asyncio.to_thread(volume_receipts.lookup, self.context.task_id, self.plan, op)
        reviewed = op.get("reviewed_id")
        if mapped == volume_receipts.UNTRUSTED:
            raise PendingReceipt("分卷发送意图缺失或作用域冲突")
        if type(reviewed) is int and reviewed > 0:
            return reviewed
        if mapped < 0:
            raise PendingReceipt("分卷映射冲突，请人工核对消息 ID")
        return mapped

    async def reconcile(self, v: Record, result: Any = None) -> None:
        op = v["pending"]
        updates = getattr(result, "updates", [])
        try:
            mid = await self.receipt_id(op, updates)
            # A mapping has no peer. Read the exact ID on the original peer, even for RPC updates.
            if mid:
                candidates = [await self.client.get_messages(self.peer, ids=mid)]
            else:
                candidates = [u.message for u in updates if self.matches(getattr(u, "message", None), op)]
                if not candidates:
                    candidates = await self.recent_candidates(op)
            found = [msg for msg in candidates if self.matches(msg, op) and (not mid or msg.id == mid)]
        except _CONTROL:
            raise
        except Exception as exc:
            raise PendingReceipt() from exc
        if not found and "reviewed_id" in op and op["reviewed_id"] is None and (op["edit"] or not mid):
            if not op["edit"] and any(self.possible_manual_change(v, msg, op) for msg in candidates):
                raise PendingReceipt("原消息内容可能已变化，请人工核对")
            await self.retry_reviewed(v, op, candidates)
            return
        if len(found) != 1:
            raise PendingReceipt(f"分卷 {v['key']} 回执待人工核对，已保留请求和媒体")
        await self.confirm(v, found[0])

    def possible_manual_change(self, v: Record, msg: Any, op: Record) -> bool:
        if v.get("card") and self.unchanged_card(v, msg):
            return False
        # A human edit may have removed the marker or replaced the document.
        marker = f"#{self.plan['token']}_{op['key'].replace('.', '_')}"
        text = getattr(msg, "message", "") or ""
        return text.endswith(marker) or (
            op["kind"] == "video" and getattr(getattr(msg, "document", None), "id", None) == op["media_id"]
        )

    def unchanged_card(self, v: Record, msg: Any) -> bool:
        card = v["card"]
        return bool(
            msg
            and getattr(msg, "id", None) == card["id"]
            and getattr(getattr(msg, "photo", None), "id", None) == card["media_id"]
            and msg.message == card["caption"]
            and utils.get_peer_id(msg.peer_id) == self.identity["peer"]
        )

    async def retry_reviewed(self, v: Record, op: Record, candidates: list[Any]) -> None:
        if op["edit"]:
            if not self.unchanged_card(v, candidates[0]):
                raise PendingReceipt("原占位消息内容已变化或无法读取，请人工核对")
        elif op["random_id"] != v.get("request", {}).get("id"):
            raise PendingReceipt("原请求标识冲突，请人工核对")
        if op["kind"] == "card":
            self.plan["poster"] = op["poster"]
        elif v.get("stage") and not v.get("stage_retired"):
            # Persist the refresh with the original target intent still attached.
            await self.refresh_stage(v, expired=False)
        _raise_if_control_signal(self.context)
        # Keep the reviewed intent until prepare_request replaces it.
        try:
            await self.deliver(v, op["caption"], card=op["kind"] == "card", replay=True)
        except RefreshUpload:
            v.update(gap="媒体引用过期，需手动补传")
            await self.save()

    async def retain(self, v: Record) -> None:
        """Only locally verified waiting children can acquire a private source."""
        peer = private_stage.configured(self.identity)
        if (
            not peer
            or not v.get("waiting")
            or v.get("pending")
            or v.get("message")
            or v["media"].get("protected")
            or v["media"].get("source")
            or coverage_errors(self.plan, [v])
        ):
            return
        if "stage" not in v:
            if sum("stage" in x for x in self.plan["volumes"]) >= private_stage.MAX_PER_FILE:
                return
            _raise_if_control_signal(self.context)
            v["stage"] = await private_stage.intent(self.context.task_id, self.plan, v, peer)
            await self.save()
        op = v["stage"]
        if op["peer"] != peer or op["binding"] != v["binding"]:
            return
        state = await asyncio.to_thread(volume_staging.read, op)
        if state["phase"] not in ("prepared", "sending"):
            return
        try:
            await self.source(op).run(media=input_media(v["media"], False))
        except private_stage.SourceUnavailable:
            logger.warning("私有暂存暂不可用，保留原始媒体与账本")

    def source(self, op: Record) -> private_stage.Source:
        return private_stage.Source(self.client, op, lambda: _raise_if_control_signal(self.context))

    async def refresh_stage(self, v: Record, *, expired: bool) -> bool:
        op = v["stage"]
        if (
            op["sender"] != self.identity["sender"]
            or op["target"] != self.identity["peer"]
            or op["binding"] != media_binding(self.plan, v)
            or op["media_id"] != v["media"]["id"]
        ):
            raise PendingReceipt("暂存卷身份冲突")
        state = await asyncio.to_thread(volume_staging.read, op)
        dependency = dict(task=self.context.task_id, token=self.plan["token"], volume=v["key"], confirmed=False)
        if dependency not in state["deps"]:
            raise PendingReceipt("暂存依赖与原卷冲突")
        try:
            doc = await self.source(op).run()
        except private_stage.SourceUnavailable:
            raise PendingReceipt("私有暂存待核对，保留原卷") from None
        if not doc:
            if expired and state["phase"] == "released":
                discard_media(v)
                v.update(gap="解除暂存后原引用过期，请手动补传", attempt=self.context.repair_id)
                await self.save()
                raise PendingReceipt("原引用过期，等待手动补传")
            return False
        v["media"].update(reference(doc))
        if v.get("stage_rejected_ref") != reference_digest(v["media"]):
            v.pop("stage_rejected_ref", None)
        await self.save()
        if expired:
            await asyncio.to_thread(volume_staging.update, op, refresh=True)
            logger.info("fMP4 private stage refreshed_expired=1")
        return True

    async def refresh(self, ref: Record, card: bool) -> bool:
        if not ref.get("source"):
            return False
        msg = await self.client.get_messages(self.peer, ids=ref["source"])
        obj = getattr(msg, "photo" if card else "document", None)
        if (
            not obj
            or obj.id != ref["id"]
            or msg.id != ref["source"]
            or utils.get_peer_id(msg.peer_id) != self.identity["peer"]
            or getattr(msg, "noforwards", False)
        ):
            return False
        ref.update(reference(obj, msg.id))
        await self.save()
        return True

    async def prepare_request(self, v: Record, op: Record, *, replay: bool) -> None:
        op["sent_at"] = time.time()
        op["binding"] = operation_binding(self.plan, v, op)
        v["pending"] = op
        await self.save()
        try:
            _raise_if_control_signal(self.context)
        except (UploadCancelledError, UploadPausedError):
            if not replay:
                v.pop("pending")
                await self.save()
            raise

    async def missing_card(self, edit: int) -> bool:
        """Telethon also returns None for ambiguous reads. Require explicit absence on an accessible peer."""
        _raise_if_control_signal(self.context)
        entity = await self.client.get_entity(self.peer)
        if (
            not isinstance(entity, (types.Channel, types.Chat, types.User))
            or utils.get_peer_id(entity) != self.identity["peer"]
            or any(getattr(entity, flag, False) for flag in ("left", "min", "restricted", "deleted", "deactivated"))
        ):
            return False
        ids: list[types.TypeInputMessage] = [types.InputMessageID(edit)]
        request = (
            functions.channels.GetMessagesRequest(self.peer, ids)
            if isinstance(entity, types.Channel)
            else functions.messages.GetMessagesRequest(ids)
        )
        result = await self.client(request)
        messages = getattr(result, "messages", [])
        if len(messages) != 1 or not isinstance(messages[0], types.MessageEmpty):
            return False
        empty = messages[0]
        return bool(
            empty.id == edit and (empty.peer_id is None or utils.get_peer_id(empty.peer_id) == self.identity["peer"])
        )

    async def editable_or_deleted(self, v: Record, current: Any) -> bool:
        if current is None and await self.missing_card(v["card"]["id"]):
            v.pop("card")
            return True
        return self.unchanged_card(v, current)

    async def edit_target(self, v: Record, replay: bool) -> int:
        edit = int(v.get("card", {}).get("id", 0))
        if edit and not replay:
            current = await self.client.get_messages(self.peer, ids=edit)
            if not await self.editable_or_deleted(v, current):
                raise UnconfirmedPartError("原占位消息内容已变化或无法读取，已停止编辑")
        return 0 if v.get("append_only") or not v.get("card") else edit

    async def check_replay(self, v: Record, replay: bool, rid: int | None) -> None:
        if replay and rid:
            if await asyncio.to_thread(volume_receipts.lookup, self.context.task_id, self.plan, v["pending"]):
                raise PendingReceipt("原请求已有更新，请重新核对")
            _raise_if_control_signal(self.context)

    async def rejected(self, v: Record, edit: int, exc: Exception, *, staged_retry: bool) -> bool:
        refused = bool(edit and isinstance(exc, _EDIT_REFUSED))
        if refused:
            current = await self.client.get_messages(self.peer, ids=edit)
            if self.matches(current, v["pending"]):
                await self.confirm(v, current)
                return True
            if not await self.editable_or_deleted(v, current):
                raise PendingReceipt("无法确认原编辑未生效，已停止追加") from exc
            v["append_only"] = True
        v.pop("pending")
        if staged_retry and isinstance(exc, _EXPIRED):
            v["stage_rejected_ref"] = reference_digest(v["media"])
        await self.save()
        return refused

    async def retry_reference(self, v: Record, ref: Record, card: bool, staged: bool, refreshed: bool) -> bool:
        if staged:
            if refreshed:
                raise PendingReceipt("刷新后的暂存引用仍被拒绝，请核对")
            return await self.refresh_stage(v, expired=True)
        return not refreshed and await self.refresh(ref, card)

    async def prepare_send(
        self, v: Record, ref: Record, card: bool, kind: str, caption: str, edit: int, *, replay: bool
    ) -> Any:
        if not edit:
            await private_stage.require_send_capacity(self.identity["sender"])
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
            replay=replay,
        )
        await self.check_replay(v, replay, rid)
        return request

    async def deliver(self, v: Record, caption: str, *, card: bool = False, replay: bool = False) -> None:
        if v.get("pending") and not replay:
            await self.reconcile(v)
            return
        _raise_if_control_signal(self.context)
        ref = await self.poster() if card else v["media"]
        staged = not card and "stage" in v and not v.get("stage_retired")
        if staged and not replay:
            # Check protection/identity even if a cached token might still work.
            await self.refresh_stage(v, expired=False)
        edit = await self.edit_target(v, replay)
        kind = "card" if card else "video"
        refreshed = False
        while True:
            _raise_if_control_signal(self.context)
            request = await self.prepare_send(v, ref, card, kind, caption, edit, replay=replay)
            try:
                result = await self.client(request)
            except (errors.RandomIdDuplicateError, errors.MessageNotModifiedError):
                await self.reconcile(v)
                return
            except (errors.BadRequestError, errors.ForbiddenError, errors.FloodError, errors.UnauthorizedError) as exc:
                if await self.rejected(v, edit, exc, staged_retry=staged and refreshed):
                    if not v.get("append_only"):
                        return
                    edit = 0
                    continue
                if not isinstance(exc, _EXPIRED):
                    raise
                if await self.retry_reference(v, ref, card, staged, refreshed):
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
        try:
            caption = card_caption(self.plan, v, children)
            if v.get("card", {}).get("caption") == caption:
                return
            await self.deliver(v, caption, card=True)
        except PendingReceipt:
            return
        except _CONTROL:
            raise
        except Exception as exc:
            if v.get("pending"):
                raise UnconfirmedPartError() from exc
            logger.warning("分卷 %s 占位卡未发布 (%s)，保留卷账本", v["key"], type(exc).__name__)
