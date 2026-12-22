"""In-memory MTProto sender, media storage and independent channel fixtures."""

from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace as NS
from typing import Any

from telethon import errors
from telethon.tl import functions, types

PEER_ID = -1001234567890
CHANNEL_RAW_ID = 1234567890
SENDER_ID = 72


class FakeMtprotoServer:
    """In-memory Telegram storage & channel simulator honoring MTProto upload/send/edit rules."""

    def __init__(
        self,
        *,
        channel_id: int = CHANNEL_RAW_ID,
        consume_parts_on_assemble: bool = False,
        idempotent_random_id: bool = False,
    ) -> None:
        self.channel_id = channel_id
        self.peer_id = int(f"-100{channel_id}")
        self.parts: dict[int, dict[int, tuple[int, bytes]]] = {}
        self.documents: dict[int, bytes] = {}
        self.photos: dict[int, bytes] = {}
        self.messages: dict[int, Any] = {}
        self.random_id_map: dict[int, int] = {}
        self.consume_parts_on_assemble = consume_parts_on_assemble
        self.idempotent_random_id = idempotent_random_id
        self.hidden_history = False
        self._next_doc = 500
        self._next_msg = 100
        self.update_handlers: list[Any] = []

    def _handle_upload_media(self, req: Any) -> Any:
        media = req.media
        if isinstance(media, types.InputMediaUploadedPhoto):
            self._next_doc += 1
            pid = self._next_doc
            self.photos[pid] = b"poster"
            return NS(photo=NS(id=pid, access_hash=11, file_reference=b"photo-ref"), document=None)
        if not isinstance(media, types.InputMediaUploadedDocument):
            raise ValueError(f"Unsupported UploadMediaRequest media: {type(media)}")
        fid, total = int(media.file.id), int(media.file.parts)
        stored = self.parts.get(fid, {})
        for idx in range(total):
            if idx not in stored:
                raise errors.FilePart0MissingError(req) if idx == 0 else errors.FilePartMissingError(req, capture=idx)
        blob = b"".join(stored[i][1] for i in range(total))
        if self.consume_parts_on_assemble:
            self.parts.pop(fid, None)
        self._next_doc += 1
        did = self._next_doc
        self.documents[did] = blob
        return NS(document=NS(id=did, access_hash=22, file_reference=b"doc-ref"), photo=None)

    def _handle_send_media(self, req: Any) -> Any:
        rid = getattr(req, "random_id", None)
        if rid and rid in self.random_id_map:
            if self.idempotent_random_id:
                existing = self.messages[self.random_id_map[rid]]
                return NS(updates=[types.UpdateMessageID(id=existing.id, random_id=rid), NS(message=existing)])
            raise errors.RandomIdDuplicateError(req)
        self._next_msg += 1
        mid = self._next_msg
        if rid:
            self.random_id_map[rid] = mid
        is_photo = isinstance(req.media, types.InputMediaPhoto)
        media_obj = NS(id=req.media.id.id, access_hash=22, file_reference=b"live-ref")
        msg = NS(
            id=mid,
            chat_id=self.peer_id,
            peer_id=types.PeerChannel(self.channel_id),
            message=req.message,
            photo=media_obj if is_photo else None,
            document=None if is_photo else media_obj,
            video=None if is_photo else media_obj,
            date=NS(timestamp=lambda: 1_700_000_000.0),
        )
        self.messages[mid] = msg
        updates = [NS(message=msg)]
        if rid:
            updates.insert(0, types.UpdateMessageID(id=mid, random_id=rid))
        return NS(updates=updates)

    def _handle_edit_media(self, req: Any) -> Any:
        mid = int(req.id)
        cur = self.messages.get(mid)
        if cur is None:
            raise errors.MessageIdInvalidError(req)
        is_photo = isinstance(req.media, types.InputMediaPhoto)
        new_media_id = req.media.id.id if req.media else None
        cur_media_id = getattr(cur.photo if is_photo else cur.document, "id", None)
        if cur.message == req.message and cur_media_id == new_media_id:
            raise errors.MessageNotModifiedError(req)
        media_obj = NS(id=new_media_id, access_hash=22, file_reference=b"live-ref")
        updated = NS(
            id=mid,
            chat_id=self.peer_id,
            peer_id=types.PeerChannel(self.channel_id),
            message=req.message,
            photo=media_obj if is_photo else None,
            document=None if is_photo else media_obj,
            video=None if is_photo else media_obj,
            date=cur.date,
        )
        self.messages[mid] = updated
        return NS(updates=[NS(message=updated)])

    def _handle_readback(self, req: Any) -> Any:
        if isinstance(req, functions.messages.GetHistoryRequest):
            if self.hidden_history:
                return NS(messages=[])
            ordered = [self.messages[k] for k in sorted(self.messages, reverse=True)]
            if req.offset_id:
                ordered = [m for m in ordered if m.id < req.offset_id]
            return NS(messages=ordered[: req.limit])
        out = []
        for item in req.id:
            mid = int(item.id if hasattr(item, "id") else item)
            msg = self.messages.get(mid)
            out.append(types.MessageEmpty(id=mid, peer_id=types.PeerChannel(self.channel_id)) if msg is None else msg)
        return NS(messages=out)

    def handle(self, req: Any) -> Any:
        if isinstance(req, (functions.upload.SaveBigFilePartRequest, functions.upload.SaveFilePartRequest)):
            total = int(getattr(req, "file_total_parts", -1))
            self.parts.setdefault(int(req.file_id), {})[int(req.file_part)] = (total, bytes(req.bytes))
            return True
        if isinstance(req, functions.messages.UploadMediaRequest):
            return self._handle_upload_media(req)
        if isinstance(req, functions.messages.SendMediaRequest):
            return self._handle_send_media(req)
        if isinstance(req, functions.messages.EditMessageRequest):
            return self._handle_edit_media(req)
        if isinstance(
            req,
            (
                functions.channels.GetMessagesRequest,
                functions.messages.GetMessagesRequest,
                functions.messages.GetHistoryRequest,
            ),
        ):
            return self._handle_readback(req)
        raise NotImplementedError(f"Unhandled fake MTProto request: {type(req)}")


class FakeMtprotoSender:
    """Minimal MTProtoSender stand-in compatible with RpcInterceptor."""

    def __init__(self, server: FakeMtprotoServer) -> None:
        self._server = server

    def send(self, request: Any, ordered: bool = False) -> asyncio.Future[Any]:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        try:
            res = self._server.handle(request)
        except BaseException as exc:
            fut.set_exception(exc)
        else:
            fut.set_result(res)
        return fut


class FakeTelethonClient:
    """Minimal Telethon-like client implementing real _call retry semantics over FakeMtprotoSender."""

    def __init__(self, server: FakeMtprotoServer, *, sender_id: int = SENDER_ID, request_retries: int = 5) -> None:
        self._server = server
        self._sender = FakeMtprotoSender(server)
        self._sender_id = sender_id
        self._request_retries = request_retries
        self._handlers: list[Any] = []
        self._next_upload_id = itertools.count(9_999_001)

    def add_event_handler(self, callback: Any, event: Any) -> None:
        self._handlers.append((callback, event))
        self._server.update_handlers.append(callback)

    async def push_update(self, update: Any) -> None:
        for cb, _ev in list(self._handlers):
            await cb(update)

    async def get_me(self) -> Any:
        return NS(id=self._sender_id)

    async def get_input_entity(self, target: Any) -> Any:
        return types.InputPeerChannel(self._server.channel_id, 0)

    async def get_entity(self, target: Any) -> Any:
        return types.Channel(
            id=self._server.channel_id,
            title="Synthetic",
            photo=types.ChatPhotoEmpty(),
            date=None,
            access_hash=0,
        )

    async def upload_file(self, data: Any, file_name: str = "file.bin") -> Any:
        raw = data.read() if hasattr(data, "read") else bytes(data)
        fid = next(self._next_upload_id)
        await self(functions.upload.SaveFilePartRequest(file_id=fid, file_part=0, bytes=raw))
        return types.InputFile(id=fid, parts=1, name=file_name, md5_checksum="")

    async def get_messages(self, peer: Any, ids: Any = None, limit: int | None = None, offset_id: int = 0) -> Any:
        if ids is not None:
            single = isinstance(ids, int)
            id_list = [types.InputMessageID(ids)] if single else [types.InputMessageID(i) for i in ids]
            res = await self(functions.channels.GetMessagesRequest(peer, id_list))
            msgs = [None if isinstance(m, types.MessageEmpty) else m for m in res.messages]
            return msgs[0] if single else msgs
        res = await self(
            functions.messages.GetHistoryRequest(
                peer=peer,
                offset_id=offset_id,
                offset_date=None,
                add_offset=0,
                limit=limit or 100,
                max_id=0,
                min_id=0,
                hash=0,
            )
        )
        return list(res.messages)

    async def download_media(self, message: Any, file: Any = None, thumb: Any = None) -> bytes:
        assert thumb is None, "Original Document verification must not download preview thumbnails"
        blob = self._server.documents[int(message.document.id)]
        if file is not None:
            file.write(blob)
            return blob
        return blob

    async def _call(self, sender: Any, request: Any, ordered: bool = False, flood_sleep_threshold: Any = None) -> Any:
        last_error: BaseException | None = None
        attempts = 0
        for _ in range(self._request_retries + 1):
            attempts += 1
            try:
                return await sender.send(request, ordered=ordered)
            except (errors.ServerError, errors.TimedOutError) as exc:
                last_error = exc
                await asyncio.sleep(0)
        raise ValueError(f"Request was unsuccessful {attempts} time(s)") from last_error

    async def __call__(self, request: Any, ordered: bool = False) -> Any:
        return await self._call(self._sender, request, ordered=ordered)
