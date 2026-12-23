"""In-memory MTProto sender, media storage and independent channel fixtures."""

from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace as NS
from typing import Any

from telethon import errors, utils
from telethon.tl import functions, types

PEER_ID = -1001234567890
CHANNEL_RAW_ID = 1234567890
STAGE_PEER_ID = -1001234567891
STAGE_CHANNEL_RAW_ID = 1234567891
SENDER_ID = 72


def _channel_entity(channel_id: int, flags: dict[str, Any]) -> types.Channel:
    return types.Channel(
        id=channel_id,
        title=flags.get("title", "Synthetic"),
        photo=types.ChatPhotoEmpty(),
        date=None,
        access_hash=0,
        broadcast=flags.get("broadcast", True),
        creator=flags.get("creator", True),
        megagroup=flags.get("megagroup", False),
        username=flags.get("username"),
        usernames=flags.get("usernames"),
        left=flags.get("left", False),
        restricted=flags.get("restricted", False),
        min=flags.get("min", False),
        noforwards=flags.get("noforwards", False),
        has_link=flags.get("has_link", False),
        admin_rights=flags.get(
            "admin_rights",
            types.ChatAdminRights(post_messages=True, edit_messages=True, delete_messages=True),
        ),
    )


class FakeMtprotoServer:
    """In-memory Telegram storage & multi-channel simulator honoring MTProto upload/send/edit/delete rules."""

    def __init__(
        self,
        *,
        channel_id: int = CHANNEL_RAW_ID,
        stage_channel_id: int | None = None,
        consume_parts_on_assemble: bool = False,
        idempotent_random_id: bool = False,
        enforce_file_refs: bool = False,
    ) -> None:
        self.channel_id = channel_id
        self.peer_id = int(f"-100{channel_id}")
        self.stage_channel_id = stage_channel_id
        self.stage_peer_id = int(f"-100{stage_channel_id}") if stage_channel_id is not None else None
        self.parts: dict[int, dict[int, tuple[int, bytes]]] = {}
        self.documents: dict[int, bytes] = {}
        self.photos: dict[int, bytes] = {}
        self.channel_messages: dict[int, dict[int, Any]] = {channel_id: {}}
        self.channel_flags: dict[int, dict[str, Any]] = {channel_id: {"title": "Synthetic Target"}}
        if stage_channel_id is not None:
            self.channel_messages[stage_channel_id] = {}
            self.channel_flags[stage_channel_id] = {"title": "Synthetic Stage"}
        self.messages: dict[int, Any] = self.channel_messages[channel_id]
        self.random_id_map: dict[int, tuple[int, int]] = {}
        self.consume_parts_on_assemble = consume_parts_on_assemble
        self.idempotent_random_id = idempotent_random_id
        self.enforce_file_refs = enforce_file_refs
        self.valid_refs: dict[int, set[bytes]] = {}
        self.channel_doc_refs: dict[tuple[int, int], bytes] = {}
        self.rejected_docs: set[int] = set()
        self._ref_seq = itertools.count(1)
        self.hidden_history = False
        self._next_doc = 500
        self._next_msg = 100
        self.update_handlers: list[Any] = []

    def _channel_id_of(self, peer: Any) -> int:
        if peer is None:
            return self.channel_id
        if isinstance(peer, int):
            return int(str(peer)[4:]) if str(peer).startswith("-100") else peer
        cid = getattr(peer, "channel_id", None)
        if cid is not None:
            return int(cid)
        try:
            resolved = utils.get_peer_id(peer)
            return int(str(resolved)[4:]) if str(resolved).startswith("-100") else int(resolved)
        except Exception:
            return self.channel_id

    def _channel_store(self, cid: int) -> dict[int, Any]:
        return self.channel_messages.setdefault(cid, {})

    def _mint_ref(self, doc_id: int, prefix: str = "doc") -> bytes:
        ref = f"{prefix}-ref-{doc_id}-v{next(self._ref_seq)}".encode()
        self.valid_refs.setdefault(doc_id, set()).add(ref)
        return ref

    def expire_document_refs(self, doc_id: int) -> None:
        """Invalidate all currently minted refs for a document (simulating Telegram TTL expiry)."""
        self.valid_refs[doc_id] = set()
        for key in [k for k in self.channel_doc_refs if k[1] == doc_id]:
            del self.channel_doc_refs[key]

    def reject_all_refs_for(self, doc_id: int) -> None:
        """Force Telegram to reject even freshly refreshed refs for a document."""
        self.rejected_docs.add(doc_id)

    def _check_doc_ref(self, req: Any, doc_id: int, ref: bytes) -> None:
        if doc_id in self.rejected_docs:
            raise errors.FileReferenceExpiredError(req)
        if self.enforce_file_refs and ref not in self.valid_refs.get(doc_id, set()):
            raise errors.FileReferenceExpiredError(req)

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
        ref = self._mint_ref(did, "upload")
        return NS(document=NS(id=did, access_hash=22, file_reference=ref, size=len(blob)), photo=None)

    def _handle_send_media(self, req: Any) -> Any:
        cid = self._channel_id_of(getattr(req, "peer", None))
        peer_id = int(f"-100{cid}")
        store = self._channel_store(cid)
        flags = self.channel_flags.get(cid, {})
        is_photo = isinstance(req.media, types.InputMediaPhoto)
        if not is_photo:
            self._check_doc_ref(req, int(req.media.id.id), bytes(req.media.id.file_reference))
        rid = getattr(req, "random_id", None)
        if rid and rid in self.random_id_map:
            if self.idempotent_random_id:
                prev_cid, prev_mid = self.random_id_map[rid]
                existing = self._channel_store(prev_cid)[prev_mid]
                return NS(updates=[types.UpdateMessageID(id=existing.id, random_id=rid), NS(message=existing)])
            raise errors.RandomIdDuplicateError(req)
        self._next_msg += 1
        mid = self._next_msg
        if rid:
            self.random_id_map[rid] = (cid, mid)
        doc_id = int(req.media.id.id)
        doc_size = len(self.documents.get(doc_id, b"")) if not is_photo else 0
        ref = b"photo-ref" if is_photo else self._mint_ref(doc_id, "live")
        media_obj = NS(id=doc_id, access_hash=22, file_reference=ref, size=doc_size)
        msg = NS(
            id=mid,
            chat_id=peer_id,
            peer_id=types.PeerChannel(cid),
            message=req.message,
            photo=media_obj if is_photo else None,
            document=None if is_photo else media_obj,
            video=None if is_photo else media_obj,
            out=True,
            edit_date=None,
            fwd_from=None,
            noforwards=bool(flags.get("noforwards", False)),
            date=NS(timestamp=lambda: 1_700_000_000.0),
        )
        store[mid] = msg
        updates = [NS(message=msg)]
        if rid:
            updates.insert(0, types.UpdateMessageID(id=mid, random_id=rid))
        return NS(updates=updates)

    def _handle_edit_media(self, req: Any) -> Any:
        cid = self._channel_id_of(getattr(req, "peer", None))
        peer_id = int(f"-100{cid}")
        store = self._channel_store(cid)
        flags = self.channel_flags.get(cid, {})
        mid = int(req.id)
        cur = store.get(mid)
        if cur is None:
            raise errors.MessageIdInvalidError(req)
        is_photo = isinstance(req.media, types.InputMediaPhoto)
        if not is_photo and req.media is not None:
            self._check_doc_ref(req, int(req.media.id.id), bytes(req.media.id.file_reference))
        new_media_id = int(req.media.id.id) if req.media else None
        cur_media_id = getattr(cur.photo if is_photo else cur.document, "id", None)
        if cur.message == req.message and cur_media_id == new_media_id:
            raise errors.MessageNotModifiedError(req)
        doc_size = len(self.documents.get(new_media_id or 0, b"")) if not is_photo else 0
        ref = b"photo-ref" if is_photo else self._mint_ref(new_media_id or 0, "edit")
        media_obj = NS(id=new_media_id, access_hash=22, file_reference=ref, size=doc_size)
        updated = NS(
            id=mid,
            chat_id=peer_id,
            peer_id=types.PeerChannel(cid),
            message=req.message,
            photo=media_obj if is_photo else None,
            document=None if is_photo else media_obj,
            video=None if is_photo else media_obj,
            out=True,
            edit_date=1_700_000_010.0,
            fwd_from=None,
            noforwards=bool(flags.get("noforwards", False)),
            date=cur.date,
        )
        store[mid] = updated
        return NS(updates=[NS(message=updated)])

    def _fresh_view(self, cid: int, msg: Any) -> Any:
        flags = self.channel_flags.get(cid, {})
        if msg.document is None:
            return NS(**{**msg.__dict__, "noforwards": bool(flags.get("noforwards", False))})
        doc_id = int(msg.document.id)
        # Mirror real Telegram: every readback returns a freshly minted opaque file_reference.
        fresh_ref = self._mint_ref(doc_id, "stage" if cid == self.stage_channel_id else "read")
        self.channel_doc_refs[(cid, doc_id)] = fresh_ref
        fresh_doc = NS(**{**msg.document.__dict__, "file_reference": fresh_ref})
        return NS(
            **{
                **msg.__dict__,
                "document": fresh_doc,
                "video": fresh_doc,
                "noforwards": bool(flags.get("noforwards", False)),
            }
        )

    def _handle_readback(self, req: Any) -> Any:
        cid = self._channel_id_of(getattr(req, "peer", None) or getattr(req, "channel", None))
        store = self._channel_store(cid)
        if isinstance(req, functions.messages.SearchRequest):
            q = getattr(req, "q", "") or ""
            ordered = [
                self._fresh_view(cid, store[k]) for k in sorted(store, reverse=True) if q in (store[k].message or "")
            ]
            return NS(messages=ordered[: req.limit])
        if isinstance(req, functions.messages.GetHistoryRequest):
            if self.hidden_history:
                return NS(messages=[])
            ordered = [self._fresh_view(cid, store[k]) for k in sorted(store, reverse=True)]
            if req.offset_id:
                ordered = [m for m in ordered if m.id < req.offset_id]
            return NS(messages=ordered[: req.limit])
        out = []
        for item in req.id:
            mid = int(item.id if hasattr(item, "id") else item)
            msg = store.get(mid)
            out.append(
                types.MessageEmpty(id=mid, peer_id=types.PeerChannel(cid))
                if msg is None
                else self._fresh_view(cid, msg)
            )
        return NS(messages=out)

    def _handle_delete(self, req: Any) -> Any:
        cid = self._channel_id_of(getattr(req, "channel", None) or getattr(req, "peer", None))
        store = self._channel_store(cid)
        for mid in getattr(req, "id", []):
            store.pop(int(mid), None)
        return types.messages.AffectedMessages(pts=0, pts_count=len(getattr(req, "id", [])))

    def _handle_upload_part(self, req: Any) -> bool:
        total = int(getattr(req, "file_total_parts", -1))
        self.parts.setdefault(int(req.file_id), {})[int(req.file_part)] = (total, bytes(req.bytes))
        return True

    def _handle_check_invite(self, _req: Any) -> Any:
        cid = self.stage_channel_id or self.channel_id
        return NS(chat=_channel_entity(cid, self.channel_flags.get(cid, {})))

    def handle(self, req: Any) -> Any:
        routes = (
            ((functions.upload.SaveBigFilePartRequest, functions.upload.SaveFilePartRequest), self._handle_upload_part),
            (functions.messages.UploadMediaRequest, self._handle_upload_media),
            (functions.messages.SendMediaRequest, self._handle_send_media),
            (functions.messages.EditMessageRequest, self._handle_edit_media),
            ((functions.channels.DeleteMessagesRequest, functions.messages.DeleteMessagesRequest), self._handle_delete),
            (functions.messages.CheckChatInviteRequest, self._handle_check_invite),
            (
                (
                    functions.channels.GetMessagesRequest,
                    functions.messages.GetMessagesRequest,
                    functions.messages.GetHistoryRequest,
                    functions.messages.SearchRequest,
                ),
                self._handle_readback,
            ),
        )
        for req_types, handler in routes:
            if isinstance(req, req_types):
                return handler(req)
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

    def _resolve_cid(self, target: Any) -> int:
        if isinstance(target, str):
            raw = target.strip()
            if raw.startswith("-100") and raw[4:].isdigit():
                return int(raw[4:])
            if raw.lstrip("-").isdigit():
                return int(raw)
        return self._server._channel_id_of(target)

    async def get_input_entity(self, target: Any) -> Any:
        return types.InputPeerChannel(self._resolve_cid(target), 0)

    async def get_entity(self, target: Any) -> Any:
        cid = self._resolve_cid(target)
        return _channel_entity(cid, self._server.channel_flags.get(cid, {}))

    async def upload_file(self, data: Any, file_name: str = "file.bin") -> Any:
        raw = data.read() if hasattr(data, "read") else bytes(data)
        fid = next(self._next_upload_id)
        await self(functions.upload.SaveFilePartRequest(file_id=fid, file_part=0, bytes=raw))
        return types.InputFile(id=fid, parts=1, name=file_name, md5_checksum="")

    async def get_messages(
        self,
        peer: Any,
        ids: Any = None,
        limit: int | None = None,
        offset_id: int = 0,
        search: str | None = None,
    ) -> Any:
        input_peer = types.InputPeerChannel(self._resolve_cid(peer), 0) if isinstance(peer, (int, str)) else peer
        if ids is not None:
            single = isinstance(ids, int)
            id_list = [types.InputMessageID(ids)] if single else [types.InputMessageID(i) for i in ids]
            res = await self(functions.channels.GetMessagesRequest(input_peer, id_list))
            msgs = [None if isinstance(m, types.MessageEmpty) else m for m in res.messages]
            return msgs[0] if single else msgs
        if search is not None:
            res = await self(
                functions.messages.SearchRequest(
                    peer=input_peer,
                    q=search,
                    filter=types.InputMessagesFilterEmpty(),
                    min_date=None,
                    max_date=None,
                    offset_id=offset_id,
                    add_offset=0,
                    limit=limit or 100,
                    max_id=0,
                    min_id=0,
                    hash=0,
                )
            )
            return list(res.messages)
        res = await self(
            functions.messages.GetHistoryRequest(
                peer=input_peer,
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

    async def delete_messages(self, peer: Any, message_ids: list[int]) -> Any:
        input_peer = types.InputPeerChannel(self._resolve_cid(peer), 0) if isinstance(peer, (int, str)) else peer
        return await self(functions.channels.DeleteMessagesRequest(input_peer, [int(m) for m in message_ids]))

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
