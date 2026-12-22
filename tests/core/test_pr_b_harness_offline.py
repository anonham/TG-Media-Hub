"""Offline full-stack validation of PR B (#102) tooling, wire telemetry, and recovery paths.

Uses a faithful in-process fake MTProto storage/delivery server with real Telethon
request types, real SQLite scratch DB, real ZeroDiskFmp4StreamUploader, real
VolumePublisher / VolumeDelivery, real target_verify, and zero network access.
"""

from __future__ import annotations

import asyncio
import hashlib
import shutil
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

import pytest
from e2e_live.harness import scratch_env, server_proc
from e2e_live.harness.pr_b_runner import (
    assert_report_sanitized,
    generate_synthetic_mp4,
    mark_manual_review_missing,
    parse_fmp4_transfer_logs,
    reset_pending_receipt_mapping,
    run_edit_unknown_delivery_scenario,
    run_known_total_active_drop,
    run_streaming_fmp4_scenario,
    write_sanitized_report,
)
from e2e_live.harness.receipts import Inventory, Receipt
from e2e_live.harness.rpc_faults import FaultRule, RpcInterceptor
from e2e_live.harness.target_verify import (
    verify_original_document_bytes,
    verify_target_messages,
)
from telethon import errors
from telethon.tl import functions, types

from app.core import fmp4_pipe_uploader as pipe_mod
from app.core.pipeline.engines.pikpak import fmp4 as fmp4_mod
from app.core.pipeline.placeholder import load_static_poster
from app.db.task_repository import TaskQueueRepository

PEER_ID = -1001234567890
CHANNEL_RAW_ID = 1234567890
SENDER_ID = 72
TOKEN = "0123456789ab"


class FakeMtprotoServer:
    """In-memory Telegram storage & channel simulator honoring MTProto upload/send/edit rules."""

    def __init__(self, *, consume_parts_on_assemble: bool = False, idempotent_random_id: bool = False) -> None:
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
            chat_id=PEER_ID,
            peer_id=types.PeerChannel(CHANNEL_RAW_ID),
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
            chat_id=PEER_ID,
            peer_id=types.PeerChannel(CHANNEL_RAW_ID),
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
            out.append(types.MessageEmpty(id=mid, peer_id=types.PeerChannel(CHANNEL_RAW_ID)) if msg is None else msg)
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

    def add_event_handler(self, callback: Any, event: Any) -> None:
        self._handlers.append((callback, event))
        self._server.update_handlers.append(callback)

    async def push_update(self, update: Any) -> None:
        for cb, _ev in list(self._handlers):
            await cb(update)

    async def get_me(self) -> Any:
        return NS(id=self._sender_id)

    async def get_input_entity(self, target: Any) -> Any:
        return types.InputPeerChannel(CHANNEL_RAW_ID, 0)

    async def get_entity(self, target: Any) -> Any:
        return types.Channel(
            id=CHANNEL_RAW_ID,
            title="Synthetic",
            photo=types.ChatPhotoEmpty(),
            date=None,
            access_hash=0,
        )

    async def upload_file(self, data: Any, file_name: str = "file.bin") -> Any:
        raw = data.read() if hasattr(data, "read") else bytes(data)
        fid = 9_999_001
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


@pytest.fixture(scope="module")
def synth_big_mp4(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("requires ffmpeg/ffprobe")
    dest = tmp_path_factory.mktemp("pr_b_offline_big") / "synth_big.mp4"
    # Produce a >10 MiB (>21 x 512 KiB) synthetic MP4 quickly (480x270 + noise hits exact CBR fast).
    path, size, _ = generate_synthetic_mp4(
        dest, duration_s=12, video_bitrate="8200k", width=480, height=270, fps=20, include_audio=True
    )
    assert size > 10 * 1024 * 1024, f"Expected >10 MiB synthetic sample, got {size}"
    return path


async def test_wire_telemetry_counts_telethon_internal_retries_and_restores():
    server = FakeMtprotoServer()
    client = FakeTelethonClient(server, request_retries=2)
    orig_send = FakeMtprotoSender.send
    orig_call = FakeTelethonClient._call
    orig_repair = pipe_mod.ZeroDiskFmp4StreamUploader.repair_prefix_part

    # Trigger 2 TimedOutErrors on assembly so Telethon _call retries internally (3 wire attempts total).
    rules = [
        FaultRule(
            category="assembly",
            action="fail_before_send",
            match_calls=(1, 2),
            error_factory=lambda req: errors.TimedOutError(req, "TIMEOUT"),
            label="telethon_internal_retry_probe",
        )
    ]
    fid = 424242
    server.parts[fid] = {0: (1, b"x" * 1024)}
    uploaded = types.InputMediaUploadedDocument(types.InputFileBig(fid, 1, "a.mp4"), "video/mp4", [])

    with RpcInterceptor(rules, sender_cls=FakeMtprotoSender, client_cls=FakeTelethonClient) as ic:
        res = await client(functions.messages.UploadMediaRequest(types.InputPeerChannel(CHANNEL_RAW_ID, 0), uploaded))
        assert res.document.id > 0
        summary = ic.summary()

    # Exact restoration check (zero residual monkeypatch).
    assert FakeMtprotoSender.send is orig_send
    assert FakeTelethonClient._call is orig_call
    assert pipe_mod.ZeroDiskFmp4StreamUploader.repair_prefix_part is orig_repair

    # 2 failed before send (not counted in sent_to_server) + 1 succeeded on attempt #3 -> 1 wire retry counted!
    assert len([e for e in ic.events if e.category == "assembly"]) == 3
    assert [e.wire_attempt for e in ic.events if e.category == "assembly"] == [1, 2, 3]
    assert summary.assembly_rpcs == 1
    assert summary.assembly_wire_retries == 1

    # Now test drop_response_after_server where attempt 1 & 2 actually reach server -> both counted as outbound RPCs!
    rules_after = [
        FaultRule(
            category="assembly",
            action="drop_response_after_server",
            match_calls=(1, 2),
            error_factory=lambda req: errors.TimedOutError(req, "TIMEOUT"),
            label="drop_after_server_retry_probe",
        )
    ]
    with RpcInterceptor(rules_after, sender_cls=FakeMtprotoSender, client_cls=FakeTelethonClient) as ic2:
        await client(functions.messages.UploadMediaRequest(types.InputPeerChannel(CHANNEL_RAW_ID, 0), uploaded))
        s2 = ic2.summary()
    assert s2.assembly_rpcs == 3
    assert s2.assembly_wire_retries == 2
    assert s2.dropped_responses == 2


async def test_target_verify_detects_duplicates_untracked_and_media_integrity(synth_big_mp4):
    raw = synth_big_mp4.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    good = verify_original_document_bytes(raw, volume="1", expected_sha256=sha, check_ffmpeg=True)
    assert good.ok and good.sha256_match is True and good.decodable and good.seekable
    assert good.video_codec == "h264" and good.audio_codec == "aac"
    assert good.verification_download_bytes == len(raw)

    bad_sha = verify_original_document_bytes(raw, volume="1", expected_sha256="0" * 64, check_ffmpeg=False)
    assert not bad_sha.ok and bad_sha.sha256_match is False

    corrupt = verify_original_document_bytes(b"not-an-mp4", volume="1", check_ffmpeg=True)
    assert not corrupt.ok and not corrupt.decodable

    # Multi-volume target verification + negative duplicate / untracked detection.
    r1 = Receipt("t1", str(PEER_ID), 101, "message", SENDER_ID, 1, "1", 501)
    r2 = Receipt("t1", str(PEER_ID), 102, "message", SENDER_ID, 1, "2", 502)
    inv = Inventory(rows=[r1, r2], task="t1", status="completed", account=1)

    def mk_msg(row: Receipt, text: str) -> Any:
        doc = NS(id=row.media)
        return NS(id=row.mid, chat_id=PEER_ID, message=text, video=doc, document=doc, photo=None)

    m1 = mk_msg(r1, f"[01/02] clip.mp4\n#{TOKEN}_1")
    m2 = mk_msg(r2, f"[02/02] clip.mp4\n#{TOKEN}_2")
    assert not verify_target_messages(
        [m1, m2], inv, task="t1", peer=PEER_ID, sender=SENDER_ID, name="clip.mp4", token=TOKEN
    ).ok
    ok_audit = verify_target_messages(
        [m1, m2],
        inv,
        task="t1",
        peer=PEER_ID,
        sender=SENDER_ID,
        name="clip.mp4",
        token=TOKEN,
        watermark=100,
        expected_keys={"1", "2"},
    )
    assert ok_audit.ok and ok_audit.visible_messages == 2 and ok_audit.duplicate_count == 0

    # Untracked duplicate message after watermark must fail loudly.
    dup = mk_msg(replace(r1, mid=103), f"[01/02] clip.mp4\n#{TOKEN}_1")
    bad_audit = verify_target_messages(
        [m1, m2, dup],
        inv,
        task="t1",
        peer=PEER_ID,
        sender=SENDER_ID,
        name="clip.mp4",
        token=TOKEN,
        watermark=100,
        expected_keys={"1", "2"},
    )
    assert not bad_audit.ok and bad_audit.duplicate_count == 1 and bad_audit.untracked_ids == [103]


async def test_offline_known_total_and_streaming_active_drop_p1_p0_and_control_off(synth_big_mp4):
    # 1. Known total_parts active drop control.
    server = FakeMtprotoServer()
    client = FakeTelethonClient(server)
    peer = await client.get_input_entity(PEER_ID)
    rec_known = await run_known_total_active_drop(
        client,
        peer,
        PEER_ID,
        synth_big_mp4,
        drop_part=1,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    assert rec_known.outcome == "pass"
    assert rec_known.missing_part_index == 1
    assert rec_known.rpc["repair_part_rpcs"] == 1
    assert rec_known.rpc["assembly_rpcs"] == 2
    assert rec_known.rpc["artificial_dropped_parts"] == [1]
    assert rec_known.document_reuse_verified is True and rec_known.server_input_reusable is None
    assert rec_known.media_integrity[0]["sha256_match"] is True
    assert rec_known.media_integrity[0]["decodable"] is True
    assert rec_known.media_integrity[0]["seekable"] is True

    # 2. Streaming (-1 -> N) drop part 1 with PREFIX_REPAIR=True.
    s2 = FakeMtprotoServer()
    c2 = FakeTelethonClient(s2)
    rec_p1, _ = await run_streaming_fmp4_scenario(
        scenario_id="B2_stream_drop_p1_on",
        group="prefix_repair",
        client=c2,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="artificial_drop_p1")
        ],
        fault_kind="artificial_drop_part_1",
        verify_doc_reuse=True,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    assert rec_p1.outcome == "pass"
    assert rec_p1.stream_runs == 1 and rec_p1.additional_stream_runs == 0
    assert rec_p1.missing_part_index == 1
    assert rec_p1.rpc["repair_part_rpcs"] == 1
    assert rec_p1.rpc["assembly_rpcs"] == 2
    assert rec_p1.rpc["edit_rpcs"] == 1
    assert rec_p1.visible_messages == 1 and rec_p1.duplicate_count == 0
    assert 0 < rec_p1.peak_prefix_cache_bytes <= 8 * pipe_mod.PART_SIZE
    assert rec_p1.media_integrity[0]["sha256_match"] is True
    assert rec_p1.media_integrity[0]["decodable"] is True
    assert rec_p1.media_integrity[0]["seekable"] is True

    # 3. Streaming (-1 -> N) drop part 0 (delayed patched header / FilePart0MissingError) with PREFIX_REPAIR=True.
    s3 = FakeMtprotoServer()
    c3 = FakeTelethonClient(s3)
    rec_p0, _ = await run_streaming_fmp4_scenario(
        scenario_id="B2_stream_drop_p0_on",
        group="prefix_repair",
        client=c3,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(0,), match_calls=(1,), label="artificial_drop_p0")
        ],
        fault_kind="artificial_drop_part_0",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    assert rec_p0.outcome == "pass"
    assert rec_p0.stream_runs == 1
    assert rec_p0.missing_part_index == 0
    assert rec_p0.rpc["repair_part_rpcs"] == 1
    assert rec_p0.media_integrity[0]["sha256_match"] is True
    assert rec_p0.media_integrity[0]["decodable"] is True
    assert rec_p0.media_integrity[0]["seekable"] is True

    # 4. Control arm: same drop part 1 with PREFIX_REPAIR=False -> 0 cache, 0 repair RPC, falls back to split!
    s4 = FakeMtprotoServer()
    c4 = FakeTelethonClient(s4)
    rec_off, _ = await run_streaming_fmp4_scenario(
        scenario_id="B2_stream_drop_p1_off",
        group="prefix_repair",
        client=c4,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="artificial_drop_p1")
        ],
        fault_kind="artificial_drop_part_1",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=True,
    )
    assert rec_off.outcome == "pass"
    assert {m["volume"] for m in rec_off.media_integrity if m["sha256_match"]} == {"1.1", "1.2"}
    assert rec_off.peak_prefix_cache_bytes == 0
    assert rec_off.rpc["repair_part_rpcs"] == 0
    assert rec_off.stream_runs >= 2  # Fell back to volume-level split recovery!
    assert rec_off.duplicate_count == 0


async def test_offline_prefix_edges_and_natural_delay(synth_big_mp4):
    # Out-of-cache part 8 -> uncached_part -> falls back without repair RPC.
    s1 = FakeMtprotoServer()
    c1 = FakeTelethonClient(s1)
    rec_p8, _ = await run_streaming_fmp4_scenario(
        scenario_id="B3_uncached_p8",
        group="prefix_repair",
        client=c1,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(8,), match_calls=(1,), label="artificial_drop_p8")
        ],
        fault_kind="artificial_drop_part_8",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_p8.missing_part_index == 8
    assert rec_p8.rpc["repair_part_rpcs"] == 0
    assert rec_p8.stream_runs >= 2

    # Double missing (parts 1 & 2) -> 1 repair RPC -> repeated_missing -> falls back.
    s2 = FakeMtprotoServer()
    c2 = FakeTelethonClient(s2)
    rec_dbl, _ = await run_streaming_fmp4_scenario(
        scenario_id="B4_double_missing",
        group="prefix_repair",
        client=c2,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule(
                "raw_part", "drop_part_fake_ok", part_indices=(1, 2), match_calls=(1, 2), label="artificial_drop_1_2"
            )
        ],
        fault_kind="artificial_drop_parts_1_2",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_dbl.rpc["repair_part_rpcs"] == 1
    assert rec_dbl.stream_runs >= 2

    # Repair timeout received vs unreceived.
    s3 = FakeMtprotoServer()
    c3 = FakeTelethonClient(s3)
    rec_rx, _ = await run_streaming_fmp4_scenario(
        scenario_id="B5_repair_timeout_received",
        group="prefix_repair",
        client=c3,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="artificial_drop_p1"),
            FaultRule(
                "repair_part",
                "drop_response_after_server",
                part_indices=(1,),
                match_calls=(1,),
                label="drop_repair_resp",
            ),
        ],
        fault_kind="repair_timeout_received",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    assert rec_rx.outcome == "pass" and rec_rx.stream_runs == 1 and rec_rx.rpc["repair_part_rpcs"] == 1
    assert rec_rx.media_integrity[0]["sha256_match"] is True

    s4 = FakeMtprotoServer()
    c4 = FakeTelethonClient(s4)
    rec_norx, _ = await run_streaming_fmp4_scenario(
        scenario_id="B6_repair_timeout_unreceived",
        group="prefix_repair",
        client=c4,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[
            FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="artificial_drop_p1"),
            FaultRule(
                "repair_part", "fail_before_send", part_indices=(1,), match_calls=(1,), label="fail_repair_before"
            ),
        ],
        fault_kind="repair_timeout_unreceived",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_norx.stream_runs >= 2 and rec_norx.duplicate_count == 0

    # Natural-delay tier (0.05s artificial delay, 0 drops) -> marks artificial_delay & sample_insufficient.
    s5 = FakeMtprotoServer()
    c5 = FakeTelethonClient(s5)
    rec_delay, _ = await run_streaming_fmp4_scenario(
        scenario_id="B7_natural_delay",
        group="prefix_repair",
        client=c5,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[FaultRule("assembly", "delay", match_calls=(1,), delay_s=0.05, label="artificial_delay:0.05s")],
        fault_kind="artificial_delay:0.05s",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_delay.outcome == "pass"
    assert rec_delay.sample_insufficient is True
    assert rec_delay.natural_missing_observed is False
    assert rec_delay.rpc["artificial_delay_s"] >= 0.05
    assert rec_delay.first_part_age_s >= 0.05
    assert round(rec_delay.assembly_result_ages_s[0] - rec_delay.assembly_start_ages_s[0], 3) >= 0.05

    # Natural 0s observation (fault_kind='none', 0 drops) also marks sample_insufficient=True.
    s6 = FakeMtprotoServer()
    c6 = FakeTelethonClient(s6)
    rec_zero, _ = await run_streaming_fmp4_scenario(
        scenario_id="B7_natural_delay_0s",
        group="prefix_repair",
        client=c6,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=True,
        reuse_input=False,
        rules=[],
        fault_kind="none",
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_zero.mode == "instrumented-control"
    assert rec_zero.outcome == "pass"
    assert rec_zero.sample_insufficient is True
    assert rec_zero.natural_missing_observed is False


@pytest.mark.parametrize("consume_parts", [False, True])
async def test_offline_assembly_reuse_reconnect_and_receipt_recovery(synth_big_mp4, consume_parts):
    # Assembly response lost AFTER server assembled: compare reusable vs consumed server storage.
    s1 = FakeMtprotoServer(consume_parts_on_assemble=consume_parts)
    c1 = FakeTelethonClient(s1)

    async def reconnect() -> FakeTelethonClient:
        return FakeTelethonClient(s1)

    rec_asm, tid = await run_streaming_fmp4_scenario(
        scenario_id=f"B11_asm_lost_consume_{int(consume_parts)}",
        group="input_reuse",
        client=c1,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=True,
        rules=[FaultRule("assembly", "drop_response_after_server", match_calls=(1,), label="drop_asm_resp")],
        fault_kind="drop_assembly_response_after_server",
        reconnect_client_fn=reconnect,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=not consume_parts,
    )
    assert rec_asm.stream_runs == 1 and rec_asm.additional_stream_runs == 0
    assert rec_asm.rpc["assembly_rpcs"] == 2
    if consume_parts:
        # Telegram rejected reused InputFileBig -> converted to gap + placeholder card, never auto-restreamed!
        row = TaskQueueRepository.get_by_id(tid)
        assert row is not None
        plan = next(iter(row["params"]["volume_plans"].values()))
        assert "gap" in plan["volumes"][0]
        assert rec_asm.duplicate_count == 0
        assert rec_asm.server_input_reusable is False
    else:
        assert rec_asm.outcome == "pass" and rec_asm.visible_messages == 1
        assert rec_asm.media_integrity[0]["sha256_match"] is True
        assert rec_asm.server_input_reusable is True
        assert rec_asm.estimated_avoided_upload_bytes > 0


async def test_offline_thumb_transient_doc_reuse_edit_and_cancel(synth_big_mp4):
    # 1. Thumbnail transient failure never reruns the main video stream.
    s_thumb = FakeMtprotoServer()
    c_thumb = FakeTelethonClient(s_thumb)
    rec_thumb, _ = await run_streaming_fmp4_scenario(
        scenario_id="B9a_thumb_transient",
        group="input_reuse",
        client=c_thumb,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[FaultRule("thumb_part", "fail_before_send", match_calls=(1, 2), label="thumb_transient")],
        fault_kind="thumb_transient_failure",
        thumbnail_data=load_static_poster(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
        verify_doc_reuse=True,
    )
    assert rec_thumb.outcome == "pass" and rec_thumb.stream_runs == 1 and rec_thumb.additional_stream_runs == 0
    assert "doc_reuse_ok=True" in rec_thumb.notes

    # 2. Assembled Document reuse (media committed before crash -> 0 new uploads, 0 new assemblies).
    s_doc = FakeMtprotoServer()
    c_doc = FakeTelethonClient(s_doc)
    rec_doc, _ = await run_streaming_fmp4_scenario(
        scenario_id="B9b_assembled_doc_reuse",
        group="input_reuse",
        client=c_doc,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[],
        fault_kind="crash_after_media_commit",
        crash_point="media",
        crash_committed=True,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_doc.outcome == "pass" and rec_doc.stream_runs == 1
    assert rec_doc.rpc["assembly_rpcs"] == 1 and rec_doc.rpc["send_rpcs"] == 1

    # 3. Real VolumeDelivery edit response lost + MessageNotModifiedError reconciliation.
    s_edit = FakeMtprotoServer()
    c_edit = FakeTelethonClient(s_edit)
    rec_edit = await run_edit_unknown_delivery_scenario(
        c_edit,
        PEER_ID,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    assert rec_edit.outcome == "pass" and rec_edit.visible_messages == 1 and rec_edit.duplicate_count == 0
    assert rec_edit.rpc["edit_rpcs"] == 2
    assert "MessageNotModifiedError" in rec_edit.rpc["server_errors"]

    # 4. Cancelled reviewed pending operation initiates zero new sends on resume.
    s_cancel = FakeMtprotoServer()
    c_cancel = FakeTelethonClient(s_cancel)

    async def review_missing(tid: str, _c: Any) -> str:
        row = TaskQueueRepository.get_by_id(tid)
        assert row is not None
        fid = next(iter(row["params"]["volume_plans"]))
        return await mark_manual_review_missing(tid, fid, "1", part_index=1)

    rec_cancel, _ = await run_streaming_fmp4_scenario(
        scenario_id="B17_cancelled_reviewed",
        group="unknown_receipt",
        client=c_cancel,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[FaultRule("send", "fail_before_send", match_calls=(1,), label="fail_send_before_cancel")],
        fault_kind="cancelled_after_manual_review",
        after_first_run_hook=review_missing,
        cancel_before_resume=True,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_cancel.rpc["send_rpcs"] == 0 and rec_cancel.visible_messages == 0
    assert any("UploadCancelledError" in n for n in rec_cancel.notes)


async def test_offline_send_lost_same_random_id_and_duplicate(synth_big_mp4):
    # Case A: Exact live-harness B15 flow using return_empty_history + reset_pending_receipt_mapping!
    s = FakeMtprotoServer()
    c = FakeTelethonClient(s)

    async def reset_and_review(tid: str, _client: Any) -> str:
        reset_pending_receipt_mapping(tid)
        row = TaskQueueRepository.get_by_id(tid)
        assert row is not None
        fid = next(iter(row["params"]["volume_plans"]))
        return await mark_manual_review_missing(tid, fid, "1", part_index=1)

    rec, _ = await run_streaming_fmp4_scenario(
        scenario_id="B15_send_random_id_duplicate",
        group="unknown_receipt",
        client=c,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[
            FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp"),
            FaultRule("readback", "return_empty_history", match_calls=(1, 2), label="hide_readback_until_replay"),
        ],
        fault_kind="drop_send_and_replay_same_random_id",
        after_first_run_hook=reset_and_review,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert "RandomIdDuplicateError" in rec.rpc["server_errors"]
    assert rec.outcome == "pass"
    assert rec.visible_messages == 1 and rec.duplicate_count == 0
    # RandomIdDuplicateError inherits from ServerError (500), so Telethon _call internally
    # retries 5 times on replay: 1 initial + 1 replay + 5 Telethon internal wire retries = 7!
    assert rec.rpc["send_rpcs"] == 7
    assert rec.rpc["send_wire_retries"] == 5
    assert rec.manual_review_result == "reviewed_missing_replay_same_id"
    assert len(s.messages) == 1

    # Case B: Real-Telegram-observed idempotent Updates return on identical random_id replay (B15 live finding).
    s_idem = FakeMtprotoServer(idempotent_random_id=True)
    c_idem = FakeTelethonClient(s_idem)
    rec_idem, _ = await run_streaming_fmp4_scenario(
        scenario_id="B15_send_random_id_idempotent_updates",
        group="unknown_receipt",
        client=c_idem,
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=False,
        rules=[
            FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp"),
            FaultRule("readback", "return_empty_history", match_calls=(1, 2), label="hide_readback_until_replay"),
        ],
        fault_kind="drop_send_and_replay_same_random_id",
        after_first_run_hook=reset_and_review,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec_idem.outcome == "pass"
    assert rec_idem.visible_messages == 1 and rec_idem.duplicate_count == 0
    assert rec_idem.rpc["send_rpcs"] == 2 and rec_idem.rpc["send_wire_retries"] == 0
    assert len(s_idem.messages) == 1


def test_volume_input_negative_bounds(monkeypatch):
    """Verify InputFile (big=False), clock rollback, budget exhaustion, switch off, and repeated restart guards."""
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak import volume_input

    def _make_plan_and_vol() -> tuple[dict[str, Any], dict[str, Any]]:
        v: dict[str, Any] = {
            "key": "1",
            "parent": "",
            "spec": {
                "part_index": 1,
                "total_parts": 1,
                "start_sec": 0.0,
                "end_sec": 10.0,
                "duration_sec": 10.0,
                "part_name": "sample.part001.mp4",
            },
        }
        plan: dict[str, Any] = {
            "journal_version": 2,
            "token": TOKEN,
            "identity": {"file": "fid", "sender": SENDER_ID, "peer": PEER_ID},
            "volumes": [v],
        }
        return plan, v

    fake_up = NS(file_id=777, total_emitted_bytes=2 * 512 * 1024, output_ranges={})
    attrs = [types.DocumentAttributeVideo(duration=10, w=640, h=360, supports_streaming=True)]
    now_mono = time.monotonic()

    # 1. Small file InputFile (big=False) -> recover_input refuses reuse.
    plan, v = _make_plan_and_vol()
    small_file = types.InputFile(id=777, parts=2, name="sample.part001.mp4", md5_checksum="")
    volume_input.checkpoint_input(plan, v, small_file, {"attributes": attrs}, fake_up, now_mono, 10.0)
    assert v["assembly"]["big"] is False
    assert volume_input.recover_input(v) is None

    # 2. Switch disabled -> recovery reserve refuses reuse.
    plan, v = _make_plan_and_vol()
    big_file = types.InputFileBig(id=777, parts=2, name="sample.part001.mp4")
    volume_input.checkpoint_input(plan, v, big_file, {"attributes": attrs}, fake_up, now_mono, 10.0)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", False)
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is False

    # 3. Repeated restart (recovered=True) and budget exhaustion (attempts >= 2 / cost > 12).
    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", True)
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is True
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is False
    assert volume_input.reserve(plan, v, NS(_request_retries=7), recovery=False) is False

    # 4. Expired reuse window (age_s >= RISK_S - RESERVE_S = 2310s) refuses recovery.
    plan, v = _make_plan_and_vol()
    volume_input.checkpoint_input(plan, v, big_file, {"attributes": attrs}, fake_up, now_mono - 2315.0, 10.0)
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is False

    # 5. Clock rollback latches clock_rollback=True and blocks future reservations permanently.
    plan, v = _make_plan_and_vol()
    volume_input.checkpoint_input(plan, v, big_file, {"attributes": attrs}, fake_up, now_mono, 10.0)
    v["assembly"]["updated_at"] = v["assembly"]["confirmed_at"] + 3600.0
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is False
    assert v["assembly"].get("clock_rollback") is True
    v["assembly"]["updated_at"] = v["assembly"]["confirmed_at"]
    assert volume_input.reserve(plan, v, NS(_request_retries=5), recovery=True) is False


def test_server_feature_flags_allowlist_and_private_pikpak_snapshot(tmp_path, monkeypatch):
    # Allowed production flags pass cleanly; unknown/fault flags fail closed.
    env = server_proc.child_env(
        tmp_path / "scratch",
        8501,
        "127.0.0.1",
        feature_flags={"PIKPAK_FMP4_PREFIX_REPAIR": "true", "PIKPAK_FMP4_STAGING": "false"},
    )
    assert env["PIKPAK_FMP4_PREFIX_REPAIR"] == "true"
    assert env["PIKPAK_FMP4_STAGING"] == "false"

    with pytest.raises(ValueError, match="Disallowed"):
        server_proc.child_env(tmp_path / "scratch", 8501, "127.0.0.1", feature_flags={"E2E_INJECTION": "drop"})

    # Optional private/pikpak snapshot copies only allowlisted credential files when E2E_PIKPAK_TOKEN is absent.
    private = tmp_path / "private"
    pikpak_src = private / "pikpak"
    pikpak_src.mkdir(parents=True, mode=0o700)
    (pikpak_src / ".credentials.json").touch(mode=0o600, exist_ok=False)
    (pikpak_src / ".credentials.json").write_text('{"synthetic":true}', encoding="utf-8")
    (pikpak_src / "ignored.txt").write_text("skip", encoding="utf-8")
    dest = tmp_path / "dest"
    dest.mkdir(mode=0o700)
    monkeypatch.delenv("E2E_PIKPAK_TOKEN", raising=False)
    scratch_env._snapshot_private_pikpak(private, dest)
    assert (dest / ".pikpak" / ".credentials.json").read_text(encoding="utf-8") == '{"synthetic":true}'
    assert not (dest / ".pikpak" / "ignored.txt").exists()

    # Log parser & sanitization gate.
    sample_log = (
        "2026-12-20 INFO fMP4 part=1 result=ok elapsed_s=12.50 temp_s=12.10 risk_margin_s=2387.9 eta_s=None "
        "assembly_s=1.25 source_B=13000000 ranges=8 l0=1 l1=2 evicted_unused_B=0 prefetched_pending_B=0 "
        "source_wait_ms=10 source_Bps=1040000 sent_B=13107200 ack_B=13107200 ack_Bps=1048576 rpc_worker_s=10.00 "
        "stream_attempt=1 thumb_attempts=1 thumb_B=4096 repair_attempts=0 repair_B=0 repair_ack_B=0 assembly_attempts=1"
    )
    parsed = parse_fmp4_transfer_logs(sample_log)
    assert (
        len(parsed) == 1 and parsed[0]["part"] == 1 and parsed[0]["repair_attempts"] == 0 and parsed[0]["eta_s"] is None
    )

    with pytest.raises(ValueError, match="Sanitization"):
        assert_report_sanitized({"note": f"leaked {PEER_ID}"}, [])
    with pytest.raises(ValueError, match="Sanitization"):
        assert_report_sanitized({"note": "leaked secret_tok"}, ["secret_tok"])

    report_path = tmp_path / "out" / "report.json"
    write_sanitized_report(report_path, {"ok": True, "mode": "offline"}, ["secret_tok"])
    assert report_path.is_file()


def test_is_file_part_missing_error_recognizes_part0_by_type():
    assert fmp4_mod.is_file_part_missing_error(errors.FilePart0MissingError(None))
    assert fmp4_mod.is_file_part_missing_error(errors.FilePartMissingError(None, capture=1))
    assert not fmp4_mod.is_file_part_missing_error(ValueError("unrelated"))


def test_full_delivery_requires_independent_expected_coverage():
    row = Receipt("task", str(PEER_ID), 101, "message", SENDER_ID, 1, "1", 501)
    msg = NS(id=101, chat_id=PEER_ID, message=f"[01/02] clip.mp4\n#{TOKEN}_1", video=True, document=NS(id=501))
    args = dict(task="task", peer=PEER_ID, sender=SENDER_ID, name="clip.mp4")
    assert not verify_target_messages([], Inventory(), **args).ok
    assert verify_target_messages([], Inventory(), allow_partial=True, **args).ok
    assert not verify_target_messages([msg], Inventory(rows=[row]), **args).ok
    assert not verify_target_messages([msg], Inventory(rows=[row]), expected_keys={"1", "2"}, **args).ok


async def test_offline_trial_rejects_foreign_and_preserves_dropped_response(tmp_path):
    from e2e_live.harness.pr_b_journal import Trials

    from app.config import settings

    trials = Trials(tmp_path, Path(settings.DB_PATH), str(PEER_ID), SENDER_ID)
    trial = trials.begin(100)
    server = FakeMtprotoServer()
    client = FakeTelethonClient(server)
    peer = await client.get_input_entity(PEER_ID)
    req = functions.messages.SendMediaRequest(
        peer, types.InputMediaDocument(types.InputDocument(501, 1, b"fake")), "sample", random_id=42
    )
    with (
        RpcInterceptor(
            [FaultRule("send", "drop_response_after_server")],
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            on_send=trial.received,
        ),
        pytest.raises(TimeoutError),
    ):
        await client(req)
    assert '"mid": 101' in (trial.root / "sends.jsonl").read_text()
    row = Receipt(trial.scope.task, str(PEER_ID), 101, "message", SENDER_ID, 1, "1", 501)
    with pytest.raises(RuntimeError, match="differ"):
        trial.confirm([row], [server.messages[101], NS(id=102)], setup=True)
    assert not trial.approved
    with pytest.raises(RuntimeError, match="Unverified"):
        await trials.cleanup(None, keep=False)


@pytest.mark.parametrize(
    "group",
    [
        "prefix_repair_active_drop",
        "prefix_edges_and_natural_delay",
        "assembly_reuse_and_unknown_receipts",
        "send_duplicate_edit_and_cancel",
    ],
)
async def test_simulated_acceptance_groups(group, monkeypatch, tmp_path, synth_big_mp4):
    """Exercise the acceptance predicates and cleanup with no credentials or external clients."""
    from contextlib import AsyncExitStack, asynccontextmanager
    from functools import partial
    from unittest.mock import AsyncMock

    from e2e_live import test_pr_b_recovery as suite
    from e2e_live.harness.pr_b_journal import Trials

    from app.config import settings

    server = FakeMtprotoServer(idempotent_random_id=True)
    sender = FakeTelethonClient(server)
    sender.disconnect = AsyncMock()
    reader = FakeTelethonClient(server)
    reader._client = reader
    reader.resolve_chat = AsyncMock(return_value=PEER_ID)

    async def mark(_peer):
        return max(server.messages, default=0)

    reader.max_message_id = mark

    async def delete(peer, ids):
        for mid in ids:
            server.messages.pop(mid)
        raise TimeoutError("lost deletion response")

    reader.delete_messages = delete
    trials = Trials(tmp_path, Path(settings.DB_PATH), str(PEER_ID), SENDER_ID)
    records = []

    @asynccontextmanager
    async def fake_group(*args):
        async with AsyncExitStack() as stack:
            yield tmp_path, sender, reader, await sender.get_input_entity(PEER_ID), trials, records, stack
        # A failed delete with the post still present must remain recoverable.
        await _check_reconciliation(trials, reader)
        reader.delete_messages = AsyncMock(side_effect=TimeoutError("still present"))
        for i, trial in enumerate(trials.items):
            if not trial.approved:
                continue
            with pytest.raises(TimeoutError, match="still present"):
                await trial.recover(reader)
            with pytest.raises(ValueError, match="approval"):
                trial.resume(trial.root, trial.db, trial.scope, set())
            trials.items[i] = trial.resume(trial.root, trial.db, trial.scope, set(trial.approved))
        reader.delete_messages = delete
        await trials.cleanup(reader, keep=False)
        for trial in trials.items:
            if trial.approved:
                reopened = trial.resume(trial.root, trial.db, trial.scope, set(trial.approved))
                await reopened.recover(reader)

    monkeypatch.setattr(suite, "_fault_group", fake_group)
    monkeypatch.setattr(suite, "_open_sender", AsyncMock(return_value=sender))
    monkeypatch.setenv("E2E_PR_B_DELAY_TIERS_S", "0")
    for name in ("run_streaming_fmp4_scenario", "run_known_total_active_drop", "run_edit_unknown_delivery_scenario"):
        monkeypatch.setattr(
            suite, name, partial(getattr(suite, name), sender_cls=FakeMtprotoSender, client_cls=FakeTelethonClient)
        )
    kwargs = dict(
        pr_b_config={"peer_id": PEER_ID, "delay_tiers": [0.0]}, pr_b_big_sample=synth_big_mp4, monkeypatch=monkeypatch
    )
    if group == "assembly_reuse_and_unknown_receipts":
        small = tmp_path / "small.mp4"
        generate_synthetic_mp4(small, duration_s=4, video_bitrate="2500k", width=480, height=270)
        kwargs.update(pr_b_small_sample=small)
    await getattr(suite, "test_pr_b_fault_" + group)(**kwargs)
    assert records and all(rec["outcome"] == "pass" for rec in records)
    assert not server.messages


async def test_completed_future_counted_once_before_next_tick():
    server = FakeMtprotoServer()
    client = FakeTelethonClient(server)
    with RpcInterceptor(sender_cls=FakeMtprotoSender, client_cls=FakeTelethonClient) as ic:
        await client(functions.upload.SaveBigFilePartRequest(7, 0, 1, b"chunk"))
        assert ic.summary().raw_part_confirmed_bytes == 5
        await asyncio.sleep(0)
        assert ic.summary().raw_part_confirmed_bytes == 5


async def test_reuse_enabled_without_recovery_saves_nothing(synth_big_mp4):
    rec, _ = await run_streaming_fmp4_scenario(
        scenario_id="ordinary",
        group="input_reuse",
        client=FakeTelethonClient(FakeMtprotoServer()),
        peer_id=PEER_ID,
        sample_path=synth_big_mp4,
        prefix_repair=False,
        reuse_input=True,
        rules=[],
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        verify_download=False,
    )
    assert rec.outcome == "pass" and rec.stream_runs == 1
    assert rec.server_input_reusable is None and rec.estimated_avoided_upload_bytes == 0


@pytest.fixture
def round_budget(tmp_path, monkeypatch):
    from e2e_live.harness.pr_b_budget import RoundBudget

    for key, value in {
        "MAX_BYTES": 100,
        "MAX_SECONDS": 60,
        "MAX_MESSAGES": 3,
        "MAX_EDITS": 1,
        "PR_B_ARM_BYTES": 60,
    }.items():
        monkeypatch.setenv("E2E_" + key, str(value))
    root = tmp_path / "round"
    root.mkdir(mode=0o700)
    return RoundBudget(root)


@pytest.mark.parametrize("mode", ["direct", "delay", "drop_response_after_server"])
async def test_budget_blocks_wire_attempt_before_send_and_latches(round_budget, mode):
    from e2e_live.acceptance import Stop
    from e2e_live.harness.pr_b_budget import reserve_download

    server = FakeMtprotoServer()
    client = FakeTelethonClient(server)
    rules = [] if mode == "direct" else [FaultRule("raw_part", mode, match_calls=(2,))]
    with round_budget, RpcInterceptor(rules, sender_cls=FakeMtprotoSender, client_cls=FakeTelethonClient) as ic:
        reserve_download(NS(size=97))
        await client(functions.upload.SaveBigFilePartRequest(7, 0, 1, b"123"))
        with pytest.raises(Stop):
            await client(functions.upload.SaveBigFilePartRequest(8, 0, 1, b"4"))
        with pytest.raises(Stop):
            round_budget.reserve()
    assert ic.summary().dropped_responses == 0
    assert 8 not in server.parts
    assert (ic.summary().raw_part_rpcs, ic.summary().raw_part_sent_bytes, ic.summary().server_errors) == (1, 3, [])
    assert (round_budget.meter.root / "reservations.json").is_file()


@pytest.mark.parametrize("kind", ["STOP", "elapsed", "edit", "message", "sample", "service", "bytes"])
def test_round_budget_enforces_all_limits(round_budget, kind):
    from e2e_live.acceptance import Stop
    from e2e_live.harness.pr_b_budget import reserve_wire

    unit = 1024**2
    sample = dict(size_bytes=25 * unit, file_id="fixture", name="synthetic.mp4")
    from e2e_live.acceptance import Budget

    round_budget.meter.budget = Budget(100 * unit, 60, 7 if kind == "message" else 15)
    round_budget.arm_bytes = 60 * unit

    def exhaust():
        round_budget.reserve_arm(sample, limit_mib=16)
        if kind == "STOP":
            (round_budget.meter.root / "STOP").touch()
        elif kind == "elapsed":
            round_budget.meter.start -= 61
        elif kind == "edit":
            reserve_wire("edit")
            reserve_wire("edit")
        elif kind == "message":
            reserve_wire("send")
            reserve_wire("send")
        elif kind == "service":
            round_budget.check_arm([dict(source_B=25 * unit, sent_B=35 * unit, thumb_B=1)])
        elif kind == "sample":
            round_budget.reserve_arm(dict(sample, file_id="different"), limit_mib=16)
        elif kind == "bytes":
            round_budget.reserve_arm(sample, limit_mib=16)
        round_budget.reserve()

    with round_budget, pytest.raises(Stop):
        exhaust()
    assert round_budget.stopped


async def test_pr_b_restores_flags_on_setup_error(tmp_path, monkeypatch):
    from app.config import settings

    flags = {"PIKPAK_FMP4_STAGING": True, "PIKPAK_FMP4_PREFIX_REPAIR": False, "PIKPAK_FMP4_REUSE_INPUT": False}
    for key, value in flags.items():
        monkeypatch.setattr(settings, key, value)
    with pytest.raises(FileNotFoundError):
        await run_streaming_fmp4_scenario(
            scenario_id="missing",
            group="input_reuse",
            client=None,
            peer_id=PEER_ID,
            sample_path=tmp_path / "missing.mp4",
            prefix_repair=True,
            reuse_input=True,
            rules=[],
        )
    assert all(getattr(settings, k) == v for k, v in flags.items())


@pytest.mark.parametrize(
    "flags",
    [{"PIKPAK_FMP4_STAGING": "true"}, {"PIKPAK_FMP4_STAGE_CHANNEL": str(PEER_ID)}, {"PIKPAK_FMP4_STAGE_SENDER": "42"}],
)
def test_pr_b_rejects_staging_overrides(tmp_path, flags):
    with pytest.raises(ValueError, match="Disallowed"):
        server_proc.child_env(tmp_path, 8500, "127.0.0.1", feature_flags=flags)


@pytest.mark.parametrize("step", ["get_me", "reader", "lookup"])
async def test_pr_b_initialization_cleanup(tmp_path, monkeypatch, step):
    from unittest.mock import AsyncMock

    from e2e_live import test_pr_b_recovery as suite

    sender, reader = AsyncMock(), AsyncMock()
    cfg = {"api_id": 1, "api_hash": "test", "sender": SENDER_ID, "target": str(PEER_ID), "peer_id": PEER_ID}
    monkeypatch.setattr(suite, "TelegramClient", lambda *a, **kw: sender)
    monkeypatch.setattr(suite.tg_reader_mod, "TgReader", lambda *a, **kw: reader)
    sender.get_me.return_value = NS(id=SENDER_ID)
    {"get_me": sender.get_me, "reader": reader.connect, "lookup": reader.resolve_chat}[step].side_effect = RuntimeError(
        "setup"
    )
    with pytest.raises(RuntimeError, match="setup"):
        await suite._open_isolated_clients(tmp_path, cfg)
    sender.disconnect.assert_awaited_once()
    if step != "get_me":
        reader.aclose.assert_awaited_once()


async def test_cleanup_failure_always_closes_clients_stops_group_and_writes_report(monkeypatch, tmp_path, round_budget):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock

    from e2e_live import test_pr_b_recovery as suite

    sender, reader = AsyncMock(), AsyncMock()
    cfg = suite._PrBConfig.__new__(suite._PrBConfig)
    cfg.root, cfg.budget, cfg.stopped = round_budget.meter.root, round_budget, False
    cfg._data = {"sender": SENDER_ID, "target": str(PEER_ID), "api_hash": "test"}
    monkeypatch.setattr(suite.scratch_env, "managed_scratch", lambda *a: nullcontext(tmp_path))
    monkeypatch.setattr(suite, "_bind_isolated_db", lambda *a: tmp_path / "synthetic.db")
    monkeypatch.setattr(suite, "_open_isolated_clients", AsyncMock(return_value=(sender, reader, None, 0)))
    monkeypatch.setattr(suite.Trials, "cleanup", AsyncMock(side_effect=RuntimeError("cleanup")))
    with pytest.raises(RuntimeError, match="cleanup"):
        async with suite._fault_group(cfg, monkeypatch, "demo", "demo"):
            pass
    sender.disconnect.assert_awaited_once()
    reader.aclose.assert_awaited_once()
    assert cfg.stopped and (cfg.root / "pr_b_demo.json").is_file()
    assert round_budget.stopped and round_budget.reason == "cleanup_failure"


@pytest.mark.parametrize(
    "invalid",
    [
        {"ok": False},
        {"untracked_count": 1},
        {"pending_volumes": ["2"]},
        {"delivered_volumes": ["1"]},
        {"duplicate_count": 1},
    ],
)
def test_service_arm_blocks_cleanup_on_inconclusive_delivery(invalid):
    from e2e_live.harness.pr_b_expectations import check_service_arm

    audit = dict(ok=True, untracked_count=0, duplicate_count=0, delivered_volumes=["1", "2"], pending_volumes=[])
    result = dict(
        task_status="completed", target_audit=audit, transfer_logs=[dict(part=n, result="ok") for n in (1, 2)]
    )
    check_service_arm(result)
    audit.update(invalid)
    with pytest.raises(AssertionError, match="two-volume"):
        check_service_arm(result)


@pytest.mark.parametrize("row", [{}, dict(source_B=0, sent_B=-1, thumb_B=0), dict(source_B=None, sent_B=20, thumb_B=0)])
def test_service_arm_rejects_invalid_accounting(round_budget, row):
    from e2e_live.acceptance import Stop

    with pytest.raises(Stop):
        round_budget.check_arm([row])
    assert round_budget.stopped


def test_arm_isolated_headers_and_volume_limit(round_budget):
    from e2e_live.acceptance import Stop

    env = {}
    headers = server_proc._secure_arm(env)
    assert headers["X-API-Key"] == env["API_KEY"] and headers["X-2FA-Token"]
    assert headers != server_proc._secure_arm({})
    with pytest.raises(Stop, match="planning"):
        round_budget.reserve_arm(dict(file_id="a", name="a.mp4", size_bytes=26 * 1024**2), limit_mib=14)


@pytest.mark.parametrize("resume", [False, True])
async def test_external_cancellation_propagates(monkeypatch, resume):
    from unittest.mock import AsyncMock

    from e2e_live.harness import pr_b_runner as r

    monkeypatch.setattr(r.TaskQueueRepository, "get_by_id", lambda *_: {"params": {}})
    actions = [NS(waiting_volumes=["1"])] if resume else []
    actions.append(asyncio.CancelledError())
    engine = NS(_publish_fmp4_split_item=AsyncMock(side_effect=actions))
    reconnect = AsyncMock()
    with pytest.raises(asyncio.CancelledError):
        await r._drive_streaming_attempts(
            engine,
            task_id="task",
            file_id="f",
            sample_name="a.mp4",
            sample_size=10,
            peer_id=PEER_ID,
            account_id=1,
            part_limit=10,
            client=None,
            state=r._StreamRunState(),
            after_first_run_hook=None,
            reconnect_client_fn=reconnect,
            max_resume_runs=2,
            stop_on_control=False,
        )
    assert reconnect.await_count == int(resume)


@pytest.mark.parametrize("phase", ["setup", "cleanup", "stop"])
async def test_round_bounds_network_phases(monkeypatch, tmp_path, round_budget, phase):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock

    from e2e_live import test_pr_b_recovery as suite
    from e2e_live.acceptance import Stop

    cfg = suite._PrBConfig.__new__(suite._PrBConfig)
    cfg.root, cfg.budget, cfg.stopped = round_budget.meter.root, round_budget, False
    cfg._data = {"sender": SENDER_ID, "target": str(PEER_ID), "api_hash": "test"}
    sender, reader = AsyncMock(), AsyncMock()

    async def setup(*args):
        if phase == "setup":
            await asyncio.sleep(5)
        if phase == "stop":
            (cfg.root / "STOP").touch()
        return sender, reader, None, 0

    async def cleanup(*args, **kwargs):
        await asyncio.sleep(5)

    monkeypatch.setattr(suite.scratch_env, "managed_scratch", lambda *a: nullcontext(tmp_path))
    monkeypatch.setattr(suite, "_bind_isolated_db", lambda *a: tmp_path / "synthetic.db")
    monkeypatch.setattr(suite, "_open_isolated_clients", setup)
    monkeypatch.setattr(suite.Trials, "cleanup", cleanup)
    monkeypatch.setattr(round_budget, "remaining", lambda: 0.15)
    with pytest.raises(Stop if phase == "stop" else TimeoutError):
        async with suite._fault_group(cfg, monkeypatch, "demo", "demo"):
            pass
    assert cfg.stopped
    if phase != "setup":
        sender.disconnect.assert_awaited_once()
        reader.aclose.assert_awaited_once()


async def _check_reconciliation(trials, reader):
    for trial in trials.items:
        if trial.ledger and trial.approved:
            (trial.root / "approved.json").unlink()
            with pytest.raises(RuntimeError, match="mismatch"):
                await trial.reconcile(
                    trial.root,
                    trial.db,
                    trial.scope,
                    dict.fromkeys(trial.approved, "invalid"),
                    reader,
                    quiescent=True,
                )
            await trial.reconcile(trial.root, trial.db, trial.scope, trial.approved, reader, quiescent=True)
            break


@pytest.mark.parametrize("delay", ["-1", "nan", "inf", "invalid", ""])
def test_invalid_delays_rejected_before_setup(monkeypatch, delay):
    from e2e_live import test_pr_b_recovery as suite

    monkeypatch.setattr(suite.env_gate, "is_enabled", lambda: True)
    monkeypatch.setattr(suite.env_gate, "require_channel", lambda _: str(PEER_ID))
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    for k, v in {
        "PR_B_APPROVED": "1",
        "PR_B_DELAY_TIERS_S": delay,
        "TG_API_ID": "1",
        "TG_API_HASH": "dummy",
        "SENDER": "123",
    }.items():
        monkeypatch.setenv("E2E_" + k, v)
    monkeypatch.setattr(suite, "_evidence_root", lambda: pytest.fail("unexpected setup"))
    with pytest.raises(ValueError, match=r"Invalid assembly delays|could not convert string"):
        suite._require_pr_b_approval()


@pytest.mark.parametrize("count", [0, 1, 2])
def test_submit_lost_response(tmp_path, count):
    import json
    import sqlite3
    from contextlib import closing
    from unittest.mock import Mock

    from e2e_live.harness import pr_b_submit
    from e2e_live.harness.pr_b_journal import Trials

    db = tmp_path / "db"
    payload = dict(account_id=1, target_channel=str(PEER_ID), remote_files=[dict(file_id="sample")])
    trials = Trials(tmp_path, db, str(PEER_ID), SENDER_ID)
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript(
            "CREATE TABLE tg_accounts(id,user_id); CREATE TABLE task_queue(id,params_json,task_type,account_id);"
        )
        conn.execute("INSERT INTO tg_accounts VALUES(1,?)", (SENDER_ID,))

        def insert(tid):
            conn.execute("INSERT INTO task_queue VALUES(?,?,'pikpak_publish',1)", (tid, json.dumps(payload)))
            conn.commit()

        insert("old")

        def post(*args, **kwargs):
            assert list(tmp_path.glob("*/submit_pending.json"))
            for n in range(count):
                insert(str(n))
            raise TimeoutError("lost")

        api, server = Mock(), Mock()
        api.post.side_effect = post
        with pytest.raises(TimeoutError, match="lost"):
            pr_b_submit.submit(api, server, trials, 100, payload, NS(remaining=lambda: 10))
        api.post.assert_called_once()
        server.stop.assert_called_once()
        assert [t.scope.task for t in trials.items] == (["0"] if count == 1 else [])
        assert len(list(tmp_path.glob("*/scope.json"))) == int(count == 1)


def test_ledger_interrupted_init(tmp_path):
    from e2e_live.harness.round_cleanup import RoundLedger, Scope

    db = tmp_path / "scratch" / "db"
    db.parent.mkdir()
    db.touch()
    scope = Scope("run", "task", 1, SENDER_ID, str(PEER_ID))
    root = tmp_path / "receipts"
    root.mkdir(mode=0o700)
    extra = root / "inventory.jsonl"
    extra.touch()
    with pytest.raises(ValueError, match="Unexpected evidence"):
        RoundLedger(root, db, scope, resume=True, repair_init=True)
    assert extra.exists()
    extra.unlink()
    ledger = RoundLedger(root, db, scope, resume=True, repair_init=True)
    assert ledger.journal.is_file()
    with pytest.raises(ValueError, match="Wrong round"):
        RoundLedger(root, db, replace(scope, task="other"), resume=True, repair_init=True)


@pytest.mark.parametrize("phase", ["before", "sleep", "shutdown", "sent"])
async def test_delayed_cancellation_wire_boundary(phase):
    started = asyncio.Event()

    class Sender:
        def send(self, *args, **kwargs):
            started.set()
            return asyncio.get_running_loop().create_future()

    rule = FaultRule("raw_part", "delay", delay_s=0 if phase == "sent" else 5)
    with RpcInterceptor([rule], sender_cls=Sender, hook_client_call=False) as ic:
        f = Sender().send(functions.upload.SaveBigFilePartRequest(7, 0, 1, b"123"))
        if phase == "sent":
            await asyncio.wait_for(started.wait(), 1)
        elif phase == "sleep":
            await asyncio.sleep(0)
        if phase != "shutdown":
            f.cancel()
        assert ic.summary().total_wire_rpcs == int(phase == "sent")
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(f, 1)
    assert started.is_set() == (phase == "sent")
    assert ic.events[0].server_outcome == ("unknown" if phase == "sent" else "not_sent")


async def test_body_failure_preserves_messages_and_bounds_disconnect(monkeypatch, tmp_path, round_budget):
    from contextlib import nullcontext
    from unittest.mock import AsyncMock

    from e2e_live import test_pr_b_recovery as suite

    cfg = suite._PrBConfig.__new__(suite._PrBConfig)
    cfg.root, cfg.budget, cfg.stopped = round_budget.meter.root, round_budget, False
    cfg._data = {"sender": SENDER_ID, "target": str(PEER_ID), "api_hash": "test"}
    sender, reader = AsyncMock(), AsyncMock()

    async def stuck():
        await asyncio.Event().wait()

    sender.disconnect.side_effect = stuck
    reader.aclose.side_effect = stuck
    monkeypatch.setattr(suite.tg_reader_mod, "_CLOSE_SECONDS", 0.03)
    monkeypatch.setattr(suite.scratch_env, "managed_scratch", lambda *a: nullcontext(tmp_path))
    monkeypatch.setattr(suite, "_bind_isolated_db", lambda *a: tmp_path / "synthetic.db")
    monkeypatch.setattr(suite, "_open_isolated_clients", AsyncMock(return_value=(sender, reader, None, 0)))
    cleanup = AsyncMock()
    monkeypatch.setattr(suite.Trials, "cleanup", cleanup)
    monkeypatch.setattr(round_budget, "remaining", lambda: 0.03)
    async with asyncio.timeout(2):
        with pytest.raises(TimeoutError, match="grace period"):
            async with suite._fault_group(cfg, monkeypatch, "demo", "demo"):
                await asyncio.Event().wait()
    cleanup.assert_not_awaited()
    sender.disconnect.assert_awaited_once()
    reader.aclose.assert_awaited_once()
    assert cfg.stopped and (cfg.root / "pr_b_demo.json").is_file()
