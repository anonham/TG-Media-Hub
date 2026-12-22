"""Wire-level Telethon RPC telemetry and isolated fault injection for #102 (Telegram recovery).

Lives strictly under ``tests/e2e_live/harness/`` and is never imported by ``app/``.
Intercepts ``MTProtoSender.send`` (plus ``TelegramClient._call`` for logical-op
correlation and ``ZeroDiskFmp4StreamUploader.repair_prefix_part`` for repair
tagging) only within an isolated test process, restoring all originals on exit.
"""

from __future__ import annotations

import asyncio
import contextvars
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from typing import Any

from telethon import TelegramClient
from telethon.network import MTProtoSender
from telethon.tl import functions, types

from app.core.fmp4_pipe_uploader import ZeroDiskFmp4StreamUploader

from .round_budget import reserve_wire

_IN_REPAIR: contextvars.ContextVar[bool] = contextvars.ContextVar("recovery_in_repair", default=False)
_LOGICAL_OP: contextvars.ContextVar[int] = contextvars.ContextVar("recovery_logical_op", default=0)
_READBACK_TYPES = (
    functions.channels.GetMessagesRequest,
    functions.messages.GetMessagesRequest,
    functions.messages.GetHistoryRequest,
)
_SIMPLE_CATEGORIES = (
    (functions.messages.SendMediaRequest, "send"),
    (functions.messages.EditMessageRequest, "edit"),
    (_READBACK_TYPES, "readback"),
)


@dataclass
class RpcEvent:
    """One wire-level MTProto request event (sanitized for public reporting)."""

    seq: int
    ts_mono: float
    category: str
    request_type: str
    logical_op_id: int
    wire_attempt: int
    part_index: int | None
    total_parts: int | None
    payload_bytes: int
    response_discarded: bool = False
    action: str = "none"
    interception: str = "none"
    delay_s: float = 0.0
    server_outcome: str = "unknown"
    local_outcome: str = "pending"


@dataclass
class FaultRule:
    """Declarative interception rule evaluated at wire-level ``MTProtoSender.send``."""

    category: str
    action: str  # drop_part_fake_ok | delay | drop_response_after_server | fail_before_send | return_false_before_send | return_empty_history
    part_indices: tuple[int, ...] = ()
    match_calls: tuple[int, ...] = ()
    delay_s: float = 0.0
    error_factory: Callable[[Any], BaseException] | None = None
    only_file_id: int | None = None
    file_id_predicate: Callable[[int], bool] | None = None
    label: str = ""
    _matched: int = field(default=0, init=False, repr=False)

    def matches(self, category: str, req: Any) -> bool:
        if category != self.category:
            return False
        if self.part_indices and getattr(req, "file_part", None) not in self.part_indices:
            return False
        if self.only_file_id is not None and getattr(req, "file_id", None) != self.only_file_id:
            return False
        if self.file_id_predicate is not None:
            fid = getattr(req, "file_id", None)
            if fid is None or not self.file_id_predicate(int(fid)):
                return False
        self._matched += 1
        return not (self.match_calls and self._matched not in self.match_calls)


@dataclass
class RpcSummary:
    """Aggregated wire-level RPC metrics separated by operation type and retries."""

    raw_part_rpcs: int = 0
    raw_part_wire_retries: int = 0
    raw_part_sent_bytes: int = 0
    raw_part_confirmed_bytes: int = 0
    repair_part_rpcs: int = 0
    repair_part_wire_retries: int = 0
    repair_part_sent_bytes: int = 0
    repair_part_confirmed_bytes: int = 0
    thumb_part_rpcs: int = 0
    thumb_part_sent_bytes: int = 0
    poster_upload_rpcs: int = 0
    assembly_rpcs: int = 0
    assembly_wire_retries: int = 0
    send_rpcs: int = 0
    send_wire_retries: int = 0
    edit_rpcs: int = 0
    edit_wire_retries: int = 0
    readback_rpcs: int = 0
    other_rpcs: int = 0
    total_wire_rpcs: int = 0
    artificial_dropped_parts: list[int] = field(default_factory=list)
    artificial_delay_s: float = 0.0
    dropped_responses: int = 0
    interception_points: list[str] = field(default_factory=list)
    server_errors: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def _unwrap_request(req: Any) -> Any:
    while hasattr(req, "query") and isinstance(
        req,
        (
            functions.InvokeWithoutUpdatesRequest,
            functions.InvokeWithLayerRequest,
            functions.InitConnectionRequest,
        ),
    ):
        req = req.query
    return req


def classify_request(req: Any, *, in_repair: bool = False) -> tuple[str, int | None, int | None, int]:
    """Return ``(category, part_index, total_parts, payload_bytes)`` for one TLRequest."""
    inner = _unwrap_request(req)
    if isinstance(inner, functions.upload.SaveBigFilePartRequest):
        return (
            ("repair_part" if in_repair else "raw_part"),
            int(inner.file_part),
            int(inner.file_total_parts),
            len(inner.bytes or b""),
        )
    if isinstance(inner, functions.upload.SaveFilePartRequest):
        return "thumb_part", int(inner.file_part), None, len(inner.bytes or b"")
    if isinstance(inner, functions.messages.UploadMediaRequest):
        kind = "poster_upload" if isinstance(inner.media, types.InputMediaUploadedPhoto) else "assembly"
        return kind, None, None, 0
    category = next((label for cls, label in _SIMPLE_CATEGORIES if isinstance(inner, cls)), "other")
    return category, None, None, 0


def _extract_server_ids(result: Any) -> tuple[list[int], list[int]]:
    """Extract created message IDs and document IDs from a real Telegram RPC response."""
    msg_ids: list[int] = []
    doc_ids: list[int] = []
    if result is None:
        return msg_ids, doc_ids
    doc = getattr(result, "document", None)
    if doc is not None and getattr(doc, "id", None):
        doc_ids.append(int(doc.id))
    for upd in getattr(result, "updates", None) or []:
        if isinstance(upd, types.UpdateMessageID) and getattr(upd, "id", 0):
            msg_ids.append(int(upd.id))
        msg = getattr(upd, "message", None)
        if msg is not None and getattr(msg, "id", 0):
            msg_ids.append(int(msg.id))
            msg_doc = getattr(msg, "document", None)
            if msg_doc is not None and getattr(msg_doc, "id", None):
                doc_ids.append(int(msg_doc.id))
    return sorted(set(msg_ids)), sorted(set(doc_ids))


_RETRYABLE_COUNTER_MAP = {
    "assembly": ("assembly_rpcs", "assembly_wire_retries"),
    "send": ("send_rpcs", "send_wire_retries"),
    "edit": ("edit_rpcs", "edit_wire_retries"),
}
_SIMPLE_COUNTER_MAP = {
    "poster_upload": "poster_upload_rpcs",
    "readback": "readback_rpcs",
    "other": "other_rpcs",
}


def _accumulate_part_event(out: RpcSummary, ev: RpcEvent, prefix: str) -> None:
    setattr(out, f"{prefix}_rpcs", getattr(out, f"{prefix}_rpcs") + 1)
    setattr(out, f"{prefix}_sent_bytes", getattr(out, f"{prefix}_sent_bytes") + ev.payload_bytes)
    if ev.wire_attempt > 1:
        setattr(out, f"{prefix}_wire_retries", getattr(out, f"{prefix}_wire_retries") + 1)
    if ev.server_outcome == "succeeded_on_server":
        setattr(out, f"{prefix}_confirmed_bytes", getattr(out, f"{prefix}_confirmed_bytes") + ev.payload_bytes)


def _accumulate_event(out: RpcSummary, ev: RpcEvent, interceptions: set[str], server_errors: list[str]) -> None:
    if ev.interception != "none":
        interceptions.add(ev.interception)
    if ev.server_outcome.startswith("server_rejected:"):
        err_name = ev.server_outcome.split(":", 1)[1]
        if err_name not in server_errors:
            server_errors.append(err_name)
    if ev.action == "drop_part_fake_ok" and ev.part_index is not None:
        out.artificial_dropped_parts.append(ev.part_index)
    elif ev.action == "delay":
        out.artificial_delay_s += ev.delay_s
    elif ev.response_discarded:
        out.dropped_responses += 1

    if ev.server_outcome == "not_sent":
        return
    out.total_wire_rpcs += 1
    if ev.category in ("raw_part", "repair_part"):
        _accumulate_part_event(out, ev, ev.category)
    elif ev.category == "thumb_part":
        out.thumb_part_rpcs += 1
        out.thumb_part_sent_bytes += ev.payload_bytes
    elif ev.category in _RETRYABLE_COUNTER_MAP:
        rpc_attr, retry_attr = _RETRYABLE_COUNTER_MAP[ev.category]
        setattr(out, rpc_attr, getattr(out, rpc_attr) + 1)
        if ev.wire_attempt > 1:
            setattr(out, retry_attr, getattr(out, retry_attr) + 1)
    else:
        attr = _SIMPLE_COUNTER_MAP.get(ev.category, "other_rpcs")
        setattr(out, attr, getattr(out, attr) + 1)


def _reserve_event(event):
    try:
        reserve_wire(event.category, event.payload_bytes)
    except Exception as exc:
        event.server_outcome = "not_sent"
        event.local_outcome = f"error:{type(exc).__name__}"
        raise


class RpcInterceptor:
    """Context manager recording wire-level RPCs and applying declarative faults."""

    def __init__(
        self,
        rules: list[FaultRule] | None = None,
        *,
        sender_cls: type[Any] = MTProtoSender,
        client_cls: type[Any] = TelegramClient,
        hook_client_call: bool = True,
        on_send: Callable[[int], None] | None = None,
    ) -> None:
        self.on_send = on_send
        self.receipt_error: Exception | None = None
        self.send_ids: set[int] = set()
        self.rules: list[FaultRule] = list(rules or [])
        self._sender_cls = sender_cls
        self._client_cls = client_cls
        self._hook_client_call = hook_client_call
        self.events: list[RpcEvent] = []
        self.server_msg_ids: list[int] = []
        self.server_doc_ids: list[int] = []
        self.first_raw_part_mono: float | None = None
        self.raw_part_order: list[tuple[int, int]] = []
        self._seq = 0
        self._logical_seq = 0
        self._logical_attempts: dict[int, int] = {}
        self._seen_parts: set[tuple[int, int]] = set()
        self._orig_send: Any = None
        self._orig_call: Any = None
        self._orig_repair: Any = None
        self._active = False
        self._tasks: set[asyncio.Task[Any]] = set()

    def __enter__(self) -> RpcInterceptor:
        if self._active:
            raise RuntimeError("RpcInterceptor already active")
        self._orig_send = self._sender_cls.send
        self._orig_repair = ZeroDiskFmp4StreamUploader.repair_prefix_part
        if self._hook_client_call:
            self._orig_call = self._client_cls._call

        interceptor, orig_send, orig_repair, orig_call = self, self._orig_send, self._orig_repair, self._orig_call

        def wrapped_send(sender: Any, request: Any, ordered: bool = False) -> Any:
            if isinstance(request, list):
                return [interceptor._handle_single_send(sender, orig_send, item, ordered) for item in request]
            return interceptor._handle_single_send(sender, orig_send, request, ordered)

        async def wrapped_repair(uploader: Any, index: int, parts: int) -> bool:
            token = _IN_REPAIR.set(True)
            try:
                return bool(await orig_repair(uploader, index, parts))
            finally:
                _IN_REPAIR.reset(token)

        async def wrapped_call(
            client: Any, sender: Any, request: Any, ordered: bool = False, flood_sleep_threshold: Any = None
        ) -> Any:
            interceptor._logical_seq += 1
            token = _LOGICAL_OP.set(interceptor._logical_seq)
            try:
                return await orig_call(
                    client, sender, request, ordered=ordered, flood_sleep_threshold=flood_sleep_threshold
                )
            finally:
                _LOGICAL_OP.reset(token)

        self._sender_cls.send = wrapped_send
        ZeroDiskFmp4StreamUploader.repair_prefix_part = wrapped_repair
        if self._hook_client_call:
            self._client_cls._call = wrapped_call
        self._active = True
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if not self._active:
            return
        self._sender_cls.send = self._orig_send
        ZeroDiskFmp4StreamUploader.repair_prefix_part = self._orig_repair
        if self._hook_client_call:
            self._client_cls._call = self._orig_call
        for task in list(self._tasks):
            if not task.done():
                task.cancel()
        self._tasks.clear()
        self._active = False

    def _next_attempt(self, category: str, req: Any) -> tuple[int, int]:
        op_id = _LOGICAL_OP.get()
        if op_id:
            attempt = self._logical_attempts.get(op_id, 0) + 1
            self._logical_attempts[op_id] = attempt
            return op_id, attempt
        self._logical_seq += 1
        op_id = self._logical_seq
        if category == "raw_part":
            key = (int(getattr(req, "file_id", 0)), int(getattr(req, "file_part", -1)))
            attempt = 2 if key in self._seen_parts else 1
            self._seen_parts.add(key)
            return op_id, attempt
        return op_id, 1

    def _record_result_ids(self, result: Any, event: RpcEvent) -> None:
        mids, dids = _extract_server_ids(result)
        for mid in mids:
            if self.on_send and event.category == "send":
                try:
                    self.on_send(mid)
                except Exception as exc:
                    self.receipt_error = exc
            if mid not in self.server_msg_ids:
                self.server_msg_ids.append(mid)
        for did in dids:
            if did not in self.server_doc_ids:
                self.server_doc_ids.append(did)

    def _spawn_driver(self, outer: asyncio.Future[Any], coro: Any) -> asyncio.Future[Any]:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)

        def finished(driver):
            self._tasks.discard(driver)
            if driver.cancelled() and not outer.done():
                outer.cancel()

        task.add_done_callback(finished)
        outer.add_done_callback(lambda f: task.cancel() if f.cancelled() and not task.done() else None)
        return outer

    def _apply_fault(
        self,
        rule: FaultRule,
        event: RpcEvent,
        sender: Any,
        orig_send: Any,
        request: Any,
        inner: Any,
        ordered: bool,
    ) -> asyncio.Future[Any]:
        loop = asyncio.get_running_loop()
        event.action = rule.action
        if rule.action in ("drop_part_fake_ok", "return_false_before_send"):
            event.interception = rule.label or rule.action
            event.server_outcome = "not_sent"
            event.local_outcome = "ok"
            fut: asyncio.Future[Any] = loop.create_future()
            fut.set_result(rule.action == "drop_part_fake_ok")
            return fut
        if rule.action == "return_empty_history":
            event.interception = rule.label or "return_empty_history"
            event.server_outcome = "not_sent"
            event.local_outcome = "ok"
            fut = loop.create_future()
            if isinstance(inner, functions.messages.GetHistoryRequest):
                fut.set_result(
                    types.messages.ChannelMessages(pts=0, count=0, messages=[], topics=[], chats=[], users=[])
                )
            else:
                fut.set_result(types.messages.Messages(messages=[], topics=[], chats=[], users=[]))
            return fut
        if rule.action == "fail_before_send":
            err = rule.error_factory(inner) if rule.error_factory else TimeoutError("injected_before_send")
            event.interception = rule.label or "fail_before_send"
            event.server_outcome = "not_sent"
            event.local_outcome = f"error:{type(err).__name__}"
            fut = loop.create_future()
            fut.set_exception(err)
            return fut
        if rule.action in ("delay", "drop_response_after_server"):
            event.server_outcome = "not_sent"
        if rule.action == "delay":
            event.delay_s = float(rule.delay_s)
            event.interception = rule.label or f"artificial_delay:{rule.delay_s:.1f}s"
            outer: asyncio.Future[Any] = loop.create_future()
            return self._spawn_driver(
                outer, self._drive_send(outer, rule, event, sender, orig_send, request, inner, ordered, drop=False)
            )
        if rule.action == "drop_response_after_server":
            event.interception = rule.label or "drop_response_after_server"
            outer = loop.create_future()
            return self._spawn_driver(
                outer, self._drive_send(outer, rule, event, sender, orig_send, request, inner, ordered, drop=True)
            )
        raise ValueError(f"Unsupported fault action: {rule.action!r}")

    async def _drive_send(
        self,
        outer: asyncio.Future[Any],
        rule: FaultRule,
        event: RpcEvent,
        sender: Any,
        orig_send: Any,
        request: Any,
        inner: Any,
        ordered: bool,
        *,
        drop: bool,
    ) -> None:
        try:
            if not drop and rule.delay_s > 0:
                # The event loop can wake a timer up to one clock tick early.
                deadline = time.monotonic() + rule.delay_s
                remaining = rule.delay_s
                while remaining > 0:
                    await asyncio.sleep(remaining)
                    remaining = deadline - time.monotonic()
            if outer.cancelled():
                raise asyncio.CancelledError
            _reserve_event(event)
            event.server_outcome = "unknown"
            res = await orig_send(sender, request, ordered=ordered)
        except asyncio.CancelledError:
            event.local_outcome = "error:CancelledError"
            if not outer.done():
                outer.cancel()
            raise
        except BaseException as exc:
            if event.server_outcome != "not_sent":
                event.server_outcome = f"server_rejected:{type(exc).__name__}"
            event.local_outcome = f"error:{type(exc).__name__}"
            if not outer.done():
                outer.set_exception(exc)
            return
        self._record_result_ids(res, event)
        event.server_outcome = "succeeded_on_server" if res is not False else "server_rejected:False"
        if drop:
            event.response_discarded = True
            err = rule.error_factory(inner) if rule.error_factory else TimeoutError("injected_dropped_response")
            event.local_outcome = f"error:{type(err).__name__}"
            if not outer.done():
                outer.set_exception(err)
            return
        event.local_outcome = "ok"
        if not outer.done():
            outer.set_result(res)

    def _handle_single_send(self, sender: Any, orig_send: Any, request: Any, ordered: bool) -> Any:
        inner = _unwrap_request(request)
        category, part_index, total_parts, payload_bytes = classify_request(inner, in_repair=_IN_REPAIR.get())
        self._seq += 1
        op_id, attempt = self._next_attempt(category, inner)
        now = time.monotonic()
        if category == "raw_part":
            if self.first_raw_part_mono is None:
                self.first_raw_part_mono = now
            if part_index is not None and total_parts is not None:
                self.raw_part_order.append((part_index, total_parts))

        event = RpcEvent(
            seq=self._seq,
            ts_mono=now,
            category=category,
            request_type=type(inner).__name__,
            logical_op_id=op_id,
            wire_attempt=attempt,
            part_index=part_index,
            total_parts=total_parts,
            payload_bytes=payload_bytes,
        )
        if self.receipt_error:
            raise RuntimeError("Unable to persist send evidence") from self.receipt_error
        if category == "send":
            self.send_ids.add(inner.random_id)
        self.events.append(event)
        matched = next((rule for rule in self.rules if rule.matches(category, inner)), None)
        if matched is not None:
            return self._apply_fault(matched, event, sender, orig_send, request, inner, ordered)
        _reserve_event(event)
        fut = orig_send(sender, request, ordered=ordered)
        self._attach_observer(fut, event)
        return fut

    def _attach_observer(self, fut: Any, event: RpcEvent) -> None:
        if not hasattr(fut, "add_done_callback"):
            event.server_outcome = "succeeded_on_server" if fut is not False else "server_rejected:False"
            event.local_outcome = "ok"
            return

        def _done(done_fut: asyncio.Future[Any]) -> None:
            if done_fut.cancelled():
                event.local_outcome = "error:CancelledError"
                event.server_outcome = "unknown"
                return
            exc = done_fut.exception()
            if exc is not None:
                event.server_outcome = f"server_rejected:{type(exc).__name__}"
                event.local_outcome = f"error:{type(exc).__name__}"
                return
            res = done_fut.result()
            self._record_result_ids(res, event)
            event.server_outcome = "succeeded_on_server" if res is not False else "server_rejected:False"
            event.local_outcome = "ok"

        if fut.done():
            _done(fut)
        else:
            fut.add_done_callback(_done)

    def summary(self) -> RpcSummary:
        if self.receipt_error:
            raise RuntimeError("Unable to persist send evidence") from self.receipt_error
        out = RpcSummary()
        interceptions: set[str] = set()
        server_errors: list[str] = []
        for ev in self.events:
            _accumulate_event(out, ev, interceptions, server_errors)
        out.interception_points = sorted(interceptions)
        out.server_errors = server_errors
        return out

    def public_events(self) -> list[dict[str, Any]]:
        """Return sanitized wire-level RPC trace for evidence preservation."""
        return [asdict(ev) for ev in self.events]
