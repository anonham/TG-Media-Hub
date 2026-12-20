"""PR B (#102) isolated experiment runner for prefix repair, input reuse, and unknown receipts.

Runs identical verification logic in two strictly separated modes:
- offline (against an in-process fake MTProto server in unit tests), and
- authorized live runs (against dedicated test sessions, isolated scratch DB,
  and explicit RoundLedger tracking).

Never modifies production routes, never registers fault switches in ``app/``,
and never leaks credentials, tokens, hashes, file_references, or channel IDs
into public reports.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import secrets
import subprocess
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from aiohttp import web
from telethon import errors
from telethon.tl import functions, types

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe_mod
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pipeline.engines.pikpak import engine as pikpak_engine_mod
from app.core.pipeline.engines.pikpak import fmp4 as fmp4_mod
from app.core.pipeline.engines.pikpak import volume_delivery as delivery_mod
from app.core.pipeline.interfaces import DEFAULT_TASK_STORE
from app.core.pipeline.models import BreathingPolicy, PublishContext, PublishItem
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.db.database import db_immediate_tx
from app.db.task_repository import TaskQueueRepository
from app.db.volume_receipts import intent_key
from app.models.task import ReconcilePartRequest, ReleaseAssemblyRequest
from app.services.task_lifecycle_service import TaskLifecycleService
from app.volume_plan import Record, signature

from .evidence import private_dir, replace_record
from .pr_b_journal import Trial
from .receipts import Inventory, Receipt, inventory_for
from .rpc_faults import FaultRule, RpcInterceptor
from .target_verify import (
    MediaIntegrity,
    TargetMessageAudit,
    download_original_document,
    verify_original_document_bytes,
    verify_target_messages,
)

logger = logging.getLogger(__name__)

_FAST_BREATHING = BreathingPolicy(
    min_floor_s=0.0,
    jitter_s=0.0,
    poll_s=0.05,
    enabled=False,
    retry_backoff_s=(0.05, 0.1),
)


@dataclass
class ScenarioRecord:
    """Desensitized single-scenario report matching #85 and #102 deliverables."""

    scenario_id: str
    group: str
    mode: str
    evidence_tier: str
    switches: dict[str, Any]
    artificial_fault: bool
    fault_kind: str
    sample_sha256: str
    sample_size_bytes: int
    stream_runs: int
    additional_stream_runs: int
    rpc: dict[str, Any]
    visible_messages: int
    duplicate_count: int
    recovery_seconds: float
    manual_review_result: str
    verification_download_bytes: int
    media_integrity: list[dict[str, Any]] = field(default_factory=list)
    target_audit: dict[str, Any] = field(default_factory=dict)
    server_input_reusable: bool | None = None
    estimated_avoided_upload_bytes: int = 0
    document_reuse_verified: bool | None = None
    assembly_start_ages_s: list[float] = field(default_factory=list)
    assembly_result_ages_s: list[float] = field(default_factory=list)
    repair_start_age_s: float | None = None
    missing_indices: list[int] = field(default_factory=list)
    first_part_age_s: float | None = None
    missing_part_index: int | None = None
    natural_missing_observed: bool | None = None
    sample_insufficient: bool = False
    peak_prefix_cache_bytes: int = 0
    outcome: str = "pass"
    notes: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def generate_synthetic_mp4(
    dest: Path,
    *,
    duration_s: int = 16,
    video_bitrate: str = "6500k",
    width: int = 1280,
    height: int = 720,
    fps: int = 30,
    include_audio: bool = True,
) -> tuple[Path, int, str]:
    """Generate a deterministic synthetic H.264 (+ optional AAC) MP4 using FFmpeg."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "ffmpeg",
        "-y",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        f"testsrc2=size={width}x{height}:rate={fps}:duration={duration_s}",
    ]
    if include_audio:
        cmd.extend(["-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=48000:duration={duration_s}"])
    cmd.extend(
        [
            "-vf",
            "noise=alls=35:allf=t",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            str(fps),
            "-sc_threshold",
            "0",
            "-b:v",
            video_bitrate,
            "-minrate",
            video_bitrate,
            "-maxrate",
            video_bitrate,
            "-bufsize",
            video_bitrate,
            "-pix_fmt",
            "yuv420p",
        ]
    )
    if include_audio:
        cmd.extend(["-c:a", "aac", "-b:a", "128k", "-shortest"])
    cmd.extend(["-movflags", "+faststart", str(dest)])
    subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=180)
    data = dest.read_bytes()
    return dest, len(data), hashlib.sha256(data).hexdigest()


@asynccontextmanager
async def loopback_range_server(file_path: Path):
    """Serve a local synthetic file over loopback HTTP with Range support and byte counters."""
    data = await asyncio.to_thread(file_path.read_bytes)
    total = len(data)
    stats = {"requests": 0, "bytes_served": 0}

    async def handle(request: web.Request) -> web.StreamResponse:
        stats["requests"] += 1
        if request.method == "HEAD":
            return web.Response(
                status=200,
                headers={"Content-Length": str(total), "Accept-Ranges": "bytes", "Content-Type": "video/mp4"},
            )
        range_hdr = request.headers.get("Range")
        if range_hdr and range_hdr.startswith("bytes="):
            start_s, _, end_s = range_hdr[6:].split(",", 1)[0].strip().partition("-")
            start = int(start_s) if start_s else 0
            end = min(int(end_s) if end_s else total - 1, total - 1)
            if start < 0 or start > end or start >= total:
                return web.Response(status=416, headers={"Content-Range": f"bytes */{total}"})
            chunk = data[start : end + 1]
            stats["bytes_served"] += len(chunk)
            return web.Response(
                status=206,
                body=chunk,
                headers={
                    "Content-Range": f"bytes {start}-{end}/{total}",
                    "Content-Length": str(len(chunk)),
                    "Accept-Ranges": "bytes",
                    "Content-Type": "video/mp4",
                },
            )
        stats["bytes_served"] += total
        return web.Response(
            status=200,
            body=data,
            headers={"Content-Length": str(total), "Accept-Ranges": "bytes", "Content-Type": "video/mp4"},
        )

    app = web.Application()
    app.router.add_route("GET", "/media.mp4", handle)
    app.router.add_route("HEAD", "/media.mp4", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = (site._server.sockets if site._server else [])[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}/media.mp4", stats
    finally:
        await runner.cleanup()


def assert_report_sanitized(payload: dict[str, Any], forbidden_tokens: list[str]) -> None:
    """Fail closed if any real secret, channel ID, phone, or reference leaks into report JSON."""
    raw = json.dumps(payload, ensure_ascii=False)
    for token in forbidden_tokens:
        if token and len(token) >= 4 and token in raw:
            raise ValueError("Sanitization check failed: forbidden value appeared in public report")
    if re.search(r"-100\d{10}", raw):
        raise ValueError("Sanitization check failed: raw channel ID appeared in public report")


def write_sanitized_report(dest: Path, report: dict[str, Any], forbidden_tokens: list[str]) -> None:
    """Validate report sanitization and persist atomically inside a private directory."""
    assert_report_sanitized(report, forbidden_tokens)
    private_dir(dest.parent)
    replace_record(dest, report, indent=2)


class _PartCaptureBuffer:
    """In-memory assembly of exact emitted fMP4 bytes for SHA-256 verification."""

    def __init__(self) -> None:
        self.parts: dict[int, bytes] = {}

    def sink(self, idx: int, _total_flag: int, data: bytes) -> None:
        self.parts[int(idx)] = bytes(data)

    def sha256(self) -> str:
        return hashlib.sha256(b"".join(self.parts[i] for i in sorted(self.parts))).hexdigest()


def _extract_sent_msg_id(sent: Any) -> int:
    updates = getattr(sent, "updates", []) or []
    for upd in updates:
        msg = getattr(upd, "message", None)
        if msg is not None and getattr(msg, "id", 0):
            return int(msg.id)
    for upd in updates:
        if isinstance(upd, types.UpdateMessageID) and getattr(upd, "id", 0):
            return int(upd.id)
    raise RuntimeError("SendMediaRequest returned no message ID")


async def _deliver_and_verify_doc(
    client: Any,
    peer: Any,
    doc: Any,
    sample_name: str,
    sample_sha: str,
    *,
    check_ffmpeg: bool,
    reader: Any,
    trial: Trial | None,
    peer_id: int,
    watermark: int,
) -> tuple[MediaIntegrity, bool, int, TargetMessageAudit]:
    token = secrets.token_hex(6)
    caption = f"[01/01] {sample_name}\n#{token}_1"
    rid = secrets.randbits(63) or 1
    media_ref = types.InputMediaDocument(types.InputDocument(doc.id, doc.access_hash, doc.file_reference))
    sent = await client(functions.messages.SendMediaRequest(peer, media_ref, caption, random_id=rid))
    mid = _extract_sent_msg_id(sent)
    if trial and (mid <= trial.watermark or trial.observed != {mid}):
        raise RuntimeError("No matching new send receipt")
    msg = await reader.get_messages(peer if trial is None else int(trial.scope.target), ids=mid)
    if msg is None or msg.message != caption or getattr(getattr(msg, "document", None), "id", None) != doc.id:
        raise RuntimeError("Readback did not match assembled document")
    raw_doc = await download_original_document(client, msg)
    integrity = verify_original_document_bytes(
        raw_doc, volume="1", expected_sha256=sample_sha, check_ffmpeg=check_ffmpeg
    )
    if not integrity.ok:
        raise RuntimeError("Original control document failed verification")
    edit_caption = f"[01/01] {sample_name} (reused)\n#{token}_1"
    await client(functions.messages.EditMessageRequest(peer, mid, message=edit_caption, media=media_ref))
    edited = await client.get_messages(peer, ids=mid)
    reused_ok = bool(
        edited and edited.message == edit_caption and getattr(getattr(edited, "document", None), "id", None) == doc.id
    )
    sender_id = int((await client.get_me()).id)
    task = trial.scope.task if trial else "control"
    row = Receipt(task, str(peer_id), mid, "message", sender_id, trial.scope.account if trial else 1, "1", doc.id)
    recent = await reader.get_messages(peer_id, limit=50)
    msgs = [m for m in recent if m.id > watermark]
    audit = verify_target_messages(
        msgs,
        Inventory(rows=[row]),
        task=task,
        peer=peer_id,
        sender=sender_id,
        name=sample_name,
        token=token,
        expected_keys={"1"},
        watermark=watermark,
    )
    if trial and audit.ok and reused_ok and msgs[0].message == edit_caption:
        trial.confirm([row], msgs, setup=True)
    elif trial:
        raise RuntimeError("Known-total control readback failed")
    return integrity, reused_ok, len(raw_doc), audit


def _interceptor_kwargs(
    sender_cls: type[Any] | None, client_cls: type[Any] | None, hook_client_call: bool
) -> dict[str, Any]:
    kw: dict[str, Any] = {"hook_client_call": hook_client_call}
    if sender_cls is not None:
        kw["sender_cls"] = sender_cls
    if client_cls is not None:
        kw["client_cls"] = client_cls
    return kw


async def _send_known_parts(client: Any, file_id: int, parts: list[bytes]) -> None:
    for idx, chunk in enumerate(parts):
        req = functions.upload.SaveBigFilePartRequest(
            file_id=file_id, file_part=idx, file_total_parts=len(parts), bytes=chunk
        )
        if await client(req) is False:
            raise RuntimeError(f"Unexpected False on part {idx}")


async def run_known_total_active_drop(
    client: Any,
    peer: Any,
    peer_id: int,
    sample_path: Path,
    *,
    drop_part: int = 1,
    reader_client: Any = None,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = True,
    trial: Trial | None = None,
) -> ScenarioRecord:
    """Control experiment: upload >10 MiB file with known total_parts, actively drop one part."""

    data = await asyncio.to_thread(sample_path.read_bytes)
    part_size = pipe_mod.PART_SIZE
    total_parts = (len(data) + part_size - 1) // part_size
    if len(data) <= 10 * 1024 * 1024 or total_parts < 21:
        raise ValueError("Known-total active drop requires a synthetic file > 10 MiB")
    sample_sha = hashlib.sha256(data).hexdigest()
    file_id = secrets.randbits(63) or 1
    parts = [data[i * part_size : (i + 1) * part_size] for i in range(total_parts)]
    rules = [
        FaultRule(
            category="raw_part",
            action="drop_part_fake_ok",
            part_indices=(drop_part,),
            match_calls=(1,),
            only_file_id=file_id,
            label=f"artificial_drop_part_{drop_part}",
        )
    ]

    t0 = time.monotonic()
    missing_idx: int | None = None
    reused_ok = False
    media_checks: list[MediaIntegrity] = []
    verification_bytes = 0
    audit = TargetMessageAudit(False, 0, 1, 0)
    ages = []
    repair_start = None
    notes: list[str] = []
    outcome = "fail"

    with RpcInterceptor(
        rules,
        on_send=trial.received if trial else None,
        **_interceptor_kwargs(sender_cls, client_cls, hook_client_call),
    ) as interceptor:
        await _send_known_parts(client, file_id, parts)
        input_file = types.InputFileBig(id=file_id, parts=total_parts, name=sample_path.name)
        attrs = [
            types.DocumentAttributeVideo(duration=16, w=1280, h=720, supports_streaming=True),
            types.DocumentAttributeFilename(sample_path.name),
        ]
        uploaded = types.InputMediaUploadedDocument(input_file, "video/mp4", attrs)

        first_part = interceptor.first_raw_part_mono
        if first_part is None:
            raise RuntimeError("No initial part timestamp")
        starts = [round(time.monotonic() - first_part, 3)]
        try:
            await client(functions.messages.UploadMediaRequest(peer, uploaded))
            ages.append(round(time.monotonic() - first_part, 3))
            notes.append("server unexpectedly assembled without missing-part error")
        except (errors.FilePartMissingError, errors.FilePart0MissingError) as exc:
            missing_idx = exc.which if isinstance(exc, errors.FilePartMissingError) else 0
            ages.append(round(time.monotonic() - first_part, 3))
            uploader = pipe_mod.ZeroDiskFmp4StreamUploader(client=client)
            uploader.file_id = file_id
            uploader.prefix_cache = {drop_part: parts[drop_part]}
            repair_start = round(time.monotonic() - first_part, 3)
            if not await uploader.repair_prefix_part(missing_idx, total_parts):
                raise RuntimeError("repair_prefix_part refused cached part") from exc
            starts.append(round(time.monotonic() - first_part, 3))
            assembled = await client(functions.messages.UploadMediaRequest(peer, uploaded))
            ages.append(round(time.monotonic() - first_part, 3))
            integrity, reused_ok, verification_bytes, audit = await _deliver_and_verify_doc(
                client,
                peer,
                assembled.document,
                sample_path.name,
                sample_sha,
                check_ffmpeg=check_ffmpeg,
                reader=reader_client or client,
                peer_id=peer_id,
                watermark=trial.watermark if trial else 0,
                trial=trial,
            )
            media_checks.append(integrity)
            outcome = "pass" if (audit.ok and integrity.ok and reused_ok and missing_idx == drop_part) else "fail"
        rpc_summary = interceptor.summary()

    elapsed = time.monotonic() - t0
    return ScenarioRecord(
        scenario_id=f"B1_active_drop_known_total_p{drop_part}",
        group="prefix_repair",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches={
            "PIKPAK_FMP4_PREFIX_REPAIR": True,
            "PIKPAK_FMP4_REUSE_INPUT": False,
            "PIKPAK_FMP4_STAGING": False,
            "known_total_parts": True,
        },
        artificial_fault=True,
        fault_kind=f"artificial_drop_part_{drop_part}",
        sample_sha256=sample_sha,
        sample_size_bytes=len(data),
        stream_runs=1,
        additional_stream_runs=0,
        rpc=rpc_summary.to_public_dict(),
        visible_messages=audit.visible_messages,
        duplicate_count=audit.duplicate_count,
        target_audit=audit.to_public_dict(),
        recovery_seconds=round(elapsed, 3),
        manual_review_result="not_needed",
        verification_download_bytes=verification_bytes,
        media_integrity=[m.to_public_dict() for m in media_checks],
        document_reuse_verified=reused_ok,
        first_part_age_s=ages[0] if ages else None,
        assembly_start_ages_s=starts,
        assembly_result_ages_s=ages,
        repair_start_age_s=repair_start,
        missing_indices=[missing_idx] if missing_idx is not None else [],
        missing_part_index=missing_idx,
        natural_missing_observed=False,
        sample_insufficient=False,
        peak_prefix_cache_bytes=len(parts[drop_part]),
        outcome=outcome,
        notes=notes,
    )


class _InjectedCrash(BaseException):
    """Only this synthetic cancellation may initiate recovery."""


class _CrashInjectingTaskStore:
    """Thin TaskStorePort wrapper for test-side pre/post-commit crash simulation."""

    def __init__(self, inner: Any, *, task_id: str, crash_point: str | None, crash_committed: bool) -> None:
        self._inner = inner
        self._task_id = task_id
        self._crash_point = crash_point
        self._crash_committed = crash_committed
        self.triggered = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def save_volume_plan(self, task_id: str, file_id: str, plan: dict[str, Any], revision: int) -> None:
        if self._crash_point and not self.triggered and task_id == self._task_id:
            v0 = plan["volumes"][0]
            phase = v0.get("assembly", {}).get("phase") or next(
                (k for k in ("message", "pending", "media") if k in v0), None
            )
            if phase == self._crash_point:
                self.triggered = True
                if self._crash_committed:
                    await self._inner.save_volume_plan(task_id, file_id, plan, revision)
                raise _InjectedCrash(f"injected_crash_at_{self._crash_point}")
        await self._inner.save_volume_plan(task_id, file_id, plan, revision)


def parse_fmp4_transfer_logs(log_text: str) -> list[dict[str, Any]]:
    """Parse sanitized fMP4 TransferBudget lines emitted by unmodified production server logs."""
    records: list[dict[str, Any]] = []
    for line in log_text.splitlines():
        if "fMP4 part=" not in line or " result=" not in line:
            continue
        parsed: dict[str, Any] = {}
        for match in re.finditer(r"\b([a-zA-Z0-9_]+)=([^\s]+)", line):
            key, val = match.group(1), match.group(2)
            if val == "None":
                parsed[key] = None
            elif re.fullmatch(r"-?\d+", val):
                parsed[key] = int(val)
            elif re.fullmatch(r"-?\d+\.\d+", val):
                parsed[key] = float(val)
            else:
                parsed[key] = val
        if "part" in parsed and "result" in parsed:
            records.append(parsed)
    return records


@dataclass
class _StreamRunState:
    stream_runs: int = 0
    peak_cache_bytes: int = 0
    # Input file IDs stay private. Only digests survive a failed stream attempt.
    captured_inputs: dict[int, str] = field(default_factory=dict)
    outputs: dict[tuple[str, int, int], str] = field(default_factory=dict)
    part_starts: dict[int, float] = field(default_factory=dict)
    start_ages: list[float] = field(default_factory=list)
    result_ages: list[float] = field(default_factory=list)
    repair_age: float | None = None
    reuse_attempted: bool = False
    reused_bytes: int = 0
    missing_indices: list[int] = field(default_factory=list)
    paused: bool = False
    cancelled: bool = False
    caught_control: str | None = None
    complete: bool = False
    resumed: bool = False
    reconnected: bool = False
    crash_triggered: bool = False
    single_send_id: bool = False


async def _verify_delivered_doc_reuse(client: Any, peer_id: int, msg_id: int) -> bool:
    """Confirm an already-delivered Document can be directly reused by sender without re-uploading."""
    if msg_id <= 0:
        return False
    peer = await client.get_input_entity(peer_id)
    own_msg = await client.get_messages(peer, ids=int(msg_id))
    doc = getattr(own_msg, "document", None)
    if doc is None:
        return False
    media_ref = types.InputMediaDocument(types.InputDocument(doc.id, doc.access_hash, doc.file_reference))
    edited_caption = f"{own_msg.message or ''}\n[reuse-ok]"
    await client(functions.messages.EditMessageRequest(peer, int(msg_id), message=edited_caption, media=media_ref))
    refreshed = await client.get_messages(peer, ids=int(msg_id))
    return bool(
        refreshed
        and refreshed.message == edited_caption
        and getattr(getattr(refreshed, "document", None), "id", None) == doc.id
    )


async def _audit_and_verify_stream_output(
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    peer_id: int,
    account_id: int,
    active_client: Any,
    reader_client: Any,
    watermark: int,
    outputs: dict[tuple[str, int, int], str],
    verify_download: bool,
    verify_doc_reuse: bool,
    check_ffmpeg: bool,
    complete: bool,
    trial: Trial | None,
) -> tuple[TargetMessageAudit, list[MediaIntegrity], int, bool | None]:
    sender_id = (await active_client.get_me()).id
    inv = inventory_for(Path(settings.DB_PATH), task_id)
    read_client = reader_client or active_client
    all_recent = await read_client.get_messages(peer_id, limit=50)
    visible_after = [m for m in (all_recent or []) if getattr(m, "id", 0) > watermark]

    plan_after = (TaskQueueRepository.get_by_id(task_id) or {}).get("params", {}).get("volume_plans", {}).get(file_id)
    parents = {v["parent"] for v in plan_after["volumes"]} if plan_after else set()
    expected = {v["key"] for v in plan_after["volumes"] if v["key"] not in parents} if plan_after else set()
    # These direct engine tests leave a running task and an uncommitted plan.
    # Only a completed transport can proceed to full verification and settlement.
    if complete:
        inv.holds.difference_update({"active", "unsettled"})
    audit = verify_target_messages(
        visible_after,
        inv,
        task=task_id,
        peer=peer_id,
        sender=sender_id,
        name=sample_name,
        token=plan_after["token"] if plan_after else None,
        watermark=watermark,
        allow_partial=not complete,
        expected_keys=expected,
    )
    media_checks: list[MediaIntegrity] = []
    verification_bytes = 0
    doc_reuse_ok: bool | None = None
    delivered_rows = [r for r in inv.rows if r.kind == "message" and r.peer == str(peer_id)]
    by_id = {int(m.id): m for m in visible_after}
    if inv.holds - {"active", "unsettled", "unknown"}:
        audit.ok = False
        audit.errors.append("Conflicting or unresolved inventory")
    if verify_download and audit.ok and audit.delivered_volumes:
        generations = {v["key"]: v.get("generation", 0) for v in plan_after["volumes"]} if plan_after else {}
        for row in delivered_rows:
            msg = by_id.get(row.mid)
            if msg is None or getattr(msg, "document", None) is None:
                continue
            expected_sha = outputs.get((row.volume, generations.get(row.volume, 0), row.media))
            if not expected_sha:
                audit.ok = False
                audit.errors.append(f"volume {row.volume}: no matching output capture")
                break
            raw_doc = await download_original_document(read_client, msg)
            verification_bytes += len(raw_doc)
            media_checks.append(
                verify_original_document_bytes(
                    raw_doc, volume=row.volume, expected_sha256=expected_sha, check_ffmpeg=check_ffmpeg
                )
            )
    if (
        verify_doc_reuse
        and complete
        and audit.ok
        and (not verify_download or len(media_checks) == len(expected))
        and all(m.ok for m in media_checks)
        and len(delivered_rows) == 1
        and delivered_rows[0].mid in by_id
    ):
        if trial and trial.observed != {delivered_rows[0].mid}:
            raise RuntimeError("Cannot edit without a matching send receipt")
        doc_reuse_ok = await _verify_delivered_doc_reuse(active_client, peer_id, delivered_rows[0].mid)
    if (
        trial
        and complete
        and audit.ok
        and (not verify_doc_reuse or doc_reuse_ok is True)
        and (
            not verify_download
            or (len(media_checks) == len(expected) and all(m.ok and m.sha256_match for m in media_checks))
        )
    ):
        if not TaskQueueRepository.commit_pikpak_item_published(task_id, clear_checkpoint_fid=file_id):
            raise RuntimeError("Missing task during settlement")
        TaskQueueRepository.update_status(task_id, "completed")
        if verify_doc_reuse:
            visible_after = [m for m in await read_client.get_messages(peer_id, limit=50) if m.id > watermark]
        trial.confirm([r for r in inv.rows if r.kind in ("message", "card")], visible_after)
    return audit, media_checks, verification_bytes, doc_reuse_ok


def _assembly_observer(state: _StreamRunState, orig_upload):
    async def tracked_upload(
        self_deliv: Any, file_obj: Any, kwargs_rec: Record, name: str, transfer: Any = None
    ) -> Any:
        volumes = [v for v in self_deliv.plan["volumes"] if v.get("assembly", {}).get("file_id") == file_obj.id]
        volume = volumes[0] if len(volumes) == 1 else None
        digest = state.captured_inputs.get(file_obj.id)
        recovered = bool(
            volume
            and digest
            and transfer is None
            and isinstance(file_obj, types.InputFileBig)
            and volume["assembly"]["recovered"]
            and volume["assembly"]["parts"] == file_obj.parts
        )
        state.reuse_attempted |= recovered
        if file_obj.id in state.part_starts:
            state.start_ages.append(round(time.monotonic() - state.part_starts[file_obj.id], 3))
        try:
            media = await orig_upload(self_deliv, file_obj, kwargs_rec, name, transfer)
        except (errors.FilePartMissingError, errors.FilePart0MissingError) as exc:
            state.missing_indices.append(int(exc.which if isinstance(exc, errors.FilePartMissingError) else 0))
            raise
        finally:
            if file_obj.id in state.part_starts:
                state.result_ages.append(round(time.monotonic() - state.part_starts[file_obj.id], 3))
        if volume and digest:
            state.outputs[(volume["key"], volume["generation"], media["id"])] = digest
            if recovered:
                state.reused_bytes = volume["assembly"]["size"]
        return media

    return tracked_upload


@asynccontextmanager
async def _instrumented_uploader_hooks(state: _StreamRunState, *, pause_after_repair: bool, cancel_after_repair: bool):
    orig_stream = pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram
    orig_repair = pipe_mod.ZeroDiskFmp4StreamUploader.repair_prefix_part
    orig_upload = delivery_mod.VolumeDelivery.upload

    async def tracked_stream(self_up: Any, *args: Any, **kwargs: Any) -> Any:
        state.stream_runs += 1
        buf = _PartCaptureBuffer()
        orig_sink = self_up._capture_sink

        def dual_sink(idx: int, total_flag: int, chunk: bytes) -> None:
            buf.sink(idx, total_flag, chunk)
            if orig_sink is not None:
                orig_sink(idx, total_flag, chunk)

        self_up._capture_sink = dual_sink
        try:
            res = await orig_stream(self_up, *args, **kwargs)
        finally:
            self_up._capture_sink = orig_sink
        state.captured_inputs[self_up.file_id] = buf.sha256()
        transfer = self_up.transfer
        if transfer and transfer.first_part is not None:
            state.part_starts[self_up.file_id] = transfer.first_part
        if self_up.prefix_cache is not None:
            state.peak_cache_bytes = max(state.peak_cache_bytes, sum(len(v) for v in self_up.prefix_cache.values()))
        return res

    async def tracked_repair(self_up: Any, index: int, parts: int) -> bool:
        try:
            if self_up.file_id in state.part_starts:
                state.repair_age = round(time.monotonic() - state.part_starts[self_up.file_id], 3)
            return await orig_repair(self_up, index, parts)
        finally:
            if pause_after_repair:
                state.paused = True
            if cancel_after_repair:
                state.cancelled = True

    pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram = tracked_stream  # type: ignore[method-assign]
    pipe_mod.ZeroDiskFmp4StreamUploader.repair_prefix_part = tracked_repair  # type: ignore[method-assign]
    delivery_mod.VolumeDelivery.upload = _assembly_observer(state, orig_upload)  # type: ignore[method-assign]
    try:
        yield
    finally:
        pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram = orig_stream  # type: ignore[method-assign]
        pipe_mod.ZeroDiskFmp4StreamUploader.repair_prefix_part = orig_repair  # type: ignore[method-assign]
        delivery_mod.VolumeDelivery.upload = orig_upload  # type: ignore[method-assign]


async def _drive_streaming_attempts(
    engine: Any,
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    sample_size: int,
    peer_id: int,
    account_id: int,
    part_limit: int,
    client: Any,
    state: _StreamRunState,
    after_first_run_hook: Callable[[str, Any], Awaitable[str]] | None,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None,
    max_resume_runs: int,
    stop_on_control: bool,
    cancel_before_resume: bool = False,
    thumbnail_data: bytes | None = None,
) -> tuple[Any, str, list[str]]:
    notes: list[str] = []
    manual_review_result = "not_needed"
    active_client = client
    last_outcome: Any = None

    async def run_once(cur_client: Any) -> Any:
        row = TaskQueueRepository.get_by_id(task_id)
        assert row is not None
        p = row["params"]
        ctx = PublishContext(
            task_id=task_id,
            target_chat_id=peer_id,
            source_type="pikpak",
            account_id=account_id,
            breathing=_FAST_BREATHING,
            userbot_client=cur_client,
            video_split_threshold_bytes=part_limit,
            split_strategy="fmp4_universal",
            upload_concurrency=2,
            upload_in_flight_per_connection=1,
            volume_plans=p.get("volume_plans", {}),
            volume_repair=p.get("volume_repair", {}),
            repair_id=p.get("volume_repair_id", ""),
            is_paused=lambda: state.paused,
            is_cancelled=lambda: state.cancelled,
        )
        item = PublishItem(
            item_id=file_id,
            name=sample_name,
            size_bytes=sample_size,
            source_type="pikpak",
            thumbnail_data=thumbnail_data,
        )
        return await engine._publish_fmp4_split_item(cur_client, item, part_limit, ctx)

    try:
        last_outcome = await run_once(active_client)
    except (UploadPausedError, UploadCancelledError, _InjectedCrash) as ctrl:
        state.caught_control = type(ctrl).__name__
        notes.append(f"stopped cleanly with {state.caught_control}")

    if after_first_run_hook is not None:
        manual_review_result = await after_first_run_hook(task_id, active_client)
    if cancel_before_resume:
        state.cancelled = True

    def unfinished() -> bool:
        return last_outcome is None or bool(
            last_outcome.waiting_volumes
            or last_outcome.unfinished_directories
            or last_outcome.assembly_volumes
            or last_outcome.pending_volumes
            or last_outcome.missing_volumes
            or last_outcome.unfinished_volumes
        )

    for _ in range(max_resume_runs):
        if not unfinished() or stop_on_control:
            break
        if reconnect_client_fn is not None:
            active_client = await reconnect_client_fn()
            state.reconnected = True
        state.resumed = True
        try:
            last_outcome = await run_once(active_client)
        except (UploadPausedError, UploadCancelledError, _InjectedCrash) as ctrl:
            state.caught_control = type(ctrl).__name__
            notes.append(f"resume stopped with {state.caught_control}")
            break
    state.complete = not unfinished()
    return active_client, manual_review_result, notes


async def run_streaming_fmp4_scenario(
    *,
    scenario_id: str,
    group: str,
    client: Any,
    peer_id: int,
    sample_path: Path,
    prefix_repair: bool,
    reuse_input: bool,
    rules: list[FaultRule],
    evidence_tier: str = "simulated",
    fault_kind: str = "none",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = True,
    verify_download: bool = True,
    verify_doc_reuse: bool = False,
    thumbnail_data: bytes | None = None,
    threshold_bytes: int | None = None,
    forced_parts: int = 1,
    crash_point: str | None = None,
    crash_committed: bool = False,
    pause_after_repair: bool = False,
    cancel_after_repair: bool = False,
    cancel_before_resume: bool = False,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None = None,
    after_first_run_hook: Callable[[str, Any], Awaitable[str]] | None = None,
    max_resume_runs: int = 1,
    account_id: int = 1,
    reader_client: Any = None,
    watermark: int = 0,
    trial: Trial | None = None,
) -> tuple[ScenarioRecord, str]:
    """Run real VolumePublisher + ZeroDiskFmp4StreamUploader against loopback synthetic media."""
    orig_flags = (settings.PIKPAK_FMP4_PREFIX_REPAIR, settings.PIKPAK_FMP4_REUSE_INPUT, settings.PIKPAK_FMP4_STAGING)
    state = _StreamRunState()
    t0 = time.monotonic()
    orig_plan_volumes = fmp4_mod.Fmp4SplitChannel.plan_volumes
    try:
        settings.PIKPAK_FMP4_PREFIX_REPAIR = prefix_repair
        settings.PIKPAK_FMP4_REUSE_INPUT = reuse_input
        settings.PIKPAK_FMP4_STAGING = False

        sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
        sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
        task_id, file_id = (
            trial.scope.task if trial else f"prb_{scenario_id}_{secrets.token_hex(4)}",
            f"fid_{secrets.token_hex(4)}",
        )
        TaskQueueRepository.create(
            task_id,
            "pikpak_publish",
            {
                "remote_files": [{"file_id": file_id, "name": sample_path.name, "size_bytes": sample_size}],
                "target_channel": str(peer_id),
            },
            status="running",
            account_id=account_id,
        )

        async with (
            _instrumented_uploader_hooks(
                state, pause_after_repair=pause_after_repair, cancel_after_repair=cancel_after_repair
            ),
            loopback_range_server(sample_path) as (media_url, http_stats),
        ):

            async def link_provider(_ids: list[str]) -> list[str]:
                return [media_url]

            crash_store = _CrashInjectingTaskStore(
                DEFAULT_TASK_STORE, task_id=task_id, crash_point=crash_point, crash_committed=crash_committed
            )
            engine = pikpak_engine_mod.PikPakStreamTransportEngine(link_provider=link_provider, store=crash_store)
            if forced_parts == 1:

                def single_plan(self_ch: Any, force_parts: int | None = None) -> list[Fmp4PartPlan]:
                    del force_parts
                    dur = self_ch.total_duration
                    return [Fmp4PartPlan(1, 1, 0.0, dur, dur, f"{Path(sample_path.name).stem}.part001.mp4")]

                fmp4_mod.Fmp4SplitChannel.plan_volumes = single_plan  # type: ignore[method-assign]

            with RpcInterceptor(
                rules,
                on_send=trial.received if trial else None,
                **_interceptor_kwargs(sender_cls, client_cls, hook_client_call),
            ) as ic:
                active_client, manual_review_result, notes = await _drive_streaming_attempts(
                    engine,
                    task_id=task_id,
                    file_id=file_id,
                    sample_name=sample_path.name,
                    sample_size=sample_size,
                    peer_id=peer_id,
                    account_id=account_id,
                    part_limit=threshold_bytes or max(sample_size * 2, 32 * 1024 * 1024),
                    client=client,
                    state=state,
                    after_first_run_hook=after_first_run_hook,
                    reconnect_client_fn=reconnect_client_fn,
                    max_resume_runs=max_resume_runs,
                    stop_on_control=pause_after_repair or cancel_after_repair,
                    cancel_before_resume=cancel_before_resume,
                    thumbnail_data=thumbnail_data,
                )
                state.crash_triggered = crash_store.triggered
                state.single_send_id = len(ic.send_ids) == 1
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]
        settings.PIKPAK_FMP4_PREFIX_REPAIR, settings.PIKPAK_FMP4_REUSE_INPUT, settings.PIKPAK_FMP4_STAGING = orig_flags

    elapsed = time.monotonic() - t0
    # Count verification edits and retries against the same budget, with no injected faults.
    ic.rules.clear()
    with ic:
        audit, media_checks, verification_bytes, doc_reuse_ok = await _audit_and_verify_stream_output(
            task_id=task_id,
            file_id=file_id,
            sample_name=sample_path.name,
            peer_id=peer_id,
            account_id=account_id,
            active_client=active_client,
            reader_client=reader_client,
            watermark=watermark,
            outputs=state.outputs,
            verify_download=verify_download,
            verify_doc_reuse=verify_doc_reuse,
            check_ffmpeg=check_ffmpeg,
            complete=state.complete,
            trial=trial,
        )
        rpc_summary = ic.summary()
    notes.append(f"loopback_http_requests={http_stats['requests']},bytes={http_stats['bytes_served']}")
    if state.caught_control:
        notes.append(f"control_signal={state.caught_control}")
    if doc_reuse_ok is not None:
        notes.append(f"doc_reuse_ok={doc_reuse_ok}")
    record = _build_stream_record(
        scenario_id=scenario_id,
        group=group,
        evidence_tier=evidence_tier,
        prefix_repair=prefix_repair,
        reuse_input=reuse_input,
        fault_kind=fault_kind,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        rpc_summary=rpc_summary,
        audit=audit,
        verify_download=verify_download,
        verify_doc_reuse=verify_doc_reuse,
        media_checks=media_checks,
        verification_bytes=verification_bytes,
        doc_reuse_ok=doc_reuse_ok,
        elapsed=elapsed,
        manual_review_result=manual_review_result,
        notes=notes,
    )
    return record, task_id


def _compute_reuse_metrics(state: _StreamRunState, rpc_summary: Any, delivered: bool) -> tuple[bool | None, int]:
    """Estimate one avoided retransmission, never a measured net traffic delta."""
    if not state.reuse_attempted:
        return None, 0
    if delivered and state.complete and state.stream_runs == 1 and state.reused_bytes > 0:
        return True, state.reused_bytes
    rejected = {"FilePartsInvalidError", "FilePartMissingError", "FilePart0MissingError", "MediaInvalidError"}
    return (False if rejected.intersection(rpc_summary.server_errors) else None), 0


def _build_stream_record(
    *,
    scenario_id: str,
    group: str,
    evidence_tier: str,
    prefix_repair: bool,
    reuse_input: bool,
    fault_kind: str,
    sample_sha: str,
    sample_size: int,
    state: _StreamRunState,
    rpc_summary: Any,
    audit: TargetMessageAudit,
    verify_download: bool,
    verify_doc_reuse: bool,
    media_checks: list[MediaIntegrity],
    verification_bytes: int,
    doc_reuse_ok: bool | None,
    elapsed: float,
    manual_review_result: str,
    notes: list[str],
) -> ScenarioRecord:
    passed = (
        state.complete
        and audit.ok
        and bool(audit.delivered_volumes)
        and (
            not verify_download
            or (
                len(media_checks) == len(audit.delivered_volumes)
                and all(m.ok and m.sha256_match is True for m in media_checks)
            )
        )
        and (not verify_doc_reuse or doc_reuse_ok is True)
    )
    if fault_kind in {
        "pause_after_repair",
        "cancel_after_repair",
        "cancelled_after_manual_review",
        "crash_after_uploaded_reuse_off",
    }:
        passed = (
            audit.ok
            and not audit.visible_messages
            and rpc_summary.send_rpcs == 0
            and (
                (
                    fault_kind == "pause_after_repair"
                    and state.caught_control == "UploadPausedError"
                    and rpc_summary.repair_part_rpcs == 1
                )
                or (
                    fault_kind == "cancel_after_repair"
                    and state.caught_control == "UploadCancelledError"
                    and rpc_summary.repair_part_rpcs == 1
                )
                or (
                    fault_kind == "cancelled_after_manual_review"
                    and state.caught_control == "UploadCancelledError"
                    and state.resumed
                    and audit.pending_volumes == ["1"]
                )
                or (
                    fault_kind == "crash_after_uploaded_reuse_off"
                    and state.crash_triggered
                    and manual_review_result == "released_assembly_to_gap"
                    and rpc_summary.assembly_rpcs == 0
                )
            )
        )
    if state.resumed:
        notes.append("resumed")
    if state.reconnected:
        notes.append("reconnected")
    if state.crash_triggered:
        notes.append("crash_triggered")
    if state.single_send_id:
        notes.append("single_send_id")
    server_input_reusable, avoided = _compute_reuse_metrics(
        state, rpc_summary, passed and bool(audit.delivered_volumes)
    )
    return ScenarioRecord(
        scenario_id=scenario_id,
        group=group,
        mode="fault-injection" if fault_kind != "none" else "instrumented-control",
        evidence_tier=evidence_tier,
        switches={
            "PIKPAK_FMP4_PREFIX_REPAIR": prefix_repair,
            "PIKPAK_FMP4_REUSE_INPUT": reuse_input,
            "PIKPAK_FMP4_STAGING": False,
        },
        artificial_fault=fault_kind != "none",
        fault_kind=fault_kind,
        sample_sha256=sample_sha,
        sample_size_bytes=sample_size,
        stream_runs=state.stream_runs,
        additional_stream_runs=max(0, state.stream_runs - 1),
        rpc=rpc_summary.to_public_dict(),
        visible_messages=audit.visible_messages,
        duplicate_count=audit.duplicate_count,
        recovery_seconds=round(elapsed, 3),
        manual_review_result=manual_review_result,
        verification_download_bytes=verification_bytes,
        media_integrity=[m.to_public_dict() for m in media_checks],
        target_audit=audit.to_public_dict(),
        server_input_reusable=server_input_reusable,
        estimated_avoided_upload_bytes=avoided,
        document_reuse_verified=doc_reuse_ok,
        first_part_age_s=state.result_ages[0] if state.result_ages else None,
        assembly_start_ages_s=state.start_ages,
        assembly_result_ages_s=state.result_ages,
        repair_start_age_s=state.repair_age,
        missing_indices=state.missing_indices,
        missing_part_index=state.missing_indices[0] if state.missing_indices else None,
        natural_missing_observed=(
            bool(state.missing_indices) if fault_kind.startswith("artificial_delay") or fault_kind == "none" else False
        ),
        sample_insufficient=(
            not state.missing_indices
            and group == "prefix_repair"
            and (fault_kind == "none" or fault_kind.startswith("artificial_delay"))
        ),
        peak_prefix_cache_bytes=state.peak_cache_bytes,
        outcome="pass" if passed else "fail",
        notes=notes,
    )


def reset_pending_receipt_mapping(task_id: str) -> None:
    """Clear any recorded UpdateMessageID mapping on a pending volume to model pre-update disconnect."""
    row = TaskQueueRepository.get_by_id(task_id)
    if not row:
        return
    plans = row.get("params", {}).get("volume_plans", {})
    with db_immediate_tx() as cursor:
        for plan in plans.values():
            for vol in plan.get("volumes", []):
                op = vol.get("pending")
                if not op or not op.get("random_id"):
                    continue
                key = intent_key(int(op["sender"]), int(op["random_id"]))
                saved_row = cursor.execute("SELECT value FROM system_settings WHERE key=?", (key,)).fetchone()
                if not saved_row:
                    continue
                payload = json.loads(saved_row[0])
                payload["mid"] = 0
                cursor.execute("UPDATE system_settings SET value=? WHERE key=?", (json.dumps(payload), key))


async def run_edit_unknown_delivery_scenario(
    client: Any,
    peer_id: int,
    *,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    reader_client: Any = None,
    watermark: int = 0,
    trial: Trial | None = None,
) -> ScenarioRecord:
    """Exercise real VolumeDelivery on placeholder-card edit with dropped response and MessageNotModifiedError."""
    peer = await client.get_input_entity(peer_id)
    sender_id = int((await client.get_me()).id)
    task_id, file_id = (
        trial.scope.task if trial else f"prb_B16_edit_{secrets.token_hex(4)}",
        f"fid_{secrets.token_hex(4)}",
    )
    token = secrets.token_hex(6)
    v: Record = {
        "key": "1",
        "parent": "",
        "spec": {
            "part_index": 1,
            "total_parts": 1,
            "start_sec": 0.0,
            "end_sec": 10.0,
            "duration_sec": 10.0,
            "part_name": "edit_probe.part001.mp4",
            "is_blind": False,
        },
        "gap": "edit_probe",
    }
    plan: Record = {
        "journal_version": 2,
        "identity": {
            "version": 1,
            "file": file_id,
            "name": "edit_probe.mp4",
            "size": 1024,
            "source": {},
            "sender": sender_id,
            "peer": peer_id,
            "account": 1,
            "ext": ".mp4",
            "copy_audio": True,
            "duration": 10.0,
            "metadata": {},
            "paged": False,
        },
        "token": token,
        "volumes": [v],
        "revision": 0,
    }
    plan["signature"] = signature(plan)
    TaskQueueRepository.create(task_id, "pikpak_publish", {"target_channel": str(peer_id)}, status="running")

    async def save_plan() -> None:
        rev = int(plan["revision"])
        await DEFAULT_TASK_STORE.save_volume_plan(task_id, file_id, plan, rev)
        plan["revision"] = rev + 1

    await save_plan()

    ctx = PublishContext(
        task_id=task_id,
        target_chat_id=peer_id,
        source_type="pikpak",
        account_id=1,
        breathing=_FAST_BREATHING,
        userbot_client=client,
    )
    delivery = delivery_mod.VolumeDelivery(client, peer, ctx, plan, save_plan)
    t0 = time.monotonic()
    rules = [
        FaultRule(
            category="edit",
            action="drop_response_after_server",
            match_calls=(1,),
            label="drop_edit_response_after_server",
        )
    ]
    with RpcInterceptor(
        rules,
        on_send=trial.received if trial else None,
        **_interceptor_kwargs(sender_cls, client_cls, hook_client_call),
    ) as ic:
        await delivery.card(v, [])
        card_mid = int(v["card"]["id"])
        if trial and trial.observed != {card_mid}:
            raise RuntimeError("Cannot edit unverified card")
        edit_caption = f"⏳ 已更新占位卡\n#{token}_1"
        await delivery.deliver(v, edit_caption, card=True)
        # Re-run identical edit through VolumeDelivery to trigger real MessageNotModifiedError reconciliation.
        await delivery.deliver(v, edit_caption, card=True)
        rpc_summary = ic.summary()

    read_client = reader_client or client
    all_recent = await read_client.get_messages(peer_id, limit=50)
    visible_after = [m for m in (all_recent or []) if getattr(m, "id", 0) > watermark]
    in_place_ok = (
        len(visible_after) == 1
        and int(visible_after[0].id) == card_mid
        and getattr(visible_after[0], "message", "") == edit_caption
        and not v.get("pending")
    )
    if trial and in_place_ok:
        scope = trial.scope
        row = Receipt(task_id, scope.target, card_mid, "card", sender_id, scope.account, "1", v["card"]["media_id"])
        trial.confirm([row], visible_after, setup=True)
    return ScenarioRecord(
        scenario_id="B16_edit_unknown_and_not_modified",
        group="unknown_receipt",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches={"PIKPAK_FMP4_PREFIX_REPAIR": False, "PIKPAK_FMP4_REUSE_INPUT": False, "PIKPAK_FMP4_STAGING": False},
        artificial_fault=True,
        fault_kind="drop_edit_response_and_not_modified",
        sample_sha256="placeholder_poster",
        sample_size_bytes=0,
        stream_runs=0,
        additional_stream_runs=0,
        rpc=rpc_summary.to_public_dict(),
        visible_messages=len(visible_after),
        duplicate_count=max(0, len(visible_after) - 1),
        recovery_seconds=round(time.monotonic() - t0, 3),
        manual_review_result="not_needed",
        verification_download_bytes=0,
        outcome="pass" if in_place_ok else "fail",
        notes=[f"card_in_place={in_place_ok}", f"server_errors={rpc_summary.server_errors}"],
    )


async def mark_manual_review_missing(task_id: str, file_id: str, volume_key: str, part_index: int = 1) -> str:
    """Invoke the real TaskLifecycleService manual review endpoint with msg_id=None."""
    TaskQueueRepository.update_status(task_id, "failed")
    preview = await TaskLifecycleService.get_unconfirmed_parts(task_id)
    await TaskLifecycleService.reconcile_part(
        task_id,
        ReconcilePartRequest(
            file_id=file_id,
            part_index=part_index,
            volume_key=volume_key,
            msg_id=None,
            expected_updated_at=preview.updated_at,
        ),
    )
    TaskQueueRepository.update_status(task_id, "running")
    return "reviewed_missing_replay_same_id"


async def release_pending_assembly(task_id: str, file_id: str, volume_key: str) -> str:
    """Invoke the real TaskLifecycleService release_assembly endpoint."""
    TaskQueueRepository.update_status(task_id, "failed")
    row = TaskQueueRepository.get_by_id(task_id)
    assert row is not None
    await TaskLifecycleService.release_assembly(
        task_id,
        ReleaseAssemblyRequest(file_id=file_id, volume_key=volume_key, expected_updated_at=row["updated_at"]),
    )
    TaskQueueRepository.update_status(task_id, "running")
    return "released_assembly_to_gap"
