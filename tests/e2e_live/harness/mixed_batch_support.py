"""Shared isolated support utilities for #105 mixed-batch fault drills and recovery tests.

Lives strictly under ``tests/e2e_live/harness/`` and is never imported by ``app/``.
Provides:
- Multi-file loopback HTTP Range server with per-file byte & repeated-range accounting.
- Context manager binding all 7 fMP4 experiment switches safely with guaranteed restoration.
- In-memory disposable PikPak archive/delete cloud simulator for fault-injection drills
  (ensuring Track 2 drills never touch real PikPak files).
- Stage-by-stage DB/channel snapshot helpers and `NoopNotifier` so target channel readbacks
  contain only auditable volume/card messages.
"""

from __future__ import annotations

import hashlib
import logging
import re
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any
from unittest.mock import patch

from aiohttp import web

from app.config import settings
from app.core.fmp4_pipe_uploader import ZeroDiskFmp4StreamUploader
from app.core.pikpak.taxonomy import PikPakArchiveMoveError, PikPakNotFoundError
from app.core.pipeline.cleanup import PikPakDeleteCleanupStrategy, PikPakStructuredArchiveStrategy
from app.core.pipeline.engines.pikpak import engine as pikpak_engine_mod
from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher
from app.core.pipeline.interfaces import NotificationStrategy
from app.core.pipeline.models import PublishBatch, PublishContext, PublishResult
from app.db import volume_staging
from app.db.database import db_cursor
from app.db.task_repository import TaskQueueRepository
from app.models.task import StageAction
from app.services import private_stage_service
from app.volume_plan import gaps

from .delivery_journal import Trial
from .range_source import _MIME, _record_span
from .receipts import inventory_for
from .round_cleanup import Scope
from .rpc_faults import RpcInterceptor
from .target_verify import ExpectedFile, verify_batch, verify_stage_messages

logger = logging.getLogger(__name__)

_RANGE_RE = re.compile(r"^bytes=(\d*)-(\d*)$")


class NoopNotifier(NotificationStrategy):
    """Suppress batch/task summary posts during volume-receipt verification drills."""

    async def notify_batch(self, batch: PublishBatch, context: PublishContext, result: PublishResult) -> None:
        return None

    async def notify_task_summary(self, context: PublishContext, batch_results: list[PublishResult]) -> None:
        return None


@dataclass
class MultiFileRangeStats:
    """Per-file and aggregate loopback HTTP Range server accounting."""

    per_file: dict[str, dict[str, int]] = field(default_factory=dict)

    @property
    def total_served_bytes(self) -> int:
        return sum(v["bytes_served"] for v in self.per_file.values())

    @property
    def total_repeated_bytes(self) -> int:
        return sum(v["repeated_bytes"] for v in self.per_file.values())

    @property
    def total_requests(self) -> int:
        return sum(v["requests"] for v in self.per_file.values())

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "total_served_bytes": self.total_served_bytes,
            "total_repeated_bytes": self.total_repeated_bytes,
            "total_requests": self.total_requests,
            "per_file": {fid: dict(vals) for fid, vals in self.per_file.items()},
        }


@dataclass
class InjectedTelemetry:
    """Capture plan proofs before settlement and count actual uploader invocations."""

    plans: dict[str, Any] = field(default_factory=dict)
    proxy: dict[str, dict[str, int]] = field(default_factory=dict)
    attempts: int = 0
    failed_attempts: int = 0

    def proxy_total(self, key: str, files: dict[str, Path]) -> int | None:
        if self.proxy.keys() != files.keys():
            return None
        return sum(counters[key] for counters in self.proxy.values())


@contextmanager
def observe_injected_delivery(interceptor: RpcInterceptor):
    """Join media file IDs privately before the first SaveFilePart RPC."""
    telemetry = InjectedTelemetry()
    stream = ZeroDiskFmp4StreamUploader.stream_to_telegram
    run = VolumePublisher.run
    close = pikpak_engine_mod.Fmp4SplitChannel.aclose

    async def tracked_stream(uploader: Any, *args: Any, **kwargs: Any) -> Any:
        interceptor.media_parts.setdefault(int(uploader.file_id), [])
        telemetry.attempts += 1
        try:
            return await stream(uploader, *args, **kwargs)
        except BaseException:
            telemetry.failed_attempts += 1
            raise

    async def tracked_publish(publisher: Any, *args: Any, **kwargs: Any) -> Any:
        result = await run(publisher, *args, **kwargs)
        telemetry.plans[publisher.item.item_id] = publisher.plan
        return result

    async def tracked_close(channel: Any) -> None:
        proxy = channel.proxy
        await close(channel)
        if proxy is not None:
            counters = telemetry.proxy.setdefault(channel.item.item_id, {"served_B": 0, "unused_B": 0})
            counters["served_B"] += proxy.bytes_served
            counters["unused_B"] += proxy.wasted_bytes + proxy.unused_bytes

    with (
        patch.object(ZeroDiskFmp4StreamUploader, "stream_to_telegram", tracked_stream),
        patch.object(VolumePublisher, "run", tracked_publish),
        patch.object(pikpak_engine_mod.Fmp4SplitChannel, "aclose", tracked_close),
    ):
        yield telemetry


@asynccontextmanager
async def multi_file_range_server(files: dict[str, Path]):
    """Serve multiple local synthetic files on loopback HTTP 206 with exact repeat tracking."""
    blobs = {fid: path.read_bytes() for fid, path in files.items()}
    names = {fid: path.name for fid, path in files.items()}
    covered: dict[str, list[tuple[int, int]]] = {fid: [] for fid in files}
    stats = MultiFileRangeStats(
        per_file={fid: {"bytes_served": 0, "repeated_bytes": 0, "requests": 0} for fid in files}
    )

    async def handle(request: web.Request) -> web.StreamResponse:
        fid = request.match_info.get("fid", "")
        if fid not in blobs:
            return web.Response(status=404)
        data = blobs[fid]
        size = len(data)
        suffix = Path(names[fid]).suffix.lower()
        ctype = _MIME.get(suffix, "application/octet-stream")
        base_hdr = {"Accept-Ranges": "bytes", "Content-Type": ctype}
        if request.method == "HEAD":
            return web.Response(status=200, headers={**base_hdr, "Content-Length": str(size)})
        stats.per_file[fid]["requests"] += 1
        if "Range" not in request.headers:
            _record_span(covered[fid], stats.per_file[fid], 0, size)
            return web.Response(status=200, headers={**base_hdr, "Content-Length": str(size)}, body=data)
        try:
            start, end, _ = request.http_range.indices(size)
        except ValueError:
            start = end = 0
        if start >= end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{size}"})
        _record_span(covered[fid], stats.per_file[fid], start, end)
        return web.Response(
            status=206,
            headers={**base_hdr, "Content-Range": f"bytes {start}-{end - 1}/{size}"},
            body=data[start:end],
        )

    app = web.Application()
    app.router.add_route("HEAD", "/{fid}/{filename}", handle)
    app.router.add_route("GET", "/{fid}/{filename}", handle)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = int(runner.addresses[0][1])
    urls = {fid: f"http://127.0.0.1:{port}/{fid}/{names[fid]}" for fid in files}
    try:
        yield urls, stats
    finally:
        await runner.cleanup()


@dataclass
class AllFmp4Switches:
    """Explicit snapshot of all 7 fMP4 experimental switches."""

    split_fanout: int = 0
    sizing: str = "off"
    early_close: str = "off"
    continuous: bool = False
    reuse_input: bool = False
    prefix_repair: bool = False
    staging: bool = False
    stage_sender: str = ""
    stage_channel: str = ""

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "PIKPAK_FMP4_SPLIT_FANOUT": self.split_fanout,
            "PIKPAK_FMP4_SIZING": self.sizing,
            "PIKPAK_FMP4_EARLY_CLOSE": self.early_close,
            "PIKPAK_FMP4_CONTINUOUS": self.continuous,
            "PIKPAK_FMP4_REUSE_INPUT": self.reuse_input,
            "PIKPAK_FMP4_PREFIX_REPAIR": self.prefix_repair,
            "PIKPAK_FMP4_STAGING": self.staging,
            "PIKPAK_FMP4_STAGE_CHANNEL_CONFIGURED": bool(self.stage_channel),
        }


@contextmanager
def bind_batch_client_manager(
    account_id: int,
    client_getter: Callable[[], Any],
    *,
    is_premium: bool = False,
    limit_bytes: int | None = None,
):
    """Route PublishPipeline preflight & private_stage_service through the leased scenario client."""
    from app.core.client_manager import client_manager

    orig_get_account = client_manager.get_account
    orig_get_client = client_manager.get_client_for_task
    orig_premium = dict(private_stage_service._premium_until)
    private_stage_service._premium_until.clear()
    max_bytes = limit_bytes or (settings.PREMIUM_MAX_FILE_SIZE_BYTES if is_premium else settings.MAX_FILE_SIZE_BYTES)

    async def probe_premium(*, force: bool = False) -> bool:
        _ = force
        return is_premium

    stub_owner = NS(
        account_id=account_id,
        account_name="E2E Batch Sender",
        is_active=True,
        is_premium=is_premium,
        is_ready=lambda: True,
        is_flood_locked=lambda: False,
        probe_premium=probe_premium,
        effective_max_file_size_bytes=lambda: max_bytes,
        client=None,
    )

    def get_account(aid: int | None = None) -> Any:
        if aid == account_id or aid is None:
            stub_owner.client = client_getter()
            return stub_owner
        return orig_get_account(aid)

    async def get_client_for_task(aid: int | None = None, mode: str = "userbot") -> Any:
        if aid == account_id or aid is None:
            return client_getter()
        return await orig_get_client(aid, mode=mode)

    client_manager.get_account = get_account  # type: ignore[method-assign]
    client_manager.get_client_for_task = get_client_for_task  # type: ignore[method-assign]
    try:
        yield
    finally:
        client_manager.get_account = orig_get_account  # type: ignore[method-assign]
        client_manager.get_client_for_task = orig_get_client  # type: ignore[method-assign]
        private_stage_service._premium_until.clear()
        private_stage_service._premium_until.update(orig_premium)


@contextmanager
def bind_all_fmp4_settings(switches: AllFmp4Switches):
    """Temporarily bind all 7 fMP4 switches in-process and restore unconditionally on exit."""
    keys = (
        "PIKPAK_FMP4_SPLIT_FANOUT",
        "PIKPAK_FMP4_SIZING",
        "PIKPAK_FMP4_EARLY_CLOSE",
        "PIKPAK_FMP4_CONTINUOUS",
        "PIKPAK_FMP4_REUSE_INPUT",
        "PIKPAK_FMP4_PREFIX_REPAIR",
        "PIKPAK_FMP4_STAGING",
        "PIKPAK_FMP4_STAGE_SENDER",
        "PIKPAK_FMP4_STAGE_CHANNEL",
    )
    saved = {k: getattr(settings, k) for k in keys}
    try:
        settings.PIKPAK_FMP4_SPLIT_FANOUT = switches.split_fanout
        settings.PIKPAK_FMP4_SIZING = switches.sizing
        settings.PIKPAK_FMP4_EARLY_CLOSE = switches.early_close
        settings.PIKPAK_FMP4_CONTINUOUS = switches.continuous
        settings.PIKPAK_FMP4_REUSE_INPUT = switches.reuse_input
        settings.PIKPAK_FMP4_PREFIX_REPAIR = switches.prefix_repair
        settings.PIKPAK_FMP4_STAGING = switches.staging
        settings.PIKPAK_FMP4_STAGE_SENDER = switches.stage_sender if switches.staging else ""
        settings.PIKPAK_FMP4_STAGE_CHANNEL = switches.stage_channel if switches.staging else ""
        yield
    finally:
        for k, v in saved.items():
            setattr(settings, k, v)


class DisposablePikPakCloud:
    """In-memory disposable PikPak source state for archive/delete failure & retry drills."""

    def __init__(self, file_ids: list[str], *, parent_id: str = "folder_batch") -> None:
        self.parent_id = parent_id
        self.active: set[str] = set(file_ids)
        self.archived: dict[str, str] = {}
        self.deleted: set[str] = set()
        self.fail_archive_ids: set[str] = set()
        self.fail_delete_ids: set[str] = set()
        self.archive_calls: list[list[str]] = []
        self.delete_calls: list[list[str]] = []

    def make_archive_strategy(self) -> PikPakStructuredArchiveStrategy:
        async def resolve_folder(parent: str, name: str = "[已发布归档]") -> str:
            return f"arch:{parent}/{name}" if parent else "arch:root"

        async def archive_to_folder(file_ids: list[str], *, folder_id: str, **_kw: Any) -> dict[str, Any]:
            self.archive_calls.append(list(file_ids))
            failing = [fid for fid in file_ids if fid in self.fail_archive_ids]
            if failing:
                raise PikPakArchiveMoveError("simulated archive transient failure", unconfirmed=False)
            moved = 0
            for fid in file_ids:
                if fid in self.active:
                    self.active.remove(fid)
                    self.archived[fid] = folder_id
                    moved += 1
            return {"moved": moved}

        async def archive_flat(file_ids: list[str], **_kw: Any) -> dict[str, Any]:
            return await archive_to_folder(file_ids, folder_id="arch:root")

        async def list_raw(folder_id: str, **_kw: Any) -> tuple[list[dict[str, Any]], None]:
            if folder_id == self.parent_id:
                return [{"id": fid} for fid in sorted(self.active)], None
            return [], None

        async def delete_files(file_ids: list[str], **_kw: Any) -> None:
            self.delete_calls.append(list(file_ids))

        return PikPakStructuredArchiveStrategy(
            resolve_archive_folder=resolve_folder,
            archive_files_to_folder=archive_to_folder,
            archive_files=archive_flat,
            list_files_raw=list_raw,
            delete_files=delete_files,
        )

    def make_delete_strategy(self) -> PikPakDeleteCleanupStrategy:
        async def delete_files(file_ids: list[str], **_kw: Any) -> None:
            self.delete_calls.append(list(file_ids))
            failing = [fid for fid in file_ids if fid in self.fail_delete_ids]
            if failing:
                raise RuntimeError("simulated delete transient failure")
            for fid in file_ids:
                if fid not in self.active:
                    raise PikPakNotFoundError(f"missing {fid}")
                self.active.remove(fid)
                self.deleted.add(fid)

        async def list_raw(folder_id: str, **_kw: Any) -> tuple[list[dict[str, Any]], None]:
            if folder_id == self.parent_id:
                return [{"id": fid} for fid in sorted(self.active)], None
            return [], None

        return PikPakDeleteCleanupStrategy(delete_files=delete_files, list_files_raw=list_raw)

    def snapshot(self) -> dict[str, Any]:
        return {
            "active_files": sorted(self.active),
            "archived_files": sorted(self.archived),
            "deleted_files": sorted(self.deleted),
            "archive_calls": len(self.archive_calls),
            "delete_calls": len(self.delete_calls),
        }


def list_stage_records(task_id: str) -> list[dict[str, Any]]:
    """Read-only stage summary rows for a task directly from the volume_staging ledger."""
    return [
        {
            "record_id": row["seal"],
            "source": int(row.get("source") or 0),
            "volume": row["stage"]["volume"],
            "phase": row["phase"],
            "pending_cleanup": volume_staging.pending(row),
            "refreshes": int(row.get("refreshed") or 0),
        }
        for row in volume_staging.review_records(task_id)
    ]


def snapshot_task_state(task_id: str, *, cloud: DisposablePikPakCloud | None = None) -> dict[str, Any]:
    """Capture a sanitized, deterministic snapshot of task DB state, mappings, gaps, cleanup, and staging."""
    task = TaskQueueRepository.get_by_id(task_id) or {}
    params = task.get("params") or {}
    plans = params.get("volume_plans") or {}
    vol_hist = params.get("volume_history") or {}
    all_gaps = [g for plan in plans.values() for g in gaps(plan)]
    with db_cursor() as cur:
        pub_fids = sorted(
            str(r[0]) for r in cur.execute("SELECT remote_file_id FROM publish_history WHERE task_id=?", (task_id,))
        )
    stage_records = list_stage_records(task_id)
    held_stage = [r for r in stage_records if r.get("phase") == "held"]
    snap: dict[str, Any] = {
        "task_status": str(task.get("status") or "missing"),
        "settled_files": sorted(vol_hist.keys()),
        "publish_history_files": pub_fids,
        "open_plan_files": sorted(plans.keys()),
        "volume_gaps": [{"file_id": g["file_id"], "volume": g["volume"], "pending": g["pending"]} for g in all_gaps],
        "pending_cleanup_ids": sorted(params.get("pending_cleanup_ids") or []),
        "volume_mappings": {fid: sorted(entry.get("messages", {}).keys()) for fid, entry in sorted(vol_hist.items())},
        "open_plan_messages": {
            fid: sorted(v["key"] for v in plan.get("volumes", []) if v.get("message"))
            for fid, plan in sorted(plans.items())
        },
        "stage_records_total": len(stage_records),
        "stage_held_count": len(held_stage),
    }
    if cloud is not None:
        snap["cloud"] = cloud.snapshot()
    return snap


async def collect_messages_after(read_client: Any, peer_id: int, watermark: int) -> list[Any]:
    """Read back all channel messages strictly above ``watermark`` in ascending ID order."""
    entity = await read_client.get_input_entity(peer_id)
    raw = await read_client.get_messages(entity, limit=200)
    msgs = [m for m in (raw or []) if getattr(m, "id", 0) > watermark]
    return sorted(msgs, key=lambda m: int(m.id))


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_remote_file_rows(files: dict[str, Path], *, parent_id: str = "folder_batch") -> list[dict[str, Any]]:
    return [
        {
            "file_id": fid,
            "name": path.name,
            "is_dir": False,
            "size_bytes": path.stat().st_size,
            "parent_id": parent_id,
        }
        for fid, path in files.items()
    ]


def build_stub_scheduler() -> Any:
    return NS(
        is_running=False,
        is_task_running=lambda _tid: False,
        clear_pikpak_cooldown=lambda: None,
        notify_new_task=lambda: None,
        update_download_threads=lambda _tid, _n: None,
        is_waiting_for_slot_contention=lambda _tid: False,
    )


def seed_account_row(db_path: Path, *, account_id: int = 1, sender_id: int = 72) -> None:
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO tg_accounts
            (id, account_name, phone, session_file, api_id, api_hash, is_active, is_default,
             status, max_concurrency, user_id, created_at, updated_at)
            VALUES (?, 'E2E Batch Sender', '+10000000000', 'userbot_session.session', 1, 'redacted',
                    1, 1, 'ready', 2, ?, 0.0, 0.0)
            """,
            (account_id, sender_id),
        )


async def audit_and_confirm_batch_trial(
    *,
    task_id: str,
    target_peer_id: int,
    stage_peer_id: int,
    account_id: int,
    sender_id: int,
    read_client: Any,
    target_wm: int,
    stage_wm: int,
    expected_files: dict[str, ExpectedFile],
    edits: set[int] = frozenset(),  # type: ignore[assignment]
    repaired: set[int] = frozenset(),  # type: ignore[assignment]
    trial: Trial | None = None,
    stage_reclaimed: bool = False,
    reclaimed_stage_ids: set[int] | None = None,
) -> tuple[bool, list[dict[str, Any]], dict[str, Any], list[Any], list[Any]]:
    """Run independent `verify_batch` + `verify_stage_messages` and bind cleanup approval to `Trial`."""
    inv = inventory_for(Path(settings.DB_PATH), task_id)
    target_msgs = await collect_messages_after(read_client, target_peer_id, target_wm)
    stage_msgs = await collect_messages_after(read_client, stage_peer_id, stage_wm)
    scope = Scope(
        trial.scope.run if trial else "offline",
        task_id,
        account_id,
        sender_id,
        str(target_peer_id),
        str(stage_peer_id),
    )
    audits = verify_batch(
        target_msgs, inv, scope, expected_files, watermark=target_wm, edits=set(edits), repaired=set(repaired)
    )
    stage_audit = verify_stage_messages(
        stage_msgs,
        inv,
        scope,
        watermark=stage_wm,
        expected_keys={r.volume for r in inv.rows if r.kind == "stage"},
    )
    if trial is not None:
        t_rows = [r for r in inv.rows if r.kind in ("message", "card") and r.peer == str(target_peer_id)]
        t_by_id = {int(m.id): m for m in target_msgs}
        s_rows = [r for r in inv.rows if r.kind == "stage" and r.peer == str(stage_peer_id)]
        s_by_id = {int(m.id): m for m in stage_msgs}
        trial.confirm(
            t_rows,
            [t_by_id[r.mid] for r in t_rows if r.mid in t_by_id],
            stage_rows=s_rows or None,
            stage_msgs=[s_by_id[r.mid] for r in s_rows if r.mid in s_by_id] or None,
            stage_reclaimed=stage_reclaimed,
            reclaimed_stage_ids=reclaimed_stage_ids,
        )
    return True, audits, stage_audit, target_msgs, stage_msgs


def make_engine(
    urls: dict[str, str],
    files: dict[str, Path],
    *,
    shas: dict[str, str],
) -> pikpak_engine_mod.PikPakStreamTransportEngine:
    """Create a real `PikPakStreamTransportEngine` wired to loopback Range URLs and synthetic metadata."""

    async def link_provider(fids: list[str]) -> list[str]:
        return [urls[fid] for fid in fids]

    async def source_metadata(fid: str) -> dict[str, Any]:
        size = files[fid].stat().st_size
        sha = shas[fid]
        return {
            "id": fid,
            "size": size,
            "hash": sha[:16],
            "md5_checksum": sha[:32],
            "created_time": "2026-12-25T00:00:00Z",
            "trashed": False,
        }

    engine = pikpak_engine_mod.PikPakStreamTransportEngine(
        link_provider=link_provider,
        source_metadata=source_metadata,
    )
    engine._fetch_engine_thumb = _noop_thumb  # type: ignore[method-assign]
    return engine


async def _noop_thumb(*_args: Any, **_kwargs: Any) -> None:
    return None


def make_context(
    *,
    task_id: str,
    target_peer_id: int,
    account_id: int,
    client: Any,
    threshold_bytes: int,
    auto_cleanup_mode: str = "archive",
    breathing: Any = None,
    is_cancelled: Callable[[], bool] | None = None,
    is_paused: Callable[[], bool] | None = None,
) -> PublishContext:
    from app.core.pipeline.models import BreathingPolicy

    fast = breathing or BreathingPolicy(
        min_floor_s=0.0, jitter_s=0.0, poll_s=0.02, enabled=False, retry_backoff_s=(0.02,)
    )
    return PublishContext(
        task_id=task_id,
        target_chat_id=target_peer_id,
        source_type="pikpak",
        account_id=account_id,
        userbot_client=client,
        video_split_threshold_bytes=threshold_bytes,
        split_strategy="fmp4_universal",
        oversize_policy="split",
        auto_cleanup_mode=auto_cleanup_mode,
        force_republish=True,
        delay_seconds=0.0,
        upload_concurrency=2,
        upload_in_flight_per_connection=1,
        breathing=fast,
        dir_tree={"folder_batch": "batch_dir"},
        is_folder_publish=False,
        is_cancelled=is_cancelled or (lambda: False),
        is_paused=is_paused or (lambda: False),
    )


async def reclaim_all_task_stages(
    task_id: str,
    *,
    cleanup_fn: Callable[[StageAction], Awaitable[dict[str, Any]]] | None = None,
) -> set[int]:
    """Reclaim every pending staging record for ``task_id`` through `private_stage_service.review_stage`.

    Returns the exact set of stage source message IDs whose business retirement succeeded.
    """
    fn = cleanup_fn or private_stage_service.review_stage
    reclaimed_ids: set[int] = set()
    for rec in list_stage_records(task_id):
        if rec.get("pending_cleanup"):
            res = await fn(StageAction(record_id=rec["record_id"], cleanup=True))
            if res.get("status") != "success":
                raise RuntimeError(f"Stage reclaim did not succeed: {res}")
            if rec.get("source"):
                reclaimed_ids.add(int(rec["source"]))
    return reclaimed_ids
