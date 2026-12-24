"""Private staging (#103) isolated experiment runner: staging, refresh, in-place delivery & reclaim.

Runs identical verification logic in two strictly separated modes:
- offline (against dual-channel FakeMtprotoServer in unit tests), and
- authorized live runs (against dedicated test sessions, two distinct private
  channels, isolated scratch DB, and segregated target/stage RoundLedger tracking).

Never modifies production routes, never registers fault switches in ``app/``,
and never leaks credentials, tokens, hashes, file_references, or channel IDs
into public reports.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from types import SimpleNamespace as NS
from typing import Any

from fastapi import HTTPException
from telethon import errors
from telethon.tl import functions, types

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe_mod
from app.core.client_manager import client_manager
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pikpak.taxonomy import PikPakPublishRetryableError
from app.core.pipeline.engines.pikpak import engine as pikpak_engine_mod
from app.core.pipeline.engines.pikpak import fmp4 as fmp4_mod
from app.core.pipeline.engines.pikpak import volume_delivery as delivery_mod
from app.core.pipeline.engines.pikpak import volume_publish as vp_mod
from app.core.pipeline.interfaces import DEFAULT_TASK_STORE
from app.core.pipeline.models import BreathingPolicy, PublishContext, PublishItem
from app.core.pipeline.placeholder import load_static_poster
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.db import volume_receipts, volume_staging
from app.db.database import db_cursor
from app.db.task_repository import TaskDeletionBusyError, TaskQueueRepository
from app.models.task import StageAction, StageGapRequest
from app.services import private_stage_service
from app.services.task_lifecycle_service import TaskLifecycleService, _volume_retry_patch
from app.volume_plan import Record, card_binding, card_caption, reference, reference_digest

from .delivery_journal import Trial
from .evidence import read_private_input, replace_record
from .range_source import loopback_range_server
from .receipts import Receipt, inventory_for
from .round_budget import reserve_wire
from .round_cleanup import Scope
from .rpc_faults import FaultRule, RpcInterceptor
from .target_verify import (
    MediaIntegrity,
    TargetMessageAudit,
    download_original_document,
    verify_original_document_bytes,
    verify_stage_messages,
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
class StagingScenarioRecord:
    """Sanitized single-scenario report matching #85 and #103 deliverables."""

    scenario_id: str
    group: str
    mode: str
    evidence_tier: str
    switches: dict[str, Any]
    artificial_fault: bool
    fault_kind: str
    expiry_mode: str
    real_telegram_ops: list[str]
    simulated_steps: list[str]
    sample_sha256: str
    sample_size_bytes: int
    stream_runs: int
    additional_stream_runs: int
    source_bytes_served: int
    source_repeated_bytes: int
    upload_sent_bytes: int
    upload_confirmed_bytes: int
    avoided_reread_bytes_est: int
    avoided_reupload_bytes_est: int
    verification_download_bytes: int
    target_added_messages: int
    target_residual_messages: int
    target_duplicate_count: int
    target_audit: dict[str, Any]
    stage_hit: bool
    stage_added_messages: int
    stage_residual_messages: int
    stage_retention_seconds: float
    stage_refreshes_recorded: int
    stage_ref_changed_on_refresh: bool | None
    stage_reclaimed: bool
    stage_reclaim_attempts: int
    stage_audit_while_held: dict[str, Any]
    stage_audit_after_reclaim: dict[str, Any]
    card_in_place_edited: bool | None
    edit_refusal_appended: bool | None
    directory_links_verified: bool | None
    dependency_blocked_cleanup: bool | None
    task_delete_blocked: bool | None
    account_remove_blocked: bool | None
    cancel_preserved_target: bool | None
    elapsed_seconds: float
    wait_seconds: float
    rpc: dict[str, Any]
    unresolved_items: int
    manual_actions: list[str] = field(default_factory=list)
    media_integrity: list[dict[str, Any]] = field(default_factory=list)
    natural_expiry_observed: bool | None = None
    sample_insufficient: bool = False
    outcome: str = "pass"
    notes: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


class _PartCaptureBuffer:
    """In-memory assembly of exact emitted fMP4 bytes for SHA-256 verification."""

    def __init__(self) -> None:
        self.parts: dict[int, bytes] = {}
        self.total_bytes = 0

    def sink(self, idx: int, _total_flag: int, data: bytes) -> None:
        self.parts[int(idx)] = bytes(data)

    def sha256(self) -> str:
        raw = b"".join(self.parts[i] for i in sorted(self.parts))
        self.total_bytes = len(raw)
        return hashlib.sha256(raw).hexdigest()


@dataclass
class _StagingRunState:
    stream_runs: int = 0
    streamed_parts: list[str] = field(default_factory=list)
    captured_inputs: dict[int, tuple[str, int]] = field(default_factory=dict)
    outputs: dict[tuple[str, int, int], str] = field(default_factory=dict)
    volume_sizes: dict[str, int] = field(default_factory=dict)
    root_splits_triggered: set[str] = field(default_factory=set)
    child_gaps_triggered: set[str] = field(default_factory=set)
    paused: bool = False
    pause_triggered: bool = False
    cancelled: bool = False
    caught_control: str | None = None
    stage_created_mono: float | None = None
    stage_reclaimed_mono: float | None = None
    orig_ref_digest: str = ""
    refreshed_ref_digest: str = ""
    reconnected: bool = False
    resumed: bool = False
    complete: bool = False


@dataclass
class _Run1Summary:
    outcome: Any = None
    card_before_mid: int = 0
    v_wait: Record | None = None
    stage_op: Record | None = None
    stage_record_id: str = ""
    stage_hit: bool = False
    stage_audit_held: dict[str, Any] = field(default_factory=dict)
    dep_blocked: bool | None = None
    task_del_blocked: bool | None = None
    acc_rem_blocked: bool | None = None


@contextmanager
def _bind_staging_settings(*, staging_enabled: bool, sender_id: int, stage_peer_id: int, split_fanout: int = 0):
    saved = (
        settings.PIKPAK_FMP4_STAGING,
        settings.PIKPAK_FMP4_STAGE_SENDER,
        settings.PIKPAK_FMP4_STAGE_CHANNEL,
        settings.PIKPAK_FMP4_SPLIT_FANOUT,
        settings.PIKPAK_FMP4_PREFIX_REPAIR,
        settings.PIKPAK_FMP4_REUSE_INPUT,
    )
    try:
        settings.PIKPAK_FMP4_STAGING = staging_enabled
        settings.PIKPAK_FMP4_STAGE_SENDER = str(sender_id) if staging_enabled else ""
        settings.PIKPAK_FMP4_STAGE_CHANNEL = str(stage_peer_id) if staging_enabled else ""
        settings.PIKPAK_FMP4_SPLIT_FANOUT = split_fanout
        settings.PIKPAK_FMP4_PREFIX_REPAIR = False
        settings.PIKPAK_FMP4_REUSE_INPUT = False
        yield
    finally:
        (
            settings.PIKPAK_FMP4_STAGING,
            settings.PIKPAK_FMP4_STAGE_SENDER,
            settings.PIKPAK_FMP4_STAGE_CHANNEL,
            settings.PIKPAK_FMP4_SPLIT_FANOUT,
            settings.PIKPAK_FMP4_PREFIX_REPAIR,
            settings.PIKPAK_FMP4_REUSE_INPUT,
        ) = saved


@contextmanager
def _bind_staging_client_manager(account_id: int, client_getter: Callable[[], Any]):
    """Route private_stage_service & TaskLifecycleService through the leased scenario client."""
    orig_get_account = client_manager.get_account
    orig_get_client = client_manager.get_client_for_task
    orig_premium = dict(private_stage_service._premium_until)
    private_stage_service._premium_until.clear()
    stub_owner = NS(
        account_id=account_id,
        account_name="E2E Sender",
        is_active=True,
        is_ready=lambda: True,
        is_flood_locked=lambda: False,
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


def _check_staging_scratch(trial: Trial) -> None:
    tests = Path(__file__).resolve().parents[2]
    db = trial.db.resolve()
    if (
        not trial.scope.stage
        or Path(settings.DB_PATH).resolve() != db
        or not any(db.is_relative_to(tests / d) for d in ("tmp", ".tmp"))
    ):
        raise ValueError("Recovery requires the original isolated staging database")


async def recover_staging_trial(trial: Trial, reader: Any, sender: Any) -> None:
    """Resume approved cleanup in the original, quiescent test scratch with its dedicated clients."""
    _check_staging_scratch(trial)
    scope = trial.scope

    def proof(row: Receipt) -> dict[str, Any]:
        return dict(scope=asdict(scope), receipt=asdict(row), caption_hash=trial.approved_stage[row])

    async def retire_stage(row: Receipt, *, remote_absent: bool) -> bool:
        candidates = [
            rec
            for rec in await asyncio.to_thread(volume_staging.review_records, scope.task)
            if rec["source"] == row.mid and str(rec["stage"]["peer"]) == row.peer
        ]
        if len(candidates) != 1:
            raise RuntimeError("No unique stage source for retirement")
        record = candidates[0]
        op = record["stage"]
        if (
            (op["account"], op["sender"], str(op["target"]), op["media_id"], op["volume"])
            != (scope.account, scope.sender, scope.target, row.media, row.volume)
            or record.get("copies")
            or volume_staging.mapping_conflict(record)
            or not volume_staging.pending(record)
        ):
            raise RuntimeError("Stage owner or dependencies changed")
        reserve_wire("checkpoint")
        # If absent, request verification only. A reappearing copy must never be deleted here.
        action = StageAction(record_id=record["seal"], cleanup=True, message_id=row.mid if remote_absent else None)
        result = await private_stage_service.review_stage(action)
        if result.get("status") != "success":
            return False
        replace_record(trial.root / f"retired_{row.mid}.json", proof(row))
        return True

    async def confirm_retired(row: Receipt) -> bool:
        path = trial.root / f"retired_{row.mid}.json"
        return path.exists() and json.loads(read_private_input(path)) == proof(row)

    with _bind_staging_client_manager(scope.account, lambda: sender):
        await trial.recover(reader, retire_stage=retire_stage, confirm_retired=confirm_retired)


def _interceptor_kwargs(
    sender_cls: type[Any] | None,
    client_cls: type[Any] | None,
    hook_client_call: bool,
    target_peer_id: int,
    stage_peer_id: int,
    trial: Trial | None,
) -> dict[str, Any]:
    kw: dict[str, Any] = {
        "hook_client_call": hook_client_call,
        "target_peer_id": target_peer_id,
        "stage_peer_id": stage_peer_id,
    }
    if trial is not None:
        kw["on_peer_send"] = trial.received_peer
    if sender_cls is not None:
        kw["sender_cls"] = sender_cls
    if client_cls is not None:
        kw["client_cls"] = client_cls
    return kw


def _plan_for(task_id: str, file_id: str) -> Record:
    row = TaskQueueRepository.get_by_id(task_id)
    assert row is not None, f"Task {task_id} missing"
    plan = row["params"].get("volume_plans", {}).get(file_id)
    assert plan is not None, f"Volume plan missing for {task_id}/{file_id}"
    return plan


def _volume_by_key(plan: Record, key: str) -> Record:
    return next(v for v in plan["volumes"] if v["key"] == key)


def _corrupt_volume_ref(task_id: str, file_id: str, volume_key: str) -> str:
    """Replace stored file_reference with invalid bytes (same media_id/access_hash) to simulate expiry."""
    plan = _plan_for(task_id, file_id)
    vol = _volume_by_key(plan, volume_key)
    vol["media"]["ref"] = base64.b64encode(b"stale-expired-reference-bytes").decode()
    TaskQueueRepository.save_volume_plan(task_id, file_id, plan, plan["revision"])
    return reference_digest(vol["media"])


def _check_blocked_guards(task_id: str, account_id: int) -> tuple[bool, bool]:
    task_blocked = False
    try:
        TaskQueueRepository.delete(task_id)
    except TaskDeletionBusyError:
        task_blocked = True
    account_blocked = False
    with db_cursor() as cur:
        try:
            volume_staging.check_account_removal(cur, account_id)
        except volume_staging.StageAccountBusy:
            account_blocked = True
    return task_blocked, account_blocked


async def _expect_review_409(action: StageAction, label: str) -> bool:
    try:
        await private_stage_service.review_stage(action)
    except HTTPException as exc:
        if exc.status_code != 409:
            raise AssertionError(f"{label}: expected 409, got {exc.status_code}") from exc
        return True
    raise AssertionError(f"{label}: expected HTTP 409 conflict")


async def _check_cleanup_blocked(record_id: str) -> bool:
    try:
        await private_stage_service.review_stage(StageAction(record_id=record_id, cleanup=True))
    except HTTPException as exc:
        return exc.status_code == 409
    return False


async def _prepare_missing_only_repair(task_id: str) -> list[str]:
    TaskQueueRepository.update_status(task_id, "failed")
    row = TaskQueueRepository.get_by_id(task_id)
    assert row is not None
    patch = _volume_retry_patch(row, missing_only=True, status="failed")
    TaskQueueRepository.merge_params(task_id, patch)
    TaskQueueRepository.update_status(task_id, "running")
    return [k for keys in patch.get("volume_repair", {}).values() for k in keys]


def _make_stream_tracker(state: _StagingRunState, orig_stream: Any):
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
        state.captured_inputs[self_up.file_id] = (buf.sha256(), buf.total_bytes)
        return res

    return tracked_stream


def _make_fmp4_interceptor(
    state: _StagingRunState, orig_fmp4: Any, *, split_root_key: str | None, fail_child_keys: set[str]
):
    async def intercepted_fmp4_stream(*args: Any, **kwargs: Any) -> Any:
        spec: Fmp4PartPlan = args[2]
        part_name = spec.part_name
        is_child = "-" in Path(part_name).stem.split(".part")[-1]
        root_key = str(spec.part_index)
        if (
            split_root_key
            and not is_child
            and root_key == split_root_key
            and root_key not in state.root_splits_triggered
        ):
            state.root_splits_triggered.add(root_key)
            raise pipe_mod.PartOversizeError(spec.part_index, 1, 1, "injected_root_split_for_staging")
        if is_child:
            child_key = f"{root_key}.{int(Path(part_name).stem.split('-')[-1])}"
            if child_key in fail_child_keys and child_key not in state.child_gaps_triggered:
                state.child_gaps_triggered.add(child_key)
                raise PikPakPublishRetryableError("transient", f"injected_child_gap_{child_key}")
        state.streamed_parts.append(part_name)
        return await orig_fmp4(*args, **kwargs)

    return intercepted_fmp4_stream


@asynccontextmanager
async def _staging_hooks(
    state: _StagingRunState,
    *,
    split_root_key: str | None,
    fail_child_keys: set[str],
    pause_after_stage: bool = False,
):
    orig_stream = pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram
    orig_upload = delivery_mod.VolumeDelivery.upload
    orig_retain = delivery_mod.VolumeDelivery.retain
    orig_fmp4 = fmp4_mod.stream_fmp4_volume
    orig_vp = vp_mod.stream_fmp4_volume

    async def tracked_upload(
        self_deliv: Any, file_obj: Any, kwargs_rec: Record, name: str, transfer: Any = None
    ) -> Any:
        media = await orig_upload(self_deliv, file_obj, kwargs_rec, name, transfer)
        captured = state.captured_inputs.get(file_obj.id)
        volumes = [v for v in self_deliv.plan["volumes"] if v.get("assembly", {}).get("file_id") == file_obj.id]
        if len(volumes) == 1 and captured:
            v = volumes[0]
            state.outputs[(v["key"], v.get("generation", 0), media["id"])] = captured[0]
            state.volume_sizes[v["key"]] = captured[1]
        return media

    async def tracked_retain(self_deliv: Any, v: Record) -> None:
        had_stage = "stage" in v
        await orig_retain(self_deliv, v)
        if not had_stage and "stage" in v and state.stage_created_mono is None:
            state.stage_created_mono = time.monotonic()
        if pause_after_stage and not state.pause_triggered and "stage" in v:
            state.pause_triggered = True
            state.paused = True

    intercepted = _make_fmp4_interceptor(
        state, orig_fmp4, split_root_key=split_root_key, fail_child_keys=fail_child_keys
    )
    pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram = _make_stream_tracker(state, orig_stream)  # type: ignore[method-assign]
    delivery_mod.VolumeDelivery.upload = tracked_upload  # type: ignore[method-assign]
    delivery_mod.VolumeDelivery.retain = tracked_retain  # type: ignore[method-assign]
    fmp4_mod.stream_fmp4_volume = intercepted  # type: ignore[assignment]
    vp_mod.stream_fmp4_volume = intercepted  # type: ignore[assignment]
    try:
        yield
    finally:
        pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram = orig_stream  # type: ignore[method-assign]
        delivery_mod.VolumeDelivery.upload = orig_upload  # type: ignore[method-assign]
        delivery_mod.VolumeDelivery.retain = orig_retain  # type: ignore[method-assign]
        fmp4_mod.stream_fmp4_volume = orig_fmp4  # type: ignore[assignment]
        vp_mod.stream_fmp4_volume = orig_vp  # type: ignore[assignment]


async def _run_engine_once(
    engine: Any,
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    sample_size: int,
    target_peer_id: int,
    account_id: int,
    part_limit: int,
    client: Any,
    state: _StagingRunState,
) -> Any:
    row = TaskQueueRepository.get_by_id(task_id)
    assert row is not None
    p = row["params"]
    ctx = PublishContext(
        task_id=task_id,
        target_chat_id=target_peer_id,
        source_type="pikpak",
        account_id=account_id,
        breathing=_FAST_BREATHING,
        userbot_client=client,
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
    item = PublishItem(item_id=file_id, name=sample_name, size_bytes=sample_size, source_type="pikpak")
    return await engine._publish_fmp4_split_item(client, item, part_limit, ctx)


def _install_plan_override(sample_path: Path, forced_parts: int):
    orig_plan_volumes = fmp4_mod.Fmp4SplitChannel.plan_volumes

    def custom_plan(self_ch: Any, force_parts: int | None = None) -> list[Fmp4PartPlan]:
        del force_parts
        dur = self_ch.total_duration
        if forced_parts == 1:
            return [Fmp4PartPlan(1, 1, 0.0, dur, dur, f"{Path(sample_path.name).stem}.part001.mp4")]
        kfs = sorted(self_ch.keyframe_pts or [])
        cuts: list[float] = [0.0]
        for idx in range(1, forced_parts):
            target = dur * idx / forced_parts
            chosen = min(
                (k for k in kfs if cuts[-1] + 2.0 <= k <= dur - 2.0),
                key=lambda k: abs(k - target),
                default=round(target, 3),
            )
            cuts.append(chosen)
        cuts.append(dur)
        return [
            Fmp4PartPlan(
                i,
                forced_parts,
                cuts[i - 1],
                cuts[i],
                cuts[i] - cuts[i - 1],
                f"{Path(sample_path.name).stem}.part{i:03d}.mp4",
            )
            for i in range(1, forced_parts + 1)
        ]

    fmp4_mod.Fmp4SplitChannel.plan_volumes = custom_plan  # type: ignore[method-assign]
    return orig_plan_volumes


def _is_unfinished(outcome: Any) -> bool:
    return outcome is None or bool(
        outcome.waiting_volumes
        or outcome.unfinished_directories
        or outcome.assembly_volumes
        or outcome.pending_volumes
        or outcome.missing_volumes
        or outcome.unfinished_volumes
    )


async def _collect_after(client: Any, peer_id: int, watermark: int) -> list[Any]:
    msgs = await client.get_messages(peer_id, limit=50)
    return [m for m in (msgs or []) if getattr(m, "id", 0) > watermark]


async def _verify_media_outputs(
    read_client: Any,
    inv: Any,
    target_msgs: list[Any],
    plan_snapshot: Record | None,
    outputs: dict[tuple[str, int, int], str],
    target_peer_id: int,
    *,
    verify_keys: set[str],
    check_ffmpeg: bool,
) -> tuple[list[MediaIntegrity], int]:
    checks: list[MediaIntegrity] = []
    dl_bytes = 0
    by_id = {int(m.id): m for m in target_msgs}
    gens = {v["key"]: v.get("generation", 0) for v in plan_snapshot["volumes"]} if plan_snapshot else {}
    for row in inv.rows:
        if row.kind != "message" or row.peer != str(target_peer_id) or row.volume not in verify_keys:
            continue
        msg = by_id.get(row.mid)
        if msg is None or getattr(msg, "document", None) is None:
            continue
        expected_sha = outputs.get((row.volume, gens.get(row.volume, 0), row.media))
        raw = await download_original_document(read_client, msg)
        dl_bytes += len(raw)
        checks.append(
            verify_original_document_bytes(
                raw, volume=row.volume, expected_sha256=expected_sha, check_ffmpeg=check_ffmpeg
            )
        )
    return checks, dl_bytes


def _directory_links_ok(
    plan_snapshot: Record | None, target_msgs: list[Any], target_peer_id: int, root_key: str
) -> bool | None:
    if not plan_snapshot:
        return None
    root = next((v for v in plan_snapshot["volumes"] if v["key"] == root_key), None)
    if not root or not root.get("card"):
        return None
    card_mid = root["card"]["id"]
    card_msg = next((m for m in target_msgs if int(getattr(m, "id", 0)) == card_mid), None)
    if card_msg is None:
        return False
    children = [v for v in plan_snapshot["volumes"] if v["parent"] == root_key]
    if not children or not all(c.get("message") for c in children):
        return False
    raw_cid = str(target_peer_id)[4:] if str(target_peer_id).startswith("-100") else str(target_peer_id)
    text = getattr(card_msg, "message", "") or ""
    expected_links = [f"https://t.me/c/{raw_cid}/{c['message']['id']}" for c in children]
    return all(lnk in text for lnk in expected_links) and f"已补齐 {len(children)}/{len(children)}" in text


def _build_record(
    *,
    scenario_id: str,
    group: str,
    mode: str,
    evidence_tier: str,
    staging_enabled: bool,
    split_fanout: int,
    artificial_fault: bool,
    fault_kind: str,
    expiry_mode: str,
    real_telegram_ops: list[str],
    simulated_steps: list[str],
    sample_sha: str,
    sample_size: int,
    state: _StagingRunState,
    http_stats: dict[str, int],
    rpc_summary: Any,
    audit: TargetMessageAudit,
    target_added: int,
    target_residual: int,
    stage_hit: bool,
    stage_added: int,
    stage_residual: int,
    stage_refreshes: int,
    stage_reclaimed: bool,
    stage_reclaim_attempts: int,
    stage_audit_held: dict[str, Any],
    stage_audit_after: dict[str, Any],
    card_in_place: bool | None,
    edit_refusal_appended: bool | None,
    dir_links_ok: bool | None,
    dep_blocked: bool | None,
    task_del_blocked: bool | None,
    acc_rem_blocked: bool | None,
    cancel_preserved: bool | None,
    elapsed: float,
    wait_seconds: float,
    unresolved: int,
    manual_actions: list[str],
    media_checks: list[MediaIntegrity],
    dl_bytes: int,
    avoided_reread_est: int,
    avoided_reupload_est: int,
    natural_expiry_observed: bool | None,
    sample_insufficient: bool,
    notes: list[str],
    expected_base_streams: int = 2,
) -> StagingScenarioRecord:
    ref_changed: bool | None = None
    if state.orig_ref_digest and state.refreshed_ref_digest:
        ref_changed = state.orig_ref_digest != state.refreshed_ref_digest
    retention = 0.0
    if state.stage_created_mono is not None:
        retention = round(max(0.0, (state.stage_reclaimed_mono or time.monotonic()) - state.stage_created_mono), 3)
    ok = audit.ok and audit.duplicate_count == 0 and all(c.ok for c in media_checks)
    if stage_hit and not stage_reclaimed and unresolved == 0:
        ok = False
    return StagingScenarioRecord(
        scenario_id=scenario_id,
        group=group,
        mode=mode,
        evidence_tier=evidence_tier,
        switches={
            "PIKPAK_FMP4_STAGING": staging_enabled,
            "PIKPAK_FMP4_STAGE_SENDER_MATCHES": staging_enabled,
            "PIKPAK_FMP4_STAGE_CHANNEL_DISTINCT": True,
            "PIKPAK_FMP4_SPLIT_FANOUT": split_fanout,
            "PIKPAK_FMP4_PREFIX_REPAIR": False,
            "PIKPAK_FMP4_REUSE_INPUT": False,
        },
        artificial_fault=artificial_fault,
        fault_kind=fault_kind,
        expiry_mode=expiry_mode,
        real_telegram_ops=real_telegram_ops,
        simulated_steps=simulated_steps,
        sample_sha256=sample_sha,
        sample_size_bytes=sample_size,
        stream_runs=state.stream_runs,
        additional_stream_runs=max(0, state.stream_runs - expected_base_streams),
        source_bytes_served=int(http_stats.get("bytes_served", 0)),
        source_repeated_bytes=int(http_stats.get("repeated_bytes", 0)),
        upload_sent_bytes=int(rpc_summary.raw_part_sent_bytes + rpc_summary.thumb_part_sent_bytes),
        upload_confirmed_bytes=int(rpc_summary.raw_part_confirmed_bytes),
        avoided_reread_bytes_est=avoided_reread_est,
        avoided_reupload_bytes_est=avoided_reupload_est,
        verification_download_bytes=dl_bytes,
        target_added_messages=target_added,
        target_residual_messages=target_residual,
        target_duplicate_count=audit.duplicate_count,
        target_audit=audit.to_public_dict(),
        stage_hit=stage_hit,
        stage_added_messages=stage_added,
        stage_residual_messages=stage_residual,
        stage_retention_seconds=retention,
        stage_refreshes_recorded=stage_refreshes,
        stage_ref_changed_on_refresh=ref_changed,
        stage_reclaimed=stage_reclaimed,
        stage_reclaim_attempts=stage_reclaim_attempts,
        stage_audit_while_held=stage_audit_held,
        stage_audit_after_reclaim=stage_audit_after,
        card_in_place_edited=card_in_place,
        edit_refusal_appended=edit_refusal_appended,
        directory_links_verified=dir_links_ok,
        dependency_blocked_cleanup=dep_blocked,
        task_delete_blocked=task_del_blocked,
        account_remove_blocked=acc_rem_blocked,
        cancel_preserved_target=cancel_preserved,
        elapsed_seconds=round(elapsed, 3),
        wait_seconds=round(wait_seconds, 3),
        rpc=rpc_summary.to_public_dict(),
        unresolved_items=unresolved,
        manual_actions=manual_actions,
        media_integrity=[c.to_public_dict() for c in media_checks],
        natural_expiry_observed=natural_expiry_observed,
        sample_insufficient=sample_insufficient,
        outcome="pass" if ok else "fail",
        notes=notes,
    )


async def _settle_and_confirm(
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    target_peer_id: int,
    stage_peer_id: int,
    account_id: int,
    sender_id: int,
    read_client: Any,
    target_wm: int,
    stage_wm: int,
    plan_snapshot: Record | None,
    outputs: dict[tuple[str, int, int], str],
    verify_keys: set[str],
    check_ffmpeg: bool,
    edits: set[int],
    repaired: set[int],
    allowed_extra_target: set[int],
    stage_reclaimed: bool,
    trial: Trial | None,
) -> tuple[TargetMessageAudit, dict[str, Any], list[MediaIntegrity], int, list[Any], list[Any]]:
    if not TaskQueueRepository.commit_pikpak_item_published(task_id, clear_checkpoint_fid=file_id):
        raise RuntimeError("Missing task during settlement")
    TaskQueueRepository.update_status(task_id, "completed")
    inv = inventory_for(Path(settings.DB_PATH), task_id)
    target_msgs = await _collect_after(read_client, target_peer_id, target_wm)
    stage_msgs = await _collect_after(read_client, stage_peer_id, stage_wm)
    parents = {v["parent"] for v in plan_snapshot["volumes"]} if plan_snapshot else set()
    expected = {v["key"] for v in plan_snapshot["volumes"] if v["key"] not in parents} if plan_snapshot else set()
    audit = verify_target_messages(
        target_msgs,
        inv,
        task=task_id,
        peer=target_peer_id,
        sender=sender_id,
        name=sample_name,
        token=plan_snapshot["token"] if plan_snapshot else None,
        edits=edits,
        repaired=repaired,
        watermark=target_wm,
        expected_keys=expected,
        allowed_extra_ids=allowed_extra_target,
    )
    stage_scope = Scope(
        trial.scope.run if trial else "offline",
        task_id,
        account_id,
        sender_id,
        str(target_peer_id),
        str(stage_peer_id),
    )
    stage_audit_after = verify_stage_messages(
        stage_msgs,
        inv,
        stage_scope,
        watermark=stage_wm,
        expected_keys={r.volume for r in inv.rows if r.kind == "stage"},
    )
    media_checks, dl_bytes = await _verify_media_outputs(
        read_client,
        inv,
        target_msgs,
        plan_snapshot,
        outputs,
        target_peer_id,
        verify_keys=verify_keys,
        check_ffmpeg=check_ffmpeg,
    )
    if trial and audit.ok and all(c.ok for c in media_checks):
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
        )
    return audit, stage_audit_after, media_checks, dl_bytes, target_msgs, stage_msgs


async def _reclaim_stage_independently(
    record_id: str,
    ic: RpcInterceptor,
    *,
    inject_reclaim_faults: bool,
    stage_peer_id: int,
    manual_actions: list[str],
    simulated_steps: list[str],
) -> tuple[bool, int]:
    """Execute independent business stage reclamation, optionally exercising fail-before-send + lost-ack retry."""
    attempts = 0
    if inject_reclaim_faults:
        ic.rules.clear()
        ic.rules.append(
            FaultRule(
                "delete",
                "fail_before_send",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                label="reclaim_fail_before_send",
            )
        )
        attempts += 1
        manual_actions.append("review_stage_cleanup_failed_before_send")
        simulated_steps.append("fail_stage_delete_before_send")
        await _expect_review_409(StageAction(record_id=record_id, cleanup=True), "reclaim_fail_before_send")

        ic.rules.clear()
        ic.rules.append(
            FaultRule(
                "delete",
                "drop_response_after_server",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                label="reclaim_drop_delete_resp",
            )
        )
        attempts += 1
        manual_actions.append("review_stage_cleanup_lost_ack")
        simulated_steps.append("drop_stage_delete_response_after_server")
        await _expect_review_409(StageAction(record_id=record_id, cleanup=True), "reclaim_drop_delete_resp")

    ic.rules.clear()
    attempts += 1
    manual_actions.append("review_stage_cleanup")
    resp = await private_stage_service.review_stage(StageAction(record_id=record_id, cleanup=True))
    return resp.get("status") == "success", attempts


async def _audit_held_stage(
    read_client: Any,
    *,
    task_id: str,
    account_id: int,
    sender_id: int,
    target_peer_id: int,
    stage_peer_id: int,
    stage_wm: int,
    expected_key: str,
    trial: Trial | None,
) -> dict[str, Any]:
    inv_held = inventory_for(Path(settings.DB_PATH), task_id)
    stage_msgs_held = await _collect_after(read_client, stage_peer_id, stage_wm)
    scope_held = Scope(
        trial.scope.run if trial else "offline",
        task_id,
        account_id,
        sender_id,
        str(target_peer_id),
        str(stage_peer_id),
    )
    return verify_stage_messages(
        stage_msgs_held, inv_held, scope_held, watermark=stage_wm, expected_keys={expected_key}
    )


async def _reconcile_stage_send_lost(
    *,
    task_id: str,
    sender_id: int,
    stage_peer_id: int,
    stage_wm: int,
    stage_op: Record,
    stage_record_id: str,
    read_client: Any,
    ic: RpcInterceptor,
    manual_actions: list[str],
    real_ops: list[str],
    notes: list[str],
) -> None:
    st_row = volume_staging.read(stage_op)
    assert st_row["phase"] == "sending" and st_row["problem"] == "unknown"
    TaskQueueRepository.update_status(task_id, "failed")
    ic.rules.clear()
    await _expect_review_409(StageAction(record_id=stage_record_id, confirm_absent=True), "false_release_blocked")
    notes.append("false_release_blocked")
    stage_msgs_now = await _collect_after(read_client, stage_peer_id, stage_wm)
    assert len(stage_msgs_now) == 1
    volume_receipts.record_update(sender_id, stage_op["random_id"], int(stage_msgs_now[0].id))
    manual_actions.append("late_update_and_review_stage")
    rev = await private_stage_service.review_stage(StageAction(record_id=stage_record_id))
    assert rev["status"] == "success"
    st_row = volume_staging.read(stage_op)
    assert st_row["phase"] == "held" and st_row["source"] == int(stage_msgs_now[0].id)
    TaskQueueRepository.update_status(task_id, "running")
    real_ops.append("stage_lost_ack_reconciled")


async def _inspect_after_run1(
    *,
    task_id: str,
    file_id: str,
    split_root_key: str | None,
    sender_id: int,
    account_id: int,
    target_peer_id: int,
    stage_peer_id: int,
    stage_wm: int,
    inject_stage_send_lost: bool,
    read_client: Any,
    ic: RpcInterceptor,
    state: _StagingRunState,
    trial: Trial | None,
    manual_actions: list[str],
    real_ops: list[str],
    notes: list[str],
    outcome: Any,
) -> _Run1Summary:
    res = _Run1Summary(outcome=outcome)
    plan_mid = _plan_for(task_id, file_id)
    root1 = _volume_by_key(plan_mid, split_root_key or "1")
    if root1.get("card"):
        res.card_before_mid = int(root1["card"]["id"])
    res.v_wait = next((v for v in plan_mid["volumes"] if v.get("waiting") or v.get("stage")), None)
    if res.v_wait and res.v_wait.get("media"):
        state.orig_ref_digest = reference_digest(res.v_wait["media"])
    if not (res.v_wait and res.v_wait.get("stage")):
        return res
    res.stage_op = dict(res.v_wait["stage"])
    res.stage_record_id = volume_staging.read(res.stage_op)["seal"]
    res.stage_hit = True
    real_ops.append("stage_post_created")
    if inject_stage_send_lost:
        await _reconcile_stage_send_lost(
            task_id=task_id,
            sender_id=sender_id,
            stage_peer_id=stage_peer_id,
            stage_wm=stage_wm,
            stage_op=res.stage_op,
            stage_record_id=res.stage_record_id,
            read_client=read_client,
            ic=ic,
            manual_actions=manual_actions,
            real_ops=real_ops,
            notes=notes,
        )
    res.dep_blocked = await _check_cleanup_blocked(res.stage_record_id)
    res.task_del_blocked, res.acc_rem_blocked = _check_blocked_guards(task_id, account_id)
    res.stage_audit_held = await _audit_held_stage(
        read_client,
        task_id=task_id,
        account_id=account_id,
        sender_id=sender_id,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        stage_wm=stage_wm,
        expected_key=res.v_wait["key"],
        trial=trial,
    )
    return res


def _configure_run2_faults(
    ic: RpcInterceptor,
    *,
    target_peer_id: int,
    inject_target_expired_calls: tuple[int, ...],
    inject_target_send_lost: bool,
    sim_steps: list[str],
) -> None:
    ic.rules.clear()
    if inject_target_expired_calls:
        ic.rules.append(
            FaultRule(
                "send",
                "fail_before_send",
                only_peer_id=target_peer_id,
                caption_contains="1/2",
                match_calls=inject_target_expired_calls,
                error_factory=errors.FileReferenceExpiredError,
                label="inject_target_ref_expired",
            )
        )
    if inject_target_send_lost:
        ic.rules.extend(
            [
                FaultRule(
                    "send",
                    "drop_response_after_server",
                    only_peer_id=target_peer_id,
                    caption_contains="1/2",
                    match_calls=(1,),
                    label="drop_target_send_resp",
                ),
                FaultRule(
                    "readback",
                    "fail_before_send",
                    only_peer_id=target_peer_id,
                    match_calls=(1,),
                    label="defer_target_reconcile",
                ),
            ]
        )
        sim_steps.extend(["drop_target_send_response_after_server", "defer_target_reconcile"])


async def _handle_run3_repairs(
    engine: Any,
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    sample_size: int,
    target_peer_id: int,
    account_id: int,
    part_limit: int,
    active_client: Any,
    state: _StagingRunState,
    ic: RpcInterceptor,
    outcome: Any,
    run1: _Run1Summary,
    staging_enabled: bool,
    corrupt_staged_ref: bool,
    inject_target_expired_calls: tuple[int, ...],
    inject_target_send_lost: bool,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None,
    repaired_mids: set[int],
    manual_actions: list[str],
    real_ops: list[str],
    notes: list[str],
) -> tuple[Any, Any]:
    if not staging_enabled and (corrupt_staged_ref or inject_target_expired_calls) and _is_unfinished(outcome):
        leaf1 = _volume_by_key(_plan_for(task_id, file_id), "1.1")
        assert leaf1.get("gap") and not leaf1.get("media")
        ic.rules.clear()
        notes.append("staging_off_expired_ref_required_second_repair")
        repaired_keys2 = await _prepare_missing_only_repair(task_id)
        manual_actions.append("retry_missing_expired_1_1")
        notes.append(f"retry_missing_2={','.join(repaired_keys2)}")
        outcome = await _run_engine_once(
            engine,
            task_id=task_id,
            file_id=file_id,
            sample_name=sample_name,
            sample_size=sample_size,
            target_peer_id=target_peer_id,
            account_id=account_id,
            part_limit=part_limit,
            client=active_client,
            state=state,
        )
        if msg := _volume_by_key(_plan_for(task_id, file_id), "1.1").get("message"):
            repaired_mids.add(int(msg["id"]))
        real_ops.append("run3_reupload_expired_1_1")

    if len(inject_target_expired_calls) >= 2 and run1.stage_op is not None:
        assert _volume_by_key(_plan_for(task_id, file_id), "1.1").get("stage_rejected_ref")
        assert await _check_cleanup_blocked(run1.stage_record_id)
        TaskQueueRepository.update_status(task_id, "failed")
        row2 = TaskQueueRepository.get_by_id(task_id)
        assert row2 is not None
        ic.rules.clear()
        manual_actions.append("mark_stage_gap")
        await TaskLifecycleService.stage_gap(
            task_id, StageGapRequest(file_id=file_id, volume_key="1.1", expected_updated_at=float(row2["updated_at"]))
        )
        assert await _check_cleanup_blocked(run1.stage_record_id)
        notes.append("stage_gap_marked_dep_retained")
        await _prepare_missing_only_repair(task_id)
        manual_actions.append("retry_missing_replacement")
        outcome = await _run_engine_once(
            engine,
            task_id=task_id,
            file_id=file_id,
            sample_name=sample_name,
            sample_size=sample_size,
            target_peer_id=target_peer_id,
            account_id=account_id,
            part_limit=part_limit,
            client=active_client,
            state=state,
        )
        if msg := _volume_by_key(_plan_for(task_id, file_id), "1.1").get("message"):
            repaired_mids.add(int(msg["id"]))
        real_ops.append("run3_replacement_delivered")

    if inject_target_send_lost and _is_unfinished(outcome):
        assert "1.1" in outcome.pending_volumes
        assert run1.stage_record_id and await _check_cleanup_blocked(run1.stage_record_id)
        notes.append("target_pending_blocked_stage_reclaim")
        ic.rules.clear()
        if reconnect_client_fn is not None:
            active_client = await reconnect_client_fn()
            state.reconnected = True
            notes.append("reconnected_for_reconcile")
        outcome = await _run_engine_once(
            engine,
            task_id=task_id,
            file_id=file_id,
            sample_name=sample_name,
            sample_size=sample_size,
            target_peer_id=target_peer_id,
            account_id=account_id,
            part_limit=part_limit,
            client=active_client,
            state=state,
        )
        real_ops.append("run3_target_receipt_reconciled")
    return outcome, active_client


def _setup_scenario_metadata(
    *,
    split_root_key: str | None,
    fail_children: set[str],
    inject_stage_send_lost: bool,
    stage_peer_id: int,
    corrupt_staged_ref: bool,
    inject_target_expired_calls: tuple[int, ...],
    wait_seconds: float,
) -> tuple[list[FaultRule], str, list[str], list[str]]:
    sim_steps: list[str] = []
    notes: list[str] = []
    if split_root_key:
        notes.append("split_root")
        sim_steps.append(f"trigger_root_{split_root_key}_split")
    if fail_children:
        sim_steps.append(f"fail_children_{','.join(sorted(fail_children))}_once")
    run1_rules: list[FaultRule] = []
    if inject_stage_send_lost:
        run1_rules.extend(
            [
                FaultRule(
                    "send",
                    "drop_response_after_server",
                    only_peer_id=stage_peer_id,
                    match_calls=(1,),
                    label="drop_stage_send_resp",
                ),
                FaultRule(
                    "readback",
                    "return_empty_history",
                    only_peer_id=stage_peer_id,
                    match_calls=(2,),
                    label="hide_stage_candidates_once",
                ),
            ]
        )
        sim_steps.extend(["drop_stage_send_response_after_server", "hide_stage_candidates_once"])
    expiry_mode = "none"
    if corrupt_staged_ref:
        expiry_mode = "stale_db_ref"
        sim_steps.append("corrupt_cached_media_ref_in_db")
    elif len(inject_target_expired_calls) >= 2:
        expiry_mode = "unrefreshable_rejection"
        sim_steps.append("inject_double_media_ref_expired_on_target")
    elif inject_target_expired_calls:
        expiry_mode = "injected_target_rejection"
        sim_steps.append("inject_single_media_ref_expired_on_target")
    elif wait_seconds > 0:
        expiry_mode = "real_wait"
    return run1_rules, expiry_mode, sim_steps, notes


def _create_scenario_task(
    scenario_id: str, sample_path: Path, sample_size: int, target_peer_id: int, account_id: int, trial: Trial | None
) -> tuple[str, str]:
    task_id = trial.scope.task if trial else f"stage_{scenario_id}_{secrets.token_hex(4)}"
    file_id = f"fid_{secrets.token_hex(4)}"
    TaskQueueRepository.create(
        task_id,
        "pikpak_publish",
        {
            "remote_files": [{"file_id": file_id, "name": sample_path.name, "size_bytes": sample_size}],
            "target_channel": str(target_peer_id),
        },
        status="running",
        account_id=account_id,
    )
    return task_id, file_id


async def _transition_before_run2(
    *,
    task_id: str,
    file_id: str,
    run1: _Run1Summary,
    wait_seconds: float,
    corrupt_staged_ref: bool,
    pause_after_stage: bool,
    disable_staging_on_resume: bool,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None,
    active_client: Any,
    state: _StagingRunState,
    manual_actions: list[str],
    real_ops: list[str],
    notes: list[str],
) -> Any:
    if wait_seconds > 0:
        await asyncio.sleep(wait_seconds)
        real_ops.append(f"real_wait_{int(wait_seconds)}s")
    if corrupt_staged_ref and run1.v_wait:
        state.orig_ref_digest = _corrupt_volume_ref(task_id, file_id, run1.v_wait["key"])
    if pause_after_stage:
        state.paused = False
        manual_actions.append("pause_and_resume")
    if reconnect_client_fn is not None:
        active_client = await reconnect_client_fn()
        state.reconnected = True
        notes.append("reconnected")
        real_ops.append("sender_reconnected")
    if disable_staging_on_resume:
        settings.PIKPAK_FMP4_STAGING = False
        notes.append("new_staging_disabled_on_resume")
        manual_actions.append("disable_new_staging")
    return active_client


async def _finalize_staging_run(
    *,
    task_id: str,
    file_id: str,
    sample_name: str,
    split_root_key: str | None,
    target_peer_id: int,
    stage_peer_id: int,
    account_id: int,
    sender_id: int,
    read_client: Any,
    target_wm: int,
    stage_wm: int,
    run1: _Run1Summary,
    state: _StagingRunState,
    ic: RpcInterceptor,
    wait_seconds: float,
    inject_reclaim_faults: bool,
    verify_download_keys: set[str] | None,
    check_ffmpeg: bool,
    repaired_mids: set[int],
    manual_actions: list[str],
    real_ops: list[str],
    sim_steps: list[str],
    trial: Trial | None,
) -> dict[str, Any]:
    plan_before_settle = copy.deepcopy(_plan_for(task_id, file_id))
    if run1.v_wait and (v_done := _volume_by_key(plan_before_settle, run1.v_wait["key"])).get("media"):
        state.refreshed_ref_digest = reference_digest(v_done["media"])
    stage_refreshes, stage_reclaimed, stage_reclaim_attempts = 0, False, 0
    natural_expiry: bool | None = None
    if run1.stage_op is not None:
        st_final = volume_staging.read(run1.stage_op)
        stage_refreshes = int(st_final["refreshed"])
        if wait_seconds > 0:
            natural_expiry = stage_refreshes > 0
        if volume_staging.pending(st_final):
            stage_reclaimed, stage_reclaim_attempts = await _reclaim_stage_independently(
                run1.stage_record_id,
                ic,
                inject_reclaim_faults=inject_reclaim_faults,
                stage_peer_id=stage_peer_id,
                manual_actions=manual_actions,
                simulated_steps=sim_steps,
            )
            if stage_reclaimed:
                state.stage_reclaimed_mono = time.monotonic()
                real_ops.append("stage_independently_reclaimed")
    ic.rules.clear()
    card_after_mid = int((_volume_by_key(plan_before_settle, split_root_key or "1").get("card") or {}).get("id", 0))
    edits = {card_after_mid} if run1.card_before_mid and card_after_mid == run1.card_before_mid else set()
    audit, stage_audit_after, media_checks, dl_bytes, target_msgs, stage_msgs = await _settle_and_confirm(
        task_id=task_id,
        file_id=file_id,
        sample_name=sample_name,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=target_wm,
        stage_wm=stage_wm,
        plan_snapshot=plan_before_settle,
        outputs=state.outputs,
        verify_keys=verify_download_keys
        if verify_download_keys is not None
        else ({"1.1"} if run1.stage_hit else set()),
        check_ffmpeg=check_ffmpeg,
        edits=edits,
        repaired=repaired_mids,
        allowed_extra_target=set(),
        stage_reclaimed=stage_reclaimed,
        trial=trial,
    )
    return {
        "plan": plan_before_settle,
        "card_after_mid": card_after_mid,
        "stage_refreshes": stage_refreshes,
        "stage_reclaimed": stage_reclaimed,
        "stage_reclaim_attempts": stage_reclaim_attempts,
        "natural_expiry": natural_expiry,
        "audit": audit,
        "stage_audit_after": stage_audit_after,
        "media_checks": media_checks,
        "dl_bytes": dl_bytes,
        "target_msgs": target_msgs,
        "stage_msgs": stage_msgs,
    }


async def run_staging_scenario(
    *,
    scenario_id: str,
    group: str,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    sample_path: Path,
    staging_enabled: bool,
    evidence_tier: str = "simulated",
    fault_kind: str = "none",
    forced_parts: int = 1,
    split_root_key: str | None = "1",
    fail_child_keys: set[str] | None = None,
    corrupt_staged_ref: bool = False,
    inject_target_expired_calls: tuple[int, ...] = (),
    inject_stage_send_lost: bool = False,
    inject_target_send_lost: bool = False,
    pause_after_stage: bool = False,
    disable_staging_on_resume: bool = False,
    use_retry_missing: bool = False,
    inject_reclaim_faults: bool = False,
    wait_seconds: float = 0.0,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None = None,
    verify_download_keys: set[str] | None = None,
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = True,
    account_id: int = 1,
    reader_client: Any = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
) -> tuple[StagingScenarioRecord, str]:
    """Run core dual-channel private staging scenarios (C1-C4, C6-C8a, C11)."""
    state, t0, active_client = _StagingRunState(), time.monotonic(), client
    read_client, sender_id = reader_client or client, int((await active_client.get_me()).id)
    sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
    sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
    task_id, file_id = _create_scenario_task(scenario_id, sample_path, sample_size, target_peer_id, account_id, trial)
    fail_children = set(fail_child_keys or set())
    run1_rules, expiry_mode, sim_steps, notes = _setup_scenario_metadata(
        split_root_key=split_root_key,
        fail_children=fail_children,
        inject_stage_send_lost=inject_stage_send_lost,
        stage_peer_id=stage_peer_id,
        corrupt_staged_ref=corrupt_staged_ref,
        inject_target_expired_calls=inject_target_expired_calls,
        wait_seconds=wait_seconds,
    )
    real_ops, manual_actions, repaired_mids = [], [], set()
    orig_plan_volumes = _install_plan_override(sample_path, forced_parts)
    try:
        with (
            _bind_staging_settings(staging_enabled=staging_enabled, sender_id=sender_id, stage_peer_id=stage_peer_id),
            _bind_staging_client_manager(account_id, lambda: active_client),
        ):
            async with (
                _staging_hooks(
                    state,
                    split_root_key=split_root_key,
                    fail_child_keys=fail_children,
                    pause_after_stage=pause_after_stage,
                ),
                loopback_range_server(sample_path) as (media_url, http_stats),
            ):
                engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                    link_provider=_static_link_provider(media_url), store=DEFAULT_TASK_STORE
                )
                part_limit = max(sample_size * 2, 32 * 1024 * 1024)
                ic = RpcInterceptor(
                    run1_rules,
                    **_interceptor_kwargs(
                        sender_cls, client_cls, hook_client_call, target_peer_id, stage_peer_id, trial
                    ),
                )
                with ic:
                    try:
                        outcome = await _run_engine_once(
                            engine,
                            task_id=task_id,
                            file_id=file_id,
                            sample_name=sample_path.name,
                            sample_size=sample_size,
                            target_peer_id=target_peer_id,
                            account_id=account_id,
                            part_limit=part_limit,
                            client=active_client,
                            state=state,
                        )
                    except (UploadPausedError, UploadCancelledError) as ctrl:
                        state.caught_control, outcome = type(ctrl).__name__, None
                        notes.append(f"control_signal={state.caught_control}")
                    real_ops.append("run1_stream_and_stage")

                    run1 = await _inspect_after_run1(
                        task_id=task_id,
                        file_id=file_id,
                        split_root_key=split_root_key,
                        sender_id=sender_id,
                        account_id=account_id,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        stage_wm=stage_wm,
                        inject_stage_send_lost=inject_stage_send_lost,
                        read_client=read_client,
                        ic=ic,
                        state=state,
                        trial=trial,
                        manual_actions=manual_actions,
                        real_ops=real_ops,
                        notes=notes,
                        outcome=outcome,
                    )
                    active_client = await _transition_before_run2(
                        task_id=task_id,
                        file_id=file_id,
                        run1=run1,
                        wait_seconds=wait_seconds,
                        corrupt_staged_ref=corrupt_staged_ref,
                        pause_after_stage=pause_after_stage,
                        disable_staging_on_resume=disable_staging_on_resume,
                        reconnect_client_fn=reconnect_client_fn,
                        active_client=active_client,
                        state=state,
                        manual_actions=manual_actions,
                        real_ops=real_ops,
                        notes=notes,
                    )
                    if _is_unfinished(outcome):
                        _configure_run2_faults(
                            ic,
                            target_peer_id=target_peer_id,
                            inject_target_expired_calls=inject_target_expired_calls,
                            inject_target_send_lost=inject_target_send_lost,
                            sim_steps=sim_steps,
                        )
                        if use_retry_missing:
                            repaired_keys = await _prepare_missing_only_repair(task_id)
                            manual_actions.append("retry_missing")
                            notes.append(f"retry_missing={','.join(repaired_keys)}")
                        state.resumed = True
                        notes.append("resumed")
                        outcome = await _run_engine_once(
                            engine,
                            task_id=task_id,
                            file_id=file_id,
                            sample_name=sample_path.name,
                            sample_size=sample_size,
                            target_peer_id=target_peer_id,
                            account_id=account_id,
                            part_limit=part_limit,
                            client=active_client,
                            state=state,
                        )
                        real_ops.append("run2_resume_and_deliver")
                        outcome, active_client = await _handle_run3_repairs(
                            engine,
                            task_id=task_id,
                            file_id=file_id,
                            sample_name=sample_path.name,
                            sample_size=sample_size,
                            target_peer_id=target_peer_id,
                            account_id=account_id,
                            part_limit=part_limit,
                            active_client=active_client,
                            state=state,
                            ic=ic,
                            outcome=outcome,
                            run1=run1,
                            staging_enabled=staging_enabled,
                            corrupt_staged_ref=corrupt_staged_ref,
                            inject_target_expired_calls=inject_target_expired_calls,
                            inject_target_send_lost=inject_target_send_lost,
                            reconnect_client_fn=reconnect_client_fn,
                            repaired_mids=repaired_mids,
                            manual_actions=manual_actions,
                            real_ops=real_ops,
                            notes=notes,
                        )

                    state.complete = not _is_unfinished(outcome)
                    fin = await _finalize_staging_run(
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        split_root_key=split_root_key,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        read_client=read_client,
                        target_wm=target_wm,
                        stage_wm=stage_wm,
                        run1=run1,
                        state=state,
                        ic=ic,
                        wait_seconds=wait_seconds,
                        inject_reclaim_faults=inject_reclaim_faults,
                        verify_download_keys=verify_download_keys,
                        check_ffmpeg=check_ffmpeg,
                        repaired_mids=repaired_mids,
                        manual_actions=manual_actions,
                        real_ops=real_ops,
                        sim_steps=sim_steps,
                        trial=trial,
                    )
                    rpc_summary = ic.summary()
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]

    saved_child_bytes = state.volume_sizes.get("1.1", 0)
    avoided = (
        saved_child_bytes
        if (
            run1.stage_hit
            and state.stream_runs == 2
            and expiry_mode in ("stale_db_ref", "injected_target_rejection", "real_wait")
        )
        else 0
    )
    has_artificial_fault = bool(
        split_root_key
        or fail_children
        or run1_rules
        or inject_target_expired_calls
        or inject_target_send_lost
        or corrupt_staged_ref
        or inject_reclaim_faults
        or pause_after_stage
    )
    rec = _build_record(
        scenario_id=scenario_id,
        group=group,
        mode="instrumented-control" if not has_artificial_fault else "fault-injection",
        evidence_tier=evidence_tier,
        staging_enabled=staging_enabled,
        split_fanout=0,
        artificial_fault=has_artificial_fault,
        fault_kind=fault_kind,
        expiry_mode=expiry_mode,
        real_telegram_ops=real_ops,
        simulated_steps=sim_steps,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        http_stats=http_stats,
        rpc_summary=rpc_summary,
        audit=fin["audit"],
        target_added=len(fin["target_msgs"]),
        target_residual=len(fin["target_msgs"]),
        stage_hit=run1.stage_hit,
        stage_added=int(run1.stage_audit_held.get("visible", 0))
        if run1.stage_audit_held
        else int(rpc_summary.stage_send_rpcs),
        stage_residual=len(fin["stage_msgs"]),
        stage_refreshes=fin["stage_refreshes"],
        stage_reclaimed=fin["stage_reclaimed"],
        stage_reclaim_attempts=fin["stage_reclaim_attempts"],
        stage_audit_held=run1.stage_audit_held,
        stage_audit_after=fin["stage_audit_after"],
        card_in_place=bool(run1.card_before_mid and fin["card_after_mid"] == run1.card_before_mid)
        if run1.card_before_mid
        else None,
        edit_refusal_appended=None,
        dir_links_ok=_directory_links_ok(fin["plan"], fin["target_msgs"], target_peer_id, split_root_key or "1"),
        dep_blocked=run1.dep_blocked,
        task_del_blocked=run1.task_del_blocked,
        acc_rem_blocked=run1.acc_rem_blocked,
        cancel_preserved=None,
        elapsed=time.monotonic() - t0,
        wait_seconds=wait_seconds,
        unresolved=len(await private_stage_service.inspect_stages(task_id)),
        manual_actions=manual_actions,
        media_checks=fin["media_checks"],
        dl_bytes=fin["dl_bytes"],
        avoided_reread_est=avoided,
        avoided_reupload_est=avoided,
        natural_expiry_observed=fin["natural_expiry"],
        sample_insufficient=bool(wait_seconds > 0 and fin["natural_expiry"] is False),
        notes=notes,
    )
    return rec, task_id


async def _attach_leaf_placeholder_card(
    client: Any, task_id: str, file_id: str, target_peer_id: int, leaf_key: str
) -> int:
    plan_mid = _plan_for(task_id, file_id)
    leaf = _volume_by_key(plan_mid, leaf_key)
    target_peer = await client.get_input_entity(target_peer_id)
    poster_bytes = load_static_poster()
    assert poster_bytes is not None
    up_file = await client.upload_file(poster_bytes, file_name="placeholder.jpg")
    up_photo = await client(functions.messages.UploadMediaRequest(target_peer, types.InputMediaUploadedPhoto(up_file)))
    poster_ref = reference(up_photo.photo)
    leaf_caption = card_caption(plan_mid, leaf, [])
    sent_card = await client(
        functions.messages.SendMediaRequest(
            target_peer,
            delivery_mod.input_media(poster_ref, True),
            leaf_caption,
            random_id=secrets.randbits(63) or 1,
        )
    )
    card_msg = next(u.message for u in sent_card.updates if getattr(u, "message", None))
    leaf_card_mid = int(card_msg.id)
    receipt = dict(
        id=leaf_card_mid,
        media_id=poster_ref["id"],
        link=delivery_mod.link(target_peer_id, leaf_card_mid),
        random_id=None,
        caption=leaf_caption,
    )
    receipt["binding"] = card_binding(plan_mid, leaf, receipt)
    leaf["card"] = receipt
    TaskQueueRepository.save_volume_plan(task_id, file_id, plan_mid, plan_mid["revision"])
    return leaf_card_mid


async def run_edit_refusal_staging_scenario(
    *,
    scenario_id: str = "C5_edit_refusal_append_same_document",
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    sample_path: Path,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = True,
    account_id: int = 1,
    reader_client: Any = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
) -> tuple[StagingScenarioRecord, str]:
    """C5: Staged video in-place edit explicitly refused -> verifies card unchanged -> appends same Document."""
    state, t0, read_client = _StagingRunState(), time.monotonic(), reader_client or client
    sender_id = int((await client.get_me()).id)
    sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
    sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
    task_id, file_id = _create_scenario_task(scenario_id, sample_path, sample_size, target_peer_id, account_id, trial)
    real_ops, manual_actions, notes = ["run1_stage_and_card"], [], ["split_root"]
    sim_steps = [
        "trigger_root_1_split",
        "fail_child_1_2_once",
        "attach_leaf_placeholder_card",
        "inject_edit_time_expired_on_1_1",
    ]
    orig_plan_volumes = _install_plan_override(sample_path, 1)
    try:
        with (
            _bind_staging_settings(staging_enabled=True, sender_id=sender_id, stage_peer_id=stage_peer_id),
            _bind_staging_client_manager(account_id, lambda: client),
        ):
            async with (
                _staging_hooks(state, split_root_key="1", fail_child_keys={"1.2"}),
                loopback_range_server(sample_path) as (media_url, http_stats),
            ):
                engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                    link_provider=_static_link_provider(media_url), store=DEFAULT_TASK_STORE
                )
                part_limit = max(sample_size * 2, 32 * 1024 * 1024)
                ic = RpcInterceptor(
                    [],
                    **_interceptor_kwargs(
                        sender_cls, client_cls, hook_client_call, target_peer_id, stage_peer_id, trial
                    ),
                )
                with ic:
                    await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    plan_mid = _plan_for(task_id, file_id)
                    dir_card_mid, leaf1 = (
                        int(_volume_by_key(plan_mid, "1")["card"]["id"]),
                        _volume_by_key(plan_mid, "1.1"),
                    )
                    stage_op = dict(leaf1["stage"])
                    stage_record_id, state.orig_ref_digest = (
                        volume_staging.read(stage_op)["seal"],
                        reference_digest(leaf1["media"]),
                    )
                    stage_audit_held = await _audit_held_stage(
                        read_client,
                        task_id=task_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        stage_wm=stage_wm,
                        expected_key="1.1",
                        trial=trial,
                    )
                    leaf_card_mid = await _attach_leaf_placeholder_card(client, task_id, file_id, target_peer_id, "1.1")
                    ic.rules.append(
                        FaultRule(
                            "edit",
                            "fail_before_send",
                            only_peer_id=target_peer_id,
                            caption_contains="1/2",
                            match_calls=(1,),
                            error_factory=errors.MessageEditTimeExpiredError,
                            label="refuse_edit_1_1_time_expired",
                        )
                    )
                    await _prepare_missing_only_repair(task_id)
                    manual_actions.append("retry_missing")
                    outcome = await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    real_ops.append("run2_edit_refused_and_appended_same_doc")
                    state.complete, plan_after = not _is_unfinished(outcome), copy.deepcopy(_plan_for(task_id, file_id))
                    leaf1_after = _volume_by_key(plan_after, "1.1")
                    state.refreshed_ref_digest = reference_digest(leaf1_after["media"])
                    appended_ok = bool(
                        leaf1_after.get("card", {}).get("id") == leaf_card_mid
                        and leaf1_after.get("message", {}).get("id", 0) > leaf_card_mid
                        and leaf1_after["message"]["media_id"] == stage_op["media_id"]
                        and state.stream_runs == 2
                    )
                    notes.append(f"edit_refusal_appended_same_doc={appended_ok}")
                    stage_reclaimed, reclaim_attempts = await _reclaim_stage_independently(
                        stage_record_id,
                        ic,
                        inject_reclaim_faults=False,
                        stage_peer_id=stage_peer_id,
                        manual_actions=manual_actions,
                        simulated_steps=sim_steps,
                    )
                    if stage_reclaimed:
                        state.stage_reclaimed_mono = time.monotonic()
                        real_ops.append("stage_independently_reclaimed")
                    ic.rules.clear()
                    (
                        audit,
                        stage_audit_after,
                        media_checks,
                        dl_bytes,
                        target_msgs,
                        stage_msgs,
                    ) = await _settle_and_confirm(
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        read_client=read_client,
                        target_wm=target_wm,
                        stage_wm=stage_wm,
                        plan_snapshot=plan_after,
                        outputs=state.outputs,
                        verify_keys={"1.1"},
                        check_ffmpeg=check_ffmpeg,
                        edits={dir_card_mid},
                        repaired=set(),
                        allowed_extra_target=set(),
                        stage_reclaimed=stage_reclaimed,
                        trial=trial,
                    )
                    rpc_summary = ic.summary()
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]

    dir_card_after = int((_volume_by_key(plan_after, "1").get("card") or {}).get("id", 0))
    rec = _build_record(
        scenario_id=scenario_id,
        group="edit_and_lifecycle",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        staging_enabled=True,
        split_fanout=0,
        artificial_fault=True,
        fault_kind="edit_refused_append_same_document",
        expiry_mode="none",
        real_telegram_ops=real_ops,
        simulated_steps=sim_steps,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        http_stats=http_stats,
        rpc_summary=rpc_summary,
        audit=audit,
        target_added=len(target_msgs),
        target_residual=len(target_msgs),
        stage_hit=True,
        stage_added=int(stage_audit_held.get("visible", 0)),
        stage_residual=len(stage_msgs),
        stage_refreshes=0,
        stage_reclaimed=stage_reclaimed,
        stage_reclaim_attempts=reclaim_attempts,
        stage_audit_held=stage_audit_held,
        stage_audit_after=stage_audit_after,
        card_in_place=dir_card_after == dir_card_mid,
        edit_refusal_appended=appended_ok,
        dir_links_ok=_directory_links_ok(plan_after, target_msgs, target_peer_id, "1"),
        dep_blocked=None,
        task_del_blocked=None,
        acc_rem_blocked=None,
        cancel_preserved=None,
        elapsed=time.monotonic() - t0,
        wait_seconds=0.0,
        unresolved=len(await private_stage_service.inspect_stages(task_id)),
        manual_actions=manual_actions,
        media_checks=media_checks,
        dl_bytes=dl_bytes,
        avoided_reread_est=0,
        avoided_reupload_est=0,
        natural_expiry_observed=None,
        sample_insufficient=False,
        notes=notes,
    )
    return rec, task_id


async def _cancel_and_verify_guards(
    task_id: str,
    root1_mid: int,
    stage_record_id: str,
    account_id: int,
    read_client: Any,
    target_peer_id: int,
    target_wm: int,
) -> tuple[bool, bool, bool, bool]:
    cancel_res = await TaskLifecycleService.cancel_task(task_id)
    assert cancel_res["status"] == "cancelled"
    target_after_cancel = await _collect_after(read_client, target_peer_id, target_wm)
    cancel_preserved = any(int(m.id) == root1_mid for m in target_after_cancel)
    dep_blocked = await _check_cleanup_blocked(stage_record_id)
    task_del_blocked, acc_rem_blocked = _check_blocked_guards(task_id, account_id)
    return cancel_preserved, dep_blocked, task_del_blocked, acc_rem_blocked


async def run_cancel_preservation_scenario(
    *,
    scenario_id: str = "C8b_cancel_preserves_target_and_recovers",
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    sample_path: Path,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = True,
    account_id: int = 1,
    reader_client: Any = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
) -> tuple[StagingScenarioRecord, str]:
    """C8b: Root 1 delivers to target, root 2 splits (2.1 staged, 2.2 gap), cancel does NOT withdraw root 1 or stage."""
    state, t0, read_client = _StagingRunState(), time.monotonic(), reader_client or client
    sender_id = int((await client.get_me()).id)
    sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
    sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
    task_id, file_id = _create_scenario_task(scenario_id, sample_path, sample_size, target_peer_id, account_id, trial)
    real_ops = ["run1_deliver_root1_and_stage_2_1"]
    sim_steps = ["trigger_root_2_split", "fail_child_2_2_once", "cancel_task_after_stage"]
    manual_actions = ["cancel_task", "retry_cancelled_task"]
    notes = ["split_root"]
    orig_plan_volumes = _install_plan_override(sample_path, 2)
    try:
        with (
            _bind_staging_settings(staging_enabled=True, sender_id=sender_id, stage_peer_id=stage_peer_id),
            _bind_staging_client_manager(account_id, lambda: client),
        ):
            async with (
                _staging_hooks(state, split_root_key="2", fail_child_keys={"2.2"}),
                loopback_range_server(sample_path) as (media_url, http_stats),
            ):

                async def link_provider(_ids: list[str]) -> list[str]:
                    return [media_url]

                engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                    link_provider=link_provider, store=DEFAULT_TASK_STORE
                )
                part_limit = max(sample_size * 2, 32 * 1024 * 1024)
                ic = RpcInterceptor(
                    [],
                    **_interceptor_kwargs(
                        sender_cls, client_cls, hook_client_call, target_peer_id, stage_peer_id, trial
                    ),
                )
                with ic:
                    await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    plan_mid = _plan_for(task_id, file_id)
                    root1_mid = int(_volume_by_key(plan_mid, "1")["message"]["id"])
                    dir_card_mid = int(_volume_by_key(plan_mid, "2")["card"]["id"])
                    leaf21 = _volume_by_key(plan_mid, "2.1")
                    stage_record_id = volume_staging.read(dict(leaf21["stage"]))["seal"]
                    state.orig_ref_digest = reference_digest(leaf21["media"])
                    cancel_preserved, dep_blocked, task_del_blocked, acc_rem_blocked = await _cancel_and_verify_guards(
                        task_id, root1_mid, stage_record_id, account_id, read_client, target_peer_id, target_wm
                    )
                    real_ops.append("task_cancelled_target_preserved")
                    stage_audit_held = await _audit_held_stage(
                        read_client,
                        task_id=task_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        stage_wm=stage_wm,
                        expected_key="2.1",
                        trial=trial,
                    )
                    await _prepare_missing_only_repair(task_id)
                    streams_before = state.stream_runs
                    outcome = await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    assert state.stream_runs == streams_before + 1
                    real_ops.append("post_cancel_recovery_completed")
                    state.complete = not _is_unfinished(outcome)
                    plan_after = copy.deepcopy(_plan_for(task_id, file_id))
                    state.refreshed_ref_digest = reference_digest(_volume_by_key(plan_after, "2.1")["media"])
                    stage_reclaimed, reclaim_attempts = await _reclaim_stage_independently(
                        stage_record_id,
                        ic,
                        inject_reclaim_faults=False,
                        stage_peer_id=stage_peer_id,
                        manual_actions=manual_actions,
                        simulated_steps=sim_steps,
                    )
                    if stage_reclaimed:
                        state.stage_reclaimed_mono = time.monotonic()
                        real_ops.append("stage_independently_reclaimed")
                    ic.rules.clear()
                    (
                        audit,
                        stage_audit_after,
                        media_checks,
                        dl_bytes,
                        target_msgs,
                        stage_msgs,
                    ) = await _settle_and_confirm(
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        read_client=read_client,
                        target_wm=target_wm,
                        stage_wm=stage_wm,
                        plan_snapshot=plan_after,
                        outputs=state.outputs,
                        verify_keys={"2.1"},
                        check_ffmpeg=check_ffmpeg,
                        edits={dir_card_mid},
                        repaired=set(),
                        allowed_extra_target=set(),
                        stage_reclaimed=stage_reclaimed,
                        trial=trial,
                    )
                    rpc_summary = ic.summary()
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]

    dir_card_after = int((_volume_by_key(plan_after, "2").get("card") or {}).get("id", 0))
    rec = _build_record(
        scenario_id=scenario_id,
        group="edit_and_lifecycle",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        staging_enabled=True,
        split_fanout=0,
        artificial_fault=True,
        fault_kind="cancel_preserves_target_and_stage",
        expiry_mode="none",
        real_telegram_ops=real_ops,
        simulated_steps=sim_steps,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        http_stats=http_stats,
        rpc_summary=rpc_summary,
        audit=audit,
        target_added=len(target_msgs),
        target_residual=len(target_msgs),
        stage_hit=True,
        stage_added=int(stage_audit_held.get("visible", 0)),
        stage_residual=len(stage_msgs),
        stage_refreshes=0,
        stage_reclaimed=stage_reclaimed,
        stage_reclaim_attempts=reclaim_attempts,
        stage_audit_held=stage_audit_held,
        stage_audit_after=stage_audit_after,
        card_in_place=dir_card_after == dir_card_mid,
        edit_refusal_appended=None,
        dir_links_ok=_directory_links_ok(plan_after, target_msgs, target_peer_id, "2"),
        dep_blocked=dep_blocked,
        task_del_blocked=task_del_blocked,
        acc_rem_blocked=acc_rem_blocked,
        cancel_preserved=cancel_preserved,
        elapsed=time.monotonic() - t0,
        wait_seconds=0.0,
        unresolved=len(await private_stage_service.inspect_stages(task_id)),
        manual_actions=manual_actions,
        media_checks=media_checks,
        dl_bytes=dl_bytes,
        avoided_reread_est=0,
        avoided_reupload_est=0,
        natural_expiry_observed=None,
        sample_insufficient=False,
        notes=notes,
        expected_base_streams=3,
    )
    return rec, task_id


def _seed_shared_plan_b(plan_a: Record, task_b: str, file_id: str) -> None:
    plan_b = copy.deepcopy(plan_a)
    plan_b["token"] = secrets.token_hex(6)
    plan_b["revision"] = 0
    _volume_by_key(plan_b, "1").pop("card", None)
    for k in ("1.1", "1.2"):
        leaf = _volume_by_key(plan_b, k)
        leaf.pop("stage", None)
        leaf.pop("request", None)
    TaskQueueRepository.save_volume_plan(task_b, file_id, plan_b, 0)


def _check_shared_target(messages: list[Any], a_ids: set[int], b_ids: set[int]) -> None:
    expected = a_ids | b_ids
    if a_ids & b_ids or len(messages) != len(expected) or {int(m.id) for m in messages} != expected:
        raise AssertionError("C9: shared target has missing, duplicate, overlapping or untracked messages")


async def _settle_and_audit_two_tasks(
    *,
    task_a: str,
    task_b: str,
    file_id: str,
    sample_name: str,
    target_peer_id: int,
    stage_peer_id: int,
    account_id: int,
    sender_id: int,
    read_client: Any,
    target_wm: int,
    stage_wm: int,
    plan_a_done: Record,
    plan_b_done: Record,
    card_a_mid: int,
    card_b_mid: int,
    stage_reclaimed: bool,
    trial_a: Trial | None,
    trial_b: Trial | None,
) -> tuple[TargetMessageAudit, dict[str, Any], list[Any], list[Any]]:
    for tid in (task_a, task_b):
        assert TaskQueueRepository.commit_pikpak_item_published(tid, clear_checkpoint_fid=file_id)
        TaskQueueRepository.update_status(tid, "completed")
    inv_a = inventory_for(Path(settings.DB_PATH), task_a)
    inv_b = inventory_for(Path(settings.DB_PATH), task_b)
    all_target = await _collect_after(read_client, target_peer_id, target_wm)
    stage_after = await _collect_after(read_client, stage_peer_id, stage_wm)
    a_ids = {r.mid for r in inv_a.rows if r.kind in ("message", "card")}
    b_ids = {r.mid for r in inv_b.rows if r.kind in ("message", "card")}
    _check_shared_target(all_target, a_ids, b_ids)
    audit_a = verify_target_messages(
        [m for m in all_target if int(m.id) in a_ids],
        inv_a,
        task=task_a,
        peer=target_peer_id,
        sender=sender_id,
        name=sample_name,
        token=plan_a_done["token"],
        edits={card_a_mid},
        watermark=target_wm,
        expected_keys={"1.1", "1.2"},
    )
    audit_b = verify_target_messages(
        [m for m in all_target if int(m.id) in b_ids],
        inv_b,
        task=task_b,
        peer=target_peer_id,
        sender=sender_id,
        name=sample_name,
        token=plan_b_done["token"],
        edits={card_b_mid},
        watermark=target_wm,
        expected_keys={"1.1", "1.2"},
    )
    assert audit_a.ok and audit_b.ok
    for trial_obj, inv_obj, ids_set, audit_obj in (
        (trial_a, inv_a, a_ids, audit_a),
        (trial_b, inv_b, b_ids, audit_b),
    ):
        if trial_obj and audit_obj.ok:
            trial_obj.watermark = target_wm
            trial_obj.confirm(
                [r for r in inv_obj.rows if r.kind in ("message", "card")],
                [m for m in all_target if int(m.id) in ids_set],
                stage_reclaimed=stage_reclaimed,
            )
    stage_scope = Scope(
        trial_a.scope.run if trial_a else "offline",
        task_a,
        account_id,
        sender_id,
        str(target_peer_id),
        str(stage_peer_id),
    )
    stage_audit_after = verify_stage_messages(stage_after, inv_a, stage_scope, watermark=stage_wm, expected_keys=set())
    return audit_a, stage_audit_after, all_target, stage_after


def _static_link_provider(media_url: str) -> Callable[[list[str]], Awaitable[list[str]]]:
    async def _provide(_ids: list[str]) -> list[str]:
        return [media_url]

    return _provide


async def _execute_multi_dep_runs(
    engine: Any,
    *,
    task_a: str,
    task_b: str,
    file_id: str,
    run_kw: dict[str, Any],
    read_client: Any,
    stage_peer_id: int,
    stage_wm: int,
    active_trial: list[Trial | None],
    trial_a: Trial | None,
    trial_b: Trial | None,
    real_ops: list[str],
    notes: list[str],
) -> dict[str, Any]:
    await _run_engine_once(engine, task_id=task_a, **run_kw)
    plan_a = _plan_for(task_a, file_id)
    card_a_mid = int(_volume_by_key(plan_a, "1")["card"]["id"])
    stage_op = dict(_volume_by_key(plan_a, "1.1")["stage"])
    stage_record_id = volume_staging.read(stage_op)["seal"]

    _seed_shared_plan_b(plan_a, task_b, file_id)
    active_trial[0] = trial_b
    await _run_engine_once(engine, task_id=task_b, **run_kw)
    plan_b_mid = _plan_for(task_b, file_id)
    card_b_mid = int(_volume_by_key(plan_b_mid, "1")["card"]["id"])
    assert _volume_by_key(plan_b_mid, "1.1")["stage"] == stage_op
    assert len(volume_staging.read(stage_op)["deps"]) == 2
    stage_msgs_shared = await _collect_after(read_client, stage_peer_id, stage_wm)
    assert len(stage_msgs_shared) == 1
    notes.append("shared_stage_single_message_two_deps")

    active_trial[0] = trial_a
    await _prepare_missing_only_repair(task_a)
    await _run_engine_once(engine, task_id=task_a, **run_kw)
    dep_blocked_after_a = await _check_cleanup_blocked(stage_record_id)
    assert dep_blocked_after_a
    notes.append("reclaim_blocked_until_second_dep_confirmed")
    real_ops.append("task_a_delivered_reclaim_still_blocked")
    plan_a_done = copy.deepcopy(_plan_for(task_a, file_id))

    active_trial[0] = trial_b
    await _prepare_missing_only_repair(task_b)
    await _run_engine_once(engine, task_id=task_b, **run_kw)
    plan_b_done = copy.deepcopy(_plan_for(task_b, file_id))
    real_ops.append("task_b_delivered_both_deps_confirmed")
    return {
        "card_a_mid": card_a_mid,
        "card_b_mid": card_b_mid,
        "stage_record_id": stage_record_id,
        "stage_msgs_shared": stage_msgs_shared,
        "dep_blocked_after_a": dep_blocked_after_a,
        "plan_a_done": plan_a_done,
        "plan_b_done": plan_b_done,
    }


async def run_multi_dependency_scenario(
    *,
    scenario_id: str = "C9_multi_dependency_blocks_reclaim",
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    sample_path: Path,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = False,
    account_id: int = 1,
    reader_client: Any = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial_a: Trial | None = None,
    trial_b: Trial | None = None,
) -> tuple[StagingScenarioRecord, str, str]:
    """C9: Two tasks pin the SAME verified staged source (1 stage msg, 2 deps); reclaim blocked until BOTH deliver."""
    del check_ffmpeg
    state, t0, read_client = _StagingRunState(), time.monotonic(), reader_client or client
    sender_id = int((await client.get_me()).id)
    sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
    sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
    task_a, file_id = _create_scenario_task(
        f"{scenario_id}_a", sample_path, sample_size, target_peer_id, account_id, trial_a
    )
    task_b = trial_b.scope.task if trial_b else f"stage_{scenario_id}_b_{secrets.token_hex(3)}"
    TaskQueueRepository.create(
        task_b,
        "pikpak_publish",
        {
            "remote_files": [{"file_id": file_id, "name": sample_path.name, "size_bytes": sample_size}],
            "target_channel": str(target_peer_id),
        },
        status="running",
        account_id=account_id,
    )
    real_ops, manual_actions, notes = ["task_a_stages_1_1", "task_b_shares_same_stage_source"], [], ["split_root"]
    sim_steps = ["trigger_root_1_split", "fail_child_1_2_once", "attach_second_task_dependency"]
    active_trial: list[Trial | None] = [trial_a]

    def on_peer_send(peer_id: int, mid: int) -> None:
        if active_trial[0] is not None:
            active_trial[0].received_peer(peer_id, mid)

    orig_plan_volumes = _install_plan_override(sample_path, 1)
    try:
        with (
            _bind_staging_settings(staging_enabled=True, sender_id=sender_id, stage_peer_id=stage_peer_id),
            _bind_staging_client_manager(account_id, lambda: client),
        ):
            async with (
                _staging_hooks(state, split_root_key="1", fail_child_keys={"1.2"}),
                loopback_range_server(sample_path) as (media_url, http_stats),
            ):
                engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                    link_provider=_static_link_provider(media_url), store=DEFAULT_TASK_STORE
                )
                part_limit = max(sample_size * 2, 32 * 1024 * 1024)
                ic_kw = _interceptor_kwargs(
                    sender_cls, client_cls, hook_client_call, target_peer_id, stage_peer_id, None
                )
                if trial_a or trial_b:
                    ic_kw["on_peer_send"] = on_peer_send
                ic = RpcInterceptor([], **ic_kw)
                with ic:
                    run_kw = dict(
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    md = await _execute_multi_dep_runs(
                        engine,
                        task_a=task_a,
                        task_b=task_b,
                        file_id=file_id,
                        run_kw=run_kw,
                        read_client=read_client,
                        stage_peer_id=stage_peer_id,
                        stage_wm=stage_wm,
                        active_trial=active_trial,
                        trial_a=trial_a,
                        trial_b=trial_b,
                        real_ops=real_ops,
                        notes=notes,
                    )
                    stage_reclaimed, reclaim_attempts = await _reclaim_stage_independently(
                        md["stage_record_id"],
                        ic,
                        inject_reclaim_faults=False,
                        stage_peer_id=stage_peer_id,
                        manual_actions=manual_actions,
                        simulated_steps=sim_steps,
                    )
                    if stage_reclaimed:
                        state.stage_reclaimed_mono = time.monotonic()
                        real_ops.append("shared_stage_reclaimed_once")
                    ic.rules.clear()
                    audit_a, stage_audit_after, all_target_msgs, stage_msgs_after = await _settle_and_audit_two_tasks(
                        task_a=task_a,
                        task_b=task_b,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        read_client=read_client,
                        target_wm=target_wm,
                        stage_wm=stage_wm,
                        plan_a_done=md["plan_a_done"],
                        plan_b_done=md["plan_b_done"],
                        card_a_mid=md["card_a_mid"],
                        card_b_mid=md["card_b_mid"],
                        stage_reclaimed=stage_reclaimed,
                        trial_a=trial_a,
                        trial_b=trial_b,
                    )
                    rpc_summary = ic.summary()
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]

    rec = _build_record(
        scenario_id=scenario_id,
        group="dependencies_and_reclaim",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        staging_enabled=True,
        split_fanout=0,
        artificial_fault=True,
        fault_kind="multi_dependency_shared_stage",
        expiry_mode="none",
        real_telegram_ops=real_ops,
        simulated_steps=sim_steps,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        http_stats=http_stats,
        rpc_summary=rpc_summary,
        audit=audit_a,
        target_added=len(all_target_msgs),
        target_residual=len(all_target_msgs),
        stage_hit=True,
        stage_added=len(md["stage_msgs_shared"]),
        stage_residual=len(stage_msgs_after),
        stage_refreshes=0,
        stage_reclaimed=stage_reclaimed,
        stage_reclaim_attempts=reclaim_attempts,
        stage_audit_held={"visible": len(md["stage_msgs_shared"]), "held": 1, "dependency": True},
        stage_audit_after=stage_audit_after,
        card_in_place=True,
        edit_refusal_appended=None,
        dir_links_ok=True,
        dep_blocked=md["dep_blocked_after_a"],
        task_del_blocked=None,
        acc_rem_blocked=None,
        cancel_preserved=None,
        elapsed=time.monotonic() - t0,
        wait_seconds=0.0,
        unresolved=len(await private_stage_service.inspect_stages()),
        manual_actions=manual_actions,
        media_checks=[],
        dl_bytes=0,
        avoided_reread_est=0,
        avoided_reupload_est=0,
        natural_expiry_observed=None,
        sample_insufficient=False,
        notes=notes,
        expected_base_streams=3,
    )
    return rec, task_a, task_b


def _transform_media_mismatch(_req: Any, res: Any) -> Any:
    cloned = copy.copy(res)
    new_msgs = []
    for m in res.messages:
        cm = copy.copy(m)
        media = getattr(cm, "media", None)
        if media is not None and getattr(media, "document", None) is not None:
            cm_media = copy.copy(media)
            doc = copy.copy(cm_media.document)
            doc.id = int(doc.id) + 999
            cm_media.document = doc
            cm.media = cm_media
        elif getattr(cm, "document", None) is not None:
            doc = copy.copy(cm.document)
            doc.id = int(doc.id) + 999
            cm.document = doc
        new_msgs.append(cm)
    cloned.messages = new_msgs
    return cloned


def _transform_noforwards(_req: Any, res: Any) -> Any:
    cloned = copy.copy(res)
    new_msgs = []
    for m in res.messages:
        cm = copy.copy(m)
        cm.noforwards = True
        new_msgs.append(cm)
    cloned.messages = new_msgs
    return cloned


async def _exercise_readback_anomalies(
    ic: RpcInterceptor, stage_peer_id: int, stage_op: Record, stage_record_id: str, notes: list[str]
) -> None:
    cases = (
        (
            FaultRule(
                "readback",
                "fail_before_send",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                error_factory=errors.ChannelPrivateError,
                label="sim_stage_permission_loss",
            ),
            "permission",
            "perm_loss_preserved_evidence",
        ),
        (
            FaultRule(
                "readback",
                "transform_response_after_server",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                response_transform=_transform_media_mismatch,
                label="sim_stage_media_mismatch",
            ),
            "identity",
            "media_mismatch_preserved_evidence",
        ),
        (
            FaultRule(
                "readback",
                "transform_response_after_server",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                response_transform=_transform_noforwards,
                label="sim_stage_noforwards",
            ),
            "identity",
            "noforwards_preserved_evidence",
        ),
    )
    for rule, expected_problem, marker in cases:
        ic.rules.clear()
        ic.rules.append(rule)
        await _expect_review_409(StageAction(record_id=stage_record_id), marker)
        assert volume_staging.read(stage_op)["problem"] == expected_problem
        notes.append(marker)
    ic.rules.clear()
    rev_ok = await private_stage_service.review_stage(StageAction(record_id=stage_record_id))
    assert rev_ok["status"] == "success" and volume_staging.read(stage_op)["problem"] == ""


async def run_source_anomaly_scenario(
    *,
    scenario_id: str = "C10_source_anomaly_evidence_preserved",
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    sample_path: Path,
    evidence_tier: str = "simulated",
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
    check_ffmpeg: bool = False,
    account_id: int = 1,
    reader_client: Any = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
) -> tuple[StagingScenarioRecord, str]:
    """C10: Simulated permission loss, media mismatch & noforwards preserve evidence without deleting or re-uploading."""
    state, t0, read_client = _StagingRunState(), time.monotonic(), reader_client or client
    sender_id = int((await client.get_me()).id)
    sample_bytes = await asyncio.to_thread(sample_path.read_bytes)
    sample_size, sample_sha = len(sample_bytes), hashlib.sha256(sample_bytes).hexdigest()
    task_id, file_id = _create_scenario_task(scenario_id, sample_path, sample_size, target_peer_id, account_id, trial)
    real_ops = ["run1_stage_1_1"]
    sim_steps = [
        "trigger_root_1_split",
        "fail_child_1_2_once",
        "simulate_stage_permission_loss",
        "simulate_stage_media_mismatch",
        "simulate_stage_noforwards_flag",
    ]
    manual_actions = ["review_stage_perm_fault", "review_stage_media_mismatch", "review_stage_noforwards"]
    notes = ["split_root"]
    orig_plan_volumes = _install_plan_override(sample_path, 1)
    try:
        with (
            _bind_staging_settings(staging_enabled=True, sender_id=sender_id, stage_peer_id=stage_peer_id),
            _bind_staging_client_manager(account_id, lambda: client),
        ):
            async with (
                _staging_hooks(state, split_root_key="1", fail_child_keys={"1.2"}),
                loopback_range_server(sample_path) as (media_url, http_stats),
            ):

                async def link_provider(_ids: list[str]) -> list[str]:
                    return [media_url]

                engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                    link_provider=link_provider, store=DEFAULT_TASK_STORE
                )
                part_limit = max(sample_size * 2, 32 * 1024 * 1024)
                ic = RpcInterceptor(
                    [],
                    **_interceptor_kwargs(
                        sender_cls, client_cls, hook_client_call, target_peer_id, stage_peer_id, trial
                    ),
                )
                with ic:
                    await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    plan_mid = _plan_for(task_id, file_id)
                    card_mid = int(_volume_by_key(plan_mid, "1")["card"]["id"])
                    stage_op = dict(_volume_by_key(plan_mid, "1.1")["stage"])
                    stage_record_id = volume_staging.read(stage_op)["seal"]

                    await _exercise_readback_anomalies(ic, stage_peer_id, stage_op, stage_record_id, notes)
                    real_ops.append("stage_recovered_after_cleared_faults")
                    stage_audit_held = await _audit_held_stage(
                        read_client,
                        task_id=task_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        stage_wm=stage_wm,
                        expected_key="1.1",
                        trial=trial,
                    )
                    await _prepare_missing_only_repair(task_id)
                    manual_actions.append("retry_missing")
                    outcome = await _run_engine_once(
                        engine,
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        sample_size=sample_size,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        part_limit=part_limit,
                        client=client,
                        state=state,
                    )
                    state.complete = not _is_unfinished(outcome)
                    plan_after = copy.deepcopy(_plan_for(task_id, file_id))
                    stage_reclaimed, reclaim_attempts = await _reclaim_stage_independently(
                        stage_record_id,
                        ic,
                        inject_reclaim_faults=False,
                        stage_peer_id=stage_peer_id,
                        manual_actions=manual_actions,
                        simulated_steps=sim_steps,
                    )
                    if stage_reclaimed:
                        state.stage_reclaimed_mono = time.monotonic()
                        real_ops.append("stage_independently_reclaimed")
                    ic.rules.clear()
                    (
                        audit,
                        stage_audit_after,
                        media_checks,
                        dl_bytes,
                        target_msgs,
                        stage_msgs,
                    ) = await _settle_and_confirm(
                        task_id=task_id,
                        file_id=file_id,
                        sample_name=sample_path.name,
                        target_peer_id=target_peer_id,
                        stage_peer_id=stage_peer_id,
                        account_id=account_id,
                        sender_id=sender_id,
                        read_client=read_client,
                        target_wm=target_wm,
                        stage_wm=stage_wm,
                        plan_snapshot=plan_after,
                        outputs=state.outputs,
                        verify_keys=set(),
                        check_ffmpeg=check_ffmpeg,
                        edits={card_mid},
                        repaired=set(),
                        allowed_extra_target=set(),
                        stage_reclaimed=stage_reclaimed,
                        trial=trial,
                    )
                    rpc_summary = ic.summary()
    finally:
        fmp4_mod.Fmp4SplitChannel.plan_volumes = orig_plan_volumes  # type: ignore[method-assign]

    rec = _build_record(
        scenario_id=scenario_id,
        group="dependencies_and_reclaim",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        staging_enabled=True,
        split_fanout=0,
        artificial_fault=True,
        fault_kind="simulated_source_anomalies",
        expiry_mode="none",
        real_telegram_ops=real_ops,
        simulated_steps=sim_steps,
        sample_sha=sample_sha,
        sample_size=sample_size,
        state=state,
        http_stats=http_stats,
        rpc_summary=rpc_summary,
        audit=audit,
        target_added=len(target_msgs),
        target_residual=len(target_msgs),
        stage_hit=True,
        stage_added=int(stage_audit_held.get("visible", 0)),
        stage_residual=len(stage_msgs),
        stage_refreshes=0,
        stage_reclaimed=stage_reclaimed,
        stage_reclaim_attempts=reclaim_attempts,
        stage_audit_held=stage_audit_held,
        stage_audit_after=stage_audit_after,
        card_in_place=True,
        edit_refusal_appended=None,
        dir_links_ok=_directory_links_ok(plan_after, target_msgs, target_peer_id, "1"),
        dep_blocked=None,
        task_del_blocked=None,
        acc_rem_blocked=None,
        cancel_preserved=None,
        elapsed=time.monotonic() - t0,
        wait_seconds=0.0,
        unresolved=len(await private_stage_service.inspect_stages(task_id)),
        manual_actions=manual_actions,
        media_checks=media_checks,
        dl_bytes=dl_bytes,
        avoided_reread_est=0,
        avoided_reupload_est=0,
        natural_expiry_observed=None,
        sample_insufficient=False,
        notes=notes,
    )
    return rec, task_id


def build_staging_summary(
    records: list[dict[str, Any]], service_arms: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """Produce a sanitized summary table for #103 delivery and #105 (PR E) handoff."""
    rows = []
    for r in records:
        rpc = r.get("rpc", {})
        rows.append(
            {
                "scenario_id": r["scenario_id"],
                "staging_enabled": r["switches"]["PIKPAK_FMP4_STAGING"],
                "expiry_mode": r["expiry_mode"],
                "stage_hit": r["stage_hit"],
                "target_added": r["target_added_messages"],
                "target_residual": r["target_residual_messages"],
                "stage_added": r["stage_added_messages"],
                "stage_residual": r["stage_residual_messages"],
                "stage_retention_s": r["stage_retention_seconds"],
                "stage_refreshes": r["stage_refreshes_recorded"],
                "stage_rpcs": (
                    rpc.get("stage_send_rpcs", 0)
                    + rpc.get("stage_readback_rpcs", 0)
                    + rpc.get("stage_delete_rpcs", 0)
                    + rpc.get("stage_search_rpcs", 0)
                ),
                "total_wire_rpcs": rpc.get("total_wire_rpcs", 0),
                "source_bytes_served": r["source_bytes_served"],
                "upload_sent_bytes": r["upload_sent_bytes"],
                "avoided_reread_bytes_est": r["avoided_reread_bytes_est"],
                "avoided_reupload_bytes_est": r["avoided_reupload_bytes_est"],
                "verification_download_bytes": r["verification_download_bytes"],
                "unresolved_items": r["unresolved_items"],
                "manual_action_count": len(r.get("manual_actions", [])),
                "outcome": r["outcome"],
            }
        )
    return {
        "scenario_count": len(rows),
        "all_passed": all(row["outcome"] == "pass" for row in rows),
        "scenarios": rows,
        "service_arms": list(service_arms or []),
    }
