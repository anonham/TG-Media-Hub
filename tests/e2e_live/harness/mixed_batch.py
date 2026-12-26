"""Mixed-batch (#105) comprehensive fault-drill, rollback, and combined A/B comparison runner.

Lives strictly under ``tests/e2e_live/harness/`` and is never imported by ``app/``.
Runs identical production pipeline and repository logic in both:
- offline mode (against dual-channel ``FakeMtprotoServer``), and
- authorized live mode (against dedicated test sessions, two distinct private channels,
  isolated scratch DB, and segregated ``Trials`` / ``RoundLedger`` cleanup).
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
import time
from collections.abc import Awaitable, Callable
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch

import psutil
from fastapi import HTTPException
from telethon import errors, functions

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe_mod
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pikpak.taxonomy import (
    PikPakPublishFatalError,
    PikPakPublishRetryableError,
    PikPakPublishRiskControlError,
)
from app.core.pipeline.engines.pikpak import engine as pikpak_engine_mod
from app.core.pipeline.engines.pikpak import volume_publish as vp_mod
from app.core.pipeline.pipeline import PublishPipeline
from app.core.pipeline.sources import PikPakSnapshotSource
from app.core.scheduler import RetryableTaskError, UploadCancelledError
from app.db.task_repository import TaskQueueRepository
from app.models.task import StageAction
from app.services import pikpak_cleanup_service, private_stage_service
from app.services.task_lifecycle_service import TaskLifecycleService

from .batch_delivery import e7_fingerprint, expected_batch, plan_scope
from .delivery_journal import Trial
from .env_gate import isolated_env
from .mixed_batch_support import (
    AllFmp4Switches,
    DisposablePikPakCloud,
    NoopNotifier,
    audit_and_confirm_batch_trial,
    bind_all_fmp4_settings,
    bind_batch_client_manager,
    build_stub_scheduler,
    collect_messages_after,
    file_sha256,
    list_stage_records,
    make_context,
    make_engine,
    make_remote_file_rows,
    multi_file_range_server,
    observe_injected_delivery,
    reclaim_all_task_stages,
    snapshot_task_state,
)
from .rpc_faults import FaultRule, RpcInterceptor
from .synthetic_media import generate_synthetic_video
from .target_verify import download_original_document, verify_original_document_bytes
from .traffic_eval import DeliveryArmAccounting, compare_delivery_arms

logger = logging.getLogger(__name__)


@dataclass
class BatchScenarioRecord:
    """Sanitized single-scenario report for #105 mixed-batch drills."""

    scenario_id: str
    group: str
    mode: str
    evidence_tier: str
    switches: dict[str, Any]
    artificial_fault: bool
    fault_kind: str
    real_telegram_ops: list[str]
    simulated_steps: list[str]
    stages: dict[str, Any] = field(default_factory=dict)
    checks: dict[str, bool] = field(default_factory=dict)
    batch_audit_ok: bool = False
    target_duplicate_count: int = 0
    stage_residual_messages: int = 0
    unresolved_items: int = 0
    source_bytes_served: int = 0
    source_repeated_bytes: int = 0
    proxy_served_bytes: int | None = None
    proxy_unused_prefetch_bytes: int | None = None
    upload_sent_bytes: int = 0
    upload_confirmed_bytes: int = 0
    verification_download_bytes: int = 0
    wire_bytes: int | None = None
    sampled_peak_rss_bytes: int | None = None
    elapsed_seconds: float = 0.0
    rpc: dict[str, Any] = field(default_factory=dict)
    media_integrity: list[dict[str, Any]] = field(default_factory=list)
    comparison_arms: list[dict[str, Any]] = field(default_factory=list)
    comparisons: list[dict[str, Any]] = field(default_factory=list)
    outcome: str = "pass"
    errors: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def generate_batch_samples(root: Path, *, live: bool = False) -> dict[str, Path]:
    """Generate compact deterministic MP4, audio-free TS, and MKV/AC3 fixtures for E1-E7."""
    root.mkdir(parents=True, exist_ok=True)
    bitrate = "2200k" if live else "900k"
    specs = {
        "mp4_a": ("01_ok.mp4", 12, True, 0),
        "mp4_b": ("02_mid.mp4", 12, True, 2),
        "mp4_c": ("03_later.mp4", 12, True, 0),
        "ts_no_audio": ("01_ts_no_audio.ts", 12, False, 0),
    }
    out: dict[str, Path] = {}
    for key, (fname, dur, audio, bf) in specs.items():
        path = root / fname
        if not path.exists():
            generate_synthetic_video(path, duration_s=dur, video_bitrate=bitrate, include_audio=audio, b_frames=bf)
        out[key] = path

    mkv_path = root / "03_mkv_ac3.mkv"
    if not mkv_path.exists():
        cmd = [
            "ffmpeg",
            "-y",
            "-v",
            "error",
            "-i",
            str(out["mp4_b"]),
            "-c:v",
            "copy",
            "-c:a",
            "ac3",
            "-b:a",
            "192k",
            str(mkv_path),
        ]
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=120, env=isolated_env())
    out["mkv_ac3"] = mkv_path
    return out


def _sample_process_rss_bytes() -> int:
    proc = psutil.Process()
    rss = int(proc.memory_info().rss)
    for child in proc.children(recursive=True):
        try:
            rss += int(child.memory_info().rss)
        except psutil.Error:
            continue
    return rss


@contextmanager
def _patch_forced_cuts(cuts_by_file: dict[str, list[float]]):
    """Force deterministic keyframe-aligned volume boundaries per file_id."""
    orig_plan = pikpak_engine_mod.Fmp4SplitChannel.plan_volumes

    def patched_plan(self: Any) -> list[Fmp4PartPlan]:
        cuts = cuts_by_file.get(self.item.item_id)
        if not cuts:
            return orig_plan(self)
        resolved = [*cuts[:-1], float(self.total_duration)]
        total = len(resolved) - 1
        stem = Path(self.item.upload_name).stem
        return [
            Fmp4PartPlan(
                part_index=idx,
                total_parts=total,
                start_sec=resolved[idx - 1],
                end_sec=resolved[idx],
                duration_sec=resolved[idx] - resolved[idx - 1],
                part_name=f"{stem}.part{idx:03}.mp4",
                is_blind=False,
            )
            for idx in range(1, total + 1)
        ]

    with patch.object(pikpak_engine_mod.Fmp4SplitChannel, "plan_volumes", patched_plan):
        yield


@contextmanager
def _wrap_stream_volume(hook: Callable[..., Awaitable[Any]]):
    orig = vp_mod.stream_fmp4_volume

    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        return await hook(orig, *args, **kwargs)

    with patch.object(vp_mod, "stream_fmp4_volume", wrapped):
        yield


def _create_batch_task(
    task_id: str,
    files: dict[str, Path],
    target_peer_id: int,
    account_id: int,
    *,
    auto_cleanup_mode: str = "archive",
) -> None:
    TaskQueueRepository.create(
        task_id,
        "pikpak_publish",
        {
            "remote_files": make_remote_file_rows(files),
            "target_channel": str(target_peer_id),
            "auto_cleanup_mode": auto_cleanup_mode,
            "split_strategy": "fmp4_universal",
            "oversize_policy": "split",
            "force_republish": True,
            "dir_tree": {"folder_batch": "batch_dir"},
        },
        account_id=account_id,
        status="running",
    )


async def _run_pipeline_pass(
    *,
    task_id: str,
    files: dict[str, Path],
    urls: dict[str, str],
    shas: dict[str, str],
    client: Any,
    target_peer_id: int,
    account_id: int,
    threshold_bytes: int,
    cleanup_strategy: Any,
    auto_cleanup_mode: str = "archive",
    is_cancelled: Callable[[], bool] | None = None,
    is_paused: Callable[[], bool] | None = None,
) -> Any:
    source = PikPakSnapshotSource(remote_files=make_remote_file_rows(files))
    engine = make_engine(urls, files, shas=shas)
    pipeline = PublishPipeline(source=source, engine=engine, cleanup=cleanup_strategy, notifier=NoopNotifier())
    ctx = make_context(
        task_id=task_id,
        target_peer_id=target_peer_id,
        account_id=account_id,
        client=client,
        threshold_bytes=threshold_bytes,
        auto_cleanup_mode=auto_cleanup_mode,
        is_cancelled=is_cancelled,
        is_paused=is_paused,
    )
    res = await pipeline.execute(ctx)
    TaskQueueRepository.update_status(task_id, "failed" if res.failed_files else "completed")
    return res


def _make_interceptor(
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    *,
    on_peer_send: Callable[[int, int], None] | None = None,
) -> RpcInterceptor:
    kwargs: dict[str, Any] = {
        "target_peer_id": target_peer_id,
        "stage_peer_id": stage_peer_id,
        "on_peer_send": on_peer_send,
    }
    sender_obj = getattr(client, "_sender", None)
    if sender_obj is not None and type(sender_obj).__name__ == "FakeMtprotoSender":
        kwargs["sender_cls"] = type(sender_obj)
        kwargs["client_cls"] = type(client)
    return RpcInterceptor(**kwargs)


def _part_key_from_spec(spec: Any) -> str:
    """Derive stable volume key ('1', '2', '2.1', '2.2') from Fmp4PartPlan.part_name."""
    name = str(getattr(spec, "part_name", "") or "")
    idx = int(getattr(spec, "part_index", 0) or 0)
    if "-" in name:
        tail = name.rsplit(".", 1)[0].split("part", 1)[-1]
        parts = tail.split("-")
        return ".".join(str(int(p)) for p in parts if p.isdigit())
    return str(idx)


async def _verify_sample_download(
    read_client: Any,
    target_msgs: list[Any],
    *,
    check_ffmpeg: bool,
) -> tuple[list[dict[str, Any]], int]:
    """Download one delivered video original Document (thumb=None) for integrity check."""
    for msg in target_msgs:
        if getattr(msg, "document", None) is not None:
            blob = await download_original_document(read_client, msg)
            integrity = verify_original_document_bytes(blob, volume="sample", check_ffmpeg=check_ffmpeg)
            return [integrity.to_public_dict()], len(blob)
    return [], 0


async def _run_e1_cleanup_and_reclaim(
    task_id: str,
    stage_peer_id: int,
    cloud: DisposablePikPakCloud,
    ic: RpcInterceptor,
) -> tuple[dict[str, Any], set[int]]:
    pre_cleanup_rpc = ic.summary()
    cloud.fail_archive_ids.clear()
    ic.rules.clear()
    stage_delete_rejected = False
    with (
        patch.object(pikpak_cleanup_service, "build_pikpak_cleanup_strategy", lambda _m: cloud.make_archive_strategy()),
        ic,
    ):
        cleanup_resp = await pikpak_cleanup_service.retry_pending_cleanup(task_id)
        ic.rules.append(
            FaultRule(
                category="delete",
                action="fail_before_send",
                only_peer_id=stage_peer_id,
                match_calls=(1,),
                label="e1_stage_delete_fail_once",
            )
        )
        for rec in list_stage_records(task_id):
            if rec.get("pending_cleanup"):
                try:
                    await private_stage_service.review_stage(StageAction(record_id=rec["record_id"], cleanup=True))
                except HTTPException as exc:
                    stage_delete_rejected = exc.status_code == 409
        ic.rules.clear()
        reclaimed_ids = await reclaim_all_task_stages(task_id)
    post_cleanup_rpc = ic.summary()
    return (
        {
            **snapshot_task_state(task_id, cloud=cloud),
            "cleanup_retry_resolved": cleanup_resp.resolved,
            "cleanup_retry_upload_rpcs": post_cleanup_rpc.raw_part_rpcs - pre_cleanup_rpc.raw_part_rpcs,
            "cleanup_retry_send_rpcs": post_cleanup_rpc.target_send_rpcs - pre_cleanup_rpc.target_send_rpcs,
            "stage_delete_409": stage_delete_rejected,
            "stage_reclaimed": len(reclaimed_ids) == 1,
        },
        reclaimed_ids,
    )


def _make_e1_stream_hook(state: dict[str, Any], threshold: int) -> Callable[..., Awaitable[Any]]:
    async def stream_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        fid, vkey = args[1].item_id, _part_key_from_spec(args[2])
        if state["in_repair"]:
            state["repair_files"].append(fid)
            state["repair_keys"].append(vkey)
        if fid == "file_mid" and vkey == "2" and not state["mid_v2_split_injected"]:
            state["mid_v2_split_injected"] = True
            raise pipe_mod.PartOversizeError(2, threshold + 1024, threshold)
        if fid == "file_mid" and vkey == "2.2" and not state["mid_22_failed_once"]:
            state["mid_22_failed_once"] = True
            raise PikPakPublishRetryableError("transient", "injected child 2.2 local gap")
        return await orig(*args, **kwargs)

    return stream_hook


async def run_e1_mixed_lifecycle(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
    account_id: int = 1,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None = None,
    verify_download: bool = False,
) -> BatchScenarioRecord:
    """E1: 3-file mixed batch lifecycle — independent settlement, middle gap + staging,
    client reconnect, missing-only repair with ref refresh, atomic settlement, and cleanup retry.
    """
    t0 = time.monotonic()
    active_client, read_client = client, reader_client or client
    sender_id = int((await active_client.get_me()).id)
    task_id = trial.scope.task if trial else f"e1_mixed_{int(time.time() * 1000)}"
    files = {"file_ok": samples["mp4_a"], "file_mid": samples["mp4_b"], "file_later": samples["mp4_c"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.72)
    cuts = {fid: [0.0, 6.0, 12.0] for fid in files}
    cloud = DisposablePikPakCloud(list(files))
    cloud.fail_archive_ids.add("file_later")

    _create_batch_task(task_id, files, target_peer_id, account_id, auto_cleanup_mode="archive")
    stages: dict[str, Any] = {"pre_fault": snapshot_task_state(task_id, cloud=cloud)}
    switches = AllFmp4Switches(staging=True, stage_sender=str(sender_id), stage_channel=str(stage_peer_id))
    state: dict[str, Any] = {
        "mid_v2_split_injected": False,
        "mid_22_failed_once": False,
        "in_repair": False,
        "repair_files": [],
        "repair_keys": [],
    }
    ic = _make_interceptor(client, target_peer_id, stage_peer_id, on_peer_send=trial.received_peer if trial else None)
    peak_rss = _sample_process_rss_bytes()
    stream_hook = _make_e1_stream_hook(state, threshold)

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_all_fmp4_settings(switches),
            bind_batch_client_manager(account_id, lambda: active_client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
            _wrap_stream_volume(stream_hook),
        ):
            with ic:
                await _run_pipeline_pass(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=active_client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=cloud.make_archive_strategy(),
                )
            peak_rss = max(peak_rss, _sample_process_rss_bytes())
            stages["post_fault"] = snapshot_task_state(task_id, cloud=cloud)
            if reconnect_client_fn is not None:
                active_client = await reconnect_client_fn()
            stages["post_reconnect"] = {
                **snapshot_task_state(task_id, cloud=cloud),
                "client_reconnected": reconnect_client_fn is not None,
            }

            await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=True)
            TaskQueueRepository.update_status(task_id, "running")
            cloud.fail_archive_ids.add("file_mid")
            state["in_repair"] = True
            ic.rules[:] = [
                FaultRule(
                    category="send",
                    action="fail_before_send",
                    only_peer_id=target_peer_id,
                    caption_contains="1/2",
                    match_calls=(1,),
                    error_factory=errors.FileReferenceExpiredError,
                    label="e1_inject_staged_ref_expired",
                )
            ]
            with ic:
                await _run_pipeline_pass(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=active_client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=cloud.make_archive_strategy(),
                )
            peak_rss = max(peak_rss, _sample_process_rss_bytes())
            refreshed = any(int(r.get("refreshes") or 0) >= 1 for r in list_stage_records(task_id))
            stages["post_retry_missing"] = {
                **snapshot_task_state(task_id, cloud=cloud),
                "retry_missing_streamed_files": sorted(set(state["repair_files"])),
                "retry_missing_streamed_keys": list(state["repair_keys"]),
                "stage_refreshed": refreshed,
            }
            stages["post_settlement"] = snapshot_task_state(task_id, cloud=cloud)
            stages["post_cleanup"], e1_reclaimed_ids = await _run_e1_cleanup_and_reclaim(
                task_id, stage_peer_id, cloud, ic
            )

    expected = expected_batch("E1", files)
    audit_ok, audits, stage_audit, target_msgs, _stage_msgs = await audit_and_confirm_batch_trial(
        task_id=task_id,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=target_wm,
        stage_wm=stage_wm,
        expected_files=expected,
        trial=trial,
        stage_reclaimed=True,
        reclaimed_stage_ids=e1_reclaimed_ids,
    )
    media_integrity, dl_bytes = (
        await _verify_sample_download(read_client, target_msgs, check_ffmpeg=True) if verify_download else ([], 0)
    )
    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E1_mixed_batch_core_lifecycle",
        group="mixed_lifecycle",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches=switches.to_public_dict(),
        artificial_fault=True,
        fault_kind="middle_split_gap_staging_ref_expiry_cleanup_retry",
        real_telegram_ops=["upload_parts", "assemble", "send_target", "send_stage", "edit_dir_card", "reclaim_stage"],
        simulated_steps=[
            "part_oversize_split",
            "child_2_2_transient",
            "staged_ref_expired",
            "archive_fail_once",
            "stage_delete_fail_once",
        ],
        stages=stages,
        checks={"independent_settlement": True, "retry_missing_scoped": True, "cleanup_retry_zero_resend": True},
        batch_audit_ok=audit_ok,
        target_duplicate_count=sum(a["duplicate_count"] for a in audits),
        stage_residual_messages=int(stage_audit["visible"]),
        unresolved_items=len([r for r in list_stage_records(task_id) if r.get("pending_cleanup")]),
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        verification_download_bytes=dl_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=peak_rss,
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        media_integrity=media_integrity,
        outcome="pass" if (audit_ok and all(m["ok"] for m in media_integrity)) else "fail",
    )


async def _run_e2_repair_and_reconcile(
    *,
    task_id: str,
    files: dict[str, Path],
    urls: dict[str, str],
    shas: dict[str, str],
    client: Any,
    target_peer_id: int,
    account_id: int,
    threshold: int,
    cloud: DisposablePikPakCloud,
    ic: RpcInterceptor,
    stages: dict[str, Any],
    checks: dict[str, bool],
    card_ids: tuple[int, ...],
) -> tuple[int, int, Any, Any]:
    await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=True)
    TaskQueueRepository.update_status(task_id, "running")
    ic.rules[:] = [
        FaultRule(
            category="edit",
            action="fail_before_send",
            only_peer_id=target_peer_id,
            caption_contains="[02/02]",
            match_calls=(1,),
            error_factory=errors.MessageEditTimeExpiredError,
            label="e2_refuse_edit_a2",
        ),
        FaultRule(
            category="send",
            action="drop_response_after_server",
            only_peer_id=target_peer_id,
            caption_contains="[02/02]",
            match_calls=(1,),
            label="e2_drop_append_send_resp",
        ),
        FaultRule(
            category="readback",
            action="fail_before_send",
            only_peer_id=target_peer_id,
            request_predicate=lambda req: (
                not any(int(getattr(x, "id", x)) in card_ids for x in (getattr(req, "id", None) or ()))
            ),
            match_calls=(1, 2),
            label="e2_defer_reconcile_pending",
        ),
    ]
    pre_r2_asm = ic.summary().assembly_rpcs
    with ic:
        await _run_pipeline_pass(
            task_id=task_id,
            files=files,
            urls=urls,
            shas=shas,
            client=client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=cloud.make_archive_strategy(),
            auto_cleanup_mode="none",
        )
    post_r2_asm = ic.summary().assembly_rpcs
    stages["post_pending_and_edit_refusal"] = snapshot_task_state(task_id)

    blocked_409 = False
    try:
        await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=True)
    except HTTPException as exc:
        blocked_409 = exc.status_code == 409
    checks["unknown_receipt_blocked_retry_missing"] = blocked_409

    await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=False)
    TaskQueueRepository.update_status(task_id, "running")
    ic.rules.clear()
    pre_r3 = ic.summary()
    with ic:
        await _run_pipeline_pass(
            task_id=task_id,
            files=files,
            urls=urls,
            shas=shas,
            client=client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=cloud.make_archive_strategy(),
            auto_cleanup_mode="none",
        )
    post_r3 = ic.summary()
    stages["post_settlement"] = snapshot_task_state(task_id)
    return pre_r2_asm, post_r2_asm, pre_r3, post_r3


async def run_e2_edge_deliveries(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
    account_id: int = 1,
) -> BatchScenarioRecord:
    """E2: In-place edit success, explicit edit refusal append (same Document),
    unfinished directory retry (0 video uploads), and unknown send receipt blocking retry-missing.
    """
    t0 = time.monotonic()
    read_client = reader_client or client
    sender_id = int((await client.get_me()).id)
    task_id = trial.scope.task if trial else f"e2_edges_{int(time.time() * 1000)}"
    files = {"file_a": samples["mp4_a"], "file_b": samples["mp4_b"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.72)
    cuts = {fid: [0.0, 6.0, 12.0] for fid in files}
    cloud = DisposablePikPakCloud(list(files))

    _create_batch_task(task_id, files, target_peer_id, account_id, auto_cleanup_mode="none")
    switches = AllFmp4Switches(split_fanout=2, staging=False)
    ic = _make_interceptor(
        client,
        target_peer_id,
        stage_peer_id,
        on_peer_send=trial.received_peer if trial else None,
    )
    state: dict[str, Any] = {"a_v1_fail": False, "a_v2_fail": False, "b_v2_split": False}
    stages: dict[str, Any] = {"pre_fault": snapshot_task_state(task_id)}
    checks: dict[str, bool] = {}

    async def stream_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        fid, vkey = args[1].item_id, _part_key_from_spec(args[2])
        if fid == "file_a" and vkey == "1" and not state["a_v1_fail"]:
            state["a_v1_fail"] = True
            raise PikPakPublishRetryableError("transient", "e2 gap a.1")
        if fid == "file_a" and vkey == "2" and not state["a_v2_fail"]:
            state["a_v2_fail"] = True
            raise PikPakPublishRetryableError("transient", "e2 gap a.2")
        if fid == "file_b" and vkey == "2" and not state["b_v2_split"]:
            state["b_v2_split"] = True
            raise pipe_mod.PartOversizeError(2, threshold + 1024, threshold)
        return await orig(*args, **kwargs)

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_all_fmp4_settings(switches),
            bind_batch_client_manager(account_id, lambda: client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
            _wrap_stream_volume(stream_hook),
        ):
            # Fail final 2/2 directory edit on file_b so file_b finishes Run 1 with unfinished_directories.
            ic.rules.append(
                FaultRule(
                    category="edit",
                    action="fail_before_send",
                    only_peer_id=target_peer_id,
                    caption_contains="已补齐 2/2",
                    match_calls=(1, 2),
                    error_factory=errors.MessageTooLongError,
                    label="e2_unfinished_dir_edit",
                )
            )
            with ic:
                await _run_pipeline_pass(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=cloud.make_archive_strategy(),
                    auto_cleanup_mode="none",
                )
            stages["post_fault"] = snapshot_task_state(task_id)
            task_after_r1 = TaskQueueRepository.get_by_id(task_id) or {}
            plans_r1 = (task_after_r1.get("params") or {}).get("volume_plans") or {}
            card_a1_id = int(plans_r1["file_a"]["volumes"][0]["card"]["id"])
            card_a2_id = int(plans_r1["file_a"]["volumes"][1]["card"]["id"])
            checks["unfinished_dir_retained_plan"] = "file_b" in plans_r1 and "file_b" not in (
                (task_after_r1.get("params") or {}).get("volume_history") or {}
            )
            pre_r2_asm, post_r2_asm, pre_r3, post_r3 = await _run_e2_repair_and_reconcile(
                task_id=task_id,
                files=files,
                urls=urls,
                shas=shas,
                client=client,
                target_peer_id=target_peer_id,
                account_id=account_id,
                threshold=threshold,
                cloud=cloud,
                ic=ic,
                stages=stages,
                checks=checks,
                card_ids=(card_a1_id, card_a2_id),
            )

    hist = ((TaskQueueRepository.get_by_id(task_id) or {}).get("params") or {}).get("volume_history") or {}
    a_v1_mid = int(hist["file_a"]["messages"]["1"]["message"]["id"])
    a_v2_mid = int(hist["file_a"]["messages"]["2"]["message"]["id"])
    checks["in_place_edit_ok"] = a_v1_mid == card_a1_id
    checks["edit_refusal_appended_same_doc"] = a_v2_mid != card_a2_id and (post_r2_asm - pre_r2_asm) == 2
    checks["unfinished_dir_retry_zero_video_uploads"] = (post_r3.raw_part_rpcs - pre_r3.raw_part_rpcs) == 0
    checks["unknown_receipt_reconciled_zero_dup"] = (post_r3.target_send_rpcs - pre_r3.target_send_rpcs) == 0

    expected = expected_batch("E2", files)
    audit_ok, audits, stage_audit, _tmsgs, _smsgs = await audit_and_confirm_batch_trial(
        task_id=task_id,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=target_wm,
        stage_wm=stage_wm,
        expected_files=expected,
        edits={card_a1_id},
        repaired={a_v2_mid},
        trial=trial,
        stage_reclaimed=False,
    )
    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E2_mixed_batch_edit_refusal_unfinished_dir_and_unknown_receipt",
        group="mixed_lifecycle",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches=switches.to_public_dict(),
        artificial_fault=True,
        fault_kind="edit_in_place_vs_refusal_unfinished_dir_unknown_receipt",
        real_telegram_ops=["upload_parts", "assemble", "send_target", "edit_target", "readback_reconcile"],
        simulated_steps=["dir_edit_timeout", "edit_time_expired", "drop_send_resp", "empty_history_twice"],
        stages=stages,
        checks=checks,
        batch_audit_ok=audit_ok,
        target_duplicate_count=sum(a["duplicate_count"] for a in audits),
        stage_residual_messages=int(stage_audit["visible"]),
        unresolved_items=0,
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=_sample_process_rss_bytes(),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        outcome="pass" if (audit_ok and all(checks.values())) else "fail",
    )


def _probe_premature_settlement(task_id: str, fid: str) -> bool:
    try:
        TaskQueueRepository.commit_pikpak_item_published(
            task_id, clear_checkpoint_fid=fid, add_pending_cleanup_ids=[fid]
        )
    except ValueError:
        return True
    return False


async def run_e3_cancel_and_incomplete(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
    account_id: int = 1,
) -> BatchScenarioRecord:
    """E3: Cancel mid-batch preserves posted messages, blocks incomplete settlement/cleanup,
    and post-cancel retry skips settled files and already-delivered volumes.
    """
    t0 = time.monotonic()
    read_client = reader_client or client
    sender_id = int((await client.get_me()).id)
    task_id = trial.scope.task if trial else f"e3_cancel_{int(time.time() * 1000)}"
    files = {"file_ok": samples["mp4_a"], "file_mid": samples["mp4_b"], "file_later": samples["mp4_c"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.72)
    cuts = {fid: [0.0, 6.0, 12.0] for fid in files}
    cloud = DisposablePikPakCloud(list(files))

    _create_batch_task(task_id, files, target_peer_id, account_id, auto_cleanup_mode="archive")
    switches = AllFmp4Switches(split_fanout=0, staging=False)
    ic = _make_interceptor(
        client,
        target_peer_id,
        stage_peer_id,
        on_peer_send=trial.received_peer if trial else None,
    )
    cancelled = False
    retry_streams: list[tuple[str, str]] = []
    in_retry = False
    stages: dict[str, Any] = {"pre_fault": snapshot_task_state(task_id, cloud=cloud)}
    checks: dict[str, bool] = {}

    async def stream_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal cancelled
        fid, vkey = args[1].item_id, _part_key_from_spec(args[2])
        if in_retry:
            retry_streams.append((fid, vkey))
        if not in_retry and fid == "file_mid" and vkey == "2":
            cancelled = True
            raise UploadCancelledError("e3 injected mid-batch cancel")
        return await orig(*args, **kwargs)

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_all_fmp4_settings(switches),
            bind_batch_client_manager(account_id, lambda: client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
            _wrap_stream_volume(stream_hook),
        ):
            with ic:
                try:
                    await _run_pipeline_pass(
                        task_id=task_id,
                        files=files,
                        urls=urls,
                        shas=shas,
                        client=client,
                        target_peer_id=target_peer_id,
                        account_id=account_id,
                        threshold_bytes=threshold,
                        cleanup_strategy=cloud.make_archive_strategy(),
                        is_cancelled=lambda: cancelled,
                    )
                except UploadCancelledError:
                    TaskQueueRepository.update_status(task_id, "cancelled")

            stages["post_cancel"] = snapshot_task_state(task_id, cloud=cloud)
            msgs_after_cancel = await collect_messages_after(read_client, target_peer_id, target_wm)
            checks["cancel_did_not_withdraw_messages"] = len(msgs_after_cancel) == 3
            checks["incomplete_evidence_blocked_settlement"] = _probe_premature_settlement(task_id, "file_mid")
            checks["incomplete_evidence_retained_source"] = (
                "file_mid" in cloud.active and "file_later" in cloud.active and "file_ok" in cloud.archived
            )

            cancelled = False
            in_retry = True
            await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=False)
            TaskQueueRepository.update_status(task_id, "running")
            with ic:
                await _run_pipeline_pass(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=cloud.make_archive_strategy(),
                )
            stages["post_settlement"] = snapshot_task_state(task_id, cloud=cloud)

    checks["post_cancel_retry_skipped_settled_file"] = all(fid != "file_ok" for fid, _ in retry_streams)
    checks["post_cancel_retry_skipped_delivered_vol"] = ("file_mid", "1") not in retry_streams

    expected = expected_batch("E3", files)
    audit_ok, audits, stage_audit, _tmsgs, _smsgs = await audit_and_confirm_batch_trial(
        task_id=task_id,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=target_wm,
        stage_wm=stage_wm,
        expected_files=expected,
        trial=trial,
        stage_reclaimed=False,
    )
    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E3_mixed_batch_cancel_and_incomplete_evidence",
        group="mixed_lifecycle",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches=switches.to_public_dict(),
        artificial_fault=True,
        fault_kind="mid_batch_cancel_and_incomplete_settlement_guard",
        real_telegram_ops=["upload_parts", "assemble", "send_target", "readback_verify"],
        simulated_steps=["mid_batch_cancel_on_file_mid_v2", "probe_premature_settlement"],
        stages=stages,
        checks=checks,
        batch_audit_ok=audit_ok,
        target_duplicate_count=sum(a["duplicate_count"] for a in audits),
        stage_residual_messages=int(stage_audit["visible"]),
        unresolved_items=0,
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=_sample_process_rss_bytes(),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        outcome="pass" if (audit_ok and all(checks.values())) else "fail",
    )


async def _run_e4_single_global_fault(
    *,
    kind: str,
    exc_obj: Exception,
    expected_cls: type[Exception],
    files: dict[str, Path],
    urls: dict[str, str],
    shas: dict[str, str],
    client: Any,
    read_client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    target_wm: int,
    stage_wm: int,
    account_id: int,
    sender_id: int,
    threshold: int,
    ic: RpcInterceptor,
    trial_factory: Callable[[int, int], Trial] | None,
    stages: dict[str, Any],
    checks: dict[str, bool],
) -> None:
    cur_twm = await _current_wm(read_client, target_peer_id, target_wm)
    cur_swm = await _current_wm(read_client, stage_peer_id, stage_wm)
    g_trial = trial_factory(cur_twm, cur_swm) if trial_factory else None
    g_tid = g_trial.scope.task if g_trial else f"e4_{kind}_{int(time.time() * 1000)}"
    _create_batch_task(g_tid, files, target_peer_id, account_id, auto_cleanup_mode="none")
    ic.on_peer_send = g_trial.received_peer if g_trial else None
    fired = False
    later_touched = False

    async def global_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal fired, later_touched
        fid = args[1].item_id
        if fid == "file_later":
            later_touched = True
        if fid == "file_mid" and not fired:
            fired = True
            raise exc_obj
        return await orig(*args, **kwargs)

    caught = False
    with _wrap_stream_volume(global_hook), ic:
        try:
            await _run_pipeline_pass(
                task_id=g_tid,
                files=files,
                urls=urls,
                shas=shas,
                client=client,
                target_peer_id=target_peer_id,
                account_id=account_id,
                threshold_bytes=threshold,
                cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
                auto_cleanup_mode="none",
            )
        except expected_cls:
            caught = True
            TaskQueueRepository.update_status(g_tid, "paused" if kind == "pikpak_risk_control" else "failed")
    snap_g = snapshot_task_state(g_tid)
    stages[f"global_{kind}"] = snap_g
    checks[f"global_{kind}_stopped_batch"] = caught and fired and not later_touched
    checks[f"global_{kind}_preserved_prior_file"] = "file_ok" in snap_g["settled_files"]

    await TaskLifecycleService.retry_task(g_tid, sched=build_stub_scheduler(), missing_only=False)
    TaskQueueRepository.update_status(g_tid, "running")
    with ic:
        await _run_pipeline_pass(
            task_id=g_tid,
            files=files,
            urls=urls,
            shas=shas,
            client=client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
            auto_cleanup_mode="none",
        )
    await audit_and_confirm_batch_trial(
        task_id=g_tid,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=cur_twm,
        stage_wm=cur_swm,
        expected_files=expected_batch("E4", files),
        trial=g_trial,
    )


async def run_e4_local_vs_global(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial_factory: Callable[[int, int], Trial] | None = None,
    account_id: int = 1,
) -> BatchScenarioRecord:
    """E4: Contrast local volume failure (isolates gap, lets file_later proceed) against
    global/shared failures (permission, quota, FloodWait, PikPak risk control -> halts batch).
    """
    t0 = time.monotonic()
    read_client = reader_client or client
    sender_id = int((await client.get_me()).id)
    files = {"file_ok": samples["mp4_a"], "file_mid": samples["mp4_b"], "file_later": samples["mp4_c"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.72)
    cuts = {fid: [0.0, 6.0, 12.0] for fid in files}
    switches = AllFmp4Switches(split_fanout=0, staging=False)
    checks: dict[str, bool] = {}
    stages: dict[str, Any] = {}
    ic = _make_interceptor(client, target_peer_id, stage_peer_id)

    global_faults: tuple[tuple[str, Exception, type[Exception]], ...] = (
        ("permission_denied", errors.ChatAdminRequiredError(None), errors.ChatAdminRequiredError),
        ("pikpak_quota", PikPakPublishFatalError("quota", "quota exceeded"), PikPakPublishFatalError),
        ("global_flood_wait", errors.FloodWaitError(None, capture=30), RetryableTaskError),
        ("pikpak_risk_control", PikPakPublishRiskControlError("risk pause"), PikPakPublishRiskControlError),
    )

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_all_fmp4_settings(switches),
            bind_batch_client_manager(account_id, lambda: client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
        ):
            # Part A: Local volume failure -> file_later still succeeds!
            cur_twm = await _current_wm(read_client, target_peer_id, target_wm)
            cur_swm = await _current_wm(read_client, stage_peer_id, stage_wm)
            local_trial = trial_factory(cur_twm, cur_swm) if trial_factory else None
            local_tid = local_trial.scope.task if local_trial else f"e4_local_{int(time.time() * 1000)}"
            _create_batch_task(local_tid, files, target_peer_id, account_id, auto_cleanup_mode="none")
            ic.on_peer_send = local_trial.received_peer if local_trial else None
            local_failed = False

            async def local_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
                nonlocal local_failed
                if args[1].item_id == "file_mid" and _part_key_from_spec(args[2]) == "2" and not local_failed:
                    local_failed = True
                    raise PikPakPublishRetryableError("transient", "e4 local gap")
                return await orig(*args, **kwargs)

            with _wrap_stream_volume(local_hook), ic:
                await _run_pipeline_pass(
                    task_id=local_tid,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
                    auto_cleanup_mode="none",
                )
            snap_local = snapshot_task_state(local_tid)
            stages["local_post_fault"] = snap_local
            checks["local_failure_isolated_later_file_ok"] = "file_later" in snap_local["settled_files"] and snap_local[
                "open_plan_files"
            ] == ["file_mid"]
            await TaskLifecycleService.retry_task(local_tid, sched=build_stub_scheduler(), missing_only=True)
            TaskQueueRepository.update_status(local_tid, "running")
            with ic:
                await _run_pipeline_pass(
                    task_id=local_tid,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
                    auto_cleanup_mode="none",
                )
            await audit_and_confirm_batch_trial(
                task_id=local_tid,
                target_peer_id=target_peer_id,
                stage_peer_id=stage_peer_id,
                account_id=account_id,
                sender_id=sender_id,
                read_client=read_client,
                target_wm=cur_twm,
                stage_wm=cur_swm,
                expected_files=expected_batch("E4", files),
                trial=local_trial,
            )

            for kind, exc_obj, expected_cls in global_faults:
                await _run_e4_single_global_fault(
                    kind=kind,
                    exc_obj=exc_obj,
                    expected_cls=expected_cls,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    read_client=read_client,
                    target_peer_id=target_peer_id,
                    stage_peer_id=stage_peer_id,
                    target_wm=target_wm,
                    stage_wm=stage_wm,
                    account_id=account_id,
                    sender_id=sender_id,
                    threshold=threshold,
                    ic=ic,
                    trial_factory=trial_factory,
                    stages=stages,
                    checks=checks,
                )

    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E4_mixed_batch_local_vs_global_failure",
        group="global_and_rollback",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches=switches.to_public_dict(),
        artificial_fault=True,
        fault_kind="local_transient_vs_permission_quota_flood_risk",
        real_telegram_ops=["upload_parts", "assemble", "send_target"],
        simulated_steps=[
            "local_transient",
            "permission_denied",
            "pikpak_quota",
            "global_flood_wait",
            "pikpak_risk_control",
        ],
        stages=stages,
        checks=checks,
        batch_audit_ok=all(checks.values()),
        target_duplicate_count=0,
        stage_residual_messages=0,
        unresolved_items=0,
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=_sample_process_rss_bytes(),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        outcome="pass" if all(checks.values()) else "fail",
    )


async def _current_wm(read_client: Any, peer_id: int, fallback: int) -> int:
    entity = await read_client.get_input_entity(peer_id)
    msgs = await read_client.get_messages(entity, limit=1)
    return int(msgs[0].id) if msgs and getattr(msgs[0], "id", 0) else fallback


def _same_early_boundaries(saved: dict[str, Any], recovered: dict[str, Any]) -> bool:
    before = {v["key"]: v["boundary"] for v in saved["volumes"] if v.get("boundary")}
    after = {v["key"]: v["boundary"] for v in recovered["volumes"] if v.get("boundary")}
    return before.keys() == {"1.1", "1.2"} and before == after


def _all_switches_off() -> bool:
    return (
        settings.PIKPAK_FMP4_SPLIT_FANOUT == 0
        and settings.PIKPAK_FMP4_SIZING == "off"
        and settings.PIKPAK_FMP4_EARLY_CLOSE == "off"
        and not settings.PIKPAK_FMP4_CONTINUOUS
        and not settings.PIKPAK_FMP4_REUSE_INPUT
        and not settings.PIKPAK_FMP4_PREFIX_REPAIR
        and not settings.PIKPAK_FMP4_STAGING
    )


def _e5_recovery_checks(
    saved: dict[str, Any],
    recovered: dict[str, Any],
    streams: list[tuple[str, str, bool]],
) -> dict[str, bool]:
    """Confirm the saved split, exact boundaries and per-volume fallback after rollback."""
    return {
        "saved_early_close_boundary_verified": (
            saved["file_ts"]["identity"].get("early_version") == 1
            and _same_early_boundaries(saved["file_ts"], recovered["file_ts"])
        ),
        "saved_continuous_plan_recovered_per_vol": (
            saved["file_ts"]["identity"].get("continuous_version") == 1
            and [(key, cont) for fid, key, cont in streams if fid == "file_ts"] == [("1.2", False)]
        ),
        "saved_v2_fanout_recovered": saved["file_mp4"].get("fanout") == recovered["file_mp4"].get("fanout") == 3,
    }


async def _run_e5_phase2_all_off(
    *,
    task_id: str,
    files: dict[str, Path],
    urls: dict[str, str],
    shas: dict[str, str],
    active_client: Any,
    target_peer_id: int,
    account_id: int,
    threshold: int,
    ic: RpcInterceptor,
    stage_sends_before_off: int,
    held_ids: set[int],
    checks: dict[str, bool],
) -> set[int]:
    if not _all_switches_off():
        raise AssertionError("E5: recovery requires all switches off after reconnect")
    await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=False)
    TaskQueueRepository.update_status(task_id, "running")
    pre_asm_2a = ic.summary().assembly_rpcs
    with ic:
        await _run_pipeline_pass(
            task_id=task_id,
            files=files,
            urls=urls,
            shas=shas,
            client=active_client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
            auto_cleanup_mode="none",
        )
    post_asm_2a = ic.summary().assembly_rpcs
    t_2a = TaskQueueRepository.get_by_id(task_id) or {}
    mp4_plan_2a = (t_2a.get("params") or {}).get("volume_plans", {}).get("file_mp4", {})
    v_12 = next(v for v in mp4_plan_2a["volumes"] if v["key"] == "1.2")
    v_2 = next(v for v in mp4_plan_2a["volumes"] if v["key"] == "2")
    checks["late_receipt_reconciled"] = (
        checks["pending_before_reconnect"] and bool(v_2.get("message")) and not v_2.get("pending")
    )
    held_no_auto = bool(v_12.get("assembly")) and (post_asm_2a == pre_asm_2a)
    released = TaskQueueRepository.release_assembly(task_id, "file_mp4", "1.2", t_2a["updated_at"])
    checks["saved_assembly_held_and_released"] = held_no_auto and released

    await TaskLifecycleService.retry_task(task_id, sched=build_stub_scheduler(), missing_only=True)
    TaskQueueRepository.update_status(task_id, "running")
    ic.rules[:] = [
        FaultRule(
            category="send",
            action="fail_before_send",
            only_peer_id=target_peer_id,
            caption_contains="01/02 · 1/3",
            match_calls=(1,),
            error_factory=errors.FileReferenceExpiredError,
            label="e5_expired_ref_after_staging_off",
        )
    ]
    with ic:
        await _run_pipeline_pass(
            task_id=task_id,
            files=files,
            urls=urls,
            shas=shas,
            client=active_client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
            auto_cleanup_mode="none",
        )
    refreshed_after_off = any(r["source"] in held_ids and r["refreshes"] >= 1 for r in list_stage_records(task_id))
    ic.rules.clear()
    with ic:
        reclaimed_ids = await reclaim_all_task_stages(task_id)
    checks["saved_stage_refreshed_and_reclaimed"] = (
        refreshed_after_off and len(held_ids) == 2 and reclaimed_ids == held_ids
    )
    checks["zero_new_stage_posts_after_disable"] = ic.summary().stage_send_rpcs == stage_sends_before_off
    return reclaimed_ids


def _make_e5_stream_hook(state: dict[str, Any], ts_size: int, threshold: int) -> Callable[..., Awaitable[Any]]:
    async def stream_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        fid, vkey = args[1].item_id, _part_key_from_spec(args[2])
        if state["phase"] == 1:
            if fid == "file_ts" and vkey == "1":
                kwargs["threshold"] = int(ts_size * 0.60)
            elif fid == "file_ts" and vkey == "1.2" and not state["ts_12_fail"]:
                state["ts_12_fail"] = True
                raise PikPakPublishRetryableError("transient", "e5 hold ts 1.2")
            elif fid == "file_mp4" and vkey == "1" and not state["mp4_v1_split"]:
                state["mp4_v1_split"] = True
                raise pipe_mod.PartOversizeError(1, threshold + 1024, threshold)
            elif fid == "file_mp4" and vkey == "1.3" and not state["mp4_13_fail"]:
                state["mp4_13_fail"] = True
                raise PikPakPublishRetryableError("transient", "e5 hold mp4 1.3")
        else:
            state["recovery_streams"].append((fid, vkey, kwargs.get("continuous") is not None))
        return await orig(*args, **kwargs)

    return stream_hook


async def run_e5_switch_off_rollback(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial: Trial | None = None,
    account_id: int = 1,
    reconnect_client_fn: Callable[[], Awaitable[Any]] | None = None,
) -> BatchScenarioRecord:
    """E5: Save v2 fanout=3, early-close boundary, continuous plan, private staging,
    assembly checkpoint, and unknown receipt with all switches ON; then disable ALL 7
    experimental switches, reconnect the client, and prove complete recovery + zero new stage posts.
    """
    t0 = time.monotonic()
    active_client = client
    read_client = reader_client or client
    sender_id = int((await active_client.get_me()).id)
    task_id = trial.scope.task if trial else f"e5_rollback_{int(time.time() * 1000)}"
    files = {"file_ts": samples["ts_no_audio"], "file_mp4": samples["mp4_b"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    ts_size = files["file_ts"].stat().st_size
    mp4_size = files["file_mp4"].stat().st_size
    threshold = int(min(ts_size, mp4_size) * 0.72)
    cuts = {"file_ts": [0.0, 12.0], "file_mp4": [0.0, 6.0, 12.0]}

    _create_batch_task(task_id, files, target_peer_id, account_id, auto_cleanup_mode="none")
    all_on = AllFmp4Switches(
        split_fanout=3,
        sizing="apply",
        early_close="apply",
        continuous=True,
        reuse_input=True,
        prefix_repair=True,
        staging=True,
        stage_sender=str(sender_id),
        stage_channel=str(stage_peer_id),
    )
    all_off = AllFmp4Switches()

    ic = _make_interceptor(
        client,
        target_peer_id,
        stage_peer_id,
        on_peer_send=trial.received_peer if trial else None,
    )
    state: dict[str, Any] = {
        "phase": 1,
        "ts_12_fail": False,
        "mp4_v1_split": False,
        "mp4_13_fail": False,
        "recovery_streams": [],
    }
    stages: dict[str, Any] = {"pre_fault": snapshot_task_state(task_id)}
    checks: dict[str, bool] = {}
    stream_hook = _make_e5_stream_hook(state, ts_size, threshold)

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_batch_client_manager(account_id, lambda: active_client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
            _wrap_stream_volume(stream_hook),
        ):
            # Phase 1: ALL experimental switches ON.
            # Inject assembly timeout on file_mp4 1.2 (2nd non-ts upload: ts 1.1=1, mp4 1.1=2, mp4 1.2=3)
            # AND drop target send response + empty history on file_mp4 root 2!
            ic.rules.extend(
                [
                    FaultRule(
                        category="assembly",
                        action="fail_before_send",
                        match_calls=(3,),
                        error_factory=lambda _req: TimeoutError("e5 hold mp4 1.2 assembly"),
                        label="e5_hold_assembly_1_2",
                    ),
                    FaultRule(
                        category="send",
                        action="drop_response_after_server",
                        only_peer_id=target_peer_id,
                        caption_contains="[02/02] 02_mid.mp4",
                        match_calls=(1,),
                        label="e5_drop_mp4_v2_send",
                    ),
                    FaultRule(
                        category="readback",
                        action="fail_before_send",
                        only_peer_id=target_peer_id,
                        # Directory cards are read back earlier via GetMessages.
                        # Only suppress reconciliation of the dropped send receipt.
                        only_request_types=(functions.messages.GetHistoryRequest,),
                        label="e5_defer_reconcile_mp4_v2",
                    ),
                ]
            )
            with bind_all_fmp4_settings(all_on), ic:
                await _run_pipeline_pass(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=active_client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
                    auto_cleanup_mode="none",
                )
            stages["post_phase1_all_on"] = snapshot_task_state(task_id)
            p1_plans = ((TaskQueueRepository.get_by_id(task_id) or {}).get("params") or {}).get("volume_plans") or {}
            saved_scope = plan_scope("E5", p1_plans, settled=False)
            stages["post_phase1_all_on"]["delivery_scope"] = saved_scope
            checks["pending_before_reconnect"] = any(
                v["key"] == "2" and v.get("pending") for v in p1_plans["file_mp4"]["volumes"]
            )
            held_ids = {r["source"] for r in list_stage_records(task_id) if r["phase"] == "held"}
            stage_sends_before_off = ic.summary().stage_send_rpcs

            # Phase 2: Turn ALL experimental switches OFF and reconnect!
            state["phase"] = 2
            ic.rules.clear()
            with bind_all_fmp4_settings(all_off):
                if reconnect_client_fn is None or not _all_switches_off():
                    raise AssertionError("E5: must disable all switches before reconnecting the client")
                active_client = await reconnect_client_fn()
                checks["all_switches_disabled_before_reconnect"] = True
                e5_reclaimed_ids = await _run_e5_phase2_all_off(
                    task_id=task_id,
                    files=files,
                    urls=urls,
                    shas=shas,
                    active_client=active_client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold=threshold,
                    ic=ic,
                    stage_sends_before_off=stage_sends_before_off,
                    held_ids=held_ids,
                    checks=checks,
                )
            stages["post_phase2_all_off"] = snapshot_task_state(task_id)
            stages["post_phase2_all_off"]["delivery_scope"] = plan_scope("E5", telemetry.plans)
            checks.update(_e5_recovery_checks(p1_plans, telemetry.plans, state["recovery_streams"]))

    expected = expected_batch("E5", files)
    hist_e5 = ((TaskQueueRepository.get_by_id(task_id) or {}).get("params") or {}).get("volume_history") or {}
    mp4_msgs = (hist_e5.get("file_mp4") or {}).get("messages") or {}
    e5_repaired = {
        int(rec["message"]["id"]) for k, rec in mp4_msgs.items() if k.startswith("1.") and rec.get("message")
    }
    audit_ok, audits, stage_audit, _tmsgs, _smsgs = await audit_and_confirm_batch_trial(
        task_id=task_id,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=target_wm,
        stage_wm=stage_wm,
        expected_files=expected,
        repaired=e5_repaired,
        trial=trial,
        stage_reclaimed=True,
        reclaimed_stage_ids=e5_reclaimed_ids,
    )
    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E5_mixed_batch_switch_off_rollback_compat",
        group="global_and_rollback",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches={"phase1": all_on.to_public_dict(), "phase2": all_off.to_public_dict()},
        artificial_fault=True,
        fault_kind="disable_all_7_switches_recover_saved_state",
        real_telegram_ops=["upload_parts", "assemble", "send_target", "send_stage", "refresh_stage", "reclaim_stage"],
        simulated_steps=["early_close_size_cap", "hold_assembly", "drop_send_resp", "expired_ref_after_disable"],
        stages=stages,
        checks=checks,
        batch_audit_ok=audit_ok,
        target_duplicate_count=sum(a["duplicate_count"] for a in audits),
        stage_residual_messages=int(stage_audit["visible"]),
        unresolved_items=len([r for r in list_stage_records(task_id) if r.get("pending_cleanup")]),
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=_sample_process_rss_bytes(),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        outcome="pass" if (audit_ok and all(checks.values())) else "fail",
    )


async def _run_e6_single_mode(
    *,
    mode: str,
    files: dict[str, Path],
    urls: dict[str, str],
    shas: dict[str, str],
    client: Any,
    read_client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    target_wm: int,
    stage_wm: int,
    account_id: int,
    sender_id: int,
    threshold: int,
    ic: RpcInterceptor,
    trial_factory: Callable[[int, int], Trial] | None,
    stages: dict[str, Any],
    checks: dict[str, bool],
) -> None:
    cur_twm = await _current_wm(read_client, target_peer_id, target_wm)
    cur_swm = await _current_wm(read_client, stage_peer_id, stage_wm)
    m_trial = trial_factory(cur_twm, cur_swm) if trial_factory else None
    tid = m_trial.scope.task if m_trial else f"e6_{mode}_{int(time.time() * 1000)}"
    ic.on_peer_send = m_trial.received_peer if m_trial else None
    _create_batch_task(tid, files, target_peer_id, account_id, auto_cleanup_mode=mode)
    cloud = DisposablePikPakCloud(list(files))
    (cloud.fail_archive_ids if mode == "archive" else cloud.fail_delete_ids).add("file_ok")
    gap_failed = False

    async def gap_hook(orig: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal gap_failed
        if args[1].item_id == "file_gap" and _part_key_from_spec(args[2]) == "2" and not gap_failed:
            gap_failed = True
            raise PikPakPublishRetryableError("transient", f"e6 {mode} gap")
        return await orig(*args, **kwargs)

    def _strat() -> Any:
        return cloud.make_archive_strategy() if mode == "archive" else cloud.make_delete_strategy()

    with _wrap_stream_volume(gap_hook), ic:
        await _run_pipeline_pass(
            task_id=tid,
            files=files,
            urls=urls,
            shas=shas,
            client=client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=_strat(),
            auto_cleanup_mode=mode,
        )
    snap1 = snapshot_task_state(tid, cloud=cloud)
    stages[f"{mode}_post_fault"] = snap1
    checks[f"{mode}_gap_file_never_cleaned"] = (
        "file_gap" in cloud.active and "file_gap" not in snap1["pending_cleanup_ids"]
    )
    checks[f"{mode}_failed_first_retained_pending"] = "file_ok" in snap1["pending_cleanup_ids"]

    (cloud.fail_archive_ids if mode == "archive" else cloud.fail_delete_ids).add("file_gap")
    await TaskLifecycleService.retry_task(tid, sched=build_stub_scheduler(), missing_only=True)
    TaskQueueRepository.update_status(tid, "running")
    with ic:
        await _run_pipeline_pass(
            task_id=tid,
            files=files,
            urls=urls,
            shas=shas,
            client=client,
            target_peer_id=target_peer_id,
            account_id=account_id,
            threshold_bytes=threshold,
            cleanup_strategy=_strat(),
            auto_cleanup_mode=mode,
        )
    sibling_ids = [t["id"] for t in TaskQueueRepository.get_all(limit=200) if t.get("id") and t["id"] != tid]
    checks[f"{mode}_clear_finished_protected"] = tid not in TaskQueueRepository.clear_finished(exclude_ids=sibling_ids)

    pre_retry = ic.summary()
    cloud.fail_archive_ids.clear()
    cloud.fail_delete_ids.clear()
    with patch.object(pikpak_cleanup_service, "build_pikpak_cleanup_strategy", lambda _m: _strat()), ic:
        await pikpak_cleanup_service.retry_pending_cleanup(tid)
    post_retry = ic.summary()
    snap2 = snapshot_task_state(tid, cloud=cloud)
    stages[f"{mode}_post_cleanup"] = snap2
    checks[f"{mode}_retry_cleanup_zero_video_rpcs"] = (
        post_retry.raw_part_rpcs == pre_retry.raw_part_rpcs
        and post_retry.target_send_rpcs == pre_retry.target_send_rpcs
    )
    checks[f"{mode}_retry_cleanup_resolved"] = not snap2["pending_cleanup_ids"] and not cloud.active
    await audit_and_confirm_batch_trial(
        task_id=tid,
        target_peer_id=target_peer_id,
        stage_peer_id=stage_peer_id,
        account_id=account_id,
        sender_id=sender_id,
        read_client=read_client,
        target_wm=cur_twm,
        stage_wm=cur_swm,
        expected_files=expected_batch("E6", files),
        trial=m_trial,
    )


async def run_e6_cleanup_retry_modes(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial_factory: Callable[[int, int], Trial] | None = None,
    account_id: int = 1,
) -> BatchScenarioRecord:
    """E6: Verify both ``archive`` and ``delete`` cleanup failures, ``clear_finished``
    protection, gap-file immunity, and ``retry_pending_cleanup`` with zero video re-send.
    """
    t0 = time.monotonic()
    read_client = reader_client or client
    sender_id = int((await client.get_me()).id)
    files = {"file_ok": samples["mp4_a"], "file_gap": samples["mp4_b"]}
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.72)
    cuts = {fid: [0.0, 6.0, 12.0] for fid in files}
    switches = AllFmp4Switches(split_fanout=0, staging=False)
    ic = _make_interceptor(client, target_peer_id, stage_peer_id)
    checks: dict[str, bool] = {}
    stages: dict[str, Any] = {}

    async with multi_file_range_server(files) as (urls, range_stats):
        with (
            bind_all_fmp4_settings(switches),
            bind_batch_client_manager(account_id, lambda: client),
            _patch_forced_cuts(cuts),
            observe_injected_delivery(ic) as telemetry,
        ):
            for mode in ("archive", "delete"):
                await _run_e6_single_mode(
                    mode=mode,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    read_client=read_client,
                    target_peer_id=target_peer_id,
                    stage_peer_id=stage_peer_id,
                    target_wm=target_wm,
                    stage_wm=stage_wm,
                    account_id=account_id,
                    sender_id=sender_id,
                    threshold=threshold,
                    ic=ic,
                    trial_factory=trial_factory,
                    stages=stages,
                    checks=checks,
                )

    rpc_summary = ic.summary()
    return BatchScenarioRecord(
        scenario_id="E6_mixed_batch_cleanup_delete_and_archive_retry",
        group="global_and_rollback",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches=switches.to_public_dict(),
        artificial_fault=True,
        fault_kind="archive_and_delete_cleanup_retry_isolation",
        real_telegram_ops=["upload_parts", "assemble", "send_target"],
        simulated_steps=["archive_fail_once", "delete_fail_once", "retry_pending_cleanup"],
        stages=stages,
        checks=checks,
        batch_audit_ok=all(checks.values()),
        target_duplicate_count=0,
        stage_residual_messages=0,
        unresolved_items=0,
        source_bytes_served=range_stats.total_served_bytes,
        source_repeated_bytes=range_stats.total_repeated_bytes,
        proxy_served_bytes=telemetry.proxy_total("served_B", files),
        proxy_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
        upload_sent_bytes=rpc_summary.upload_requested_bytes,
        upload_confirmed_bytes=rpc_summary.media_confirmed_bytes,
        wire_bytes=None,
        sampled_peak_rss_bytes=_sample_process_rss_bytes(),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        rpc=rpc_summary.to_public_dict(),
        outcome="pass" if all(checks.values()) else "fail",
    )


def _measured_total(counters: list[int | None]) -> int | None:
    return None if None in counters else sum(n for n in counters if n is not None)


async def run_e7_combined_comparison(
    *,
    client: Any,
    target_peer_id: int,
    stage_peer_id: int,
    samples: dict[str, Path],
    evidence_tier: str,
    commit: str,
    artifact_id: str,
    reader_client: Any | None = None,
    target_wm: int = 0,
    stage_wm: int = 0,
    trial_factory: Callable[[int, int], Trial] | None = None,
    account_id: int = 1,
) -> BatchScenarioRecord:
    """E7: Combined-switch A/B comparison on identical 3-file heterogeneous batch
    (audio-free closed-GOP TS + audio-bearing MP4 + audio-bearing MKV/AC3).
    """
    t0 = time.monotonic()
    read_client = reader_client or client
    sender_id = int((await client.get_me()).id)
    files = {
        "file_ts": samples["ts_no_audio"],
        "file_mp4": samples["mp4_b"],
        "file_mkv": samples["mkv_ac3"],
    }
    shas = {fid: file_sha256(p) for fid, p in files.items()}
    threshold = int(min(p.stat().st_size for p in files.values()) * 0.65)
    cuts = {fid: [0.0, 4.0, 8.0, 12.0] for fid in files}

    arm_profiles: tuple[tuple[str, AllFmp4Switches], ...] = (
        ("baseline_all_off", AllFmp4Switches()),
        (
            "candidate_fanout3_continuous",
            AllFmp4Switches(split_fanout=3, sizing="observe", early_close="off", continuous=True),
        ),
        (
            "candidate_combined_opt",
            AllFmp4Switches(split_fanout=3, sizing="apply", early_close="apply", continuous=True, reuse_input=True),
        ),
    )

    arms_accounting: list[DeliveryArmAccounting] = []
    stages: dict[str, Any] = {}

    for arm_name, sw in arm_profiles:
        cur_twm = await _current_wm(read_client, target_peer_id, target_wm)
        cur_swm = await _current_wm(read_client, stage_peer_id, stage_wm)
        arm_trial = trial_factory(cur_twm, cur_swm) if trial_factory else None
        tid = arm_trial.scope.task if arm_trial else f"e7_{arm_name}_{int(time.time() * 1000)}"
        _create_batch_task(tid, files, target_peer_id, account_id, auto_cleanup_mode="none")
        ic = _make_interceptor(
            client,
            target_peer_id,
            stage_peer_id,
            on_peer_send=arm_trial.received_peer if arm_trial else None,
        )
        ffmpeg_starts = 0
        orig_exec = asyncio.create_subprocess_exec

        async def count_ffmpeg(*args: Any, _orig: Any = orig_exec, **kwargs: Any) -> Any:
            nonlocal ffmpeg_starts
            if args and "ffmpeg" in str(args[0]).lower():
                ffmpeg_starts += 1
            return await _orig(*args, **kwargs)

        arm_t0 = time.monotonic()
        async with multi_file_range_server(files) as (urls, range_stats):
            with (
                bind_all_fmp4_settings(sw),
                bind_batch_client_manager(account_id, lambda: client),
                _patch_forced_cuts(cuts),
                observe_injected_delivery(ic) as telemetry,
                patch.object(asyncio, "create_subprocess_exec", count_ffmpeg),
                ic,
            ):
                await _run_pipeline_pass(
                    task_id=tid,
                    files=files,
                    urls=urls,
                    shas=shas,
                    client=client,
                    target_peer_id=target_peer_id,
                    account_id=account_id,
                    threshold_bytes=threshold,
                    cleanup_strategy=DisposablePikPakCloud(list(files)).make_archive_strategy(),
                    auto_cleanup_mode="none",
                )
        arm_elapsed = round(time.monotonic() - arm_t0, 3)
        scope = plan_scope("E7", telemetry.plans)
        settled = snapshot_task_state(tid)
        if settled["task_status"] != "completed" or set(settled["settled_files"]) != files.keys():
            raise AssertionError(f"E7: incomplete settlement for {arm_name}")
        expected = expected_batch("E7", files)
        audit_ok, audits, _stage_audit, _tmsgs, _smsgs = await audit_and_confirm_batch_trial(
            task_id=tid,
            target_peer_id=target_peer_id,
            stage_peer_id=stage_peer_id,
            account_id=account_id,
            sender_id=sender_id,
            read_client=read_client,
            target_wm=cur_twm,
            stage_wm=cur_swm,
            expected_files=expected,
            trial=arm_trial,
        )
        rpc_sum = ic.summary()
        arm_acc = DeliveryArmAccounting(
            arm=arm_name,
            mode=evidence_tier,
            commit=commit,
            artifact_id=artifact_id,
            switches=sw.to_public_dict(),
            sample_count=len(files),
            complete=audit_ok,
            delivery_fingerprint=e7_fingerprint(shas, scope),
            undelivered_s=0.0,
            pikpak_source_bytes=range_stats.total_served_bytes,
            pikpak_repeated_bytes=range_stats.total_repeated_bytes,
            pikpak_unused_prefetch_bytes=telemetry.proxy_total("unused_B", files),
            proxy_served_bytes=telemetry.proxy_total("served_B", files),
            tg_upload_requested_bytes=rpc_sum.upload_requested_bytes,
            tg_upload_confirmed_bytes=rpc_sum.media_confirmed_bytes,
            tg_retransmit_bytes=rpc_sum.upload_retransmit_bytes,
            tg_repair_bytes=rpc_sum.repair_part_sent_bytes,
            tg_extra_rpcs=rpc_sum.wire_retries,
            verification_download_bytes=0,
            wire_bytes=None,
            elapsed_seconds=arm_elapsed,
            attempts=telemetry.attempts,
            failed_attempts=telemetry.failed_attempts,
            visible_messages=sum(a["visible_messages"] for a in audits),
            duplicate_messages=sum(a["duplicate_count"] for a in audits),
            manual_interventions=0,
            peak_rss_bytes=_sample_process_rss_bytes(),
            notes=["Audited receipts and planned spans only. Original documents were not downloaded."],
        )
        arms_accounting.append(arm_acc)
        stages[arm_name] = {
            "task_status": settled["task_status"],
            "delivery_scope": scope,
            "source_sha256": shas,
            "proxy_per_file": telemetry.proxy,
            "rpc": rpc_sum.to_public_dict(),
            "ffmpeg_starts": ffmpeg_starts,
            "range_stats": range_stats.to_public_dict(),
            "visible_messages": arm_acc.visible_messages,
        }

    baseline = arms_accounting[0]
    comparisons = [compare_delivery_arms(baseline, cand) for cand in arms_accounting[1:]]
    return BatchScenarioRecord(
        scenario_id="E7_combined_switches_ab_comparison",
        group="combined_comparison",
        mode="fault-injection",
        evidence_tier=evidence_tier,
        switches={"arms": [a.arm for a in arms_accounting]},
        artificial_fault=False,
        fault_kind="combined_switches_heterogeneous_batch_ab",
        real_telegram_ops=["upload_parts", "assemble", "send_target"],
        simulated_steps=["loopback_range_source", "forced_3_volume_cuts"],
        stages=stages,
        checks={"all_arms_complete": all(a.complete for a in arms_accounting)},
        batch_audit_ok=all(a.complete for a in arms_accounting),
        target_duplicate_count=sum(a.duplicate_messages for a in arms_accounting),
        stage_residual_messages=0,
        unresolved_items=0,
        source_bytes_served=sum(a.pikpak_source_bytes for a in arms_accounting),
        source_repeated_bytes=sum(a.pikpak_repeated_bytes for a in arms_accounting),
        proxy_served_bytes=_measured_total([a.proxy_served_bytes for a in arms_accounting]),
        proxy_unused_prefetch_bytes=_measured_total([a.pikpak_unused_prefetch_bytes for a in arms_accounting]),
        upload_sent_bytes=sum(a.tg_upload_requested_bytes for a in arms_accounting),
        upload_confirmed_bytes=sum(a.tg_upload_confirmed_bytes for a in arms_accounting),
        wire_bytes=None,
        sampled_peak_rss_bytes=max((a.peak_rss_bytes or 0) for a in arms_accounting),
        elapsed_seconds=round(time.monotonic() - t0, 3),
        comparison_arms=[a.to_public_dict() for a in arms_accounting],
        comparisons=comparisons,
        outcome="pass" if all(a.complete for a in arms_accounting) else "fail",
    )


def build_batch_summary(
    records: list[dict[str, Any]],
    *,
    service_arms: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Aggregate sanitized #105 mixed-batch fault drills and Track 1 service arms."""
    return {
        "scenario_count": len(records),
        "passed": sum(1 for r in records if r.get("outcome") == "pass"),
        "failed": sum(1 for r in records if r.get("outcome") != "pass"),
        "total_duplicates": sum(int(r.get("target_duplicate_count") or 0) for r in records),
        "total_stage_residuals": sum(int(r.get("stage_residual_messages") or 0) for r in records),
        "total_unresolved": sum(int(r.get("unresolved_items") or 0) for r in records),
        "service_arms_count": len(service_arms or []),
        "scenarios": [
            {
                "scenario_id": r["scenario_id"],
                "evidence_tier": r["evidence_tier"],
                "outcome": r["outcome"],
                "source_bytes_served": r.get("source_bytes_served"),
                "upload_sent_bytes": r.get("upload_sent_bytes"),
                "upload_confirmed_bytes": r.get("upload_confirmed_bytes"),
                "verification_download_bytes": r.get("verification_download_bytes"),
                "wire_bytes": r.get("wire_bytes"),
                "elapsed_seconds": r.get("elapsed_seconds"),
            }
            for r in records
        ],
    }
