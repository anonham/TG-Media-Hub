"""Volumes (#104) isolated experiment runner: dynamic sizing, early close, continuous read & playback quality.

Runs identical verification logic in two strictly separated modes:
- offline (against FakeMtprotoServer in unit/regression tests), and
- authorized live runs (against dedicated test sessions, isolated scratch DB,
  and RoundLedger-tracked target channel cleanup).

Never modifies production routes, never registers test control endpoints in ``app/``,
and never leaks credentials, tokens, channel IDs, or private paths into public reports.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import itertools
import logging
import math
import secrets
import struct
import subprocess
import time
from collections.abc import Callable
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from fractions import Fraction
from pathlib import Path
from typing import Any
from unittest.mock import patch

import psutil
from telethon.tl import functions

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe_mod
from app.core.fmp4_early_close import BoundaryReader
from app.core.fmp4_transfer import SlowVolumeError
from app.core.iso_bmff.fragmented import Fmp4PartPlan, _iter_iso_boxes
from app.core.pipeline.engines.pikpak import engine as pikpak_engine_mod
from app.core.pipeline.engines.pikpak import fmp4 as fmp4_mod
from app.core.pipeline.interfaces import DEFAULT_TASK_STORE
from app.core.pipeline.models import BreathingPolicy, PublishContext, PublishItem
from app.core.scheduler import UploadPausedError
from app.db.task_repository import TaskQueueRepository
from app.services.task_lifecycle_service import _volume_retry_patch

from .delivery_journal import Trial
from .env_gate import isolated_env
from .media_quality import verify_volume_sequence_quality
from .range_source import impaired_loopback_range_server
from .receipts import inventory_for
from .reporting import (
    parse_fmp4_continuous_logs,
    parse_fmp4_early_close_logs,
    parse_fmp4_proxy_logs,
    parse_fmp4_sizing_logs,
)
from .rpc_faults import FaultRule, RpcEvent, RpcInterceptor
from .target_verify import download_original_document, verify_target_messages

logger = logging.getLogger(__name__)

_FAST_BREATHING = BreathingPolicy(
    min_floor_s=0.0,
    jitter_s=0.0,
    poll_s=0.05,
    enabled=False,
    retry_backoff_s=(0.05, 0.1),
)


@dataclass
class VolumeScenarioRecord:
    """Sanitized single-scenario report matching #85 and #104 deliverables."""

    scenario_id: str
    group: str
    mode: str
    evidence_tier: str
    container: str
    tracks: str
    network_profile: str
    switches: dict[str, Any]
    hit_status: str  # hit | observed_only | fallback | not_applicable | control
    fallback_reason: str
    artificial_fault: bool
    interventions: list[str]
    quality_requested: bool
    expired_403_count: int
    fresh_requests: int
    premium_wait_before_commit: bool
    interception_points: list[str]
    sample_sha256: str
    sample_size_bytes: int
    threshold_bytes: int
    planned_parts: int
    suggested_parts: list[int]
    applied_parts: list[int]
    delivered_parts: int
    undelivered_s: float
    gaps: int
    secondary_splits: int
    nested_splits: int
    sizing_modes: list[str]
    false_aborts: int
    ffmpeg_starts: int
    continuous_shared: bool
    source_range_requests: int
    source_bytes_read: int
    source_repeat_bytes: int
    proxy_served_bytes: int
    unused_prefetch_bytes: int
    upload_sent_bytes: int
    upload_confirmed_bytes: int
    verification_download_bytes: int
    wire_bytes: int | None
    early_close_candidates: int
    early_close_committed: bool
    early_close_reason: str
    early_close_candidate_s: float | None
    early_close_keep_bytes: int
    early_close_confirmed_bytes: int
    early_close_no_oob_bytes: bool
    early_close_reopen_distinct_file_id: bool
    sparse_skipped_delivered_middle: bool | None
    pause_preserved_prior_volume: bool | None
    duplicate_count: int
    elapsed_seconds: float
    sampled_peak_rss_bytes: int
    target_audit: dict[str, Any]
    rpc: dict[str, Any]
    quality_report: dict[str, Any] | None = None
    delivery_sha256: str = ""
    outcome: str = "pass"
    notes: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def _run_ffmpeg(cmd: list[str], *, timeout: int = 180) -> bytes:
    res = subprocess.run(cmd, capture_output=True, timeout=timeout, check=True, env=isolated_env())
    return res.stdout


def _file_size_and_sha256(path: Path) -> tuple[int, str]:
    size = path.stat().st_size
    with path.open("rb") as fh:
        return size, hashlib.file_digest(fh, "sha256").hexdigest()


def _file_sha256(path: Path) -> str:
    return _file_size_and_sha256(path)[1]


def make_synthetic_sample(
    dest: Path,
    *,
    duration_s: int = 12,
    width: int = 384,
    height: int = 216,
    fps: int = 30,
    gop: int = 30,
    b_frames: int = 0,
    video_bitrate: str = "1800k",
    video_codec: str = "libx264",
    audio_codecs: tuple[str, ...] = (),
    extra_video_args: tuple[str, ...] = (),
    vf: str | None = None,
) -> tuple[Path, int, str]:
    """Generate one deterministic synthetic sample for the #104 container/track matrix."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        return dest, dest.stat().st_size, _file_sha256(dest)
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
    for idx, _ in enumerate(audio_codecs):
        cmd.extend(["-f", "lavfi", "-i", f"sine=frequency={440 + idx * 110}:sample_rate=48000:duration={duration_s}"])
    cmd.extend(["-map", "0:v:0"])
    for idx, _ in enumerate(audio_codecs):
        cmd.extend(["-map", f"{idx + 1}:a:0"])
    if vf:
        cmd.extend(["-vf", vf])
    else:
        cmd.extend(["-vf", "noise=alls=30:allf=t"])
    cmd.extend(
        ["-c:v", video_codec, "-preset", "ultrafast", "-g", str(gop), "-b:v", video_bitrate, "-pix_fmt", "yuv420p"]
    )
    if video_codec == "libx264":
        cmd.extend(["-sc_threshold", "0", "-bf", str(b_frames)])
        if "-x264-params" not in extra_video_args:
            cmd.extend(["-flags", "+cgop"])
    cmd.extend(extra_video_args)
    for idx, acodec in enumerate(audio_codecs):
        cmd.extend([f"-c:a:{idx}", acodec, f"-b:a:{idx}", "128k"])
    if audio_codecs:
        cmd.append("-shortest")
    if dest.suffix.lower() == ".mp4":
        cmd.extend(["-movflags", "+faststart"])
    cmd.extend(["-threads", "2", str(dest)])
    _run_ffmpeg(cmd)
    return dest, dest.stat().st_size, _file_sha256(dest)


def generate_matrix_samples(root: Path, *, live: bool = False, only: str | None = None) -> dict[str, Path]:
    """Build deterministic TS / MP4 / MKV samples (compact offline and budget-bounded live Track 2)."""
    w, h, br, dur = (640, 360, "1800k", 12) if live else (384, 216, "1800k", 12)
    specs: dict[str, dict[str, Any]] = {
        # A small InputFile is staged entirely before any RPC. D6 needs a
        # retained prefix above the 10 MiB streaming threshold.
        "ts_premium": dict(
            name="ts_premium.ts",
            duration_s=12,
            width=1280,
            height=720,
            fps=30,
            gop=30,
            b_frames=0,
            video_bitrate="15000k",
        ),
        "ts_no_audio_1s": dict(
            name="ts_no_audio_1s.ts", duration_s=dur, width=w, height=h, fps=30, gop=30, b_frames=0, video_bitrate=br
        ),
        "ts_no_audio_2s": dict(
            name="ts_no_audio_2s.ts", duration_s=dur, width=w, height=h, fps=25, gop=50, b_frames=0, video_bitrate=br
        ),
        "ts_audio_bf": dict(
            name="ts_audio_bf.ts",
            duration_s=dur,
            width=w,
            height=h,
            fps=30,
            gop=30,
            b_frames=2,
            video_bitrate=br,
            audio_codecs=("aac",),
        ),
        "mp4_audio_bf": dict(
            name="mp4_audio_bf.mp4",
            duration_s=dur,
            width=w,
            height=h,
            fps=30,
            gop=30,
            b_frames=2,
            video_bitrate=br,
            audio_codecs=("aac",),
        ),
        "mkv_ac3": dict(
            name="mkv_ac3.mkv",
            duration_s=dur,
            width=w,
            height=h,
            fps=30,
            gop=30,
            b_frames=2,
            video_bitrate=br,
            audio_codecs=("ac3",),
        ),
        "ts_multitrack": dict(
            name="ts_multitrack.ts",
            duration_s=12,
            width=w,
            height=h,
            fps=25,
            gop=50,
            b_frames=0,
            video_bitrate=br,
            audio_codecs=("aac", "mp2"),
        ),
        "ts_hevc": dict(
            name="ts_hevc.ts",
            duration_s=12,
            width=384,
            height=216,
            fps=25,
            gop=50,
            b_frames=0,
            video_bitrate="1200k",
            video_codec="libx265",
            extra_video_args=(
                "-x265-params",
                "log-level=error:keyint=50:min-keyint=50:scenecut=0:no-open-gop=1:bframes=0",
            ),
        ),
        "ts_vfr": dict(
            name="ts_vfr.ts",
            duration_s=12,
            width=384,
            height=216,
            fps=25,
            gop=27,
            b_frames=0,
            video_bitrate="1200k",
            vf=r"select=not(eq(mod(n\,10)\,3))",
            extra_video_args=("-fps_mode", "vfr"),
        ),
        "mp4_open_gop": dict(
            name="mp4_open_gop.mp4",
            duration_s=12,
            width=384,
            height=216,
            fps=25,
            gop=50,
            b_frames=2,
            video_bitrate="1200k",
            extra_video_args=("-preset", "medium", "-x264-params", "open-gop=1"),
        ),
    }
    # Offline workers only need the cases assigned to them. The live matrix still builds every input.
    if only is not None:
        specs = {only: specs[only]}
    out: dict[str, Path] = {}
    for key, kw in specs.items():
        name = kw.pop("name")
        path, _, _ = make_synthetic_sample(root / name, **kw)
        out[key] = path
    return out


class _LogCollector(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())

    @property
    def text(self) -> str:
        return "\n".join(self.lines)


@contextmanager
def _capture_core_logs():
    handler = _LogCollector()
    core_logger = logging.getLogger("app.core")
    prev_level = core_logger.level
    if prev_level == logging.NOTSET or prev_level > logging.INFO:
        core_logger.setLevel(logging.INFO)
    core_logger.addHandler(handler)
    try:
        yield handler
    finally:
        core_logger.removeHandler(handler)
        core_logger.setLevel(prev_level)


@contextmanager
def _apply_volume_switches(
    *,
    fanout: int,
    sizing: str,
    early_close: str,
    continuous: bool,
):
    saved = {
        "PIKPAK_FMP4_SPLIT_FANOUT": settings.PIKPAK_FMP4_SPLIT_FANOUT,
        "PIKPAK_FMP4_SIZING": settings.PIKPAK_FMP4_SIZING,
        "PIKPAK_FMP4_EARLY_CLOSE": settings.PIKPAK_FMP4_EARLY_CLOSE,
        "PIKPAK_FMP4_CONTINUOUS": settings.PIKPAK_FMP4_CONTINUOUS,
        "PIKPAK_FMP4_STAGING": settings.PIKPAK_FMP4_STAGING,
        "PIKPAK_FMP4_PREFIX_REPAIR": settings.PIKPAK_FMP4_PREFIX_REPAIR,
        "PIKPAK_FMP4_REUSE_INPUT": settings.PIKPAK_FMP4_REUSE_INPUT,
    }
    settings.PIKPAK_FMP4_SPLIT_FANOUT = fanout
    settings.PIKPAK_FMP4_SIZING = sizing
    settings.PIKPAK_FMP4_EARLY_CLOSE = early_close
    settings.PIKPAK_FMP4_CONTINUOUS = continuous
    settings.PIKPAK_FMP4_STAGING = False
    settings.PIKPAK_FMP4_PREFIX_REPAIR = False
    settings.PIKPAK_FMP4_REUSE_INPUT = False
    try:
        yield {
            "PIKPAK_FMP4_SPLIT_FANOUT": fanout,
            "PIKPAK_FMP4_SIZING": sizing,
            "PIKPAK_FMP4_EARLY_CLOSE": early_close,
            "PIKPAK_FMP4_CONTINUOUS": continuous,
        }
    finally:
        for k, v in saved.items():
            setattr(settings, k, v)


async def _sample_rss_loop(samples: list[int]) -> None:
    proc = psutil.Process()
    while True:
        rss = proc.memory_info().rss
        for child in proc.children(recursive=True):
            try:
                rss += child.memory_info().rss
            except psutil.Error:
                continue
        samples.append(rss)
        await asyncio.sleep(0.025)


@dataclass
class _RunTelemetry:
    proc_ids: set[int] = field(default_factory=set)
    file_ids: list[int] = field(default_factory=list)
    continuous_used: bool = False
    early_committed: bool = False
    early_file_ids: list[int] = field(default_factory=list)
    reopen_file_ids: list[int] = field(default_factory=list)
    premium_wait_before_commit: bool = False
    early_oob: bool = False
    proxy_objects: list[Any] = field(default_factory=list)
    attempts: list[float] = field(default_factory=list)
    slow_aborts: int = 0


def _seed_task_row(task_id: str, account_id: int, target_peer_id: int) -> None:
    TaskQueueRepository.create(
        task_id=task_id,
        task_type="pikpak_publish",
        params={"target_channel": str(target_peer_id), "remote_files": [], "volume_plans": {}},
        account_id=account_id,
        total_items=1,
    )
    TaskQueueRepository.update_status(task_id, "running")


async def _collect_channel_messages(reader_client: Any, target_peer_id: int, watermark: int) -> list[Any]:
    if hasattr(reader_client, "collect_messages_after"):
        entity = await reader_client.resolve_chat(str(target_peer_id))
        return list(await reader_client.collect_messages_after(entity, watermark))
    peer = await reader_client.get_input_entity(target_peer_id)
    res = await reader_client(
        functions.messages.GetHistoryRequest(
            peer=peer, offset_id=0, offset_date=None, add_offset=0, limit=100, max_id=0, min_id=watermark, hash=0
        )
    )
    return [m for m in (getattr(res, "messages", None) or []) if getattr(m, "id", 0) > watermark]


async def _download_delivered_volumes(
    reader_client: Any,
    msgs: list[Any],
    inv: Any,
    target_peer: str,
    *,
    live_download: bool,
) -> tuple[list[tuple[str, bytes]], int]:
    by_id = {int(m.id): m for m in msgs if getattr(m, "id", 0)}
    rows = sorted(
        [r for r in inv.rows if r.kind == "message" and r.peer == target_peer],
        key=lambda r: tuple(int(x) for x in r.volume.split(".")),
    )
    blobs: list[tuple[str, bytes]] = []
    dl_bytes = 0
    for row in rows:
        msg = by_id.get(row.mid)
        if msg is None or getattr(msg, "document", None) is None:
            continue
        if live_download:
            raw = await download_original_document(reader_client, msg)
            dl_bytes += len(raw)
        else:
            raw = bytes(reader_client._server.documents[int(msg.document.id)])
        blobs.append((row.volume, raw))
    return blobs, dl_bytes


def _interceptor_kwargs(
    sender_cls: type[Any] | None,
    client_cls: type[Any] | None,
    hook_client_call: bool,
    target_peer_id: int,
    trial: Trial | None,
) -> dict[str, Any]:
    kw: dict[str, Any] = {"hook_client_call": hook_client_call, "target_peer_id": target_peer_id}
    if trial is not None:
        kw["on_peer_send"] = trial.received_peer
    if sender_cls is not None:
        kw["sender_cls"] = sender_cls
    if client_cls is not None:
        kw["client_cls"] = client_cls
    return kw


def _classify_early_close_hit(
    mode: str, early_logs: dict[str, list[dict[str, Any]]], telemetry: _RunTelemetry
) -> tuple[str, str]:
    if mode == "off":
        return "control", "early_close_off"
    if telemetry.early_committed:
        return "hit", "committed"
    if early_logs["candidates"] and mode == "observe":
        return "observed_only", str(early_logs["candidates"][0].get("reason") or "observed")
    reasons = [str(r.get("result") or "") for r in early_logs["results"] if r.get("result")]
    return "fallback", reasons[0] if reasons else "not_triggered"


def _classify_sizing_hit(mode: str, sizing_logs: dict[str, list[dict[str, Any]]]) -> tuple[str, str]:
    if mode == "off":
        return "control", "sizing_off"
    if mode == "apply" and any(
        advice.get("sizing") == "apply"
        and advice["volume"] == split["volume"]
        and advice.get("suggested_parts") == split["applied_parts"]
        and split["applied_parts"] > 1
        for advice in sizing_logs["advice"]
        for split in sizing_logs["applied"]
    ):
        return "hit", "applied"
    if sizing_logs["advice"]:
        meaningful = [
            str(a.get("suggestion") or "")
            for a in sizing_logs["advice"]
            if a.get("suggestion") not in (None, "", "insufficient", "none")
        ]
        reason = meaningful[0] if meaningful else str(sizing_logs["advice"][-1].get("suggestion") or "no_cut")
        return ("observed_only" if mode == "observe" else "fallback"), reason
    return "not_applicable", "within_budget"


def _classify_hit_status(
    *,
    switches: dict[str, Any],
    early_logs: dict[str, list[dict[str, Any]]],
    sizing_logs: dict[str, list[dict[str, Any]]],
    continuous_fallbacks: list[dict[str, Any]],
    telemetry: _RunTelemetry,
    focus: str,
) -> tuple[str, str]:
    if focus == "early_close":
        return _classify_early_close_hit(switches["PIKPAK_FMP4_EARLY_CLOSE"], early_logs, telemetry)
    if focus == "continuous":
        if not switches["PIKPAK_FMP4_CONTINUOUS"]:
            return "control", "continuous_off"
        if telemetry.continuous_used:
            return "hit", "shared_ffmpeg"
        reason = (
            str(continuous_fallbacks[0].get("reason") or "continuous_fallback")
            if continuous_fallbacks
            else "ineligible_layout_or_container"
        )
        return "fallback", reason
    if focus == "sizing":
        return _classify_sizing_hit(switches["PIKPAK_FMP4_SIZING"], sizing_logs)
    return "control", "baseline"


def _compute_early_close_stats(
    early_logs: dict[str, list[dict[str, Any]]], telemetry: _RunTelemetry
) -> tuple[int, bool, str, float | None, int, int, bool, bool]:
    candidates = early_logs["candidates"]
    committed = telemetry.early_committed or any(r.get("result") == "committed" for r in early_logs["results"])
    reason = (
        str(candidates[0].get("reason") or "")
        if candidates
        else (str(early_logs["results"][0].get("result") or "none") if early_logs["results"] else "none")
    )
    cand_s = (
        float(candidates[0]["candidate_s"]) if candidates and candidates[0].get("candidate_s") is not None else None
    )
    keep_b = int(candidates[0].get("keep_B") or 0) if candidates else 0
    conf_b = int(candidates[0].get("confirmed_B") or 0) if candidates else 0
    no_oob = bool(telemetry.early_file_ids) and not telemetry.early_oob
    distinct_reopen = (
        bool(telemetry.early_file_ids)
        and len(telemetry.reopen_file_ids) >= len(telemetry.early_file_ids)
        and len(set(telemetry.file_ids)) == len(telemetry.file_ids)
    )
    return len(candidates), committed, reason, cand_s, keep_b, conf_b, no_oob, distinct_reopen


def _collect_plan_stats_from_plan(plan: dict[str, Any] | None) -> tuple[int, int, float, int, int]:
    if not plan:
        return 0, 0, 0.0, 0, 0
    vols = plan["volumes"]
    parents = {v["parent"] for v in vols if v["parent"]}
    leaves_list = [v for v in vols if v["key"] not in parents]
    # Count split parents once regardless of fanout. This includes early-close splits.
    nested = sum(1 for v in vols if v["key"] in parents and v["parent"])
    gaps_count = sum(1 for v in leaves_list if v.get("gap"))
    undelivered = sum(float(v["spec"]["duration_sec"]) for v in leaves_list if not v.get("message"))
    return len(leaves_list), gaps_count, round(undelivered, 6), len(parents), nested


def _snapshot_plan(task_id: str, file_id: str) -> dict[str, Any] | None:
    row = TaskQueueRepository.get_by_id(task_id)
    if not row:
        return None
    plan = (row["params"].get("volume_plans") or {}).get(file_id)
    return copy.deepcopy(plan) if plan else None


def _parts_match_boundary(events: list[RpcEvent], keep: int) -> bool:
    """Check every attempted wire span, plus full ACK coverage including the tail."""
    count = math.ceil(keep / pipe_mod.PART_SIZE)
    confirmed = set()
    for ev in events:
        if ev.server_outcome == "not_sent":
            continue
        idx = ev.part_index
        if idx is None or not 0 <= idx < count:
            return False
        expected = min(pipe_mod.PART_SIZE, keep - idx * pipe_mod.PART_SIZE)
        if ev.payload_bytes != expected or ev.total_parts not in (None, -1, count):
            return False
        if ev.server_outcome == "succeeded_on_server":
            if idx == count - 1 and ev.total_parts == -1:
                return False
            confirmed.add(idx)
    return count > 0 and len(confirmed) == count


def _record_stream_telemetry(
    telemetry: _RunTelemetry,
    uploader: Any,
    kw: dict[str, Any],
    events: list[RpcEvent],
    boundary: tuple[int, float] | None,
) -> None:
    if uploader._proc is not None:
        telemetry.proc_ids.add(uploader._proc.pid)
    telemetry.file_ids.append(int(uploader.file_id))
    if uploader.continuous is not None:
        telemetry.continuous_used = True
    if uploader.early and uploader.early.closed:
        telemetry.early_committed = True
        telemetry.early_file_ids.append(int(uploader.file_id))
        keep, when = boundary or (0, 0.0)
        cap = int(kw.get("max_part_bytes") or 0)
        if (cap and keep > cap) or uploader.total_emitted_bytes != keep or not _parts_match_boundary(events, keep):
            telemetry.early_oob = True
        telemetry.premium_wait_before_commit |= any(
            ev.interception == "inject_flood_premium_wait_1s"
            and ev.ts_mono < when
            and ev.local_outcome == "error:FloodPremiumWaitError"
            and ev.server_outcome == "not_sent"
            for ev in events
        )
    if uploader.early and uploader.early.expected:
        telemetry.reopen_file_ids.append(int(uploader.file_id))


@contextmanager
def _instrument_uploaders(
    telemetry: _RunTelemetry,
    *,
    interceptor: RpcInterceptor,
    forced_cuts: list[float] | None,
    forced_blind: bool,
    on_before_stream: Callable[[Any, dict[str, Any]], None] | None,
    max_part_bytes_override: int | None,
):
    boundaries: dict[int, tuple[int, float]] = {}
    orig_consider = BoundaryReader.consider

    def consider(reader, run, sample, size, upcoming, limit, reserve):
        accepted = orig_consider(reader, run, sample, size, upcoming, limit, reserve)
        if accepted:
            boundaries[id(reader.policy)] = (size, time.monotonic())
        return accepted

    orig_stream = pipe_mod.ZeroDiskFmp4StreamUploader.stream_to_telegram
    orig_init_proxy = fmp4_mod.Fmp4SplitChannel.init_proxy
    orig_plan = fmp4_mod.Fmp4SplitChannel.plan_volumes

    async def wrapped_init_proxy(channel: Any) -> None:
        await orig_init_proxy(channel)
        if channel.inner_provider is not None:
            channel.inner_provider.tracked_ranges = []
        if channel.proxy is not None:
            telemetry.proxy_objects.append(channel.proxy)

    def wrapped_plan(channel: Any, force_parts: int | None = None) -> list[Fmp4PartPlan]:
        if forced_cuts and force_parts is None:
            pts = list(forced_cuts)
            if abs(pts[-1] - channel.total_duration) < 0.5:
                pts[-1] = channel.total_duration
            plans = [
                Fmp4PartPlan(
                    i + 1,
                    len(pts) - 1,
                    a,
                    b,
                    b - a,
                    f"part{i + 1:03d}.mp4",
                    is_blind=forced_blind,
                )
                for i, (a, b) in enumerate(itertools.pairwise(pts))
            ]
            channel.current_plans = plans
            return plans
        return orig_plan(channel, force_parts=force_parts)

    async def wrapped_stream(uploader: Any, *args: Any, **kw: Any) -> Any:
        telemetry.attempts.append(float(kw.get("start_sec", 0.0)))
        if max_part_bytes_override is not None and not (uploader.early and uploader.early.expected):
            kw["max_part_bytes"] = max_part_bytes_override
        events = interceptor.media_parts.setdefault(int(uploader.file_id), [])
        try:
            if on_before_stream is not None:
                on_before_stream(uploader, kw)
            res = await orig_stream(uploader, *args, **kw)
            _record_stream_telemetry(telemetry, uploader, kw, events, boundaries.pop(id(uploader.early), None))
            return res
        except SlowVolumeError:
            telemetry.slow_aborts += 1
            raise
        finally:
            if uploader._proc is not None:
                telemetry.proc_ids.add(uploader._proc.pid)

    with (
        patch.object(BoundaryReader, "consider", consider),
        patch.object(pipe_mod.ZeroDiskFmp4StreamUploader, "stream_to_telegram", wrapped_stream),
        patch.object(fmp4_mod.Fmp4SplitChannel, "init_proxy", wrapped_init_proxy),
        patch.object(fmp4_mod.Fmp4SplitChannel, "plan_volumes", wrapped_plan),
    ):
        yield


def _make_publish_context(
    task_id: str,
    account_id: int,
    target_peer_id: int,
    *,
    repair_map: dict[str, list[str]] | None = None,
    repair_id: str = "",
) -> PublishContext:
    row = TaskQueueRepository.get_by_id(task_id)
    plans = (row["params"].get("volume_plans") or {}) if row else {}
    return PublishContext(
        task_id=task_id,
        target_chat_id=target_peer_id,
        account_id=account_id,
        account_display="E2E-Volumes",
        split_strategy="fmp4_universal",
        oversize_policy="split",
        upload_concurrency=2,
        upload_in_flight_per_connection=1,
        prefetch_concurrency=2,
        breathing=_FAST_BREATHING,
        volume_plans=plans,
        volume_repair=repair_map or {},
        repair_id=repair_id,
    )


async def _execute_publish_phase(
    engine: Any,
    client: Any,
    item: PublishItem,
    eff_threshold: int,
    task_id: str,
    file_id: str,
    account_id: int,
    target_peer_id: int,
    telemetry: _RunTelemetry,
    notes: list[str],
    *,
    pause_after_first_volume: bool,
    disable_continuous_on_resume: bool,
    sparse_state: list[bool],
    forced_cuts: list[float] | None,
) -> tuple[Any, bool | None, bool | None]:
    ctx = _make_publish_context(task_id, account_id, target_peer_id)
    if pause_after_first_volume:
        try:
            await engine._publish_fmp4_split_item(client, item, eff_threshold, ctx)
        except UploadPausedError:
            notes.append("paused_after_first_volume")
        row = TaskQueueRepository.get_by_id(task_id)
        vols_mid = (row["params"]["volume_plans"][file_id]["volumes"]) if row else []
        prior = {v["key"]: v["message"] for v in vols_mid if v.get("message")}
        if disable_continuous_on_resume:
            settings.PIKPAK_FMP4_CONTINUOUS = False
            notes.append("continuous_disabled_on_resume")
        res_ctx = _make_publish_context(task_id, account_id, target_peer_id)
        result = await engine._publish_fmp4_split_item(client, item, eff_threshold, res_ctx)
        after = (_snapshot_plan(task_id, file_id) or {}).get("volumes", [])
        receipts = {v["key"]: v.get("message") for v in after}
        preserved = bool(prior) and all(receipts.get(key) == msg for key, msg in prior.items())
        return result, None, preserved and "paused_after_first_volume" in notes

    if sparse_state[0]:
        first_outcome = await engine._publish_fmp4_split_item(client, item, eff_threshold, ctx)
        notes.append(f"sparse_initial_missing={','.join(first_outcome.missing_volumes)}")
        TaskQueueRepository.update_status(task_id, "failed")
        row = TaskQueueRepository.get_by_id(task_id)
        assert row is not None
        patch = _volume_retry_patch(row, missing_only=True, status="failed")
        TaskQueueRepository.merge_params(task_id, patch)
        TaskQueueRepository.update_status(task_id, "running")
        sparse_state[0] = False
        telemetry.attempts.clear()
        telemetry.continuous_used = False
        rep_ctx = _make_publish_context(
            task_id,
            account_id,
            target_peer_id,
            repair_map=patch.get("volume_repair"),
            repair_id=patch.get("volume_repair_id", ""),
        )
        outcome = await engine._publish_fmp4_split_item(client, item, eff_threshold, rep_ctx)
        middle_start = forced_cuts[1] if forced_cuts and len(forced_cuts) > 2 else None
        skipped = bool(middle_start is not None and all(abs(a - middle_start) > 0.05 for a in telemetry.attempts))
        return outcome, skipped, None

    return await engine._publish_fmp4_split_item(client, item, eff_threshold, ctx), None, None


def _assemble_record(
    *,
    scenario_id: str,
    group: str,
    focus: str,
    evidence_tier: str,
    container: str,
    tracks: str,
    network_profile: str,
    switches: dict[str, Any],
    interventions: list[str],
    quality_requested: bool,
    sample_sha: str,
    sample_size: int,
    eff_threshold: int,
    plan_snapshot: dict[str, Any] | None,
    delivered_count: int,
    telemetry: _RunTelemetry,
    srv_stats: dict[str, Any],
    raw_logs: str,
    rpc_summary: Any,
    audit: Any,
    quality_dict: dict[str, Any] | None,
    delivery_sha: str,
    dl_bytes: int,
    sparse_skipped_middle: bool | None,
    pause_preserved: bool | None,
    elapsed: float,
    rss_samples: list[int],
    notes: list[str],
) -> VolumeScenarioRecord:
    s_logs = parse_fmp4_sizing_logs(raw_logs)
    e_logs = parse_fmp4_early_close_logs(raw_logs)
    c_fallbacks = parse_fmp4_continuous_logs(raw_logs)
    p_logs = parse_fmp4_proxy_logs(raw_logs)
    planned_parts, gaps_cnt, undelivered_s, secondary_splits, nested_splits = _collect_plan_stats_from_plan(
        plan_snapshot
    )
    hit_status, fallback_reason = _classify_hit_status(
        switches=switches,
        early_logs=e_logs,
        sizing_logs=s_logs,
        continuous_fallbacks=c_fallbacks,
        telemetry=telemetry,
        focus=focus,
    )
    e_cands, e_comm, e_reason, e_cand_s, e_keep, e_conf, e_no_oob, e_dist = _compute_early_close_stats(
        e_logs, telemetry
    )
    if p_logs:
        src_bytes = sum(int(p.get("source_B") or 0) for p in p_logs)
        src_repeat = sum(int(p.get("source_repeat_B") or 0) for p in p_logs)
        src_ranges = sum(int(p.get("ranges") or 0) for p in p_logs)
        proxy_served = sum(int(p.get("served_B") or 0) for p in p_logs)
    else:
        src_bytes = int(srv_stats["bytes_served"])
        src_repeat = int(srv_stats["repeated_bytes"])
        src_ranges = int(srv_stats["requests"])
        proxy_served = src_bytes
    unused_b = sum(int(p.get("unused_B") or 0) for p in p_logs)
    volumes = (plan_snapshot or {}).get("volumes", [])
    parents = {v["parent"] for v in volumes}
    expected = {v["key"] for v in volumes if v["key"] not in parents and v.get("message")}
    ok_all = (
        len(expected) == planned_parts
        and expected == set(audit.delivered_volumes)
        and audit.ok
        and not audit.duplicate_count
        and not audit.untracked_ids
        and planned_parts == delivered_count >= 2
        and not gaps_cnt
        and undelivered_s == 0
        and (not quality_requested or quality_dict is not None)
        and (quality_dict is None or quality_dict["ok"])
    )
    artificial_fault = bool(interventions)
    return VolumeScenarioRecord(
        scenario_id=scenario_id,
        group=group,
        mode="fault-injected" if artificial_fault else "instrumented-control",
        evidence_tier=evidence_tier,
        container=container,
        tracks=tracks,
        network_profile=network_profile,
        switches=switches,
        hit_status=hit_status,
        fallback_reason=fallback_reason,
        artificial_fault=artificial_fault,
        interventions=interventions,
        quality_requested=quality_requested,
        expired_403_count=srv_stats["expired_403_count"],
        fresh_requests=srv_stats["fresh_requests"],
        premium_wait_before_commit=telemetry.premium_wait_before_commit,
        interception_points=list(rpc_summary.interception_points),
        sample_sha256=sample_sha,
        sample_size_bytes=sample_size,
        threshold_bytes=eff_threshold,
        planned_parts=planned_parts,
        suggested_parts=[int(a["suggested_parts"]) for a in s_logs["advice"] if a.get("suggested_parts")],
        applied_parts=[int(a["applied_parts"]) for a in s_logs["applied"] if a.get("applied_parts")],
        delivered_parts=delivered_count,
        undelivered_s=undelivered_s,
        gaps=gaps_cnt,
        nested_splits=nested_splits,
        secondary_splits=secondary_splits,
        sizing_modes=[entry["sizing"] for entry in s_logs["advice"]],
        false_aborts=telemetry.slow_aborts if ("jitter" in network_profile or "near_tail" in network_profile) else 0,
        ffmpeg_starts=len(telemetry.proc_ids),
        continuous_shared=telemetry.continuous_used,
        source_range_requests=src_ranges,
        source_bytes_read=src_bytes,
        source_repeat_bytes=src_repeat,
        proxy_served_bytes=proxy_served,
        unused_prefetch_bytes=unused_b,
        upload_sent_bytes=rpc_summary.raw_part_sent_bytes,
        upload_confirmed_bytes=rpc_summary.raw_part_confirmed_bytes,
        verification_download_bytes=dl_bytes,
        wire_bytes=None,
        early_close_candidates=e_cands,
        early_close_committed=e_comm,
        early_close_reason=e_reason,
        early_close_candidate_s=e_cand_s,
        early_close_keep_bytes=e_keep,
        early_close_confirmed_bytes=e_conf,
        early_close_no_oob_bytes=e_no_oob,
        early_close_reopen_distinct_file_id=e_dist,
        sparse_skipped_delivered_middle=sparse_skipped_middle,
        pause_preserved_prior_volume=pause_preserved,
        duplicate_count=audit.duplicate_count,
        elapsed_seconds=round(elapsed, 3),
        sampled_peak_rss_bytes=max(rss_samples) if rss_samples else 0,
        target_audit=audit.to_public_dict(),
        rpc=rpc_summary.to_public_dict(),
        quality_report=quality_dict,
        delivery_sha256=delivery_sha,
        outcome="pass" if ok_all else "fail",
        notes=notes,
    )


async def _audit_and_verify_delivery(
    *,
    reader: Any,
    task_id: str,
    target_peer_id: int,
    sender_id: int,
    sample_path: Path,
    target_wm: int,
    trial: Trial | None,
    live_mode: bool,
    verify_quality: bool,
    expect_audio_tracks: int,
    audio_transcoded: bool,
    check_exact_video_frames: bool,
    check_exact_video_packets: bool,
) -> tuple[Any, int, dict[str, Any] | None, str, int]:
    inv = inventory_for(Path(settings.DB_PATH), task_id)
    msgs = await _collect_channel_messages(reader, target_peer_id, target_wm)
    delivered_keys = {r.volume for r in inv.rows if r.kind == "message" and r.peer == str(target_peer_id)}
    audit = verify_target_messages(
        msgs,
        inv,
        task=task_id,
        peer=target_peer_id,
        sender=sender_id,
        name=sample_path.name,
        watermark=target_wm,
        expected_keys=delivered_keys,
    )
    quality = None
    digest = ""
    dl_bytes = 0
    if verify_quality and audit.ok and delivered_keys:
        blobs, dl_bytes = await _download_delivered_volumes(
            reader, msgs, inv, str(target_peer_id), live_download=live_mode
        )
        if len(blobs) == len(delivered_keys) and {key for key, _ in blobs} == delivered_keys:
            report = verify_volume_sequence_quality(
                blobs,
                sample_path,
                expect_audio_tracks=expect_audio_tracks,
                audio_transcoded=audio_transcoded,
                check_exact_video_frames=check_exact_video_frames,
                check_exact_video_packets=check_exact_video_packets,
                reuse_offline_source=not live_mode,
            )
            quality, digest = report.to_public_dict(), report.delivery_sha256
    if trial is not None and audit.ok and (not verify_quality or (quality and quality["ok"])):
        trial.confirm([r for r in inv.rows if r.kind in ("message", "card") and r.peer == str(target_peer_id)], msgs)
    return audit, len(delivered_keys), quality, digest, dl_bytes


async def run_volume_scenario(
    *,
    scenario_id: str,
    group: str,
    focus: str,
    client: Any,
    target_peer_id: int,
    sample_path: Path,
    evidence_tier: str,
    container: str,
    tracks: str,
    network_profile: str = "fast",
    fanout: int = 2,
    sizing: str = "off",
    early_close: str = "off",
    continuous: bool = False,
    threshold_bytes: int | None = None,
    max_part_bytes_override: int | None = None,
    forced_cuts: list[float] | None = None,
    forced_blind: bool = False,
    rate_limit_bps: float | None = None,
    jitter_schedule: tuple[tuple[float, float, float | None], ...] = (),
    expire_on_request: int | None = None,
    throttle_on_requests: frozenset[int] = frozenset(),
    rpc_rules: list[FaultRule] | None = None,
    on_before_stream: Callable[[Any, dict[str, Any]], None] | None = None,
    pause_after_first_volume: bool = False,
    disable_continuous_on_resume: bool = False,
    sparse_fail_starts: set[float] | None = None,
    verify_quality: bool = True,
    expect_audio_tracks: int = 0,
    audio_transcoded: bool = False,
    check_exact_video_frames: bool = True,
    check_exact_video_packets: bool = True,
    reader_client: Any = None,
    target_wm: int = 0,
    trial: Trial | None = None,
    sender_cls: type[Any] | None = None,
    client_cls: type[Any] | None = None,
    hook_client_call: bool = True,
) -> VolumeScenarioRecord:
    """Execute one controlled #104 volume scenario end-to-end (offline or live)."""
    sample_size, sample_sha = await asyncio.to_thread(_file_size_and_sha256, sample_path)
    eff_threshold = threshold_bytes or max(512 * 1024, sample_size // 2)
    task_id = trial.scope.task if trial is not None else f"vol_{secrets.token_hex(4)}"
    file_id, account_id = f"f_{secrets.token_hex(4)}", 1
    _seed_task_row(task_id, account_id, target_peer_id)

    sender_id = int((await client.get_me()).id)
    reader = reader_client if reader_client is not None else client
    telemetry, rss_samples, notes = _RunTelemetry(), [], []
    paused_once, sparse_state = [False], [bool(sparse_fail_starts)]

    def before_stream_hook(uploader: Any, kw: dict[str, Any]) -> None:
        start_s = float(kw.get("start_sec", 0.0))
        if sparse_state[0] and sparse_fail_starts and any(abs(start_s - x) < 0.05 for x in sparse_fail_starts):
            raise TimeoutError("injected_sparse_volume_timeout")
        if pause_after_first_volume and not paused_once[0] and start_s > 0.0:
            paused_once[0] = True
            raise UploadPausedError("injected_pause_after_first_volume")
        if on_before_stream is not None:
            on_before_stream(uploader, kw)

    t0 = time.monotonic()
    rss_task = asyncio.create_task(_sample_rss_loop(rss_samples))
    try:
        async with impaired_loopback_range_server(
            sample_path,
            rate_limit_bps=rate_limit_bps,
            jitter_schedule=jitter_schedule,
            expire_on_request=expire_on_request,
            throttle_on_requests=throttle_on_requests,
        ) as (initial_url, fresh_url, srv_stats):
            link_calls = 0

            async def link_provider(_ids: list[str]) -> list[str]:
                nonlocal link_calls
                link_calls += 1
                return [initial_url if link_calls == 1 else fresh_url]

            async def source_metadata(fid: str) -> dict[str, Any]:
                return {
                    "id": fid,
                    "size": sample_size,
                    "hash": sample_sha,
                    "md5_checksum": sample_sha[:32],
                    "created_time": "2026-12-24T00:00:00Z",
                }

            engine = pikpak_engine_mod.PikPakStreamTransportEngine(
                link_provider=link_provider, source_metadata=source_metadata, store=DEFAULT_TASK_STORE
            )
            item = PublishItem(item_id=file_id, name=sample_path.name, size_bytes=sample_size, source_type="pikpak")
            interceptor = RpcInterceptor(
                rules=list(rpc_rules or []),
                **_interceptor_kwargs(sender_cls, client_cls, hook_client_call, target_peer_id, trial),
            )
            with ExitStack() as stack:
                switches = stack.enter_context(
                    _apply_volume_switches(fanout=fanout, sizing=sizing, early_close=early_close, continuous=continuous)
                )
                log_cap = stack.enter_context(_capture_core_logs())
                stack.enter_context(
                    _instrument_uploaders(
                        telemetry,
                        interceptor=interceptor,
                        forced_cuts=forced_cuts,
                        forced_blind=forced_blind,
                        on_before_stream=before_stream_hook,
                        max_part_bytes_override=max_part_bytes_override,
                    )
                )
                stack.enter_context(interceptor)
                outcome, sparse_skipped, pause_preserved = await _execute_publish_phase(
                    engine,
                    client,
                    item,
                    eff_threshold,
                    task_id,
                    file_id,
                    account_id,
                    target_peer_id,
                    telemetry,
                    notes,
                    pause_after_first_volume=pause_after_first_volume,
                    disable_continuous_on_resume=disable_continuous_on_resume,
                    sparse_state=sparse_state,
                    forced_cuts=forced_cuts,
                )
            plan_snapshot = _snapshot_plan(task_id, file_id)
            if not outcome.missing_volumes:
                TaskQueueRepository.commit_pikpak_item_published(task_id, clear_checkpoint_fid=file_id)
                TaskQueueRepository.update_status(task_id, "completed")
            else:
                TaskQueueRepository.update_status(task_id, "failed")
            elapsed = time.monotonic() - t0
    finally:
        rss_task.cancel()
        await asyncio.gather(rss_task, return_exceptions=True)

    audit, delivered_count, quality_dict, delivery_sha, dl_bytes = await _audit_and_verify_delivery(
        reader=reader,
        task_id=task_id,
        target_peer_id=target_peer_id,
        sender_id=sender_id,
        sample_path=sample_path,
        target_wm=target_wm,
        trial=trial,
        live_mode=evidence_tier != "offline_simulated",
        verify_quality=verify_quality,
        expect_audio_tracks=expect_audio_tracks,
        audio_transcoded=audio_transcoded,
        check_exact_video_frames=check_exact_video_frames,
        check_exact_video_packets=check_exact_video_packets,
    )
    interventions = [
        name
        for name, active in (
            ("rpc_rule", rpc_rules),
            ("rate_limit", rate_limit_bps),
            ("jitter", jitter_schedule),
            ("expired_link", expire_on_request),
            ("throttle", throttle_on_requests),
            ("pause", pause_after_first_volume),
            ("sparse_timeout", sparse_fail_starts),
            ("stream_hook", on_before_stream),
            ("virtual_time", "virtual" in network_profile or "jitter" in network_profile),
            ("forced_cuts", forced_cuts),
            ("blind", forced_blind),
            ("part_cap", max_part_bytes_override is not None),
        )
        if active
    ]
    return _assemble_record(
        scenario_id=scenario_id,
        group=group,
        focus=focus,
        evidence_tier=evidence_tier,
        container=container,
        tracks=tracks,
        network_profile=network_profile,
        switches=switches,
        interventions=interventions,
        quality_requested=verify_quality,
        sample_sha=sample_sha,
        sample_size=sample_size,
        eff_threshold=eff_threshold,
        plan_snapshot=plan_snapshot,
        delivered_count=delivered_count,
        telemetry=telemetry,
        srv_stats=srv_stats,
        raw_logs=log_cap.text,
        rpc_summary=interceptor.summary(),
        audit=audit,
        quality_dict=quality_dict,
        delivery_sha=delivery_sha,
        dl_bytes=dl_bytes,
        sparse_skipped_middle=sparse_skipped,
        pause_preserved=pause_preserved,
        elapsed=elapsed,
        rss_samples=rss_samples,
        notes=notes,
    )


def verify_aac_overlap_counterexample() -> dict[str, Any]:
    """Re-verify #82 synthetic AAC boundary counterexample (bf=0 & bf=3) in memory."""
    results: dict[str, Any] = {}
    for bf in (0, 3):
        ts = _run_ffmpeg(
            [
                "ffmpeg",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=s=320x180:r=25:d=24",
                "-f",
                "lavfi",
                "-i",
                "sine=d=24:r=48000",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-b:v",
                "1200k",
                "-g",
                "50",
                "-bf",
                str(bf),
                "-sc_threshold",
                "0",
                "-c:a",
                "aac",
                "-aac_pns",
                "0",
                "-f",
                "mpegts",
                "pipe:1",
            ]
        )
        cmd, _, _ = pipe_mod._build_ffmpeg_command(
            video_url="pipe:0",
            audio_url="",
            is_dual=False,
            start_sec=0,
            end_sec=24,
            file_name="aac_check.ts",
            copy_audio=True,
            is_mkv=False,
            full_stream=True,
            audio_copy_tracks=(0,),
        )
        raw = subprocess.run(cmd, input=ts, capture_output=True, check=True, timeout=60, env=isolated_env()).stdout
        streams = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "stream=id,time_base", "-of", "json", "pipe:0"],
            input=raw,
            capture_output=True,
            check=True,
            timeout=30,
            env=isolated_env(),
        )
        import json

        scales = {int(s["id"], 0): Fraction(s["time_base"]).denominator for s in json.loads(streams.stdout)["streams"]}
        boxes = [raw[p : p + n] for _, p, _, n in _iter_iso_boxes(raw, 0, len(raw))]
        init, pairs = boxes[:2], list(zip(boxes[2::2], boxes[3::2], strict=True))
        mid = len(pairs) // 2
        full, _ = _render_aac_slice(init, pairs, scales)
        left, _ = _render_aac_slice(init, pairs[:mid], scales)
        right, origin = _render_aac_slice(init, pairs[mid:], scales)
        warm, _ = _render_aac_slice(init, pairs[mid - 1 :], scales)
        full_v, full_a = _decode_av_framemd5(full)
        left_v, left_a = _decode_av_framemd5(left)
        right_v, right_a = _decode_av_framemd5(right)
        warm_a = _decode_av_framemd5(warm)[1]
        results[f"bf_{bf}"] = {
            "fragments": len(pairs),
            "origin_s": round(float(origin), 6),
            "video_frames_match": full_v == left_v + right_v,
            "audio_sample_counts_match": [x[0] for x in full_a] == [x[0] for x in left_a + right_a],
            "first_aac_frame_differs_without_preroll": full_a[len(left_a)] != right_a[0],
            "subsequent_aac_frames_match": full_a[len(left_a) + 1 :] == right_a[1:],
            "preroll_fragment_restores_exact_pcm": warm_a[-len(right_a) :] == full_a[len(left_a) :],
        }
    return results


def _aac_offsets(moof: bytes):
    for kind, pos, head, size in _iter_iso_boxes(moof, 8, len(moof)):
        if kind == b"mfhd":
            yield None, pos + head + 4
        if kind == b"traf":
            track = 0
            for name, start, header, _ in _iter_iso_boxes(moof, pos + head, pos + size):
                if name == b"tfhd":
                    track = int(struct.unpack_from(">I", moof, start + header + 4)[0])
                if name == b"tfdt":
                    yield track, start + header + 4


def _render_aac_slice(
    init: list[bytes], pairs: list[tuple[bytes, bytes]], scales: dict[int, int]
) -> tuple[bytes, Fraction]:
    starts = [
        Fraction(struct.unpack_from(">Q", pairs[0][0], pos)[0], scales[k]) for k, pos in _aac_offsets(pairs[0][0]) if k
    ]
    clock = math.gcd(*scales.values())
    origin = Fraction(int(min(starts) * clock), clock)
    track, scale, _, _ = pipe_mod.parse_moov_video_properties(init[1])
    moov = pipe_mod.ensure_mvex_mehd_box(init[1])
    pos = len(init[0]) + len(moov)
    reserve = pipe_mod.RESERVED_SIDX_SPACE - (len(moov) - len(init[1]))
    data = bytearray(init[0] + moov + bytes(reserve))
    meta = []
    for i, (moof, mdat) in enumerate(pairs, 1):
        buf = bytearray(moof)
        for key, at in _aac_offsets(moof):
            if key:
                struct.pack_into(">Q", buf, at, struct.unpack_from(">Q", moof, at)[0] - int(origin * scales[key]))
            else:
                struct.pack_into(">I", buf, at, i)
        data.extend(buf)
        data.extend(mdat)
        meta.append((len(moof) + len(mdat), *pipe_mod.parse_moof_video_fragment_info(moof, track)))
    pipe_mod._inject_sidx_and_patch_durations(
        data,
        fragments_meta=meta,
        video_timescale=scale,
        video_track_id=track,
        sidx_insert_offset=pos,
        sidx_reserve_size=reserve,
        has_reserved_sidx=True,
        real_duration=sum(x[1] for x in meta) / scale,
        strict=True,
    )
    return bytes(data), origin


def _decode_av_framemd5(media: bytes) -> tuple[list[tuple[int, bytes]], list[tuple[int, bytes]]]:
    raw = subprocess.run(
        ["ffmpeg", "-v", "error", "-xerror", "-i", "pipe:0", "-map", "0:v", "-map", "0:a", "-f", "framemd5", "-"],
        input=media,
        capture_output=True,
        check=True,
        timeout=60,
        env=isolated_env(),
    ).stdout
    tracks: list[list[tuple[int, bytes]]] = [[], []]
    for line in raw.splitlines():
        if not line.startswith(b"#"):
            fields = line.split(b",")
            tracks[int(fields[0])].append((int(fields[3]), fields[5].strip()))
    return tracks[0], tracks[1]


def make_virtual_slow_sizing_hook(
    projected_s: float,
    *,
    jitter_recover: bool = False,
    near_tail: bool = False,
    only_root_part: int = 1,
) -> Callable[[Any, dict[str, Any]], None]:
    """Drive TransferBudget.check() with a virtual clock before streaming root 1 to exercise #81 sizing."""
    triggered = [False]

    def hook(uploader: Any, kw: dict[str, Any]) -> None:
        if triggered[0] or int(kw.get("part_index", 0)) != only_root_part or "-0" in str(kw.get("file_name", "")):
            return
        budget = uploader.transfer
        if budget is None:
            return
        triggered[0] = True
        # Keep the shared sizing decision, isolate all synthetic counters even on abort.
        budget = copy.copy(budget)
        budget._samples = budget._samples.copy()
        dur = max(1.0, float(budget.duration))
        max_b = int(kw.get("max_part_bytes") or 100 * 1024**2)
        est_size = max(1024 * 1024, int(max_b * 0.55))
        base = time.monotonic() - 400.0
        budget.started = budget.first_part = base
        for t in range(0, 395, 5):
            if jitter_recover and t > 330:
                media = dur * (330.0 / projected_s) + (t - 330) * (dur / 600.0)
            elif near_tail:
                media = dur * 0.96 + (dur * 0.03) * (t / 395.0)
            else:
                media = min(dur * 0.9, dur * t / projected_s)
            budget.media_s = media
            budget.emitted = int(est_size * (media / dur))
            budget.confirmed = max(0, budget.emitted - min(pipe_mod.PART_SIZE, max(1024, budget.emitted // 200)))
            budget.check(base + t)

    return hook


@contextmanager
def patch_virtual_early_close_time_pressure():
    """Inject 350s of virtual slow clock into BoundaryReader.init so early_close triggers via 'slow' reason."""
    from app.core.fmp4_early_close import BoundaryReader

    orig_init = BoundaryReader.init
    fired = [False]

    def patched_init(reader: Any, moov: bytes, reserved: bool) -> None:
        orig_init(reader, moov, reserved)
        if fired[0] or reader.policy.expected or reader.policy.mode != "apply":
            return
        fired[0] = True
        budget = reader.budget
        base = time.monotonic() - 350.0
        budget.started = budget.first_part = base
        original = budget.media_s, budget.emitted, budget.confirmed
        try:
            for t in range(0, 351, 5):
                budget.media_s = t / 500.0
                budget.emitted = int(t * 1000)
                budget.confirmed = max(0, budget.emitted - 500)
                budget.check(base + t)
        finally:
            budget.media_s, budget.emitted, budget.confirmed = original

    BoundaryReader.init = patched_init  # type: ignore[method-assign]
    try:
        yield
    finally:
        BoundaryReader.init = orig_init  # type: ignore[method-assign]


def build_volumes_summary(
    records: list[dict[str, Any]],
    *,
    service_arms: list[dict[str, Any]] | None = None,
    aac_check: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compile a sanitized #104 summary grouping metrics by container, tracks, switches, and evidence tier."""
    by_tier: dict[str, int] = {}
    by_container: dict[str, int] = {}
    hits = 0
    fallbacks = 0
    for rec in records:
        tier = str(rec.get("evidence_tier") or "unknown")
        by_tier[tier] = by_tier.get(tier, 0) + 1
        cont = str(rec.get("container") or "unknown")
        by_container[cont] = by_container.get(cont, 0) + 1
        if rec.get("outcome") != "pass":
            continue
        if rec.get("hit_status") == "hit":
            hits += 1
        elif rec.get("hit_status") == "fallback":
            fallbacks += 1
    return {
        "total_scenarios": len(records),
        "passed": sum(1 for r in records if r.get("outcome") == "pass"),
        "failed": sum(1 for r in records if r.get("outcome") != "pass"),
        "by_evidence_tier": by_tier,
        "by_container": by_container,
        "optimization_hits": hits,
        "safe_fallbacks": fallbacks,
        "total_verification_download_bytes": sum(int(r.get("verification_download_bytes") or 0) for r in records),
        "service_arms_count": len(service_arms or []),
        "aac_counterexample": aac_check,
        "historical_381b86f_live_gap": (
            "Commit 381b86f predates #101 TG_RUNTIME_DIR isolation; live execution against real credentials "
            "is omitted for safety and replaced by same-version all-switches-off baseline + offline replay."
        ),
    }
