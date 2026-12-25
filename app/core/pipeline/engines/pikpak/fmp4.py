"""统一发布流水线传输引擎 - PikPak fMP4 零落盘动态重分卷通道"""

import asyncio
import hashlib
import io
import json
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

import aiohttp
from telethon import errors, types
from telethon.errors import BadMessageError, FilePartMissingError, FloodError, FloodWaitError, RPCError, ServerError

from app.config import settings
from app.core import fmp4_pipe_uploader as fmp4_mod
from app.core import keyframe_prober as kp_mod
from app.core import stream_chunk_provider as scp_mod
from app.core import stream_readahead_proxy as srp_mod
from app.core import stream_splitter as ss_mod
from app.core.e2e_capture import E2ECaptureSession
from app.core.fmp4_continuous import ContinuousRead
from app.core.fmp4_early_close import ClosePolicy
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget, TransferHistory
from app.core.iso_bmff import fragmented as frag_mod
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.media_metadata import apply_probed_metadata, probe_remote_ts_duration, probe_remote_video_metadata
from app.core.pikpak.taxonomy import (
    PikPakAuthError,
    PikPakNotFoundError,
    PikPakPublishError,
    PikPakPublishFatalError,
    PikPakPublishRetryableError,
    PikPakQuotaError,
    PikPakTransientError,
    wrap_pikpak_failure,
)
from app.core.pikpak.taxonomy import (
    PikPakRiskControlError as CliPikPakRiskControlError,
)
from app.core.pipeline.engines._common import (
    ProgressReporter,
    _attributes_snapshot,
    _backfill_media_metadata_to_item,
    _has_valid_display_dims,
    _is_huge_file_size,
    _maybe_log_codec_compat_hint,
    _raise_if_control_signal,
    _send_file_with_floodwait_retry,
)
from app.core.pipeline.engines._remux import REMUX_TARGET_EXTENSIONS, mpegts_audio_copy_tracks
from app.core.pipeline.engines._types import SendFileKwargs, SplitChannel, SplitVolumePlan, VolumeJob
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.interfaces import DEFAULT_CLIENT_REGISTRY, ClientRegistryPort, TaskStorePort
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.pipeline.utils import _media_ext, build_media_attributes
from app.core.scheduler import RetryableTaskError, UploadCancelledError, UploadPausedError
from app.core.telethon_errors import is_telethon_retry_exhausted, is_telethon_upload_part_rejected
from app.core.volume_timing import UnsafeCut
from app.db.account_repository import SystemSettingsRepository

logger = logging.getLogger(__name__)

# Telegram 流式上传 (file_total_parts=-1 + 延迟发射 part 0) 临时分块 TTL 安全水位:
# 实测 <= 49.3 min 100% 成功, >= 68.0 min 触发 FILE_PART_1_MISSING; 单卷耗时 >= 45 min 且在
# SendMediaRequest 阶段遭遇 FilePartMissingError 时跳过原分卷大小盲目重试，直接触发缩容重规划。
FMP4_PART_TTL_REPLAN_THRESHOLD_S = 45 * 60.0
FMP4_PART_TTL_SAFE_TARGET_S = 50 * 60.0
FMP4_PART_TTL_MAX_STEP_INCREMENT = 3
_FILE_PART_MISSING_RE = re.compile(r"\bfile_part_\d+_missing\b", re.IGNORECASE)


def is_file_part_missing_error(err: BaseException) -> bool:
    """判定是否为 Telegram SendMediaRequest 阶段的分块缺失/TTL 过期异常 (如 FILE_PART_0/1_MISSING)。"""
    if isinstance(err, (FilePartMissingError, errors.FilePart0MissingError)):
        return True
    err_str = str(err).lower()
    return bool(
        _FILE_PART_MISSING_RE.search(err_str)
        or ("of the file is missing from storage" in err_str)
        or ("file part" in err_str and "missing" in err_str)
    )


def _compute_stss_keyframe_pts(v_track: Any, probed_metadata: Any) -> list[float] | None:
    """stss 关键帧时间轴计算 (供 probed_metadata 提取段; 无 stss 返回 None)。"""
    if not v_track.stbl.stss:
        return None
    stts_entries = [(e.sample_count, e.sample_delta) for e in v_track.stbl.stts]
    stss_samples = list(v_track.stbl.stss)
    first_cts = 0
    if v_track.stbl.ctts and len(v_track.stbl.ctts) > 0 and v_track.stbl.ctts[0].sample_count > 0:
        first_cts = v_track.stbl.ctts[0].sample_offset
    timescale = v_track.mdhd.timescale if v_track.mdhd.timescale > 0 else 1000
    movie_timescale = probed_metadata.mvhd.timescale if probed_metadata.mvhd.timescale > 0 else 1000
    elst_entries = (
        [(e.segment_duration, e.media_time) for e in v_track.edts.entries]
        if v_track.edts and v_track.edts.entries
        else None
    )
    return kp_mod.Mp4StssProber._compute_keyframe_pts(
        stts_entries=stts_entries,
        stss_samples=stss_samples,
        timescale=timescale,
        elst_entries=elst_entries,
        movie_timescale=movie_timescale,
        first_cts=first_cts,
    )


def _extract_from_probed_metadata(
    item: PublishItem,
    probed_metadata: Any,
    is_mp4_mov: bool,
    total_duration: float,
) -> tuple[float, list[float] | None, str, bool]:
    """Stage 0 透传元数据提取段:
    时长/宽高/编码回填 (经共享回填器) + elst 时长覆盖 + stss 关键帧轴。
    返回 (total_duration, keyframe_pts, audio_codec, copy_audio); 异常 debug 降级。
    """
    audio_codec = (item.audio_codec or "").lower().strip()
    keyframe_pts: list[float] | None = None
    try:
        if math.isfinite(probed_metadata.duration_s) and probed_metadata.duration_s > 0.0:
            total_duration = probed_metadata.duration_s
            item.duration_s = total_duration

        v_track = probed_metadata.video_track
        if v_track is not None:
            # 宽高/视频编码/音频编码回填与 VSSE probe 同构 —— 收敛共享回填器
            _backfill_media_metadata_to_item(item, probed_metadata)

            elst_entries = (
                [(e.segment_duration, e.media_time) for e in v_track.edts.entries]
                if v_track.edts and v_track.edts.entries
                else None
            )
            movie_timescale = probed_metadata.mvhd.timescale if probed_metadata.mvhd.timescale > 0 else 1000
            if elst_entries and movie_timescale > 0:
                elst_dur_s = sum(seg_dur for seg_dur, _ in elst_entries) / movie_timescale
                if elst_dur_s > 0:
                    total_duration = elst_dur_s
                    item.duration_s = elst_dur_s

            keyframe_pts = _compute_stss_keyframe_pts(v_track, probed_metadata)

        a_track = probed_metadata.audio_track
        if a_track is not None and a_track.stbl.stsd.entries:
            a_entry = a_track.stbl.stsd.entries[0]
            acodec = getattr(a_entry, "codec", "") or a_entry.format.decode("ascii", errors="replace")
            if not audio_codec and acodec:
                audio_codec = acodec.lower().strip()
                item.audio_codec = audio_codec
    except Exception as meta_extract_err:
        logger.debug("从 probed_metadata 提取元数据异常 (非致命): %s", meta_extract_err)
    is_aac = audio_codec in ("aac", "mp4a")
    return total_duration, keyframe_pts, audio_codec, bool(is_aac and is_mp4_mov)


async def _probe_mkv_cues(url: str, item: PublishItem) -> tuple[float, list[float] | None]:
    """MKV/WebM Cues 探测段: 关键帧轴 + 时长回填; 异常 debug 静默。返回 (total_duration, keyframe_pts)。"""
    total_duration = 0.0
    keyframe_pts: list[float] | None = None
    try:
        cues_res = await kp_mod.MkvCuesProber.probe_from_url(url)
        if cues_res.has_cues:
            keyframe_pts = cues_res.keyframe_pts_s
        if math.isfinite(cues_res.duration_s) and cues_res.duration_s > 0.0:
            total_duration = cues_res.duration_s
        if not _has_valid_display_dims(item.width, item.height) and _has_valid_display_dims(
            cues_res.width, cues_res.height
        ):
            item.width = cues_res.width
            item.height = cues_res.height
        if not item.video_codec and cues_res.video_codec:
            item.video_codec = cues_res.video_codec
        if not item.audio_codec and cues_res.audio_codec:
            item.audio_codec = cues_res.audio_codec
    except Exception as probe_err:
        logger.debug("MkvCuesProber 探测异常 (非致命): %s", probe_err)
    return total_duration, keyframe_pts


async def _probe_mp4_stss(
    url: str, item: PublishItem, audio_codec: str, is_mp4_mov: bool
) -> tuple[float, list[float] | None, str, bool]:
    """MP4/MOV/M4V STSS 探测段: 关键帧轴 + 时长/宽高/编解码回填; 异常 debug 静默。
    返回 (total_duration, keyframe_pts, audio_codec, copy_audio)。"""
    total_duration = 0.0
    keyframe_pts: list[float] | None = None
    try:
        mp4_res = await kp_mod.Mp4StssProber.probe_from_url(url, file_size=item.size_bytes)
        if mp4_res.has_cues:
            keyframe_pts = mp4_res.keyframe_pts_s
        if math.isfinite(mp4_res.duration_s) and mp4_res.duration_s > 0.0:
            total_duration = mp4_res.duration_s
        if not _has_valid_display_dims(item.width, item.height) and _has_valid_display_dims(
            mp4_res.width, mp4_res.height
        ):
            item.width = mp4_res.width
            item.height = mp4_res.height
        if not audio_codec and mp4_res.audio_codec:
            audio_codec = mp4_res.audio_codec.lower().strip()
            item.audio_codec = audio_codec
        if not item.video_codec and mp4_res.video_codec:
            item.video_codec = mp4_res.video_codec
    except Exception as probe_err:
        logger.debug("Mp4StssProber 探测异常 (非致命): %s", probe_err)
    is_aac = audio_codec in ("aac", "mp4a")
    return total_duration, keyframe_pts, audio_codec, bool(is_aac and is_mp4_mov)


async def probe_fmp4_media(
    url: str,
    item: PublishItem,
    context: PublishContext,
    probed_metadata: Any | None = None,
) -> tuple[str, bool, float, list[float] | None]:
    """fMP4 头部 MKV/MP4 探测回填段:
    关键帧/时长/宽高/编解码回填 + 编码提示; 探测值回填 item, 探测失败 logger.debug 静默。
    支持透传 Stage 0 的 probed_metadata 消除二次跨洋 HTTP Range 探测。
    返回 (ext, copy_audio, total_duration, keyframe_pts); TS 分卷必须取得可信时长。
    """
    ext = _media_ext(item)
    audio_codec = (item.audio_codec or "").lower().strip()
    is_mp4_mov = ext in (".mp4", ".mov", ".m4v")
    copy_audio = bool(audio_codec in ("aac", "mp4a") and is_mp4_mov)

    total_duration = float(item.duration_s or 0.0)
    if not math.isfinite(total_duration):
        total_duration = 0.0
    keyframe_pts = None
    probed_dur = 0.0

    if probed_metadata is not None:
        total_duration, keyframe_pts, audio_codec, copy_audio = _extract_from_probed_metadata(
            item, probed_metadata, is_mp4_mov, total_duration
        )
    elif ext in (".mkv", ".webm"):
        probed_dur, keyframe_pts = await _probe_mkv_cues(url, item)
    elif is_mp4_mov:
        probed_dur, keyframe_pts, audio_codec, copy_audio = await _probe_mp4_stss(url, item, audio_codec, is_mp4_mov)
    elif ext in REMUX_TARGET_EXTENSIONS and item.audio_codecs is None:
        meta = await probe_remote_video_metadata(
            url, ext, file_size=item.size_bytes, is_cancelled=context.is_cancelled, is_paused=context.is_paused
        )
        apply_probed_metadata(item, meta)
        if total_duration <= 0.0:
            total_duration = meta.duration_s
    if ext in REMUX_TARGET_EXTENSIONS and total_duration <= 0.0 and item.size_bytes > 0:
        ts_dur = await probe_remote_ts_duration(
            url, file_size=item.size_bytes, is_cancelled=context.is_cancelled, is_paused=context.is_paused
        )
        if ts_dur > 0.0:
            probed_dur = ts_dur

    if probed_dur > 0.0:
        total_duration = probed_dur
        item.duration_s = probed_dur

    await _maybe_log_codec_compat_hint(item, context)

    if not math.isfinite(total_duration) or total_duration <= 0.0:
        if ext in REMUX_TARGET_EXTENSIONS:
            raise PikPakPublishRetryableError("transient", "无法确认 MPEG-TS 源时长，已暂停分卷以避免截断")
        total_duration = max(10.0, item.size_bytes / (2 * 1024 * 1024))
    return ext, copy_audio, total_duration, keyframe_pts


def build_fmp4_send_kwargs(
    item: PublishItem, uploader: Any, plan: SplitVolumePlan, actual_dur: float, thumb_bytes: bytes | None
) -> SendFileKwargs:
    """fMP4 单卷发送参数构建: 分卷 caption + 实测时长优先属性 + 宽高链 + 封面注入。"""
    send_kwargs: SendFileKwargs = {
        "caption": ss_mod.format_part_caption(item.name, plan.part_index, plan.total_parts),
        "supports_streaming": True,
        "mime_type": "video/mp4",
    }
    vid_w, vid_h = item.width or 0, item.height or 0
    if not _has_valid_display_dims(vid_w, vid_h):
        vid_w, vid_h = int(uploader.video_width or 0), int(uploader.video_height or 0)
    if not _has_valid_display_dims(vid_w, vid_h):
        vid_w, vid_h = 0, 0
    send_kwargs["attributes"] = build_media_attributes(
        item, duration_s=(actual_dur or plan.duration_sec), width=vid_w, height=vid_h
    )
    if thumb_bytes:
        thumb_stream = io.BytesIO(thumb_bytes)
        thumb_stream.name = "thumbnail.jpg"
        send_kwargs["thumb"] = thumb_stream
    return send_kwargs


@dataclass(frozen=True)
class _UploadedVolume:
    uploader: fmp4_mod.ZeroDiskFmp4StreamUploader
    file: Any
    actual_dur: float
    started: float


_DESTINATION_REJECTION_ERRORS = (
    errors.PeerIdInvalidError,
    errors.ChannelInvalidError,
    errors.ChannelPrivateError,
    errors.ChatAdminRequiredError,
    errors.ChatIdInvalidError,
    errors.ChatRestrictedError,
    errors.ChatSendMediaForbiddenError,
    errors.ChatWriteForbiddenError,
    errors.InputUserDeactivatedError,
    errors.UserBannedInChannelError,
)
_SHARED_RPC_ERRORS = (errors.ForbiddenError, errors.UnauthorizedError)
_VOLUME_REJECTION_ERRORS = (errors.MediaInvalidError, errors.FilePartsInvalidError, errors.FilePartLengthInvalidError)
_THUMB_TRANSPORT_ERRORS = (TimeoutError, ConnectionError, errors.TimedOutError)
_AMBIGUOUS_RPC_ERRORS = (*_THUMB_TRANSPORT_ERRORS, errors.ServerError)


async def _upload_optional_thumb(
    client: Any, stream: io.BytesIO, context: PublishContext, transfer: TransferBudget
) -> Any:
    """The queued fMP4 path permits a missing video thumbnail. Posters are separate."""
    for attempt in range(2):
        _raise_if_control_signal(context)
        stream.seek(0)
        transfer.thumb_attempts += 1
        transfer.thumb_sent += stream.getbuffer().nbytes
        try:
            return await client.upload_file(stream)
        except (*_DESTINATION_REJECTION_ERRORS, *_SHARED_RPC_ERRORS):
            raise
        except RuntimeError as exc:
            if not is_telethon_upload_part_rejected(exc):
                raise
            logger.warning("fMP4 optional thumbnail part rejected by Telegram")
            return None
        except (*_AMBIGUOUS_RPC_ERRORS, errors.BadRequestError, ValueError) as exc:
            if isinstance(exc, ValueError) and not is_telethon_retry_exhausted(exc):
                raise
            if not attempt and isinstance(exc, _THUMB_TRANSPORT_ERRORS):
                await _sleep_backoff_with_control_watch(context, context.breathing.retry_backoff_s[0])
                continue
            logger.warning("fMP4 optional thumbnail unavailable (%s)", type(exc).__name__)
            break
    return None


async def _stage_with_prefix_repair(
    stage: Callable[..., Awaitable[None]],
    uploader: Any,
    file: Any,
    kwargs: SendFileKwargs,
    context: PublishContext,
    plan: Fmp4PartPlan,
    started: float,
    strict: bool,
) -> None:
    ranges = uploader.output_ranges if strict else {}
    for attempt in range(2):
        _raise_if_control_signal(context)
        try:
            await stage(file, kwargs, ranges)
            return
        except (FilePartMissingError, errors.FilePart0MissingError) as exc:
            _raise_if_control_signal(context)
            if attempt:
                raise pipe_expiry(plan, started, "repeated_missing") from exc
            if not settings.PIKPAK_FMP4_PREFIX_REPAIR:
                raise pipe_expiry(plan, started, "repair_disabled") from exc
            if not isinstance(file, types.InputFileBig) or file.id != uploader.file_id:
                raise pipe_expiry(plan, started, "ineligible_input") from exc
            if time.monotonic() - started >= FMP4_PART_TTL_REPLAN_THRESHOLD_S - 30:
                raise pipe_expiry(plan, started, "repair_window_closed") from exc
            index = exc.which if isinstance(exc, FilePartMissingError) else 0
            try:
                if not await uploader.repair_prefix_part(index, file.parts):
                    raise pipe_expiry(plan, started, "uncached_part") from exc
            except fmp4_mod.UploadPartRejectedError as repair_error:
                _raise_if_control_signal(context)
                raise pipe_expiry(plan, started, "repair_rejected") from repair_error
            except (*_AMBIGUOUS_RPC_ERRORS, ValueError) as repair_error:
                if isinstance(repair_error, ValueError) and not is_telethon_retry_exhausted(repair_error):
                    raise
                # SaveBigFilePart may have succeeded. Only the same assembly can confirm it.
                _raise_if_control_signal(context)
                if time.monotonic() - started >= FMP4_PART_TTL_REPLAN_THRESHOLD_S:
                    raise pipe_expiry(plan, started, "confirmation_window_closed") from repair_error
                logger.info("fMP4 part=%d repair unconfirmed, checking original input", plan.part_index)


def pipe_expiry(plan: Fmp4PartPlan, started: float, reason: str) -> fmp4_mod.PartTtlExpiredError:
    logger.warning("fMP4 part=%d local recovery reason=%s", plan.part_index, reason)
    return fmp4_mod.PartTtlExpiredError(
        plan.part_index, time.monotonic() - started, FMP4_PART_TTL_REPLAN_THRESHOLD_S, message=reason
    )


def _check_early_upload(uploaded: _UploadedVolume, plan: Fmp4PartPlan, kwargs: SendFileKwargs) -> None:
    uploader, file = uploaded.uploader, uploaded.file
    size = uploader.total_emitted_bytes
    block = fmp4_mod.PART_SIZE
    attrs = kwargs.get("attributes") or []
    if (
        not uploader.transfer
        or uploader.transfer.confirmed != size
        or size <= 0
        or file.id != uploader.file_id
        or file.name != plan.part_name
        or file.parts != (size + block - 1) // block
        or abs(uploaded.actual_dur - plan.duration_sec) > 0.001
        or len(attrs) != 1
        or not isinstance(attrs[0], types.DocumentAttributeVideo)
        or not attrs[0].supports_streaming
        or min(attrs[0].w, attrs[0].h) <= 0
    ):
        raise UnsafeCut("提前收卷的分块、文件名或视频属性异常")
    attrs[0].duration = uploaded.actual_dur


async def _finish_volume(
    uploaded: _UploadedVolume,
    client: Any,
    item: PublishItem,
    plan: Fmp4PartPlan,
    context: PublishContext,
    thumb_bytes: bytes | None,
    transfer: TransferBudget,
    stage: Callable[..., Awaitable[None]],
    checkpoint: Callable[..., Awaitable[None]] | None,
    strict: bool,
    capture_session: E2ECaptureSession,
) -> None:
    early = uploaded.uploader.early
    if early and early.aligned:
        plan = early.aligned
    if early and early.closed:
        plan = early.closed
        strict = True
        capture_session.rekey_fmp4_sink(early.plan.part_name, plan.part_name)

    async def assemble(file: Any, kwargs: SendFileKwargs, ranges: Any) -> None:
        await stage(file, kwargs, ranges, transfer)

    try:
        kwargs = build_fmp4_send_kwargs(item, uploaded.uploader, plan, uploaded.actual_dur, thumb_bytes)
        if early and (early.closed or early.expected or early.required):
            _check_early_upload(uploaded, plan, kwargs)
        if checkpoint:
            await checkpoint(uploaded.file, kwargs, uploaded.uploader, uploaded.started, uploaded.actual_dur)
        _raise_if_control_signal(context)
        if stream := kwargs.get("thumb"):
            kwargs["thumb"] = await _upload_optional_thumb(client, stream, context, transfer)
        await _stage_with_prefix_repair(
            assemble, uploaded.uploader, uploaded.file, kwargs, context, plan, uploaded.started, strict
        )
    except _DESTINATION_REJECTION_ERRORS as exc:
        capture_session.discard_part_sink(plan.part_name)
        raise PikPakPublishFatalError("permission", f"Telegram 目标不可用 · {type(exc).__name__}") from exc
    except (UploadCancelledError, UploadPausedError, FloodError, *_SHARED_RPC_ERRORS):
        raise
    except (fmp4_mod.PartTtlExpiredError, PikPakPublishError, UnsafeCut):
        capture_session.discard_part_sink(plan.part_name)
        raise
    except _VOLUME_REJECTION_ERRORS as exc:
        capture_session.discard_part_sink(plan.part_name)
        raise PikPakPublishFatalError("volume_rejected", f"Telegram 拒绝分卷请求 · {type(exc).__name__}") from exc
    except errors.BadRequestError as exc:
        capture_session.discard_part_sink(plan.part_name)
        raise PikPakPublishFatalError("telegram_send_failed", f"Telegram 拒绝发布请求 · {type(exc).__name__}") from exc
    except Exception as exc:
        capture_session.discard_part_sink(plan.part_name)
        raise UnconfirmedPartError("Telegram 分卷后处理未确认，已保留分卷计划，未发帖") from exc


async def _attempt_fmp4_part_upload(
    client: Any,
    item: PublishItem,
    plan: Fmp4PartPlan,
    url: str | tuple[str, str] | list[str],
    context: PublishContext,
    capture_session: E2ECaptureSession,
    *,
    threshold: int,
    ext: str,
    copy_audio: bool,
    thumb_bytes: bytes | None,
    prior_bytes: int,
    total_planned: int,
    workers_count: int,
    in_flight_count: int,
    registry: ClientRegistryPort | None,
    transfer: TransferBudget,
    stream_started_ref: list[float] | None = None,
    strict: bool = False,
    early: ClosePolicy | None = None,
    continuous: ContinuousRead | None = None,
) -> _UploadedVolume | tuple[int, int, float, str | tuple[str, str] | list[str]]:
    """Queue uploads stop at confirmed video parts. The compatibility channel still sends inline."""
    uploader = fmp4_mod.ZeroDiskFmp4StreamUploader(
        client=client,
        max_workers=workers_count,
        queue_size=max(12, workers_count * in_flight_count * 2),
        in_flight_per_connection=in_flight_count,
        capture_sink=capture_session.make_fmp4_sink(plan.part_name, fmp4_mod.PART_SIZE),
    )

    uploader.early = early
    uploader.continuous = continuous
    transfer.shared_reader = continuous is not None
    is_mpegts = ext in REMUX_TARGET_EXTENSIONS
    if transfer.queued and settings.PIKPAK_FMP4_PREFIX_REPAIR:
        uploader.prefix_cache = {}
    if strict:
        uploader.verify_audio_tracks = len(item.audio_codecs or ()) if is_mpegts else int(bool(item.audio_codec))
    attempt_started_at = time.monotonic()
    uploader.transfer = transfer
    stream = uploader.stream_to_telegram(
        pikpak_url=url,
        start_sec=plan.start_sec,
        end_sec=plan.end_sec,
        file_name=plan.part_name,
        copy_audio=copy_audio,
        part_index=plan.part_index,
        max_part_bytes=threshold,
        progress_callback=ProgressReporter(item, context, log_label="fMP4").make_split_part_hook(
            plan, prior_bytes, tolerant_args=False
        ),
        is_cancelled=context.is_cancelled,
        is_paused=context.is_paused,
        is_mkv=bool(ext in (".mkv", ".webm")),
        is_blind=plan.is_blind,
        force_single_input=is_mpegts,
        auto_small_file_mode=bool(early and (early.required or early.mode != "observe")),
        pause_yield=bool(early),
        audio_copy_tracks=mpegts_audio_copy_tracks(item) if is_mpegts else None,
        # Only tag Annex B MPEG-TS HEVC as hvc1; length-prefixed MP4/MOV hev1 inputs may carry in-band parameter sets.
        video_codec=item.video_codec if is_mpegts else None,
    )
    res_file, actual_dur = await transfer.watch(
        stream,
        lambda: _raise_if_control_signal(context),
        lambda: uploader._ordinary_flood_wait_until > time.time() or uploader._error_event.is_set(),
        uploader.chunk_queue.full,
        waiting=lambda: uploader._flood_wait_until > time.time(),
    )
    last_speed = uploader.last_speed
    raw_emitted = uploader.total_emitted_bytes
    effective_started_at = uploader.stream_started_at if uploader.stream_started_at is not None else attempt_started_at
    if transfer.queued and transfer.first_part is not None:
        effective_started_at = transfer.first_part
    if stream_started_ref is not None:
        stream_started_ref[0] = effective_started_at

    if transfer.queued:
        return _UploadedVolume(uploader, res_file, actual_dur, effective_started_at)

    send_kwargs = build_fmp4_send_kwargs(item, uploader, plan, actual_dur, thumb_bytes)
    try:
        sent, last_sf_err = await _send_file_with_floodwait_retry(
            client,
            context.target_chat_id,
            res_file,
            send_kwargs,
            retry_other_errors=True,
            log_label="fMP4 send_file",
            registry=registry,
            context=context,
        )
    except Exception as sf_exc:
        if is_file_part_missing_error(sf_exc):
            elapsed_s = max(0.0, time.monotonic() - effective_started_at)
            if elapsed_s >= FMP4_PART_TTL_REPLAN_THRESHOLD_S:
                raise fmp4_mod.PartTtlExpiredError(
                    part_index=plan.part_index,
                    elapsed_s=elapsed_s,
                    threshold_s=FMP4_PART_TTL_REPLAN_THRESHOLD_S,
                    message=(
                        f"Part {plan.part_index}/{plan.total_parts} 上传耗时 {elapsed_s:.1f}s "
                        f"(>= {FMP4_PART_TTL_REPLAN_THRESHOLD_S:.0f}s) 后在 SendMediaRequest 触发分块过期: {sf_exc}"
                    ),
                ) from sf_exc
        raise

    msg_id = getattr(sent, "id", 0)
    if not msg_id:
        raise PikPakPublishFatalError(
            "telegram_send_failed",
            f"fMP4 Part {plan.part_index}/{plan.total_parts} 消息发送失败 (未获取到有效 msg_id): {last_sf_err}",
        )
    sent_attrs = _attributes_snapshot(send_kwargs.get("attributes"))
    if sent_attrs is not None:
        sent_attrs["actual_dur"] = actual_dur
    capture_session.record_part_sent(
        plan.part_name,
        msg_id=int(msg_id),
        channel="fmp4",
        plan=plan,
        sent_attributes=sent_attrs,
    )

    logger.info(
        "🚀 fMP4 分卷发布成功: Part %d/%d (msg_id=%s, duration=%.2fs, bytes=%d, speed=%.2f MB/s)",
        plan.part_index,
        plan.total_parts,
        msg_id,
        actual_dur or plan.duration_sec,
        raw_emitted,
        last_speed,
    )

    return int(msg_id), (raw_emitted or int(item.size_bytes / total_planned)), last_speed, url


_THROTTLE_SIG_RE = re.compile(r"\b(?:429|502|503|504)\b|Too Many Requests|Service Unavailable")


def _is_throttle_signature_error(pe: Exception) -> bool:
    """底层异常文本含节点频控/过载特征 (503/429/502/504/Too Many Requests/Service Unavailable)。"""
    return bool(_THROTTLE_SIG_RE.search(str(pe)))


async def _sleep_backoff_with_control_watch(context: PublishContext, backoff: float) -> None:
    """重试退避睡眠, 保持 poll 粒度响应控制信号。"""
    end_time = time.monotonic() + backoff
    while time.monotonic() < end_time:
        _raise_if_control_signal(context)
        step = min(0.5, max(0.0, end_time - time.monotonic()))
        if step > 0:
            await asyncio.sleep(step)


def _raise_exhausted_fmp4_part_error(plan: Fmp4PartPlan, last_part_exc: Exception | None) -> None:
    if isinstance(
        last_part_exc,
        (
            scp_mod.ChunkFetchTransientError,
            PikPakTransientError,
            scp_mod.PikPakLinkExpiredError,
            RetryableTaskError,
            TimeoutError,
            ConnectionError,
            aiohttp.ClientError,
            ServerError,
            BadMessageError,
        ),
    ):
        category = "link_expired" if isinstance(last_part_exc, scp_mod.PikPakLinkExpiredError) else "transient"
        raise PikPakPublishRetryableError(
            category,
            f"Part {plan.part_index}/{plan.total_parts} 经历 3 次重试后仍然失败: {last_part_exc}",
            retry_after=getattr(last_part_exc, "retry_after", None),
        ) from last_part_exc

    raise PikPakPublishFatalError(
        "fmp4_part_failed", f"Part {plan.part_index}/{plan.total_parts} 经历 3 次重试后仍然失败: {last_part_exc}"
    ) from last_part_exc


def _handle_fmp4_attempt_exception(
    pe: Exception,
    *,
    plan: Fmp4PartPlan,
    capture_session: E2ECaptureSession,
    consecutive_part_missing: int,
    attempt_elapsed_s: float,
) -> int:
    # 先判 Telegram FilePartMissingError，避免分块编号恰好为 429/502/503/504 时
    # ("Part 503 of the file is missing from storage") 被节点频控正则误判为 CDN 503。
    if is_file_part_missing_error(pe):
        consecutive_part_missing += 1
        if consecutive_part_missing >= 2:
            capture_session.discard_part_sink(plan.part_name)
            raise fmp4_mod.PartTtlExpiredError(
                part_index=plan.part_index,
                elapsed_s=attempt_elapsed_s,
                threshold_s=FMP4_PART_TTL_REPLAN_THRESHOLD_S,
                message=(
                    f"Part {plan.part_index}/{plan.total_parts} 连续 {consecutive_part_missing} 次遭遇 "
                    f"SendMediaRequest 分块缺失 ({pe})，触发动态缩容重规划"
                ),
            ) from pe
        return consecutive_part_missing

    if not isinstance(pe, scp_mod.ChunkProviderError) and _is_throttle_signature_error(pe):
        capture_session.discard_part_sink(plan.part_name)
        raise wrap_pikpak_failure(
            scp_mod.PikPakThrottledError(f"fMP4 传输检测到节点频控/过载: {pe}", status=503)
        ) from pe
    return 0


async def _refresh_stream_url(
    refresh_url: Callable[[], Awaitable[str | tuple[str, str]]],
    previous: str | tuple[str, str] | list[str],
) -> str | tuple[str, str] | list[str]:
    try:
        return await refresh_url()
    except (
        PikPakAuthError,
        PikPakQuotaError,
        CliPikPakRiskControlError,
        PikPakPublishError,
        PikPakNotFoundError,
        scp_mod.PikPakThrottledError,
        scp_mod.PikPakRiskControlError,
        scp_mod.PikPakNotFoundError,
        RetryableTaskError,
        UploadCancelledError,
        UploadPausedError,
    ):
        raise
    except Exception as link_err:
        logger.warning("重新获取直链异常: %s", type(link_err).__name__)
        return previous


async def _retry_delay(plan: Fmp4PartPlan, context: PublishContext, attempt: int) -> None:
    ladder = context.breathing.retry_backoff_s
    delay = ladder[min(attempt, len(ladder) - 1)]
    logger.info("fMP4 Part %d/%d 网络抖动退避 %.1fs 后重试...", plan.part_index, plan.total_parts, delay)
    await _sleep_backoff_with_control_watch(context, delay)


def _stream_flood_wait(exc: FloodError) -> RetryableTaskError:
    wait_sec = float(getattr(exc, "seconds", 60) or 60)
    is_premium_flood = type(exc).__name__ == "FloodPremiumWaitError"
    return RetryableTaskError(
        f"分卷发送遇 {type(exc).__name__} ({int(wait_sec)}s)",
        retry_after=wait_sec,
        is_flood_wait=not is_premium_flood,
    )


async def stream_fmp4_volume(
    client: Any,
    item: PublishItem,
    plan: Fmp4PartPlan,
    url: str | tuple[str, str] | list[str],
    context: PublishContext,
    capture_session: E2ECaptureSession,
    *,
    threshold: int,
    ext: str,
    copy_audio: bool,
    thumb_bytes: bytes | None,
    prior_bytes: int,
    total_planned: int,
    workers_count: int,
    in_flight_count: int,
    refresh_url: Callable[[], Awaitable[str | tuple[str, str]]],
    proxy: srp_mod.LocalPagedRangeProxy | None = None,
    history: TransferHistory | None = None,
    registry: ClientRegistryPort | None = None,
    stage: Callable[..., Awaitable[None]] | None = None,
    checkpoint: Callable[..., Awaitable[None]] | None = None,
    strict: bool = False,
    early: ClosePolicy | None = None,
    continuous: ContinuousRead | None = None,
) -> tuple[int, int, float, str | tuple[str, str] | list[str]]:
    """Retry the data stream at most twice. Only the legacy channel sends inside that retry boundary."""
    last_part_exc: Exception | None = None
    consecutive_part_missing = 0

    for part_attempt in range(3):
        _raise_if_control_signal(context)

        if part_attempt > 0:
            logger.warning(
                "🔁 fMP4 分卷 Part %d/%d 触发重新索链并重跑 (尝试 %d/3): file_id=%s",
                plan.part_index,
                plan.total_parts,
                part_attempt + 1,
                item.item_id,
            )
            url = await _refresh_stream_url(refresh_url, url)

        stream_started_ref = [time.monotonic()]
        transfer = TransferBudget(plan.duration_sec, stage is not None, proxy, history, plan.part_index)
        transfer.stream_attempt = part_attempt + 1
        with transfer:
            try:
                result = await _attempt_fmp4_part_upload(
                    client,
                    item,
                    plan,
                    url,
                    context,
                    capture_session,
                    threshold=threshold,
                    ext=ext,
                    copy_audio=copy_audio,
                    thumb_bytes=thumb_bytes,
                    prior_bytes=prior_bytes,
                    total_planned=total_planned,
                    workers_count=workers_count,
                    in_flight_count=in_flight_count,
                    registry=registry,
                    transfer=transfer,
                    stream_started_ref=stream_started_ref,
                    strict=strict,
                    early=early,
                    continuous=continuous,
                )
            except (UploadCancelledError, UploadPausedError, asyncio.CancelledError):
                raise
            except (FloodWaitError, FloodError) as exc:
                raise _stream_flood_wait(exc) from exc
            except (
                SlowVolumeError,
                fmp4_mod.PartOversizeError,
                fmp4_mod.PartDurationInflatedError,
                fmp4_mod.PartTtlExpiredError,
            ):
                capture_session.discard_part_sink(plan.part_name)
                raise
            except (
                scp_mod.PikPakThrottledError,
                scp_mod.PikPakRiskControlError,
                CliPikPakRiskControlError,
                PikPakAuthError,
                PikPakQuotaError,
                PikPakNotFoundError,
                scp_mod.PikPakNotFoundError,
                PikPakPublishError,
            ) as risk_or_fatal_exc:
                capture_session.discard_part_sink(plan.part_name)
                if isinstance(risk_or_fatal_exc, PikPakPublishError):
                    # Re-raising an already classified error from itself loses its RPC cause.
                    raise
                raise wrap_pikpak_failure(risk_or_fatal_exc) from risk_or_fatal_exc
            except (UnsafeCut, RetryableTaskError):
                capture_session.discard_part_sink(plan.part_name)
                raise
            except Exception as pe:
                if stage is not None and isinstance(pe, RPCError) and not is_file_part_missing_error(pe):
                    raise
                if early and early.committing:
                    raise UnconfirmedPartError("提前收卷期间中断，请按保存的子卷计划恢复") from pe
                last_part_exc = pe
                consecutive_part_missing = _handle_fmp4_attempt_exception(
                    pe,
                    plan=plan,
                    capture_session=capture_session,
                    consecutive_part_missing=consecutive_part_missing,
                    attempt_elapsed_s=max(0.0, time.monotonic() - stream_started_ref[0]),
                )
                logger.warning(
                    "⚠️ fMP4 Part %d/%d 传输异常 (尝试 %d/3): %s",
                    plan.part_index,
                    plan.total_parts,
                    part_attempt + 1,
                    type(pe).__name__,
                )
                capture_session.discard_part_sink(plan.part_name)
                transfer.retry_reason = type(pe).__name__
            else:
                if not isinstance(result, _UploadedVolume):
                    return result
                # Exceptions in this else block cannot enter the stream retry handlers.
                assert stage is not None
                await _finish_volume(
                    result,
                    client,
                    item,
                    plan,
                    context,
                    thumb_bytes,
                    transfer,
                    stage,
                    checkpoint,
                    strict,
                    capture_session,
                )
                return 0, result.uploader.total_emitted_bytes, result.uploader.last_speed, url
        if continuous:
            await continuous.close()
            continuous = None
        if part_attempt < 2:
            await _retry_delay(plan, context, part_attempt)

    _raise_exhausted_fmp4_part_error(plan, last_part_exc)
    raise AssertionError("unreachable")


async def replan_fmp4_after_oversize(
    client: Any,
    context: PublishContext,
    capture_session: E2ECaptureSession,
    plans: Sequence[SplitVolumePlan],
    delivered_message_ids: list[int],
    replan_count: int,
    max_replan_attempts: int,
    last_part_exc: Exception | None,
    get_fresh_url: Callable[[], Awaitable[str]],
    item_id: str,
    task_store: TaskStorePort,
) -> tuple[int, str]:
    """非队列发布首卷未发出时的预规划调整。"""
    if replan_count > max_replan_attempts:
        raise PikPakPublishFatalError(
            "fmp4_part_failed", f"分卷超限重规划尝试 {max_replan_attempts} 次后仍未能自愈: {last_part_exc}"
        ) from last_part_exc

    if delivered_message_ids:
        raise PikPakPublishFatalError("fmp4_part_failed", "非队列发布缺少持久化计划，保留已发卷并停止重规划")
    base_parts = len(plans)
    forced_parts = base_parts + 1
    if isinstance(last_part_exc, fmp4_mod.PartTtlExpiredError) and last_part_exc.elapsed_s > 0 and base_parts > 0:
        scaled_parts = math.ceil(base_parts * (last_part_exc.elapsed_s / FMP4_PART_TTL_SAFE_TARGET_S))
        forced_parts = max(
            base_parts + 1,
            min(base_parts + FMP4_PART_TTL_MAX_STEP_INCREMENT, scaled_parts),
        )
    logger.info(
        "🔄 动态重规划分卷数由 %d 增加至 %d (重规划尝试 %d/%d)",
        base_parts,
        forced_parts,
        replan_count,
        max_replan_attempts,
    )
    url: str = ""
    try:
        url = await get_fresh_url()
    except Exception as link_err:
        logger.debug("fMP4 重规划刷新直链异常 (非致命): %s", link_err)
    return forced_parts, url


def compute_fmp4_plan_signature(
    plans: Sequence[Fmp4PartPlan], *, audio_copy_tracks: tuple[int, ...] | None = None
) -> str:
    """计算 fMP4 分卷切分边界的确定性签名 (含 part_index/start_sec/end_sec/is_blind)。

    防止断点恢复时因关键帧探测失败退化为等分盲切 (且分卷总数巧合一致) 而按错位边界续传拼接。
    """
    payload = [
        [int(p.part_index), round(float(p.start_sec), 6), round(float(p.end_sec), 6), bool(p.is_blind)] for p in plans
    ]
    # Saved TS volumes from the old single-track path must not be mixed with multitrack volumes.
    signature_payload = (
        payload if audio_copy_tracks is None else {"parts": payload, "audio_copy_tracks": audio_copy_tracks}
    )
    encoded = json.dumps(signature_payload, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    return hashlib.sha256(encoded).hexdigest()


async def _resolve_fmp4_proxy_cache_budget_bytes() -> int | None:
    """解析 fMP4 分页代理的统一 L1 缓存字节预算 (复用 PIKPAK_ENABLE_RING_BUFFER / pikpak_ring_buffer_mb)。"""
    if not settings.PIKPAK_ENABLE_RING_BUFFER:
        return None
    ring_mb = settings.PIKPAK_RING_BUFFER_MB
    try:
        ring_mb = await SystemSettingsRepository.get_int_async(
            "pikpak_ring_buffer_mb",
            settings.PIKPAK_RING_BUFFER_MB,
        )
    except Exception as db_err:
        logger.debug("读取动态配置 pikpak_ring_buffer_mb 异常，回退默认值: %s", db_err)
    if ring_mb <= 0:
        return None
    return int(ring_mb) * 1024 * 1024


class Fmp4SplitChannel(SplitChannel):
    """fMP4 动态分卷与管道流式传输通道实现。"""

    channel_name: str = "fmp4"
    channel_label: str = "fMP4"

    def __init__(
        self,
        item: PublishItem,
        context: PublishContext,
        threshold: int,
        get_fresh_url: Callable[[], Awaitable[str]],
        initial_url: str,
        ext: str,
        copy_audio: bool,
        total_duration: float,
        keyframe_pts: list[float] | None,
        thumb_bytes: bytes | None,
        pinned_regions: list[tuple[int, bytes]] | None = None,
        use_paged_proxy: bool = True,
        registry: ClientRegistryPort | None = None,
        estimated_output_bytes: int | None = None,
    ) -> None:
        self.item = item
        self.context = context
        self.threshold = threshold
        self.get_fresh_url = get_fresh_url
        self.current_url = initial_url
        self.ext = ext
        self.copy_audio = copy_audio
        self.total_duration = total_duration
        self.keyframe_pts = keyframe_pts
        self.thumb_bytes = thumb_bytes
        self.pinned_regions = pinned_regions
        self.use_paged_proxy = use_paged_proxy
        # Two default pages can cover a large fraction of a small remux.
        self.small_source = 0 < item.size_bytes <= 32 * 1024**2
        self.estimated_output_bytes = estimated_output_bytes
        # 账号池端口 (FloodWait 冷却标记), 默认 = 现状单例适配器
        self._registry = registry if registry is not None else DEFAULT_CLIENT_REGISTRY

        self.workers_count = max(2, min(int(context.upload_concurrency or 2), 8))
        self.in_flight_count = max(1, min(int(context.upload_in_flight_per_connection or 1), 4))
        self.proxy: Any | None = None
        self.inner_provider: Any | None = None
        self.stream_input_url: str | tuple[str, str] | list[str] = initial_url
        self.current_plans: list[Fmp4PartPlan] = []

    async def init_proxy(self) -> None:
        """按需初始化本地回环代理 (共享 2 MiB 分页缓存 + 复用环形缓冲预算与顺序预读窗口)。"""
        if self.use_paged_proxy:
            is_huge = _is_huge_file_size(self.item.size_bytes)
            effective_prefetch = (
                min(2, max(1, self.context.get_current_prefetch_concurrency()))
                if is_huge
                else (self.context.prefetch_concurrency or 3)
            )
            cache_budget_bytes = await _resolve_fmp4_proxy_cache_budget_bytes()
            if self.small_source and cache_budget_bytes is None:
                cache_budget_bytes = 8 * 1024**2
            page_prefetch_window = min(4, max(2, int(effective_prefetch)))
            self.inner_provider = scp_mod.PikPakStreamChunkProvider(
                file_id=self.item.item_id,
                file_name=self.item.upload_name,
                total_bytes=self.item.size_bytes,
                url_provider=self.get_fresh_url,
                initial_url=self.current_url,
                prefetch_concurrency=effective_prefetch,
            )
            self.proxy = srp_mod.LocalPagedRangeProxy(
                provider=self.inner_provider,
                pinned_regions=self.pinned_regions,
                page_size=256 * 1024 if self.small_source else srp_mod.LocalPagedRangeProxy.DEFAULT_PAGE_SIZE,
                cache_budget_bytes=cache_budget_bytes,
                page_prefetch_window=page_prefetch_window,
                adaptive=True,
            )
            try:
                await self.proxy.start()
            except BaseException:
                await self.aclose()
                raise
            self.stream_input_url = self.proxy_input()

    def proxy_input(self) -> str | tuple[str, str]:
        assert self.proxy is not None
        if self.ext in REMUX_TARGET_EXTENSIONS or (self.small_source and self.copy_audio):
            return str(self.proxy.main_url)
        return (self.proxy.video_url, self.proxy.audio_url)

    async def refresh_url(self, prefetched_url: str | None = None) -> str | tuple[str, str]:
        """获取或应用新直链: 代理模式下热更 inner_provider 并返回稳定的回环输入。"""
        fresh = prefetched_url if prefetched_url is not None else await self.get_fresh_url()
        self.current_url = fresh
        if self.proxy is not None and self.inner_provider is not None:
            self.inner_provider.update_url(fresh)
            return self.proxy_input()
        return fresh

    def plan_volumes(self, force_parts: int | None = None) -> list[Fmp4PartPlan]:
        plans = frag_mod.plan_video_fmp4_parts(
            total_bytes=max(self.item.size_bytes, self.estimated_output_bytes or 0),
            threshold_bytes=self.threshold,
            total_duration_s=self.total_duration,
            keyframe_pts_s=self.keyframe_pts,
            file_name=self.item.upload_name,
            force_num_parts=force_parts,
        )
        self.current_plans = plans
        return plans

    def get_plan_signature(self, plans: Sequence[SplitVolumePlan]) -> str | None:
        if not plans or not all(isinstance(p, Fmp4PartPlan) for p in plans):
            return None
        return compute_fmp4_plan_signature(
            [p for p in plans if isinstance(p, Fmp4PartPlan)],
            audio_copy_tracks=mpegts_audio_copy_tracks(self.item) if self.ext in REMUX_TARGET_EXTENSIONS else None,
        )

    def get_cached_volume_bytes(self, plan_idx: int, plan: SplitVolumePlan) -> int:
        # Fmp4PartPlan 无单卷体积字段: 按均值估算 (与原 getattr 缺省回退语义逐字等价)
        return int(self.item.size_bytes // max(1, len(self.current_plans)))

    async def prepare_part(self, plan_idx: int, plan: SplitVolumePlan) -> None:
        if plan_idx > 0:
            self.stream_input_url = await self.refresh_url()

    async def stream_part(
        self,
        job: VolumeJob,
        client: Any,
        context: PublishContext,
        capture_session: E2ECaptureSession,
        reporter: ProgressReporter,
    ) -> tuple[int, int, float]:
        msg_id, emitted_bytes, volume_speed, new_url = await stream_fmp4_volume(
            client=client,
            item=self.item,
            plan=self.current_plans[job.part_index - 1],
            url=self.stream_input_url,
            context=context,
            capture_session=capture_session,
            threshold=self.threshold,
            ext=self.ext,
            copy_audio=self.copy_audio,
            thumb_bytes=self.thumb_bytes,
            prior_bytes=job.prior_bytes,
            total_planned=job.total_parts,
            workers_count=self.workers_count,
            in_flight_count=self.in_flight_count,
            refresh_url=self.refresh_url,
            proxy=self.proxy,
            registry=self._registry,
        )
        self.stream_input_url = new_url
        return msg_id, emitted_bytes, volume_speed

    async def handle_oversize(
        self,
        client: Any,
        context: PublishContext,
        capture_session: E2ECaptureSession,
        plans: Sequence[SplitVolumePlan],
        delivered_message_ids: list[int],
        replan_count: int,
        max_replan_attempts: int,
        exc: Exception,
        item_id: str,
        task_store: TaskStorePort,
    ) -> int:
        forced_parts, fresh_url = await replan_fmp4_after_oversize(
            client=client,
            context=context,
            capture_session=capture_session,
            plans=plans,
            delivered_message_ids=delivered_message_ids,
            replan_count=replan_count,
            max_replan_attempts=max_replan_attempts,
            last_part_exc=exc,
            get_fresh_url=self.get_fresh_url,
            item_id=item_id,
            task_store=task_store,
        )
        if fresh_url:
            self.stream_input_url = await self.refresh_url(fresh_url)
        return int(forced_parts)

    async def aclose(self) -> None:
        if self.proxy is not None:
            try:
                await self.proxy.close()
                logger.info(
                    "fMP4 proxy source_B=%d ranges=%d served_B=%d unused_B=%d peak_pages=%d peak_fetches=%d source_repeat_B=%d",
                    self.proxy.provider.range_bytes,
                    self.proxy.provider.range_requests,
                    self.proxy.bytes_served,
                    self.proxy.wasted_bytes + self.proxy.unused_bytes,
                    self.proxy.peak_pages,
                    self.proxy.peak_fetches,
                    getattr(self.proxy.provider, "repeat_bytes", 0),
                )
            except Exception as p_stop_err:
                logger.debug("关闭 LocalPagedRangeProxy 异常 (非致命): %s", p_stop_err)
        if self.inner_provider is not None:
            try:
                await self.inner_provider.aclose()
            except Exception as p_close_err:
                logger.debug("关闭 inner_provider 异常 (非致命): %s", p_close_err)
