"""PikPak fMP4 journal executor. Read the saved plan before any CDN work."""

import asyncio
import logging
import math
import os
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import asdict, replace
from typing import Any

import aiohttp
from telethon import errors, utils

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe
from app.core.e2e_capture import E2ECaptureSession
from app.core.fmp4_continuous import ContinuousRead
from app.core.fmp4_early_close import ClosePolicy, UnsupportedContinuous
from app.core.fmp4_sizing import Advice, Flow, recommend
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget, TransferHistory
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.keyframe_prober import MkvCuesProber, Mp4StssProber
from app.core.pikpak.taxonomy import (
    PikPakCliTimeoutError,
    PikPakPublishError,
    PikPakPublishRetryableError,
    PikPakTransientError,
    wrap_pikpak_failure,
)
from app.core.pipeline.engines._common import _inter_part_breathing_delay, _raise_if_control_signal
from app.core.pipeline.engines._remux import REMUX_TARGET_EXTENSIONS
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.engines.pikpak.fmp4 import (
    Fmp4SplitChannel,
    _sleep_backoff_with_control_watch,
    stream_fmp4_volume,
)
from app.core.pipeline.engines.pikpak.volume_delivery import (
    PendingAssembly,
    PendingReceipt,
    RefreshUpload,
    VolumeDelivery,
)
from app.core.pipeline.engines.pikpak.volume_input import checkpoint_input, drop_input, recover_input, reserve
from app.core.pipeline.interfaces import TaskStorePort
from app.core.pipeline.models import TransportOutcome
from app.core.scheduler import RetryableTaskError
from app.core.volume_timing import (
    UnsafeCut,
    cut_candidates,
    nearby_keyframe,
    probe_cut_candidates,
    probe_keyframe_before,
)
from app.volume_plan import (
    MAX_FANOUT,
    MIN_SECONDS,
    Record,
    RevisionConflict,
    align_roots,
    can_align_root,
    check_capacity,
    children_by_parent,
    coverage_errors,
    discard_media,
    input_binding,
    leaves,
    legacy_tail,
    media_binding,
    operation_binding,
    replacement,
    signature,
    unfinished_directories,
    validate,
)

logger = logging.getLogger(__name__)

_REPLAN = (SlowVolumeError, pipe.PartOversizeError, pipe.PartDurationInflatedError, pipe.PartTtlExpiredError)
_TRANSIENT = (TimeoutError, ConnectionError, aiohttp.ClientError, PikPakTransientError, PikPakCliTimeoutError)
_LOCAL_FAILURES = {"transient", "link_expired", "fmp4_part_failed"}
_META = ("width", "height", "audio_codec", "audio_codecs", "video_codec", "detected_ext")


def caption(v: Record, name: str, group: list[Record] | None) -> str:
    spec = v["spec"]
    child = ""
    if group:
        position = group.index(v) + 1
        child = f" · {position}/{len(group)}"
        if any(x["key"].count(".") > 1 for x in group):
            child += f" · 第 {v['key']} 卷"
    return f"[{spec['part_index']:02}/{spec['total_parts']:02}{child}] {name[:380]}"


def create_plan(channel: Fmp4SplitChannel, identity: Record) -> Record:
    plans = channel.plan_volumes()
    stem = os.path.splitext(channel.item.upload_name)[0]
    volumes = []
    for plan in plans:
        name = f"{stem}.part{plan.part_index:03}.mp4"
        volumes.append(dict(key=str(plan.part_index), parent="", spec=asdict(replace(plan, part_name=name))))
    result: Record = dict(journal_version=2, identity=identity, token=secrets.token_hex(6), volumes=volumes, revision=0)
    if settings.PIKPAK_FMP4_SPLIT_FANOUT:
        result.update(layout_version=2, fanout=settings.PIKPAK_FMP4_SPLIT_FANOUT)
    result["signature"] = signature(result)
    return result


def restore(saved: Record, item: Any) -> Record:
    try:
        validate(saved)
        identity: Record = saved["identity"]
        if (identity["file"], identity["name"], identity["size"]) != (item.item_id, item.name, item.size_bytes):
            raise ValueError("源文件身份变化")
        for attr, value in identity["metadata"].items():
            if attr in _META:
                setattr(item, attr, tuple(value) if attr == "audio_codecs" and value else value)
        item.duration_s = identity["duration"]
        return identity
    except (AttributeError, KeyError, TypeError, ValueError, IndexError) as exc:
        raise UnconfirmedPartError("源文件或分卷计划冲突，已保留回执，请人工核对") from exc


class VolumePublisher:
    def __init__(
        self, channel: Fmp4SplitChannel, store: TaskStorePort, client: Any, capture: E2ECaptureSession
    ) -> None:
        self.ch = channel
        self.ctx = channel.context
        self.item = channel.item
        self.client = client
        self.store = store
        self.capture = capture
        self.history = TransferHistory(mode=settings.PIKPAK_FMP4_SIZING)
        self.speed = 0.0
        self.prior = 0
        self.started = False
        self.reader: ContinuousRead | None = None
        self.reader_unsupported = False
        self.plan: Record = {}
        self.delivery: VolumeDelivery
        self.stale = False

    async def refresh_conflict_snapshot(self) -> None:
        try:
            row = await self.store.get_by_id(self.ctx.task_id)
        except Exception:
            # Cancellation still propagates. A read error must not mask the conflict.
            logger.warning("Cannot reload volume plan after revision conflict", exc_info=True)
            return
        if row:
            self.ctx.volume_plans = row["params"].get("volume_plans", {})

    async def save(self) -> None:
        if self.stale:
            raise UnconfirmedPartError("分卷账本已变更，请恢复对账")
        revision = self.plan["revision"]
        write = asyncio.create_task(
            self.store.save_volume_plan(self.ctx.task_id, self.item.item_id, self.plan, revision)
        )
        cancellation: asyncio.CancelledError | None = None
        try:
            while True:
                try:
                    await asyncio.shield(write)
                    break
                except asyncio.CancelledError as exc:
                    if write.cancelled():
                        raise
                    # The caller may be cancelled again while the same CAS is committing.
                    if cancellation is None:
                        cancellation = exc
        except Exception as exc:
            if isinstance(exc, RevisionConflict) and cancellation is None:
                # Never retry a post-RPC write against a newer revision. The next
                # run must reconcile its pending operation before doing more work.
                self.stale = True
                await self.refresh_conflict_snapshot()
                raise UnconfirmedPartError("分卷账本已变更，已重新读取，请恢复对账") from exc
            if cancellation is None:
                # A failed post-send write leaves the prior pending operation on disk.
                raise UnconfirmedPartError("分卷账本写入失败，已保留消息，请恢复对账") from exc
            logger.exception("取消期间分卷账本写入失败，保留已持久化的账本供恢复核对")
        else:
            self.plan["revision"] += 1
        if cancellation is not None:
            raise cancellation

    async def run(self, saved: Record | None, source_metadata: Any) -> TransportOutcome:
        try:
            return await self.execute(saved, source_metadata)
        except errors.FloodError as exc:
            raise RetryableTaskError(
                "Telegram 分卷发布限流",
                retry_after=getattr(exc, "seconds", 60),
                is_flood_wait=not isinstance(exc, errors.FloodPremiumWaitError),
            ) from exc

        finally:
            await self.stop_reader()

    async def stop_reader(self) -> None:
        if self.reader:
            await self.reader.close()
            self.reader = None

    async def read_source(self, source_metadata: Any) -> Record:
        attempt = 0
        while True:
            _raise_if_control_signal(self.ctx)
            try:
                raw: Record = await source_metadata(self.item.item_id)
                return raw
            except _TRANSIENT as exc:
                if attempt == 2:
                    raise PikPakPublishRetryableError("transient", "PikPak 源文件信息读取失败") from exc
                await self.backoff(attempt)
                attempt += 1

    async def backoff(self, attempt: int) -> None:
        delays = self.ctx.breathing.retry_backoff_s
        await _sleep_backoff_with_control_watch(self.ctx, delays[min(attempt, len(delays) - 1)])

    def bind_features(self, identity: Record, saved: Record | None) -> bool:
        if saved is None or "timing_version" in saved["identity"]:
            identity["timing_version"] = 2
        # Bind opt-in to new N-way journals only. A restart can disable future
        # advice without changing the signature or reinterpreting legacy plans.
        if (
            settings.PIKPAK_FMP4_EARLY_CLOSE == "apply" and settings.PIKPAK_FMP4_SPLIT_FANOUT
            if saved is None
            else "early_version" in saved["identity"]
        ):
            identity["early_version"] = 1
        adaptive = (
            self.history.mode == "apply" and bool(settings.PIKPAK_FMP4_SPLIT_FANOUT)
            if saved is None
            else "sizing_version" in saved["identity"]
        )
        if adaptive:
            identity["sizing_version"] = 1
        elif self.history.mode == "apply":
            self.history.mode = "observe"
        return adaptive

    async def execute(self, saved: Record | None, source_metadata: Any) -> TransportOutcome:
        _raise_if_control_signal(self.ctx)
        peer = await self.client.get_input_entity(self.ctx.target_chat_id)
        sender = (await self.client.get_me()).id
        source = {}
        if source_metadata:
            raw = await self.read_source(source_metadata)
            if (
                str(raw.get("id")) != self.item.item_id
                or int(raw.get("size") or 0) != self.item.size_bytes
                or raw.get("trashed")
            ):
                raise UnconfirmedPartError("PikPak 源文件身份变化，已停止发布，请人工核对")
            source = {k: raw.get(k) for k in ("id", "hash", "md5_checksum", "created_time")}
        metadata = {k: getattr(self.item, k) for k in _META}
        if self.item.audio_codecs is not None:
            metadata["audio_codecs"] = list(self.item.audio_codecs)
        identity = dict(
            version=1,
            file=self.item.item_id,
            name=self.item.name,
            size=self.item.size_bytes,
            source=source,
            sender=sender,
            peer=utils.get_peer_id(peer),
            account=self.ctx.account_id,
            ext=self.ch.ext,
            copy_audio=self.ch.copy_audio,
            duration=self.ch.total_duration,
            metadata=metadata,
            paged=self.ch.use_paged_proxy,
        )
        adaptive = self.bind_features(identity, saved)
        if (
            settings.PIKPAK_FMP4_CONTINUOUS
            and settings.PIKPAK_FMP4_SPLIT_FANOUT
            and self.ch.use_paged_proxy
            and self.ch.ext in REMUX_TARGET_EXTENSIONS
            and (self.item.video_codec or "").lower() in ("avc", "avc1", "h264")
            and not self.item.audio_codec
            and not self.item.audio_codecs
            if saved is None
            else "continuous_version" in saved["identity"]
        ):
            identity["continuous_version"] = 1
        if saved is None:
            self.plan = create_plan(self.ch, identity)
            # Save a bounded set of candidates, never the whole source index.
            for root in self.plan["volumes"]:
                a, b = root["spec"]["start_sec"], root["spec"]["end_sec"]
                if count := self.plan.get("fanout"):
                    root["cues"] = self.cached_cuts(a, b, count, self.ch.keyframe_pts or [])
                    if adaptive:
                        root["cues"] = self.sizing_cues(root)
                    continue
                root["cue"] = min(
                    (x for x in self.ch.keyframe_pts or [] if a + (b - a) / 4 <= x <= b - (b - a) / 4),
                    key=lambda x: abs(x - (a + b) / 2),
                    default=None,
                )
            await self.save()
        else:
            self.plan = saved
            if identity != saved["identity"]:
                raise UnconfirmedPartError("源文件、发送账号或频道与原计划不符，请人工核对")
        self.delivery = VolumeDelivery(self.client, peer, self.ctx, self.plan, self.save)
        await self.delivery.updates.bind(sender)
        volumes = self.plan["volumes"]
        await self.recover(volumes)
        return await self.process_roots(volumes)

    async def recover(self, volumes: list[Record]) -> None:
        if self.plan.get("journal_version", 1) == 1:
            # Preserve old captions, random IDs, plan signatures and media bindings.
            for v in volumes:
                if op := v.get("pending"):
                    op["binding"] = operation_binding(self.plan, v, op)
            self.plan["journal_version"] = 2
            await self.save()
        for v in volumes:
            if v.get("pending"):
                _raise_if_control_signal(self.ctx)
                try:
                    await self.delivery.reconcile(v)
                except PendingReceipt:
                    continue
                if v.get("message"):
                    self.record_sent(v)
        # Resume without opening a source URL, re-probing or requesting a new thumbnail.
        for v in volumes:
            if v.get("assembly") and not self.ctx.volume_repair:
                _raise_if_control_signal(self.ctx)
                await self.resume_assembly(v)

    async def process_root(self, root: Record) -> list[Record]:
        try:
            if root.get("needs_cut"):
                return await self.split(root)
            return await self.try_precut(root) or await self.publish(root) or []
        except (*_REPLAN, UnsafeCut):
            if root.get("directory"):
                children = children_by_parent(self.plan)[root["key"]]
                await self.gap(children[0], "提前收卷后校验失败或分块失效")
                return children
            decision = self.history.decision
            return await self.split(root, advice=decision if self.history.mode == "apply" else None)
        except PikPakPublishError as exc:
            children = children_by_parent(self.plan).get(root["key"], [])
            await self.mark_local_failure(children[0] if children else root, exc)
            return children

    async def process_roots(self, volumes: list[Record]) -> TransportOutcome:
        groups = children_by_parent(self.plan)
        roots = groups[""]
        ordered = []
        for i, root in enumerate(roots, 1):
            _raise_if_control_signal(self.ctx)
            children = leaves(groups, root) if root["key"] in groups else []
            if not children and self.should_attempt(root):
                children = await self.process_root(root)
            elif (
                self.selected_group(root)
                and not children
                and root.get("card_due")
                and root.get("gap")
                and not root.get("pending")
            ):
                await self.delivery.card(root, [])
            if children and not root.get("pending") and self.selected_group(root):
                await self.group(root, children)
            ordered.extend(children or [root])
            if (
                i < len(roots)
                and self.started
                and any(v["spec"]["part_index"] > i and self.should_attempt(v) for v in volumes)
            ):
                await _inter_part_breathing_delay(self.ctx, i, len(roots), "fMP4")
        # The final send may have completed while the user cancelled. Its
        # receipt is durable, but file settlement and cleanup must wait.
        _raise_if_control_signal(self.ctx)
        pending = [v["key"] for v in volumes if v.get("pending")]
        missing = [v["key"] for v in ordered if v.get("gap") and not v.get("pending")]
        if self.history.mode != "off":
            logger.info(
                "fMP4 sizing=%s planned_parts=%d delivered_parts=%d gaps=%d pending=%d undelivered_s=%.3f",
                self.history.mode,
                len(ordered),
                sum(bool(v.get("message")) for v in ordered),
                len(missing),
                len(pending),
                sum(v["spec"]["duration_sec"] for v in ordered if not v.get("message")),
            )
        return TransportOutcome(
            message_ids=[v["message"]["id"] for v in ordered if v.get("message")],
            missing_volumes=missing,
            waiting_volumes=[v["key"] for v in ordered if v.get("waiting") and not v.get("pending")],
            pending_volumes=pending,
            assembly_volumes=[v["key"] for v in volumes if v.get("assembly")],
            unfinished_volumes=[
                v["key"]
                for v in ordered
                if not (v.get("message") or v.get("gap") or v.get("pending") or v.get("assembly") or v.get("waiting"))
            ],
            unfinished_directories=unfinished_directories(self.plan),
            speed_mb_s=self.speed,
            client_label=self.ctx.account_display or "Userbot",
        )

    def selected_group(self, root: Record) -> bool:
        selected = self.ctx.volume_repair.get(self.item.item_id, [])
        return not self.ctx.volume_repair or any(k.split(".")[0] == root["key"] for k in selected)

    def should_attempt(self, v: Record) -> bool:
        if v.get("message") or v.get("pending") or v.get("assembly"):
            return False
        if v.get("parent") and v.get("media") and not v.get("gap"):
            # A restart may find media saved before its waiting marker. The selected
            # group still verifies every child before publication, and stage() is a no-op.
            return True
        if not v.get("gap"):
            return self.selected_leaf(v)
        selected = self.ctx.volume_repair.get(self.item.item_id, [])
        return v["key"] in selected and v.get("attempt") != self.ctx.repair_id

    def selected_leaf(self, v: Record) -> bool:
        selected = self.ctx.volume_repair.get(self.item.item_id, [])
        return not self.ctx.volume_repair or any(v["key"] == k or v["key"].startswith(k + ".") for k in selected)

    async def url(self) -> None:
        last_error: Exception | None = None
        for attempt in range(3):
            _raise_if_control_signal(self.ctx)
            try:
                await self._prepare_input()
                return
            except PikPakPublishError as exc:
                if exc.category not in {"link", "link_expired", "transient"}:
                    raise
                last_error = exc
            except _TRANSIENT as exc:
                last_error = exc
            if attempt < 2:
                await self.backoff(attempt)
        raise PikPakPublishRetryableError("link_expired", "分卷索链失败") from last_error

    async def _prepare_input(self) -> None:
        if not self.started:
            if not self.ch.current_url:
                self.ch.current_url = await self.ch.get_fresh_url()
                self.ch.stream_input_url = self.ch.current_url
            await self.ch.init_proxy()
            if self.history.mode != "off" and self.ch.inner_provider:
                self.ch.inner_provider.tracked_ranges = []
            self.started = True
        else:
            self.ch.stream_input_url = await self.ch.refresh_url()

    def sizing_cues(self, root: Record) -> list[float]:
        spec = root["spec"]
        points = set(root.get("cues", []))
        if root.get("cue"):
            points.add(root["cue"])
        for n in range(2, self.plan.get("fanout", MAX_FANOUT) + 1):
            points.update(self.cached_cuts(spec["start_sec"], spec["end_sec"], n, self.ch.keyframe_pts or []))
        return sorted(points)

    def evaluator(self, root: Record) -> Callable[[Flow], Advice]:
        spec = root["spec"]
        cues = root.get("cues", []) if self.history.mode == "apply" else self.sizing_cues(root)
        limit = self.plan.get("fanout", MAX_FANOUT)
        plan, threshold, mode = self.plan, self.ch.threshold, self.history.mode

        def evaluate(flow: Flow) -> Advice:
            advice = recommend(flow, spec["start_sec"], spec["end_sec"], cues, threshold, limit)
            if advice.cuts and mode == "apply":
                try:
                    check_capacity(plan, root, len(advice.cuts) + 1)
                except ValueError:
                    return replace(advice, reason="capacity", cuts=())
            return advice

        return evaluate

    async def predict(self, root: Record) -> Advice:
        flow = self.history.fresh()
        if not flow:
            return Advice("expired" if self.history.recent else "insufficient")
        # A previous prefix belongs to another range. Start from the file estimate
        # until complete local fragments become available.
        rate = max(self.item.size_bytes, self.ch.estimated_output_bytes or 0) / self.ch.total_duration
        flow = replace(flow, prefix_s=0, prefix_bytes=0, output_rate=rate)
        advice = self.evaluator(root)(flow)
        if self.history.mode != "apply" or advice.reason != "no_safe_cut" or not self.ch.proxy:
            return advice
        # Unindexed sources (e.g. TS). Only probe bounded windows via the
        # existing page pool, never start a second scanner during a stream.
        await self.stop_reader()
        provider = self.ch.proxy.provider
        expired = provider.expired_links
        try:
            cues = await self.cuts(root, advice.lower)
        except UnsafeCut:
            return advice
        except PikPakPublishError as exc:
            if exc.category not in _LOCAL_FAILURES:
                raise
            return replace(advice, reason="probe_failed")
        finally:
            # The stream watcher is not running during this probe. A successful
            # retry on a fresh URL also invalidates the old throughput sample.
            if provider.expired_links != expired:
                self.history.reset()
        if not self.history.fresh():
            return Advice("expired" if self.history.recent else "link_or_retry")
        return self.evaluator(dict(root, cues=cues))(flow)

    async def try_precut(self, root: Record) -> list[Record]:
        spec = root["spec"]
        if self.ctx.volume_repair or any(
            root.get(k) for k in ("media", "assembly", "card", "gap", "pending", "message", "request")
        ):
            return []
        if self.history.mode != "off":
            advice = await self.predict(root)
            self.history.log_advice(root["key"], advice)
            if self.history.mode == "apply":
                return await self.split(root, predictive=True, advice=advice) if advice.cuts else []
        if not self.history.at_risk(spec["duration_sec"]):
            return []
        logger.info(
            "fMP4 part=%d precut=recent_slow_flow estimated_s=%.1f",
            spec["part_index"],
            self.history.seconds_per_media_second * spec["duration_sec"],
        )
        return await self.split(root, predictive=True)

    @staticmethod
    def cut_windows(a: float, b: float, count: int) -> list[tuple[float, float]]:
        step = (b - a) / count
        return [(a + (i - 1) * step, a + (i + 1) * step) for i in range(1, count)]

    @classmethod
    def cached_cuts(cls, a: float, b: float, count: int, points: list[float]) -> list[float]:
        return sorted({p for lo, hi in cls.cut_windows(a, b, count) for p in cut_candidates(lo, hi, points)})

    @staticmethod
    def cut_sequence(
        start: float, end: float, windows: list[tuple[float, float]], options: list[list[float]]
    ) -> list[float]:
        states: list[tuple[float, tuple[float, ...]]] = [(0.0, (start,))]
        for (low, high), points in zip(windows, options, strict=True):
            target = (low + high) / 2
            next_states = []
            for point in points:
                if end - point < MIN_SECONDS:
                    continue
                prev = min((s for s in states if point - s[1][-1] >= MIN_SECONDS), default=None)
                if prev is not None:
                    next_states.append((prev[0] + abs(point - target), (*prev[1], point)))
            states = next_states
        return list(min(states)[1][1:]) if states else []

    async def probe_cuts(self, low: float, high: float, cached: list[float], *, single: bool) -> list[float]:
        if not cached and not self.started:
            await self.url()
        url = self.ch.stream_input_url if self.ch.proxy is not None else self.ch.current_url
        source = url if isinstance(url, str) else url[0]
        _raise_if_control_signal(self.ctx)
        proxy = self.ch.proxy if not cached else None
        if proxy:
            proxy.read_error = None
            proxy.set_backpressure(True)
        try:
            if single:
                return [await nearby_keyframe(source, low, high, cached)]
            return await probe_cut_candidates(source, low, high)
        except UnsafeCut as exc:
            if proxy and proxy.read_error:
                raise wrap_pikpak_failure(proxy.read_error) from exc
            raise
        finally:
            if proxy:
                await proxy.end_read()

    async def cuts(self, v: Record, count: int) -> list[float]:
        _raise_if_control_signal(self.ctx)
        a, b = v["spec"]["start_sec"], v["spec"]["end_sec"]
        cached = v.get("cues", [v["cue"]] if v.get("cue") else [])
        windows = self.cut_windows(a, b, count)
        options = [cut_candidates(lo, hi, cached) for lo, hi in windows]
        if count == 2:
            lo, hi = windows[0]
            return await self.probe_cuts(lo, hi, options[0], single=True)
        if result := self.cut_sequence(a, b, windows, options):
            return result
        # An older journal may have cached only the closest cue per window.
        # Probe each bounded window once before concluding that no complete split exists.
        for (lo, hi), points in zip(windows, options, strict=True):
            try:
                points.extend(await self.probe_cuts(lo, hi, [], single=False))
            except UnsafeCut:
                if not points:
                    raise
        if result := self.cut_sequence(a, b, windows, options):
            return result
        raise UnsafeCut("父卷内没有满足最小时长的完整关键帧切点组")

    async def _probe_blind_right_cut(self, key: str, source: str, lo: float, hi: float) -> float | None:
        proxy = self.ch.proxy
        for attempt in range(2):
            _raise_if_control_signal(self.ctx)
            if proxy:
                proxy.read_error = None
                proxy.set_backpressure(True)
            try:
                cut = await probe_keyframe_before(source, lo, hi)
                if proxy and proxy.read_error:
                    # ffprobe may exit successfully after receiving only part of a response.
                    raise UnsafeCut("盲切边界探测读取不完整")
                return cut
            except (OSError, UnsafeCut) as exc:
                failure = wrap_pikpak_failure(proxy.read_error) if proxy and proxy.read_error else None
                if failure is not None:
                    if failure.category != "transient":
                        raise failure from exc
                elif isinstance(exc, UnsafeCut):
                    raise
                if attempt:
                    # A gap/card would freeze this unverified join and prevent a retry from moving it.
                    raise RetryableTaskError("远端盲切边界关键帧探测超时或读取失败，已暂缓当前卷") from (failure or exc)
                logger.warning("fMP4 volume=%s 盲切右边界探测瞬态失败，复用热缓存重试一次", key)
            finally:
                if proxy:
                    await proxy.end_read()
        raise AssertionError("unreachable")

    async def align_blind_right_edge(self, v: Record, advice: Advice | None = None) -> None:
        """Snap an untouched blind join right of ``v`` to a real keyframe before splitting ``v``."""
        if (
            (advice and advice.cuts)
            or self.plan["identity"].get("timing_version") != 2
            or not can_align_root(v, splitting=True)
        ):
            return
        roots = children_by_parent(self.plan)[""]
        idx = v["spec"]["part_index"]
        if idx >= len(roots):
            return
        following = roots[idx]
        if not following["spec"].get("is_blind") or not can_align_root(following):
            return
        if not self.started:
            await self.url()
        url = self.ch.stream_input_url if self.ch.proxy is not None else self.ch.current_url
        source = url if isinstance(url, str) else url[0]
        hi = float(v["spec"]["end_sec"])
        lo = max(float(v["spec"]["start_sec"]) + MIN_SECONDS, hi - min(float(v["spec"]["duration_sec"]) / 4, 18.0))
        cut = await self._probe_blind_right_cut(v["key"], source, min(lo, hi), hi)
        if cut is None:
            return
        _raise_if_control_signal(self.ctx)
        left, right = align_roots(v, following, cut)
        v.update(left)
        following.update(right)
        self.plan["signature"] = signature(self.plan)
        await self.save()

    async def split(self, v: Record, *, predictive: bool = False, advice: Advice | None = None) -> list[Record]:
        if not predictive and not v.get("needs_cut"):
            # A definitive failure must survive cancellation or a cold probe timeout.
            # Uncertain assembly stays on its own recovery path.
            drop_input(v)
            v["needs_cut"] = True
            await self.save()
        await self.stop_reader()
        count = 2 if v["parent"] else self.plan.get("fanout", 2)
        if advice and advice.cuts:
            count = len(advice.cuts) + 1
        try:
            await self.align_blind_right_edge(v, advice)
            check_capacity(self.plan, v, count)
            cuts = list(advice.cuts) if advice and advice.cuts else await self.cuts(v, count)
            children = replacement(self.plan, v, cuts)
        except PikPakPublishError as exc:
            if exc.category not in _LOCAL_FAILURES:
                raise
            if not predictive:
                await self.mark_local_failure(v, exc)
            return []
        except ValueError as exc:
            if not predictive:
                if v["parent"]:
                    # A later manual retry may retry this exact range even at the depth limit.
                    v.pop("needs_cut", None)
                await self.gap(v, str(exc))
            return []
        _raise_if_control_signal(self.ctx)
        if not v["parent"]:
            v["directory"] = bool(self.plan.get("fanout") or v.get("gap") or v.get("card"))
        if self.plan.get("fanout"):
            for child in children:
                spec = child["spec"]
                child["cues"] = self.cached_cuts(spec["start_sec"], spec["end_sec"], 2, self.ch.keyframe_pts or [])
        for field in ("gap", "card_due", "needs_cut"):
            v.pop(field, None)
        self.plan["volumes"].extend(children)
        self.plan["signature"] = signature(self.plan)
        await self.save()
        logger.info(
            "fMP4 volume=%s applied_parts=%d predictive=%s revision=%d",
            v["key"],
            len(children),
            predictive,
            self.plan["revision"],
        )
        return children

    async def assemble(self, v: Record, file: Any, kwargs: Record, transfer: TransferBudget | None) -> None:
        _raise_if_control_signal(self.ctx)
        binding = v["input_binding"]
        if not reserve(self.plan, v, self.client, recovery=transfer is None):
            if binding != v["input_binding"]:
                await self.save()
            return
        await self.save()
        try:
            media = await self.delivery.upload(file, kwargs, v["spec"]["part_name"], transfer)
        except (errors.FilePartMissingError, errors.FilePart0MissingError):
            v["assembly"]["phase"] = "repair"
            v["input_binding"] = input_binding(self.plan, v)
            await self.save()
            raise
        v.update(media=media, ranges=v["assembly"]["ranges"])
        drop_input(v)
        v["binding"] = media_binding(self.plan, v)
        await self.save()

    async def resume_assembly(self, v: Record) -> None:
        original = recover_input(v)
        if not original:
            return
        try:
            await self.assemble(v, *original, transfer=None)
        except PendingAssembly:
            return
        except (
            errors.FilePartMissingError,
            errors.FilePart0MissingError,
            errors.FilePartsInvalidError,
            errors.FilePartLengthInvalidError,
            errors.MediaInvalidError,
        ):
            # Explicit rejection of a recovered handle never authorizes a fresh stream.
            await self.gap(v, "原组装输入已失效，请手动补传此卷")

    async def stream_spec(self, v: Record) -> Fmp4PartPlan:
        spec = Fmp4PartPlan(**v["spec"])
        if not legacy_tail(self.plan, v):
            return spec
        # A saved cut and its receipts are immutable. Recover the precise end
        # only when a fresh stream of the last child is actually necessary.
        if "source_end" in v:
            end = v["source_end"]
        elif self.ch.ext in (".mp4", ".mov", ".m4v"):
            end = (await Mp4StssProber.probe_from_url(self.ch.current_url, file_size=self.item.size_bytes)).duration_s
        elif self.ch.ext in (".mkv", ".webm"):
            end = (await MkvCuesProber.probe_from_url(self.ch.current_url)).duration_s
        else:
            return spec
        _raise_if_control_signal(self.ctx)
        if not math.isfinite(end) or round(end, 3) != spec.end_sec or end <= spec.start_sec:
            raise UnsafeCut("无法核对旧计划末尾的源时长")
        return replace(spec, end_sec=end, duration_sec=end - spec.start_sec)

    def early_policy(self, v: Record, spec: Fmp4PartPlan) -> ClosePolicy | None:
        if proof := v.get("boundary"):
            return ClosePolicy(spec, expected=proof)
        mode = settings.PIKPAK_FMP4_EARLY_CLOSE
        if (
            mode == "off"
            or v["parent"]
            or self.ctx.volume_repair
            or not self.ch.use_paged_proxy
            or any(v.get(k) for k in ("card", "gap", "pending", "message", "request", "assembly", "generation"))
        ):
            return None
        if mode == "observe":
            return ClosePolicy(spec)
        if not self.plan["identity"].get("early_version") or not self.plan.get("fanout"):
            return None
        try:
            check_capacity(self.plan, v, 2)
        except ValueError:
            return None

        async def commit(cut: float, first: Record, following: Record) -> Fmp4PartPlan:
            _raise_if_control_signal(self.ctx)
            prefix, remainder = replacement(self.plan, v, [cut])
            prefix["boundary"], remainder["boundary"] = first, following
            v["directory"] = True
            self.plan["volumes"].extend([prefix, remainder])
            self.plan["signature"] = signature(self.plan)
            await self.save()
            return Fmp4PartPlan(**prefix["spec"])

        return ClosePolicy(spec, commit=commit)

    def aligner(self, v: Record, spec: Fmp4PartPlan) -> Callable[[float], Awaitable[Fmp4PartPlan]] | None:
        if v["parent"] or spec.part_index == spec.total_parts:
            return None
        following = children_by_parent(self.plan)[""][spec.part_index]
        if not following["spec"]["is_blind"] or not self.eligible(following):
            return None

        async def align(cut: float) -> Fmp4PartPlan:
            _raise_if_control_signal(self.ctx)
            left, right = align_roots(v, following, cut)
            v.update(left)
            following.update(right)
            self.plan["signature"] = signature(self.plan)
            await self.save()
            return Fmp4PartPlan(**left["spec"])

        return align

    def eligible(self, v: Record) -> bool:
        return self.should_attempt(v) and not any(
            v.get(k) for k in ("media", "needs_cut", "request", "waiting", "generation", "gap", "card")
        )

    def start_reader(self, v: Record) -> None:
        if self.reader_unsupported or not settings.PIKPAK_FMP4_CONTINUOUS or not self.ch.proxy or not self.eligible(v):
            return
        groups = children_by_parent(self.plan)
        ordered = [leaf for root in groups[""] for leaf in leaves(groups, root)]
        start, end = v["spec"]["start_sec"], v["spec"]["end_sec"]
        for other in ordered[ordered.index(v) + 1 :]:
            if other["spec"]["start_sec"] != end or not self.eligible(other):
                break
            end = other["spec"]["end_sec"]
        if end > v["spec"]["end_sec"]:
            self.reader = ContinuousRead(start, end, self.ch.proxy, through_eof=end == self.ch.total_duration)

    async def stage(self, v: Record) -> list[Record] | None:
        try:
            try:
                result = await self.stream_leaf(v)
            except UnsupportedContinuous as exc:
                # The probe uses actual trun entries, including later GOPs.
                # No assembly or boundary CAS has taken place for this attempt.
                await self.stop_reader()
                self.reader_unsupported = True
                logger.info("fMP4 continuous fallback part=%s reason=%s", v["key"], exc)
                result = await self.stream_leaf(v)
        except BaseException:
            await self.stop_reader()
            raise
        if self.reader and (self.reader.closed or self.reader.cursor == self.reader.end):
            await self.stop_reader()
        return result

    async def stream_leaf(self, v: Record) -> list[Record] | None:
        if v.get("media"):
            return None
        verified = bool(self.plan["identity"].get("continuous_version"))
        if self.reader and (self.reader.cursor != v["spec"]["start_sec"] or not self.eligible(v)):
            await self.stop_reader()
        if not self.reader:
            await self.url()
            if verified and not self.ctx.volume_repair:
                self.start_reader(v)
        _raise_if_control_signal(self.ctx)
        # A standalone seek cannot inherit the reader's live alignment. Move
        # only an untouched join, then verify BOTH endpoints even if probing
        # failed or the adjacent root already has a durable receipt.
        blind_ts = self.ch.ext in REMUX_TARGET_EXTENSIONS and any(
            root["spec"].get("is_blind") for root in children_by_parent(self.plan)[""]
        )
        if not self.reader and not v["parent"] and (verified or blind_ts):
            await self.align_blind_right_edge(v)
        spec = await self.stream_spec(v)
        self.history.decision = None
        self.history.evaluate = None
        self.history.key = v["key"]
        self.history.safe_bytes = int(self.ch.threshold * 0.9)
        if self.history.mode != "off" and not v["parent"] and not self.ctx.volume_repair and not v.get("request"):
            self.history.evaluate = self.evaluator(v)

        early = self.early_policy(v, spec)
        if verified:
            early = early or ClosePolicy(spec)
            early.required = True
            if self.reader:
                early.align = self.aligner(v, spec)
        children: list[Record] = []

        async def checkpoint(file: Any, kwargs: Record, uploader: Any, started: float, duration: float) -> None:
            nonlocal v
            if early and early.closed:
                children.extend(children_by_parent(self.plan)[v["key"]])
                v = children[0]
            elif not (early and early.aligned) and spec.end_sec != v["spec"]["end_sec"]:
                v["source_end"] = spec.end_sec
            checkpoint_input(self.plan, v, file, kwargs, uploader, started, duration)
            await self.save()

        async def store(file: Any, kwargs: Record, ranges: Record, transfer: TransferBudget) -> None:
            try:
                await self.assemble(v, file, kwargs, transfer)
            except PendingAssembly:
                # The pre-call CAS already records uncertainty. Continue unrelated volumes.
                return

        _, size, self.speed, self.ch.stream_input_url = await stream_fmp4_volume(
            self.client,
            self.item,
            spec,
            self.ch.stream_input_url,
            self.ctx,
            self.capture,
            threshold=self.ch.threshold,
            ext=self.ch.ext,
            copy_audio=self.ch.copy_audio,
            thumb_bytes=self.ch.thumb_bytes,
            prior_bytes=self.prior,
            total_planned=spec.total_parts,
            workers_count=self.ch.workers_count,
            in_flight_count=self.ch.in_flight_count,
            refresh_url=self.ch.refresh_url,
            history=self.history,
            proxy=self.ch.proxy,
            stage=store,
            checkpoint=checkpoint,
            strict=verified or blind_ts or bool(v["parent"]),
            continuous=self.reader,
            early=early,
        )
        self.prior += size
        return children or None

    async def publish(self, v: Record, children: list[Record] | None = None) -> list[Record] | None:
        for attempt in range(2):
            if children and any(other is not v and not other.get("ranges") for other in children):
                await self.wait_for_group(v)
                return None
            if split := await self.stage(v):
                return split
            if v.get("assembly"):
                return None
            if children and attempt and (errors := coverage_errors(self.plan, children)):
                # A refreshed reference required a new stream. Its packets must
                # still agree with already verified (possibly sent) siblings.
                raise UnsafeCut(next(iter(errors.values())))
            try:
                text = caption(v, self.item.name, children)
                # A repeated publication can have the same document and title.
                if v.get("request", {}).get("scope", [None])[0] != "video":
                    text += f"\n#{self.plan['token']}_{v['key'].replace('.', '_')}"
                else:
                    text = v["request"]["scope"][1]
                await self.delivery.deliver(v, text)
            except PendingReceipt:
                return None
            except RefreshUpload:
                if attempt or not self.selected_leaf(v):
                    await self.gap(v, "Telegram 媒体引用过期")
                    return None
                continue
            self.record_sent(v)
            break

        return None

    def record_sent(self, v: Record) -> None:
        spec = Fmp4PartPlan(**v["spec"])
        self.capture.record_part_sent(
            spec.part_name, msg_id=v["message"]["id"], channel="fmp4", plan=spec, sent_attributes=None
        )

    async def wait_for_group(self, v: Record) -> None:
        if v.get("media") and not v.get("waiting") and not v.get("message") and not v.get("pending"):
            v["waiting"] = True
            await self.save()
        if v.get("waiting") and not v.get("stage_retired"):
            await self.delivery.retain(v)

    async def stage_child(self, v: Record) -> list[Record]:
        try:
            if v.get("needs_cut"):
                return await self.split(v)
            await self.stage(v)
        except _REPLAN:
            if self.plan.get("fanout"):
                return await self.split(v)
            await self.gap(v, "子卷仍超限、持续慢流或分块过期")
        except UnsafeCut as exc:
            await self.gap(v, str(exc))
        except PikPakPublishError as exc:
            await self.mark_local_failure(v, exc)
        return []

    async def group(self, root: Record, children: list[Record]) -> None:
        index = 0
        while index < len(children):
            v = children[index]
            if self.should_attempt(v):
                _raise_if_control_signal(self.ctx)
                if new := await self.stage_child(v):
                    children[index : index + 1] = new
                    continue
            index += 1
        if not all(x.get("media") for x in children):
            for v in children:
                if self.should_attempt(v) and not v.get("gap"):
                    await self.wait_for_group(v)
        else:
            await self.publish_verified(root, children)
        if not root.get("directory") and not all(v.get("message") for v in children):
            root["directory"] = True
            await self.save()
        if root.get("directory") and not root.get("pending"):
            await self.delivery.card(root, children)

    async def publish_verified(self, root: Record, children: list[Record]) -> None:
        if errors := coverage_errors(self.plan, children):
            for v in children:
                if self.should_attempt(v):
                    if reason := errors.get(v["key"]):
                        discard_media(v)
                        await self.gap(v, reason)
                    else:
                        await self.wait_for_group(v)
            return
        if self.plan.get("fanout") and not root.get("pending"):
            await self.delivery.card(root, children)
        for v in children:
            if self.should_attempt(v):
                try:
                    await self.publish(v, children)
                except (*_REPLAN, UnsafeCut):
                    discard_media(v)
                    await self.gap(v, "子卷覆盖范围或大小无法验证")
                except PikPakPublishError as exc:
                    await self.mark_local_failure(v, exc)
                if (root.get("directory") or root.get("card")) and not root.get("pending"):
                    await self.delivery.card(root, children)

    async def mark_local_failure(self, v: Record, exc: PikPakPublishError) -> None:
        if exc.category == "volume_rejected":
            await self.gap(v, exc.user_detail)
            return
        if exc.category not in _LOCAL_FAILURES:
            raise exc
        await self.gap(v, "分卷传输重试耗尽 · " + exc.category)

    async def gap(self, v: Record, reason: str) -> None:
        drop_input(v)
        v.pop("waiting", None)
        v.update(gap=reason, attempt=self.ctx.repair_id)
        if not v["parent"] and not v.get("card"):
            v["card_due"] = True
        await self.save()
        if v.get("card_due"):
            # Only a confirmed receipt or a replacement split clears the intent.
            await self.delivery.card(v, [])
