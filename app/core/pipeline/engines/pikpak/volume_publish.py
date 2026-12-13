"""PikPak fMP4 journal executor. Read the saved plan before any CDN work."""

import asyncio
import logging
import os
import secrets
from dataclasses import asdict, replace
from typing import Any

import aiohttp
from telethon import errors, utils

from app.core import fmp4_pipe_uploader as pipe
from app.core.e2e_capture import E2ECaptureSession
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget, TransferHistory
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pikpak.taxonomy import (
    PikPakCliTimeoutError,
    PikPakPublishError,
    PikPakPublishRetryableError,
    PikPakTransientError,
    wrap_pikpak_failure,
)
from app.core.pipeline.engines._common import _inter_part_breathing_delay, _raise_if_control_signal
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
from app.core.volume_timing import UnsafeCut, nearby_keyframe, verify_join
from app.volume_plan import (
    Record,
    discard_media,
    input_binding,
    media_binding,
    operation_binding,
    signature,
    unfinished_directories,
    validate,
)

logger = logging.getLogger(__name__)

_REPLAN = (SlowVolumeError, pipe.PartOversizeError, pipe.PartDurationInflatedError, pipe.PartTtlExpiredError)
_TRANSIENT = (TimeoutError, ConnectionError, aiohttp.ClientError, PikPakTransientError, PikPakCliTimeoutError)
_LOCAL_FAILURES = {"transient", "link_expired", "fmp4_part_failed"}
_META = ("width", "height", "audio_codec", "audio_codecs", "video_codec", "detected_ext")


def caption(v: Record, name: str) -> str:
    spec = v["spec"]
    child = f" · {v['key'].split('.')[1]}/2" if v["parent"] else ""
    return f"[{spec['part_index']:02}/{spec['total_parts']:02}{child}] {name[:380]}"


def create_plan(channel: Fmp4SplitChannel, identity: Record) -> Record:
    plans = channel.plan_volumes()
    stem = os.path.splitext(channel.item.upload_name)[0]
    volumes = []
    for plan in plans:
        name = f"{stem}.part{plan.part_index:03}.mp4"
        volumes.append(dict(key=str(plan.part_index), parent="", spec=asdict(replace(plan, part_name=name))))
    result: Record = dict(journal_version=2, identity=identity, token=secrets.token_hex(6), volumes=volumes, revision=0)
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
        self.history = TransferHistory()
        self.speed = 0.0
        self.prior = 0
        self.started = False
        self.plan: Record = {}
        self.delivery: VolumeDelivery

    async def save(self) -> None:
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
        if saved is None:
            self.plan = create_plan(self.ch, identity)
            # Store only the nearest candidate per parent, not a full movie index.
            for root in self.plan["volumes"]:
                a, b = root["spec"]["start_sec"], root["spec"]["end_sec"]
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

    async def process_roots(self, volumes: list[Record]) -> TransportOutcome:
        roots = [v for v in volumes if not v["parent"]]
        ordered = []
        for i, root in enumerate(roots, 1):
            _raise_if_control_signal(self.ctx)
            children = [v for v in volumes if v["parent"] == root["key"]]
            if not children and self.should_attempt(root):
                try:
                    if root.get("needs_cut"):
                        children = await self.split(root)
                    else:
                        children = await self.try_precut(root)
                        if not children:
                            await self.publish(root)
                except _REPLAN:
                    children = await self.split(root)
                except PikPakPublishError as exc:
                    await self.mark_local_failure(root, exc)
            elif not children and root.get("card_due") and root.get("gap") and not root.get("pending"):
                await self.delivery.card(root, [])
            if children and not root.get("pending"):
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
        return TransportOutcome(
            message_ids=[v["message"]["id"] for v in ordered if v.get("message")],
            missing_volumes=missing,
            pending_volumes=pending,
            assembly_volumes=[v["key"] for v in volumes if v.get("assembly")],
            unfinished_volumes=[
                v["key"]
                for v in ordered
                if not (v.get("message") or v.get("gap") or v.get("pending") or v.get("assembly"))
            ],
            unfinished_directories=unfinished_directories(self.plan),
            speed_mb_s=self.speed,
            client_label=self.ctx.account_display or "Userbot",
        )

    def should_attempt(self, v: Record) -> bool:
        if v.get("message") or v.get("pending") or v.get("assembly"):
            return False
        if not v.get("gap"):
            # A repair may create new children, but cannot pick up unrelated unsent roots.
            selected = self.ctx.volume_repair.get(self.item.item_id, [])
            return not self.ctx.volume_repair or v["key"] in selected or v["parent"] in selected
        selected = self.ctx.volume_repair.get(self.item.item_id, [])
        return v["key"] in selected and v.get("attempt") != self.ctx.repair_id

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
            self.started = True
        else:
            self.ch.stream_input_url = await self.ch.refresh_url()

    async def try_precut(self, root: Record) -> list[Record]:
        spec = root["spec"]
        if any(root.get(k) for k in ("media", "card", "gap", "pending", "message")):
            return []
        if not self.history.at_risk(spec["duration_sec"]):
            return []
        logger.info(
            "fMP4 part=%d precut=recent_slow_flow estimated_s=%.1f",
            spec["part_index"],
            self.history.seconds_per_media_second * spec["duration_sec"],
        )
        return await self.split(root, predictive=True)

    async def split(self, root: Record, *, predictive: bool = False) -> list[Record]:
        spec = Fmp4PartPlan(**root["spec"])
        # Predictions expire with this execution. Only a failed parent requires
        # a durable cut before probing. Both paths persist children before use.
        if not predictive:
            drop_input(root)
            root["needs_cut"] = True
            await self.save()
        cue = root.get("cue")
        try:
            if not cue and not self.started:
                await self.url()
            url = self.ch.stream_input_url if self.ch.proxy is not None else self.ch.current_url
            _raise_if_control_signal(self.ctx)
            proxy = self.ch.proxy if not cue else None
            if proxy:
                proxy.read_error = None
                proxy.set_backpressure(True)
            try:
                cut = await nearby_keyframe(
                    url if isinstance(url, str) else url[0], spec.start_sec, spec.end_sec, [cue] if cue else []
                )
            except UnsafeCut as exc:
                if proxy and proxy.read_error:
                    raise wrap_pikpak_failure(proxy.read_error) from exc
                raise
            finally:
                if proxy:
                    await proxy.end_read()
        except PikPakPublishError as exc:
            if exc.category not in _LOCAL_FAILURES:
                raise
            if not predictive:
                await self.mark_local_failure(root, exc)
            return []
        except UnsafeCut as exc:
            if not predictive:
                await self.gap(root, str(exc))
            return []
        _raise_if_control_signal(self.ctx)
        children = []
        for idx, (a, b) in enumerate(((spec.start_sec, cut), (cut, spec.end_sec)), 1):
            child = replace(
                spec,
                start_sec=a,
                end_sec=b,
                duration_sec=b - a,
                is_blind=False,
                part_name=f"{spec.part_name[:-4]}-{idx:02}.mp4",
            )
            children.append(dict(key=f"{root['key']}.{idx}", parent=root["key"], spec=asdict(child)))
        root["directory"] = bool(root.get("gap") or root.get("card"))
        root.pop("gap", None)
        root.pop("card_due", None)
        root.pop("needs_cut", None)
        self.plan["volumes"].extend(children)
        self.plan["signature"] = signature(self.plan)
        await self.save()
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

    async def stage(self, v: Record) -> None:
        if v.get("media"):
            return
        spec = Fmp4PartPlan(**v["spec"])
        await self.url()
        _raise_if_control_signal(self.ctx)

        async def checkpoint(file: Any, kwargs: Record, uploader: Any, started: float, duration: float) -> None:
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
            strict=bool(v["parent"]),
        )
        self.prior += size

    async def publish(self, v: Record, children: list[Record] | None = None) -> None:
        for attempt in range(2):
            if children and any(other is not v and not other.get("ranges") for other in children):
                await self.gap(v, "已暂存，等待相邻子卷验证")
                return
            await self.stage(v)
            if v.get("assembly"):
                return
            if children:
                verify_join(children[0]["ranges"], children[1]["ranges"])
            try:
                text = caption(v, self.item.name)
                # A repeated publication can have the same document and title.
                if v.get("request", {}).get("scope", [None])[0] != "video":
                    text += f"\n#{self.plan['token']}_{v['key'].replace('.', '_')}"
                else:
                    text = v["request"]["scope"][1]
                await self.delivery.deliver(v, text)
            except PendingReceipt:
                return
            except RefreshUpload:
                if attempt:
                    await self.gap(v, "Telegram 媒体引用过期")
                    return
                continue
            self.record_sent(v)
            return

    def record_sent(self, v: Record) -> None:
        spec = Fmp4PartPlan(**v["spec"])
        self.capture.record_part_sent(
            spec.part_name, msg_id=v["message"]["id"], channel="fmp4", plan=spec, sent_attributes=None
        )

    async def group(self, root: Record, children: list[Record]) -> None:
        # No child is published until the actual packets of both outputs agree.
        for v in children:
            if self.should_attempt(v):
                _raise_if_control_signal(self.ctx)
                try:
                    await self.stage(v)
                except SlowVolumeError:
                    await self.gap(v, "子卷持续慢流或传输停滞")
                except (*_REPLAN, UnsafeCut) as exc:
                    await self.gap(v, str(exc) if isinstance(exc, UnsafeCut) else "子卷仍超限或分块过期")
                except PikPakPublishError as exc:
                    await self.mark_local_failure(v, exc)
        if not all(x.get("ranges") for x in children):
            for v in children:
                if self.should_attempt(v) and not v.get("gap"):
                    await self.gap(v, "已暂存，等待相邻子卷验证")
        else:
            await self.publish_verified(root, children)
        if not root.get("directory") and not all(v.get("message") for v in children):
            root["directory"] = True
            await self.save()
        if root.get("directory") and not root.get("pending"):
            await self.delivery.card(root, children)

    async def publish_verified(self, root: Record, children: list[Record]) -> None:
        try:
            verify_join(children[0]["ranges"], children[1]["ranges"])
        except UnsafeCut as exc:
            for v in children:
                if self.should_attempt(v):
                    # These packets cannot be published together. A manual repair
                    # must generate fresh output, not replay the failed validation.
                    discard_media(v)
                    await self.gap(v, str(exc))
        else:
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
        v.update(gap=reason, attempt=self.ctx.repair_id)
        if not v["parent"] and not v.get("card"):
            v["card_due"] = True
        await self.save()
        if v.get("card_due"):
            # Only a confirmed receipt or a replacement split clears the intent.
            await self.delivery.card(v, [])
