"""Operator-driven staging reconciliation, independent of publishing and PikPak cleanup."""

import asyncio
import logging
import math
import time
from typing import Any

from fastapi import HTTPException
from telethon import errors

from app.core.client_manager import client_manager
from app.core.private_stage import Source, commit_decision
from app.core.scheduler import task_scheduler
from app.db import volume_staging as ledger
from app.db.task_cleanup_claims import claim_idle_tasks
from app.models.task import StageAction, StageGapRequest, StageStatus
from app.volume_plan import Record, digest, stage_repairable

logger = logging.getLogger(__name__)


async def inspect_stages(task_id: str | None = None) -> list[StageStatus]:
    rows = await asyncio.to_thread(ledger.review_records, task_id)
    result = []
    for row in rows:
        age = max(0, int(time.time() - row["stage"]["created"]))
        conflict = ledger.mapping_conflict(row)
        result.append(
            StageStatus(
                record_id=row["seal"],
                volume=row["stage"]["volume"],
                phase="sending" if row["phase"] == "released" and row["mid"] else row["phase"],
                target_problem=ledger.target_problem(row, task_id),
                problem="mapping_conflict" if conflict else row["problem"],
                conflict_version=ledger.evidence(row) if conflict else "",
                candidate_count=len(ledger.candidates(row)) if conflict else 0,
                remaining_copies=len(row.get("copies", [])),
                manual_cleanup_id=row["source"]
                if (
                    row["phase"] == "held"
                    and not row["mid"]
                    and row["source"]
                    and not conflict
                    and ledger.pending(row)
                    and row["problem"] in ("", "unknown")
                )
                else None,
                age_seconds=age,
                overdue=age >= 7 * 86400,
                pending_cleanup=ledger.pending(row),
                dependencies=sum(not d["confirmed"] for d in row["deps"]),
                rpc_calls=row["rpc"],
                refreshes=row["refreshed"],
            )
        )
    return result


_premium_until: dict[int, float] = {}


async def release_unknown(source: Source, row: Record, req: StageAction) -> None:
    if (
        req.cleanup
        or req.message_id
        or row["phase"] != "sending"
        or row["mid"]
        or row["source"]
        or any(task_scheduler.is_task_running(d["task"]) for d in row["deps"])
    ):
        raise HTTPException(409, "请先停止任务并核对原消息")
    try:
        await source.release()
    finally:
        await source.account_calls()


async def log_backlog(op: Record) -> None:
    try:
        count = sum(ledger.pending(s) for s in await asyncio.to_thread(ledger.records))
        logger.info("fMP4 private stage reclaimed age_s=%d backlog=%d", time.time() - op["created"], count)
    except Exception as exc:
        logger.warning("暂存已回收，积压统计失败 (%s)", type(exc).__name__)


def validate_action(row: Record, req: StageAction) -> None:
    if req.conflict_version:
        if (
            req.cleanup
            or req.confirm_absent == bool(req.message_id)
            or not ledger.mapping_conflict(row)
            or req.conflict_version != ledger.evidence(row)
        ):
            raise ledger.StageConflict("暂存冲突处置条件已变化")
        return
    if ledger.mapping_conflict(row):
        raise ledger.StageConflict("暂存映射冲突")
    if req.cleanup and req.message_id is not None and row["source"] != req.message_id:
        raise HTTPException(409, "当前暂存副本已变化，请刷新记录")
    if req.cleanup and not ledger.pending(row):
        raise HTTPException(409, "暂存仍有未交付依赖")
    if row["phase"] in ("prepared", "rejected") or (row["phase"] == "released" and not row["mid"]):
        raise HTTPException(409, "没有可核对的暂存消息，请恢复原任务")
    if row["phase"] == "gone" and not req.cleanup:
        raise HTTPException(409, "已确认原消息不存在，请恢复原任务或回收记录")


def check_rejected_reference(doc: Any, expected_media: Record | None) -> None:
    if not expected_media:
        return
    if doc is None:
        raise HTTPException(409, "原暂存消息已不存在，请核对暂存记录")
    # Real Telegram embeds a per-second server timestamp and MAC inside file_reference
    # on every channels.GetMessagesRequest, so opaque ref bytes rotate across reads even
    # for an unmodified stage message. Verify document identity and presence instead.
    if doc.id != expected_media["id"] or doc.access_hash != expected_media["access_hash"] or not doc.file_reference:
        raise HTTPException(409, "原暂存引用已变化，请先普通重试")


async def perform_review(row: Record, req: StageAction, *, expected_media: Record | None = None) -> str:
    validate_action(row, req)
    op = row["stage"]
    owner = client_manager.get_account(op["account"])
    if not owner or owner.is_flood_locked() or _premium_until.get(op["sender"], 0) > time.monotonic():
        raise HTTPException(409, "原账号不可用或正在冷却")
    try:
        client = await client_manager.get_client_for_task(op["account"], mode="userbot")
        if not client:
            raise HTTPException(409, "原账号不可用")
        source = Source(client, op)
        if req.conflict_version:
            try:
                await source.reconcile(row, req.conflict_version, req.message_id)
            finally:
                await source.account_calls()
            return "已核实冲突，保留所有已验证的暂存消息" if req.message_id else "已核实候选消息均不存在"
        if req.confirm_absent:
            await release_unknown(source, row, req)
            return "已解除暂存阻塞，请重试原任务"
        verify_only = req.cleanup and req.message_id is not None
        doc = await source.run(cleanup=req.cleanup and not verify_only, reviewed=req.message_id)
        if verify_only and doc is not None:
            raise HTTPException(409, "指定副本仍存在，未删除任何消息")
        check_rejected_reference(doc, expected_media)
        if doc is None and (await asyncio.to_thread(ledger.read, op))["phase"] != "gone":
            raise HTTPException(409, "没有可核对的暂存消息，请刷新记录")
        if req.cleanup:
            await commit_decision(ledger.retire, op)
            await log_backlog(op)
            return "已回收当前消息，请继续核对剩余副本" if row.get("copies") else "已回收"
        return "已确认原消息不存在" if doc is None else "已核对"
    except errors.FloodError as exc:
        seconds = getattr(exc, "seconds", 60)
        if isinstance(exc, errors.FloodPremiumWaitError):
            sender = op["sender"]
            now = time.monotonic()
            _premium_until[sender] = max(_premium_until.get(sender, 0), now + seconds)
            seconds = math.ceil(_premium_until[sender] - now)
        else:
            client_manager.mark_flood_wait(owner.account_id, seconds)
        raise HTTPException(409, "Telegram 限流，请稍后重试", headers={"Retry-After": str(seconds)}) from None


async def mark_stage_gap(task: str, req: StageGapRequest, plan: Record) -> None:
    leaf = next((v for v in plan["volumes"] if v["key"] == req.volume_key), None)
    if not leaf or not stage_repairable(leaf):
        raise HTTPException(409, "此卷没有刷新后仍被拒绝的暂存引用")
    try:
        with claim_idle_tasks([digest(leaf["stage"])]) as claimed:
            if not claimed:
                raise ledger.StageConflict("暂存正在处理")
            row = await asyncio.to_thread(ledger.read, leaf["stage"])
            if not ledger.repair_source(row, task, plan["token"], leaf):
                raise ledger.StageConflict("请先核对暂存记录")
            # Recheck the actual source and protection flags before relinquishing the reference.
            await perform_review(row, StageAction(record_id=row["seal"]), expected_media=leaf["media"])
            await commit_decision(ledger.mark_gap, task, req.file_id, req.volume_key, req.expected_updated_at, row)
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("暂存卷转为缺卷失败 (%s)", type(exc).__name__)
        raise HTTPException(409, "请核对原暂存消息、目标回执和任务版本后重试") from None


async def review_stage(req: StageAction) -> Record:
    with claim_idle_tasks([req.record_id]) as claimed:
        if not claimed:
            raise HTTPException(409, "暂存正在处理")
        try:
            row = await asyncio.to_thread(ledger.review_record, req.record_id)
            if not row:
                raise HTTPException(404, "暂存记录不存在")
            message = await perform_review(row, req)
            return {"status": "success", "message": message}
        except HTTPException:
            raise
        except ledger.StageConflict:
            raise HTTPException(409, "暂存回执或依赖已变化，请刷新记录并人工核对原频道") from None
        except Exception as exc:
            action = "release" if req.confirm_absent else "cleanup" if req.cleanup else "review"
            logger.warning("fMP4 private stage action=%s failed (%s)", action, type(exc).__name__)
            raise HTTPException(409, "暂存核对未完成，请检查原账号、权限和原消息") from None
