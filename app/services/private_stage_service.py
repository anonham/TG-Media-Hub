"""Operator-driven staging reconciliation, independent of publishing and PikPak cleanup."""

import asyncio
import logging
import time

from fastapi import HTTPException
from telethon import errors

from app.core.client_manager import client_manager
from app.core.private_stage import Source
from app.core.scheduler import task_scheduler
from app.db import volume_staging as ledger
from app.db.task_cleanup_claims import claim_idle_tasks
from app.models.task import StageAction, StageStatus
from app.volume_plan import Record

logger = logging.getLogger(__name__)


async def inspect_stages(task_id: str | None = None) -> list[StageStatus]:
    rows = await asyncio.to_thread(ledger.records, task_id)
    result = []
    for row in rows:
        age = max(0, int(time.time() - row["stage"]["created"]))
        result.append(
            StageStatus(
                record_id=row["seal"],
                volume=row["stage"]["volume"],
                phase=row["phase"],
                problem=row["problem"],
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


async def review_stage(req: StageAction) -> Record:
    rows = await asyncio.to_thread(ledger.records)
    row = next((s for s in rows if s["seal"] == req.record_id), None)
    if not row:
        raise HTTPException(404, "暂存记录不存在")
    with claim_idle_tasks([req.record_id]) as claimed:
        if not claimed or (req.cleanup and not ledger.pending(row)):
            raise HTTPException(409, "仍有依赖、正在冷却或已在处理")
        op = row["stage"]
        owner = client_manager.get_account(op["account"])
        if not owner or owner.is_flood_locked() or _premium_until.get(op["sender"], 0) > time.monotonic():
            raise HTTPException(409, "原账号不可用或正在冷却")
        try:
            client = await client_manager.get_client_for_task(op["account"], mode="userbot")
            if not client:
                raise ValueError
            source = Source(client, op)
            if req.confirm_absent:
                await release_unknown(source, row, req)
                return {"status": "success", "message": "已解除暂存阻塞，请重试原任务"}
            await source.run(cleanup=req.cleanup, reviewed=req.message_id)
            if req.cleanup:
                await asyncio.to_thread(ledger.retire, op)
                logger.info(
                    "fMP4 private stage reclaimed age_s=%d backlog=%d",
                    time.time() - op["created"],
                    sum(ledger.pending(s) for s in await asyncio.to_thread(ledger.records)),
                )
        except errors.FloodError as exc:
            seconds = getattr(exc, "seconds", 60)
            if isinstance(exc, errors.FloodPremiumWaitError):
                _premium_until[op["sender"]] = time.monotonic() + seconds
            else:
                client_manager.mark_flood_wait(owner.account_id, seconds)
            raise HTTPException(409, "Telegram 限流，请稍后重试", headers={"Retry-After": str(seconds)}) from None
        except HTTPException:
            raise
        except Exception:
            raise HTTPException(409, "暂存核对未完成，请检查原账号、权限和原消息") from None
    return {"status": "success", "message": "已回收" if req.cleanup else "已核对"}
