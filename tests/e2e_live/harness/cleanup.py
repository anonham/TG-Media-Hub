"""统一清理 : 任务取消与删除 → 有归属回执的消息删除 → 目录删除。

用例登记发送结果，收尾时保留失败项并报告剩余任务和消息。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import httpx

from .evidence import append_record, check_file, evidence_dir, private_dir, replace_record, sync_dir
from .receipts import has_other_owner, inventory_for
from .scratch_env import verified_account

if TYPE_CHECKING:
    from .api_client import LiveApiClient
    from .tg_reader import TgReader

logger = logging.getLogger(__name__)


def published_message_ids(db_path: Path, task_id: str, chat_ref: str, after: int) -> list[int]:
    """Conservative legacy cleanup. #85 requires separate direct-send evidence in RoundLedger."""
    report = inventory_for(db_path, task_id)
    if report.holds:
        raise RuntimeError("Unresolved delivery or dependency")
    rows = [r for r in report.rows if r.peer == chat_ref and r.mid > max(0, after)]
    if not rows:
        return []
    account = verified_account(db_path)
    if (
        report.status == "missing"
        or report.account != account
        or any(r.sender not in (0, int(os.environ["E2E_SENDER"])) or r.account not in (None, 0, account) for r in rows)
    ):
        raise RuntimeError("Conflicting sender or task")
    ids = []
    for mid in sorted({r.mid for r in rows}):
        kinds = {r.kind for r in rows if r.mid == mid}
        # Reused slots and edited directory cards never authorize deletion.
        if kinds & {"edit", "card", "placeholder", "stage", "gone-stage", "retired-stage"}:
            continue
        if not kinds <= {"message", "history", "replacement"} or has_other_owner(db_path, task_id, chat_ref, mid):
            raise RuntimeError("Conflicting owners")
        ids.append(mid)
    return ids


def save_candidates(db: Path, task: str, messages: dict[str, list[int]]):
    append_record(evidence_dir(db) / "candidates.jsonl", dict(task=task, messages=messages))


class TaskDeletion:
    """One scoped intent per task. Only a missing task can resume an uncertain DELETE."""

    def __init__(self, db: Path, task: str, marks: dict[str, int]):
        self.db, self.task, self.marks = db, task, marks
        self.path = evidence_dir(db) / (hashlib.sha256(task.encode()).hexdigest() + ".json")

    def prepare(self, report):
        private_dir(self.path.parent)
        check_file(self.path)
        if report.holds or any(r.kind in ("stage", "gone-stage") for r in report.rows):
            raise RuntimeError("Retain unresolved task")
        binding = dict(
            database=str(self.db.resolve()), task=self.task, marks=self.marks, sender=os.environ.get("E2E_SENDER")
        )
        if report.status == "missing" and self.path.exists():
            saved = json.loads(self.path.read_text(encoding="utf-8"))
            if saved["binding"] != binding or saved["account"] != verified_account(self.db):
                raise RuntimeError("Foreign cleanup intent")
            messages = saved["messages"]
            for peer, ids in messages.items():
                if any(mid <= self.marks[peer] or has_other_owner(self.db, self.task, peer, mid) for mid in ids):
                    raise RuntimeError("Conflicting cleanup intent")
            return messages
        messages = {peer: published_message_ids(self.db, self.task, peer, mark) for peer, mark in self.marks.items()}
        if any(messages.values()):
            replace_record(self.path, dict(binding=binding, account=verified_account(self.db), messages=messages))
        else:
            self.reject()
        save_candidates(self.db, self.task, messages)
        return messages

    def reconcile(self, api: LiveApiClient, candidates):
        """One read-only retry after transport failure. Never repeat an ambiguous DELETE."""
        if api.get(f"/api/tasks/{self.task}", timeout=5).status_code != 404:
            raise RuntimeError("Task retirement unconfirmed")
        report = inventory_for(self.db, self.task)
        if report.status != "missing" or not self.path.exists():
            raise RuntimeError("Missing retirement evidence")
        recovered = self.prepare(report)
        if recovered != candidates:
            raise RuntimeError("Cleanup intent changed")
        return recovered

    def reject(self):
        if self.path.exists():
            self.path.unlink()
            sync_dir(self.path.parent)


def save_pending(db: Path, messages: dict[str, list[int]]):
    replace_record(evidence_dir(db) / "pending.json", dict(messages=messages))


class MessageOwners:
    """Task outputs and explicit source dependencies, keyed by channel and message."""

    def __init__(self):
        self.outputs: dict[tuple[str, int], set[str]] = {}
        self.sources: dict[tuple[str, int], set[str]] = {}

    def record(self, peer, mid, task):
        self.outputs.setdefault((peer, mid), set()).add(task)

    def ready(self, peer, messages, remaining, db):
        ready = []
        for mid in sorted(set(messages)):
            key = (peer, mid)
            owners = self.outputs.get(key, set())
            if len(owners) > 1 or owners.intersection(remaining):
                continue
            if self.sources.get(key, set()).intersection(remaining):
                continue
            if remaining and not owners and key not in self.sources:
                continue
            if db is not None and owners and has_other_owner(db, next(iter(owners)), peer, mid):
                continue
            ready.append(mid)
        return ready

    def forget(self, peer, messages):
        for mid in messages:
            self.outputs.pop((peer, mid), None)
            self.sources.pop((peer, mid), None)


class CleanupLedger:
    """发送/创建账本: register_* 登记 → flush_async / flush_sync 清理。"""

    def __init__(self, keep_messages: bool = False, keep_dirs: bool = False, db_path: Path | None = None) -> None:
        self._messages: dict[str, list[int]] = {}
        self._owners = MessageOwners()
        self._watermarks: dict[str, int] = {}
        self._db_path = db_path
        self._tasks: dict[str, dict[str, int]] = {}
        self._dirs: list[Path] = []
        self._keep_messages = keep_messages
        self._keep_dirs = keep_dirs

    def register_message(self, chat_ref: str, msg_id: int, *, task_id: str | None = None) -> None:
        if task_id is not None:
            if task_id not in self._tasks:
                raise ValueError("Unregistered message owner")
            self._owners.record(chat_ref, msg_id, task_id)
        self._messages.setdefault(chat_ref, []).append(msg_id)

    def register_setup(self, chat_ref: str, msg_id: int):
        self.register_message(chat_ref, msg_id)
        self._owners.sources.setdefault((chat_ref, msg_id), set())

    def register_watermark(self, chat_ref: str, max_id: int) -> None:
        """记录起始水位，防止清理复用的旧卡片。水位本身不能确认归属。"""
        self._watermarks[chat_ref] = max_id

    def register_task(self, task_id: str, *, sources=()) -> None:
        for source in sources:
            self._owners.sources.setdefault(source, set()).add(task_id)
        self._tasks.setdefault(task_id, self._watermarks.copy())

    def register_dir(self, path: Path) -> None:
        if path not in self._dirs:
            self._dirs.append(path)

    @staticmethod
    def _delete_task(api, task_id, intent, candidates):
        try:
            deleted = api.delete(f"/api/tasks/{task_id}")
        except (httpx.TransportError, TimeoutError, ConnectionError):
            if intent is None or not any(candidates.values()):
                raise
            return intent.reconcile(api, candidates)
        if deleted.status_code in (400, 409):
            if intent:
                intent.reject()
            return None
        if deleted.status_code >= 500 and intent and any(candidates.values()):
            return intent.reconcile(api, candidates)
        if deleted.status_code != 404:
            deleted.raise_for_status()
        return candidates

    async def _retire_task(self, api: LiveApiClient, task_id: str, marks: dict[str, int]) -> None:
        cancelled = api.post(f"/api/tasks/{task_id}/cancel")
        if cancelled.status_code not in (404, 409):
            cancelled.raise_for_status()
        for attempt in range(4):
            intent = None
            candidates = {}
            if self._db_path is not None:
                report = inventory_for(self._db_path, task_id)
                report.save(evidence_dir(self._db_path) / "inventory.jsonl")
                if "active" in report.holds and attempt < 3:
                    await asyncio.sleep(1)
                    continue
                if report.holds or any(r.kind in ("stage", "gone-stage") for r in report.rows):
                    raise RuntimeError("Retain scratch for review")
            if self._db_path is not None and not self._keep_messages:
                intent = TaskDeletion(self._db_path, task_id, marks)
                candidates = intent.prepare(report)
            confirmed = self._delete_task(api, task_id, intent, candidates)
            if confirmed is None:
                if attempt == 3:
                    raise RuntimeError("Task deletion rejected")
                await asyncio.sleep(1)
                continue
            for chat_ref, ids in confirmed.items():
                for mid in ids:
                    self.register_message(chat_ref, mid, task_id=task_id)
            break

    async def flush_async(self, api: LiveApiClient | None = None, reader: TgReader | None = None) -> None:
        """完整清理: 任务取消与删除 → 有归属回执的消息删除 → 目录删除。

        清理顺序反转为「任务优先，消息其后」：先取消并删除未终局任务，
        避免删除消息后进行中的推流任务继续写出孤儿消息。
        """
        # 1. 任务取消与删除
        if api is not None:
            for task_id, marks in list(self._tasks.items()):
                try:
                    await self._retire_task(api, task_id, marks)
                    del self._tasks[task_id]
                except Exception as exc:
                    logger.warning("清理任务行失败 (task=%s): %s", task_id, exc)

        if self._db_path is not None and not self._keep_messages:
            save_pending(self._db_path, self._messages)
        await self._flush_messages(reader)
        self.flush_dirs()

    async def _flush_messages(self, reader):
        # 3. 消息删除 (集合去重)
        if reader is not None and self._messages and not self._keep_messages:
            for chat_ref, msg_ids in list(self._messages.items()):
                unique_ids = self._owners.ready(chat_ref, msg_ids, self._tasks, self._db_path)
                if not unique_ids:
                    continue
                try:
                    chat_entity = await reader.resolve_chat(chat_ref)
                    await reader.delete_messages(chat_entity, unique_ids)
                    self._owners.forget(chat_ref, unique_ids)
                    remaining = set(msg_ids) - set(unique_ids)
                    if remaining:
                        self._messages[chat_ref] = sorted(remaining)
                    else:
                        del self._messages[chat_ref]
                    if self._db_path is not None:
                        save_pending(self._db_path, self._messages)
                except Exception as exc:
                    logger.warning("清理频道消息失败 (chat=%s, ids=%s): %s", chat_ref, unique_ids, exc)
        elif self._messages and not self._keep_messages:
            logger.warning("缺少 reader，保留未清理的测试消息: %s", self._messages)

    def check_finished(self) -> None:
        messages = {} if self._keep_messages else self._messages
        if self._tasks or messages:
            raise RuntimeError(f"未清理的测试任务 {list(self._tasks)}；未清理的频道消息 {messages}")

    def flush_sync(self) -> None:
        """同步兜底: 仅目录清理 (消息/任务删除由异步用例经 flush_async 承担)。"""
        self.flush_dirs()

    def flush_dirs(self) -> None:
        if self._keep_dirs or self._tasks or (self._messages and not self._keep_messages):
            return
        for path in list(self._dirs):
            shutil.rmtree(path, ignore_errors=True)
        self._dirs.clear()
