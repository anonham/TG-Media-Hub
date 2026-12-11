from bisect import bisect_right
from typing import Any

from fastapi import HTTPException

from app.core.pipeline.cleanup import NoopCleanupStrategy, PikPakDeleteCleanupStrategy, PikPakStructuredArchiveStrategy
from app.core.pipeline.interfaces import CleanupStrategy
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.pipeline.sources import PikPakSnapshotSource
from app.db.task_repository import TaskQueueRepository
from app.models.task import CleanupRetryResponse, pending_cleanup_ids
from app.services import pikpak_service

_BATCH_SIZE = 10
# The scheduler and API share one process. Claim before the first await so
# overlapping clicks cannot submit a second move for the same task.
_active_retries: set[str] = set()


def build_pikpak_cleanup_strategy(mode: str) -> CleanupStrategy:
    if mode == "none":
        return NoopCleanupStrategy()
    if mode == "delete":
        return PikPakDeleteCleanupStrategy(
            delete_files=pikpak_service.delete_files, list_files_raw=pikpak_service.list_files_raw
        )
    return PikPakStructuredArchiveStrategy(
        resolve_archive_folder=pikpak_service.resolve_archive_folder,
        archive_files_to_folder=pikpak_service.archive_files_to_folder,
        archive_files=pikpak_service.archive_files,
        reconcile_archive_move=pikpak_service.reconcile_archive_move,
        list_files_raw=pikpak_service.list_files_raw,
        delete_files=pikpak_service.delete_files,
        invalidate_archive_folder_cache=pikpak_service.invalidate_archive_folder_cache,
    )


def _cleanup_batch(params: dict[str, Any], pending: list[str], context: PublishContext) -> list[PublishItem]:
    # Only persisted leaves can supply the original parent. Never expand a
    # directory or guess a destination for an ID missing from the snapshot.
    wanted = set(pending)
    files: dict[str, dict[str, Any]] = {}
    for row in params.get("remote_files") or []:
        if isinstance(row, dict) and not row.get("is_dir"):
            fid = str(row.get("file_id") or "").strip()
            if fid in wanted:
                files.setdefault(fid, row)
    ids = sorted(files)
    start = bisect_right(ids, params.get("cleanup_retry_after_id") or "")
    items = []
    for fid in (ids[start:] + ids[:start])[:_BATCH_SIZE]:
        row = files[fid]
        item = PublishItem(
            item_id=fid,
            name=str(row.get("name") or fid),
            size_bytes=0,
            parent_folder_id=str(row.get("parent_id") or ""),
            source_type="pikpak",
        )
        item.rel_path = PikPakSnapshotSource.snapshot_rel_path(item, context)
        items.append(item)
    return items


async def _read_task(task_id: str) -> dict[str, Any]:
    task = await TaskQueueRepository.get_by_id_async(task_id)
    if not task:
        raise HTTPException(status_code=404, detail="任务不存在")
    return task


async def retry_pending_cleanup(task_id: str) -> CleanupRetryResponse:
    if task_id in _active_retries:
        raise HTTPException(status_code=409, detail="此任务正在重试清理")
    _active_retries.add(task_id)
    try:
        task = await _read_task(task_id)
        params = task.get("params") or {}
        mode = params.get("auto_cleanup_mode", "archive")
        if task["task_type"] != "pikpak_publish" or task["status"] != "completed" or mode not in ("archive", "delete"):
            raise HTTPException(status_code=409, detail="仅可重试已完成的 PikPak 归档或删除任务的清理")
        pending = pending_cleanup_ids(params.get("pending_cleanup_ids"))
        context = PublishContext(
            task_id=task_id,
            target_chat_id="",
            source_type="pikpak",
            auto_cleanup_mode=mode,
            dir_tree=dict(params.get("dir_tree") or {}),
            is_folder_publish=bool(params.get("is_folder_publish")),
            folder_name=params.get("folder_name") or "",
        )
        items = _cleanup_batch(params, pending, context)
        if not items:
            return CleanupRetryResponse(attempted=0, resolved=0, pending_cleanup_ids=pending)

        attempted = {item.item_id for item in items}
        context.pending_cleanup_ids.update(attempted)
        context.recovered_cleanup_ids.update(attempted)
        context.cleanup_defer_unrelated_dirs = True
        if len(items) == _BATCH_SIZE and len(pending) > _BATCH_SIZE:
            # A permanently failing first batch must not strand later files.
            await TaskQueueRepository.merge_params_async(task_id, {"cleanup_retry_after_id": items[-1].item_id})
        await build_pikpak_cleanup_strategy(mode).cleanup(items, context)
        updated = await _read_task(task_id)
        remaining = pending_cleanup_ids((updated.get("params") or {}).get("pending_cleanup_ids"))
        return CleanupRetryResponse(
            attempted=len(items), resolved=len(attempted.difference(remaining)), pending_cleanup_ids=remaining
        )
    finally:
        _active_retries.remove(task_id)
