"""统一发布流水线资产清理与善后策略 (Cleanup Strategies)


- 日志口径反转: 成功归档/删除摘要移出任务日志 (改由频道总结卡归档行呈现);
  迁移失败新增进任务日志 (可行动文案, 封顶: 前 10 条逐条 + 剩余计数一行防刷屏);
- delete 与 archive 完全同口径 (失败封顶 + 空目录删除对称适用, 同一安全栏);
- D2 空目录删除: 归档/删除成功后对选中根的后代目录自底向上检测变空即删 (rm 进
  回收站); 非媒体残留视为非空不删并记因; 永不删选中根本身 (rel 无 "/") 与网盘根
  (dir_id 空)。CLI 对空目录 rm 的回收站/配额语义待实机校准 (§5-1)。
"""

import asyncio
import logging
import os
from collections import OrderedDict
from collections.abc import Callable, Sequence
from typing import Any, NamedTuple

from app.core.pikpak.taxonomy import (
    PikPakArchiveMoveError,
    PikPakArchiveMoveNotSubmittedError,
    PikPakArchiveMoveStartCancelled,
    PikPakArchiveTargetNotFoundError,
    PikPakNotFoundError,
)
from app.core.pipeline.interfaces import CleanupStrategy
from app.core.pipeline.models import PublishContext, PublishItem

logger = logging.getLogger(__name__)

_FAILURE_LOG_CAP = 10


class _MoveReceipt(NamedTuple):
    folder_id: str
    task_id: str | None
    rejected: bool = False


# If storage cannot record a rejection, a later retry in this process can still clear it.
# If this cache is lost, the durable intent remains on the safe verification path.
_MAX_UNWRITTEN_REJECTIONS = 10_000
_unwritten_rejections: OrderedDict[tuple[str, str], _MoveReceipt] = OrderedDict()


class _ArchiveIntentWriteError(RuntimeError):
    """The archive ledger could not be updated safely."""


def _cap_failure_lines(failures: list[str]) -> list[str]:
    """封顶: 前 10 条逐条 + 剩余计数一行。"""
    lines = [f"⚠️ {f}" for f in failures[:_FAILURE_LOG_CAP]]
    if len(failures) > _FAILURE_LOG_CAP:
        lines.append(f"…(其余 {len(failures) - _FAILURE_LOG_CAP} 条迁移失败已省略)")
    return lines


async def _append_task_log(context: PublishContext, lines: list[str]) -> None:
    if not (context.task_id and lines):
        return
    from app.db.task_repository import TaskQueueRepository

    for line in lines:
        try:
            await TaskQueueRepository.append_log_async(context.task_id, line)
        except Exception as log_err:
            logger.debug("清理日志追加异常: %s", log_err)


async def _mark_cleanup_done(context: PublishContext, item_ids: Sequence[str]) -> None:
    """确认条目已完成归档或移入回收站后，从内存与任务持久态移除待清理标记。"""
    cleaned = [str(fid).strip() for fid in item_ids if str(fid or "").strip()]
    if not cleaned:
        return
    context.pending_cleanup_ids.difference_update(cleaned)
    if not context.task_id:
        return
    from app.db.task_repository import TaskQueueRepository

    try:
        await TaskQueueRepository.remove_pending_cleanup_ids_async(context.task_id, cleaned)
    except Exception as err:
        logger.debug("移除待清理账本标记异常 (非致命): %s", err)


def _is_stale_archive_error(exc: Exception, *, during_resolve: bool = False) -> bool:
    """判断归档异常是否源于归档目录缓存陈旧/被外部删除，应触发清缓存重建重试。"""
    if isinstance(exc, PikPakArchiveTargetNotFoundError):
        return True
    if isinstance(exc, PikPakArchiveMoveError):
        return exc.suspect_stale_target and not exc.unconfirmed
    return during_resolve and isinstance(exc, PikPakNotFoundError)


def _collect_affected_dir_scope(
    dir_tree: dict[str, str], affected_items: Sequence[PublishItem]
) -> tuple[set[str], set[str]]:
    """收集当前批次受影响条目的父目录 ID 及其相对路径前缀集合, 避免跨批次全树重复列举。"""
    affected_fids: set[str] = set()
    affected_rels: set[str] = set()
    for item in affected_items:
        pid = str(item.parent_folder_id or "").strip()
        if pid:
            affected_fids.add(pid)
        rel = str(dir_tree.get(pid) or "").strip().replace("\\", "/").strip("/")
        if not rel and item.rel_path and "/" in item.rel_path:
            rel = os.path.dirname(item.rel_path).replace("\\", "/").strip("/")
        if rel:
            affected_rels.add(rel)
    return affected_fids, affected_rels


async def prune_empty_descendant_dirs(
    context: PublishContext,
    *,
    list_files_raw: Callable[..., Any],
    delete_files: Callable[..., Any],
    affected_items: Sequence[PublishItem] | None = None,
) -> tuple[int, list[str]]:
    """D2: 选中根的后代目录自底向上检测变空即删。

    候选 = dir_tree 中 rel_path 含 "/" 的条目 (排除选中根本身; 排除空 dir_id = 网盘根)。
    当传入 affected_items 时仅收敛到本批受影响条目的祖先目录; 已删目录同步自 context.dir_tree 移除。
    深层先删 → 父目录随之变空。非空 (含非媒体残留) 不删并记因; 单目录失败记因不抛。
    返回 (删除数, 跳过/失败明细)。
    """
    dir_tree = dict(context.dir_tree or {})
    candidates: list[tuple[str, str]] = [
        (str(fid), str(rel or "").strip().replace("\\", "/").rstrip("/"))
        for fid, rel in dir_tree.items()
        if str(fid or "").strip() and str(rel or "").strip()
    ]
    candidates = [(fid, rel) for fid, rel in candidates if "/" in rel]
    if affected_items is not None:
        affected_fids, affected_rels = _collect_affected_dir_scope(dir_tree, affected_items)
        candidates = [
            (fid, rel)
            for fid, rel in candidates
            if fid in affected_fids or any(ar == rel or ar.startswith(rel + "/") for ar in affected_rels)
        ]
    # 自底向上: 按路径深度降序 (深层先删, 父目录随之变空)
    candidates.sort(key=lambda pair: pair[1].count("/"), reverse=True)

    pruned = 0
    notes: list[str] = []
    for fid, rel in candidates:
        try:
            empty = True
            page_token = None
            while True:
                items, page_token = await list_files_raw(fid, page_token=page_token)
                if items:
                    empty = False
                    break
                if not page_token:
                    break
            if not empty:
                notes.append(f"目录 {rel} 非空 (残留条目), 跳过删除")
                continue
            await delete_files([fid])
            pruned += 1
            if isinstance(context.dir_tree, dict):
                context.dir_tree.pop(fid, None)
        except Exception as prune_err:
            notes.append(f"目录 {rel}: 空目录清理失败 ({prune_err})")
    return pruned, notes


class NoopCleanupStrategy(CleanupStrategy):
    """空清理策略。

    用于本地发布或 auto_cleanup_mode == "none" 场景，不执行任何删除或归档操作。
    """

    async def cleanup(self, items: list[PublishItem], context: PublishContext) -> str | None:
        return None


class PikPakStructuredArchiveStrategy(CleanupStrategy):
    """PikPak 结构化归档策略。

    按源目录相对路径在 [已发布归档] 下重建目录树后分组 mv。
    无 dir_tree 映射条目 (或旧任务) 回退根级平铺归档；
    单组结构化失败回退平铺，再失败文件保留原位；
    任何归档失败绝不影响任务终态（红线纪律）。
    返回归档摘要字符串（供频道总结卡归档行; D5: 不再写任务日志）。

    CLI IO 依赖一律构造注入 (resolve_archive_folder / archive_files_to_folder /
    archive_files / list_files_raw+delete_files 供空目录清理), 缺注入在使用点报错。
    """

    def __init__(
        self,
        resolve_archive_folder: Callable[..., Any] | None = None,
        archive_files_to_folder: Callable[..., Any] | None = None,
        archive_files: Callable[..., Any] | None = None,
        list_files_raw: Callable[..., Any] | None = None,
        delete_files: Callable[..., Any] | None = None,
        invalidate_archive_folder_cache: Callable[..., Any] | None = None,
        reconcile_archive_move: Callable[..., Any] | None = None,
    ):
        self._resolve_archive_folder = resolve_archive_folder
        self._archive_files_to_folder = archive_files_to_folder
        self._archive_files = archive_files
        self._list_files_raw = list_files_raw
        self._delete_files = delete_files
        self._invalidate_archive_folder_cache = invalidate_archive_folder_cache
        self._archived_item_ids: set[str] = set()
        self._reconcile_archive_move = reconcile_archive_move
        self._unconfirmed_moves: dict[str, _MoveReceipt] = {}

    def _invalidate_archive_cache(self, folder_id: str | None = None) -> None:
        if self._invalidate_archive_folder_cache is None:
            return
        try:
            if folder_id:
                self._invalidate_archive_folder_cache(folder_id)
            else:
                self._invalidate_archive_folder_cache()
        except Exception as cache_err:
            logger.debug("清理归档目录缓存异常 (非致命): %s", cache_err)

    async def _resolve_rel_subfolders(self, root_id: str, rel: str) -> str:
        assert self._resolve_archive_folder is not None
        target_folder = root_id
        for seg in rel.split("/"):
            seg_clean = seg.strip()
            if seg_clean:
                target_folder = await self._resolve_archive_folder(target_folder, seg_clean)
        return target_folder

    def _require_deps(self) -> None:
        missing = [
            name
            for name, val in (
                ("resolve_archive_folder", self._resolve_archive_folder),
                ("archive_files_to_folder", self._archive_files_to_folder),
                ("archive_files", self._archive_files),
            )
            if val is None
        ]
        if missing:
            raise RuntimeError(f"PikPakStructuredArchiveStrategy 缺少构造注入依赖: {', '.join(missing)} (门面装配缺失)")

    @staticmethod
    def _strict_moved(res: Any) -> int:
        """严格口径: moved 缺字段/非负 int 视为该组失败 (抛出走回退), 杜绝乐观计数
        —— CLI 异常响应不再被乐观地按条目数计入归档摘要。"""
        raw = res.get("moved") if isinstance(res, dict) else None
        if not isinstance(raw, int) or isinstance(raw, bool) or raw < 0:
            raise RuntimeError("归档响应缺少有效 moved 字段 (严格口径, 视为该组失败)")
        return raw

    async def _archive_single_flat(self, item: PublishItem, parent_id: str, context: PublishContext) -> None:
        assert self._archive_files is not None
        res = await self._submit_archive_move(context, self._archive_files, [item], source_parent_id=parent_id)
        moved = self._strict_moved(res)
        if moved != 1:
            raise RuntimeError(f"单文件平铺归档确认数异常 (expected=1, moved={moved})")

    async def _archive_single_structured(
        self, item: PublishItem, rel: str, parent_id: str, context: PublishContext
    ) -> None:
        assert self._resolve_archive_folder is not None
        assert self._archive_files_to_folder is not None
        for attempt in range(2):
            during_resolve = True
            failed_folder_id: str | None = None
            try:
                root_id = await self._resolve_archive_folder("")
                if not root_id:
                    await self._archive_single_flat(item, parent_id, context)
                    return
                failed_folder_id = root_id
                target_folder = await self._resolve_rel_subfolders(root_id, rel)
                failed_folder_id = target_folder
                during_resolve = False
                res = await self._submit_archive_move(
                    context, self._archive_files_to_folder, [item], folder_id=target_folder, source_parent_id=parent_id
                )
                moved = self._strict_moved(res)
                if moved != 1:
                    raise RuntimeError(f"单文件归档确认数异常 (expected=1, moved={moved})")
                return
            except Exception as attempt_err:
                if attempt == 0 and _is_stale_archive_error(attempt_err, during_resolve=during_resolve):
                    logger.warning(
                        "单文件即时归档命中陈旧归档目录缓存，清理缓存重建后重试: file=%s rel=%s err=%s",
                        item.name,
                        rel,
                        attempt_err,
                    )
                    self._invalidate_archive_cache(failed_folder_id)
                    continue
                raise

    async def archive_single_item(self, item: PublishItem, context: PublishContext) -> bool:
        """单文件即时移动：成功上传后立即将远端文件移动到对应归档目录。
        任何移动失败仅警告，严禁阻断后续文件发布。"""
        cleanup_mode = getattr(context, "auto_cleanup_mode", "archive")
        if cleanup_mode in ("none", "delete"):
            return False
        if not self._resolve_archive_folder or not self._archive_files:
            return False

        parent_id = item.parent_folder_id or ""
        dir_tree = context.dir_tree or {}
        rel = dir_tree.get(parent_id)
        if not rel and item.rel_path and "/" in item.rel_path:
            rel = os.path.dirname(item.rel_path).replace("\\", "/").strip("/")

        try:
            if rel and self._archive_files_to_folder:
                await self._archive_single_structured(item, rel, parent_id, context)
            else:
                await self._archive_single_flat(item, parent_id, context)
            self._archived_item_ids.add(item.item_id)
            await _mark_cleanup_done(context, [item.item_id])
            logger.info("📦 单文件即时归档成功: %s -> %s", item.name, rel or "根目录")
            return True
        except Exception as e:
            logger.warning("单文件即时归档失败 (保留待收尾对账重试): file=%s err=%s", item.name, e)
            return False

    async def _submit_archive_move(
        self, context: PublishContext, archive: Callable[..., Any], items: Sequence[PublishItem], **kwargs: Any
    ) -> Any:
        file_ids = [item.item_id for item in items]
        ids = set(file_ids)
        intent: _MoveReceipt | None = None

        async def record_move(folder_id: str, task_id: str | None) -> None:
            nonlocal intent
            receipt = _MoveReceipt(folder_id, task_id)
            write = self._write_unconfirmed_moves(context, ids, receipts=dict.fromkeys(ids, receipt))
            if task_id is not None:
                written = await write
            else:
                # Cancelling to_thread doesn't stop a running DB write. Wait for it
                # before discarding the record for a move that never launched.
                pending = asyncio.create_task(write)
                try:
                    written = await asyncio.shield(pending)
                except asyncio.CancelledError:
                    if await asyncio.shield(pending):
                        await self._discard_failed_moves(context, ids, receipt)
                    raise
            if not written and task_id is None:
                raise _ArchiveIntentWriteError("归档目标写入失败，未提交移动")
            # The stored destination still protects the move if only the task ID update failed.
            intent = receipt

        if context.task_id:
            kwargs["record_move"] = record_move
        try:
            return await archive(file_ids, **kwargs)
        except PikPakArchiveMoveStartCancelled:
            if intent is not None:
                await self._discard_failed_moves(context, ids, intent)
            raise
        except Exception as err:
            if isinstance(err, PikPakArchiveMoveError) and err.unconfirmed:
                receipt = intent or _MoveReceipt(err.folder_id, err.task_id)
                self._unconfirmed_moves.update(dict.fromkeys(ids, receipt))
                raise
            if intent is None:
                raise
            self._unconfirmed_moves.update(dict.fromkeys(ids, intent))
            if isinstance(err, (PikPakArchiveMoveError, PikPakNotFoundError)):
                if not await self._discard_failed_moves(context, ids, intent):
                    raise _ArchiveIntentWriteError("清除已失败的归档记录失败，暂缓重试") from err
                raise
            if isinstance(err, _ArchiveIntentWriteError):
                raise
            # A timeout or other ambiguous CLI error can happen after PikPak accepts the move.
            raise PikPakArchiveMoveError(
                str(err), unconfirmed=True, folder_id=intent.folder_id, task_id=intent.task_id
            ) from err

    async def _write_unconfirmed_moves(
        self, context: PublishContext, ids: set[str], *, receipts: dict[str, _MoveReceipt] | None = None
    ) -> bool:
        """Persist the entire submitted group without overwriting unrelated receipts."""
        if not context.task_id:
            return True
        from app.db.task_repository import TaskQueueRepository

        rows = []
        for fid, receipt in sorted((receipts or {}).items()):
            row: dict[str, Any] = {"file_id": fid, "folder_id": receipt.folder_id, "task_id": receipt.task_id}
            if receipt.rejected:
                row["rejected"] = True
            rows.append(row)
        try:
            return await asyncio.to_thread(
                TaskQueueRepository.overwrite_params_list,
                context.task_id,
                "pending_archive_moves",
                rows,
                keep_pred=lambda row: isinstance(row, dict) and row.get("file_id") not in ids,
            )
        except Exception as err:
            logger.warning("更新待核验归档记录失败: count=%d err=%s", len(ids), err)
            return False

    async def _restore_unconfirmed_moves(self, context: PublishContext) -> None:
        if not context.task_id or not context.recovered_cleanup_ids:
            return
        from app.db.task_repository import TaskQueueRepository

        task = await TaskQueueRepository.get_by_id_async(context.task_id)
        rows = ((task or {}).get("params") or {}).get("pending_archive_moves")
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                fid, folder_id, task_id = row.get("file_id"), row.get("folder_id"), row.get("task_id")
                if isinstance(fid, str) and fid in context.recovered_cleanup_ids and isinstance(folder_id, str):
                    remote_task_id = task_id if isinstance(task_id, str) else None
                    rejected = row.get("rejected") is True
                    cached = _unwritten_rejections.get((context.task_id, fid))
                    if cached and cached.folder_id == folder_id and remote_task_id in (None, cached.task_id):
                        rejected = True
                    self._unconfirmed_moves.setdefault(fid, _MoveReceipt(folder_id, remote_task_id, rejected))

    async def _discard_failed_moves(self, context: PublishContext, ids: set[str], receipt: _MoveReceipt) -> bool:
        if await self._write_unconfirmed_moves(context, ids):
            for fid in ids:
                self._unconfirmed_moves.pop(fid, None)
                _unwritten_rejections.pop((context.task_id, fid), None)
            return True
        rejected = receipt._replace(rejected=True)
        receipts = dict.fromkeys(ids, rejected)
        self._unconfirmed_moves.update(receipts)
        if not await self._write_unconfirmed_moves(context, ids, receipts=receipts):
            for fid in ids:
                key = (context.task_id, fid)
                _unwritten_rejections[key] = rejected
                _unwritten_rejections.move_to_end(key)
            while len(_unwritten_rejections) > _MAX_UNWRITTEN_REJECTIONS:
                _unwritten_rejections.popitem(last=False)
        return False

    async def _reconcile_immediate_move(self, item: PublishItem, context: PublishContext, failures: list[str]) -> None:
        receipt = self._unconfirmed_moves[item.item_id]
        if receipt.rejected:
            if not await self._discard_failed_moves(context, {item.item_id}, receipt):
                failures.append(f"文件 {item.name}: 清除已失败的归档记录失败，暂缓重试")
            return
        folder_id, task_id = receipt.folder_id, receipt.task_id
        if self._reconcile_archive_move is not None and folder_id:
            try:
                await self._reconcile_archive_move(
                    item.item_id, folder_id=folder_id, source_parent_id=item.parent_folder_id or "", task_id=task_id
                )
            except PikPakArchiveTargetNotFoundError:
                self._invalidate_archive_cache(folder_id)
                if await self._discard_failed_moves(context, {item.item_id}, receipt):
                    return
            except PikPakArchiveMoveError as exc:
                if not exc.unconfirmed and await self._discard_failed_moves(context, {item.item_id}, receipt):
                    return
            except Exception as exc:
                logger.warning("即时归档结果核验失败: file=%s err=%s", item.name, exc)
            else:
                del self._unconfirmed_moves[item.item_id]
                self._archived_item_ids.add(item.item_id)
                await _mark_cleanup_done(context, [item.item_id])
                return

        failures.append(f"文件 {item.name}: 即时归档结果未确认 —— 已保留待后续核对")

    async def _archive_group_structured(
        self,
        group_items: list[PublishItem],
        parent_id: str,
        rel: str,
        root_id: str,
        context: PublishContext,
        *,
        on_root_rebuilt: Callable[[str], None] | None = None,
    ) -> tuple[int, str]:
        assert self._resolve_archive_folder is not None
        assert self._archive_files_to_folder is not None
        cur_root = root_id
        for attempt in range(2):
            during_resolve = True
            failed_folder_id: str | None = cur_root
            try:
                if attempt > 0:
                    cur_root = await self._resolve_archive_folder("")
                    if not cur_root:
                        raise RuntimeError("重建归档根目录返回空 ID")
                    if on_root_rebuilt is not None:
                        on_root_rebuilt(cur_root)
                    failed_folder_id = cur_root
                parent = await self._resolve_rel_subfolders(cur_root, rel)
                failed_folder_id = parent
                during_resolve = False
                res = await self._submit_archive_move(
                    context,
                    self._archive_files_to_folder,
                    group_items,
                    folder_id=parent,
                    source_parent_id=parent_id,
                )
                moved = self._strict_moved(res)
                if moved == 0:
                    raise RuntimeError("结构化归档返回 moved=0")
                return moved, cur_root
            except Exception as attempt_err:
                if attempt == 0 and _is_stale_archive_error(attempt_err, during_resolve=during_resolve):
                    logger.warning(
                        "结构化归档对账命中陈旧目录缓存，清理缓存重建后重试: rel=%s err=%s",
                        rel,
                        attempt_err,
                    )
                    self._invalidate_archive_cache(failed_folder_id)
                    continue
                raise
        raise RuntimeError("结构化归档重试耗尽")

    async def _reconcile_unarchived_group(
        self,
        parent_id: str,
        group_items: list[PublishItem],
        rel: str | None,
        root_id: str,
        already_moved_count: int,
        context: PublishContext,
        failures: list[str],
    ) -> tuple[int, str, str]:
        assert self._archive_files is not None
        cur_root = root_id

        def _remember_root(rebuilt_root: str) -> None:
            nonlocal cur_root
            cur_root = rebuilt_root

        try:
            if not (rel and cur_root):
                raise RuntimeError("无 dir_tree 映射, 走平铺路径")
            moved, cur_root = await self._archive_group_structured(
                group_items,
                parent_id,
                rel,
                cur_root,
                context,
                on_root_rebuilt=_remember_root,
            )
            if moved < len(group_items):
                failures.append(f"目录 {rel or parent_id}: 请求归档 {len(group_items)} 个文件，仅确认 {moved} 个")
            else:
                self._archived_item_ids.update(i.item_id for i in group_items)
                await _mark_cleanup_done(context, [i.item_id for i in group_items])
            tag = f"{rel}/ 补移 {moved}" if already_moved_count > 0 else f"{rel}/ {moved}"
            return moved, tag, cur_root
        except Exception as struct_err:
            if isinstance(struct_err, (_ArchiveIntentWriteError, PikPakArchiveMoveNotSubmittedError)):
                failures.append(f"目录 {rel or parent_id}: {struct_err}")
                return 0, "", cur_root
            if isinstance(struct_err, PikPakArchiveMoveError) and struct_err.unconfirmed:
                logger.warning(
                    "结构化归档移动结果未在核验窗口内确认，跳过平铺回退以防并发移往不同目录 (保留待清理账本): "
                    "parent=%s err=%s",
                    parent_id,
                    struct_err,
                )
                failures.append(
                    f"目录 {rel or parent_id}: {len(group_items)} 个文件归档结果未确认 "
                    f"({struct_err}) —— 已保留待后续核对"
                )
                return 0, "", cur_root
            logger.warning(
                "结构化归档对账失败, 回退平铺 (文件保留原位, 不影响任务终态): parent=%s err=%s",
                parent_id,
                struct_err,
            )
            try:
                res = await self._submit_archive_move(
                    context, self._archive_files, group_items, source_parent_id=parent_id
                )
                moved = self._strict_moved(res)
                if moved == 0:
                    raise RuntimeError("平铺归档返回 moved=0")
                if moved < len(group_items):
                    failures.append(
                        f"目录 {rel or parent_id}: 平铺补归档请求 {len(group_items)} 个文件，仅确认 {moved} 个"
                    )
                else:
                    self._archived_item_ids.update(i.item_id for i in group_items)
                    await _mark_cleanup_done(context, [i.item_id for i in group_items])
                tag = f"平铺补移 {moved}" if already_moved_count > 0 else f"平铺回退 {moved}"
                return moved, tag, cur_root
            except Exception as flat_err:
                if isinstance(flat_err, _ArchiveIntentWriteError):
                    failures.append(f"目录 {rel or parent_id}: {flat_err}")
                elif isinstance(flat_err, PikPakArchiveMoveError) and flat_err.unconfirmed:
                    failures.append(f"目录 {rel or parent_id}: {len(group_items)} 个文件平铺归档结果未确认，待后续核对")
                else:
                    logger.warning("平铺归档对账回退亦失败 (文件保留原位): parent=%s err=%s", parent_id, flat_err)
                    failures.append(
                        f"目录 {rel or parent_id}: {len(group_items)} 个文件归档失败 "
                        f"(结构化: {struct_err}; 平铺回退: {flat_err}) —— 文件已保留原位"
                    )
                return 0, "", cur_root

    async def cleanup(self, items: list[PublishItem], context: PublishContext) -> str | None:
        if not items and (
            getattr(context, "cleanup_defer_unrelated_dirs", False)
            or not self._list_files_raw
            or not self._delete_files
        ):
            return None

        cleanup_mode = getattr(context, "auto_cleanup_mode", "archive")
        if cleanup_mode in ("none", "delete"):
            return None

        self._require_deps()

        await self._restore_unconfirmed_moves(context)

        # 终态兜底对账：过滤尚未即时归档移动的文件
        failures: list[str] = []
        for item in items:
            if item.item_id in self._unconfirmed_moves:
                await self._reconcile_immediate_move(item, context, failures)
        unarchived_items = [
            i for i in items if i.item_id not in self._archived_item_ids and i.item_id not in self._unconfirmed_moves
        ]
        already_moved_count = len(self._archived_item_ids.intersection({i.item_id for i in items}))
        archived_total = already_moved_count
        summary_parts: list[str] = []
        if already_moved_count > 0:
            summary_parts.append(f"即时归档 {already_moved_count}")

        if unarchived_items:
            by_parent: dict[str, list[PublishItem]] = {}
            for item in unarchived_items:
                by_parent.setdefault(item.parent_folder_id or "", []).append(item)

            resolve_archive_folder = self._resolve_archive_folder
            archive_files_to_folder = self._archive_files_to_folder
            archive_files = self._archive_files
            assert resolve_archive_folder is not None
            assert archive_files_to_folder is not None
            assert archive_files is not None

            root_id = ""
            try:
                root_id = await resolve_archive_folder("")  # 幂等解析/创建根级 [已发布归档]
            except Exception as root_err:
                logger.warning("归档根目录解析失败, 全部回退平铺归档: %s", root_err)

            dir_tree = context.dir_tree or {}
            for parent_id, group_items in by_parent.items():
                rel = dir_tree.get(parent_id)
                if not rel and group_items:
                    first_rel = group_items[0].rel_path or ""
                    if "/" in first_rel:
                        rel = os.path.dirname(first_rel).replace("\\", "/").strip("/")
                moved, tag, root_id = await self._reconcile_unarchived_group(
                    parent_id,
                    group_items,
                    rel,
                    root_id,
                    already_moved_count,
                    context,
                    failures,
                )
                archived_total += moved
                if tag:
                    summary_parts.append(tag)

        # D5: 迁移失败进任务日志 (可行动文案 + 封顶); 成功摘要不再写任务日志 (卡片归档行呈现)
        if failures:
            context.cleanup_had_failures = True
        await _append_task_log(context, _cap_failure_lines(failures))

        # D2: 空目录删除 (与 delete 模式同口径; 失败/跳过记因并封顶)
        if self._list_files_raw and self._delete_files:
            try:
                scoped_items = items if getattr(context, "cleanup_defer_unrelated_dirs", False) else None
                pruned, prune_notes = await prune_empty_descendant_dirs(
                    context,
                    list_files_raw=self._list_files_raw,
                    delete_files=self._delete_files,
                    affected_items=scoped_items,
                )
            except Exception as prune_err:
                logger.warning("空目录清理异常 (不影响任务终态): %s", prune_err)
                pruned, prune_notes = 0, []
            prune_lines: list[str] = []
            if pruned:
                prune_lines.append(f"🧹 已清理 {pruned} 个变空的源目录 (移入回收站)")
            prune_lines.extend(_cap_failure_lines(prune_notes))
            await _append_task_log(context, prune_lines)

        if archived_total:
            return f"🧹 已归档 {archived_total} 个文件至 [已发布归档] ({' · '.join(summary_parts)})"
        return ""


class PikPakDeleteCleanupStrategy(CleanupStrategy):
    """PikPak 移入回收站清理策略。

    用于 auto_cleanup_mode == "delete" 场景，将已发布条目调用 CLI rm 移入回收站。
    逐组安全删除，异常仅记录，严禁向外抛出（红线纪律）。
    D5: 与 archive 完全同口径 —— 成功摘要移出任务日志、失败封顶进日志、空目录删除对称适用。
    """

    def __init__(
        self,
        delete_files: Callable[..., Any] | None = None,
        list_files_raw: Callable[..., Any] | None = None,
    ):
        self._delete_files = delete_files
        self._list_files_raw = list_files_raw

    async def _delete_single_item_fallback(
        self,
        itm: PublishItem,
        parent_id: str,
        dir_label: str,
        recovered_ids: set[str],
        context: PublishContext,
        failures: list[str],
    ) -> int:
        assert self._delete_files is not None
        try:
            await self._delete_files([itm.item_id], parent_id=parent_id)
            await _mark_cleanup_done(context, [itm.item_id])
            return 1
        except PikPakNotFoundError as item_nf:
            if itm.item_id in recovered_ids:
                logger.info(
                    "PikPak 跨重试待删除文件已不在源目录，视为已完成回收站清理: file=%s err=%s",
                    itm.name,
                    item_nf,
                )
                await _mark_cleanup_done(context, [itm.item_id])
                return 0
            logger.warning("PikPak 删除文件失败 (文件保留原位): parent=%s file=%s err=%s", parent_id, itm.name, item_nf)
            failures.append(f"目录 {dir_label}: 文件 {itm.name} 删除失败 ({item_nf}) —— 文件已保留原位")
            return 0
        except Exception as item_err:
            logger.warning(
                "PikPak 删除文件失败 (文件保留原位): parent=%s file=%s err=%s", parent_id, itm.name, item_err
            )
            failures.append(f"目录 {dir_label}: 文件 {itm.name} 删除失败 ({item_err}) —— 文件已保留原位")
            return 0

    async def _delete_group(
        self,
        parent_id: str,
        group: list[PublishItem],
        dir_label: str,
        recovered_ids: set[str],
        context: PublishContext,
        failures: list[str],
    ) -> int:
        assert self._delete_files is not None
        try:
            await self._delete_files([i.item_id for i in group], parent_id=parent_id)
            await _mark_cleanup_done(context, [i.item_id for i in group])
            return len(group)
        except PikPakNotFoundError as nf_err:
            if len(group) == 1 and group[0].item_id in recovered_ids:
                logger.info(
                    "PikPak 跨重试待删除文件已不在源目录，视为已完成回收站清理: file=%s err=%s",
                    group[0].name,
                    nf_err,
                )
                await _mark_cleanup_done(context, [group[0].item_id])
                return 0
            if len(group) > 1:
                logger.warning(
                    "PikPak 批量删除遇到缺失条目，降级逐个删除以确保其余文件完成清理: parent=%s err=%s",
                    parent_id,
                    nf_err,
                )
                deleted = 0
                for itm in group:
                    deleted += await self._delete_single_item_fallback(
                        itm, parent_id, dir_label, recovered_ids, context, failures
                    )
                return deleted
            logger.warning("PikPak 删除文件失败 (文件保留原位): parent=%s err=%s", parent_id, nf_err)
            failures.append(f"目录 {dir_label}: {len(group)} 个文件删除失败 ({nf_err}) —— 文件已保留原位")
            return 0
        except Exception as e:
            logger.warning("PikPak 删除文件失败 (文件保留原位): parent=%s err=%s", parent_id, e)
            failures.append(f"目录 {dir_label}: {len(group)} 个文件删除失败 ({e}) —— 文件已保留原位")
            return 0

    async def cleanup(self, items: list[PublishItem], context: PublishContext) -> str | None:
        if not items and (
            getattr(context, "cleanup_defer_unrelated_dirs", False)
            or not self._list_files_raw
            or not self._delete_files
        ):
            return None

        cleanup_mode = getattr(context, "auto_cleanup_mode", "delete")
        if cleanup_mode in ("none", "archive"):
            return None

        if self._delete_files is None:
            raise RuntimeError("PikPakDeleteCleanupStrategy 缺少构造注入依赖: delete_files (门面装配缺失)")

        by_parent: dict[str, list[PublishItem]] = {}
        for item in items:
            by_parent.setdefault(item.parent_folder_id or "", []).append(item)

        dir_tree = context.dir_tree or {}
        recovered_ids = set(getattr(context, "recovered_cleanup_ids", set()) or set())
        deleted_total = 0
        failures: list[str] = []
        for parent_id, group in by_parent.items():
            dir_label = dir_tree.get(parent_id) or parent_id or "根目录"
            deleted_total += await self._delete_group(parent_id, group, dir_label, recovered_ids, context, failures)

        if failures:
            context.cleanup_had_failures = True
        await _append_task_log(context, _cap_failure_lines(failures))

        if self._list_files_raw:
            try:
                scoped_items = items if getattr(context, "cleanup_defer_unrelated_dirs", False) else None
                pruned, prune_notes = await prune_empty_descendant_dirs(
                    context,
                    list_files_raw=self._list_files_raw,
                    delete_files=self._delete_files,
                    affected_items=scoped_items,
                )
            except Exception as prune_err:
                logger.warning("空目录清理异常 (不影响任务终态): %s", prune_err)
                pruned, prune_notes = 0, []
            prune_lines: list[str] = []
            if pruned:
                prune_lines.append(f"🧹 已清理 {pruned} 个变空的源目录 (移入回收站)")
            prune_lines.extend(_cap_failure_lines(prune_notes))
            await _append_task_log(context, prune_lines)

        if deleted_total:
            return f"🗑️ 已将 {deleted_total} 个文件移入回收站"
        return ""
