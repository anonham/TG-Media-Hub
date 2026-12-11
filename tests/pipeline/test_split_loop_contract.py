"""execute_split_loop 分卷主循环契约测试 (characterization).

锁定统一分卷主循环的编排契约: 检查点幂等跳过 / JIT 索链 / oversize 重规划 /
非惩罚性保全 vs 物理回滚判定矩阵 / aclose 兜底。行为以当前实现为准 (重构安全网)。
"""

import contextlib
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError

from app.core.fmp4_pipe_uploader import PartOversizeError
from app.core.pikpak.taxonomy import (
    PikPakPublishRetryableError,
    PikPakPublishRiskControlError,
    PikPakPublishThrottledError,
)
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.engines.pikpak.split_loop import execute_split_loop, get_saved_checkpoints
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.db.task_repository import TaskQueueRepository
from app.models.task import ReconcilePartRequest
from app.services.task_lifecycle_service import TaskLifecycleService

CKPT_MODULE = "app.core.pipeline.engines.pikpak.split_loop"


def _make_context(**kw: Any) -> PublishContext:
    return PublishContext(task_id="t_split", target_chat_id=-100123, **kw)


def _make_item() -> PublishItem:
    return PublishItem(item_id="file-1", name="movie.mp4", size_bytes=10_000, source_type="pikpak")


def _make_plan(part_index: int, total_parts: int) -> MagicMock:
    plan = MagicMock()
    plan.part_index = part_index
    plan.total_parts = total_parts
    plan.part_name = f"part{part_index:03d}.mp4"
    plan.envelope_length = 100
    return plan


def _make_channel(plans_by_call: list[list[MagicMock]]) -> MagicMock:
    channel = MagicMock()
    channel.channel_name = "vsse"
    channel.channel_label = "VSSE"
    channel.plan_volumes = MagicMock(side_effect=plans_by_call)
    channel.get_cached_volume_bytes = MagicMock(return_value=500)
    channel.prepare_part = AsyncMock()
    channel.handle_oversize = AsyncMock(return_value=len(plans_by_call[0]) + 1)
    channel.aclose = AsyncMock()
    return channel


def _repo_patches(row: dict[str, Any] | None = None) -> tuple[contextlib.ExitStack, MagicMock]:
    """统一 patch 面: 返回 (ExitStack, 回滚函数 mock) —— 回滚经 split_loop 模块函数直调
    。"""
    stack = contextlib.ExitStack()
    m_rollback = stack.enter_context(patch(f"{CKPT_MODULE}.delete_published_messages", new_callable=AsyncMock))
    for ctx in [
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock),
        patch(f"{CKPT_MODULE}._inter_part_breathing_delay", new_callable=AsyncMock),
    ]:
        stack.enter_context(ctx)
    return stack, m_rollback


@pytest.mark.asyncio
async def test_happy_path_records_checkpoints_clears_and_breathes() -> None:
    """双卷成功: 逐卷记录检查点 → 卷间呼吸 → 终态清理 → 全量 message_ids 与速度透传。"""
    plans = [_make_plan(1, 2), _make_plan(2, 2)]
    channel = _make_channel([plans])
    channel.stream_part = AsyncMock(side_effect=[(111, 500, 1.5), (222, 600, 1.7)])
    context = _make_context(account_display="Userbot #1")
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=None),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock) as m_rec,
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as m_clr,
        patch(f"{CKPT_MODULE}._inter_part_breathing_delay", new_callable=AsyncMock) as m_breath,
    ):
        outcome = await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=context,
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    assert outcome.message_ids == [111, 222]
    assert outcome.speed_mb_s == 1.7
    assert outcome.client_label == "Userbot #1"
    assert m_rec.await_count == 2
    m_clr.assert_not_awaited()
    m_breath.assert_awaited_once()
    channel.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_checkpoint_hit_skips_stream_part_idempotently() -> None:
    """检查点命中: 已投递分卷零 CDN 跳过, record_part_sent 以 sent_attributes=None 记账。"""
    plans = [_make_plan(1, 2), _make_plan(2, 2)]
    channel = _make_channel([plans])
    channel.stream_part = AsyncMock(return_value=(222, 500, 1.0))
    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "vsse", "total_parts": 2, "threshold": 100, "delivered": {"1": 111}}
            }
        }
    }
    capture = MagicMock()
    stack, _ = _repo_patches(row=row)
    with stack:
        outcome = await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=capture,
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    assert channel.stream_part.await_count == 1
    capture.record_part_sent.assert_called_once()
    args, kwargs = capture.record_part_sent.call_args
    assert args[0] == "part001.mp4"
    assert kwargs["msg_id"] == 111
    assert kwargs["sent_attributes"] is None
    assert outcome.message_ids == [111, 222]


@pytest.mark.asyncio
async def test_prepare_part_jit_refresh_and_failure_tolerance() -> None:
    """JIT 索链: 仅 part_index>1 触发; prepare_part 异常告警后继续发布 (不熔断)。"""
    plans = [_make_plan(1, 2), _make_plan(2, 2)]
    channel = _make_channel([plans])
    channel.prepare_part = AsyncMock(side_effect=RuntimeError("link stale"))
    channel.stream_part = AsyncMock(side_effect=[(111, 500, 1.0), (222, 500, 1.0)])
    stack, _ = _repo_patches()
    with stack:
        outcome = await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel.prepare_part.assert_awaited_once()
    assert outcome.message_ids == [111, 222]


@pytest.mark.asyncio
async def test_oversize_replans_with_forced_parts_then_succeeds() -> None:
    """重规划后沿用通道返回的卷数，并保留通道已落盘的检查点。"""
    first = [_make_plan(1, 2), _make_plan(2, 2)]
    second = [_make_plan(1, 3), _make_plan(2, 3), _make_plan(3, 3)]
    channel = _make_channel([first, second])
    channel.handle_oversize = AsyncMock(return_value=3)
    channel.stream_part = AsyncMock(
        side_effect=[PartOversizeError(2, 4096, 2048, "boom"), (911, 500, 1.0), (912, 500, 1.0), (913, 500, 1.0)]
    )
    capture = MagicMock()
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=None),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as m_clr,
        patch(f"{CKPT_MODULE}._inter_part_breathing_delay", new_callable=AsyncMock),
    ):
        outcome = await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=capture,
            link_provider=AsyncMock(),
            reporter=MagicMock(),
            max_replan_attempts=3,
        )
    channel.handle_oversize.assert_awaited_once()
    assert channel.handle_oversize.await_args.kwargs["replan_count"] == 1
    capture.discard_part_sink.assert_called_once()
    m_clr.assert_not_awaited()
    assert outcome.message_ids == [911, 912, 913]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc",
    [
        UploadPausedError("paused"),
        PikPakPublishThrottledError("throttled", retry_after=30.0),
        PikPakPublishRiskControlError("risk"),
        PikPakPublishRetryableError("retryable"),
    ],
)
async def test_preserve_exceptions_keep_delivered_volumes(exc: Exception) -> None:
    """非惩罚性保全: 暂停/冷却/风控/可重试异常一律保留已发分卷, 严禁物理回滚。"""
    plans = [_make_plan(1, 2), _make_plan(2, 2)]
    channel = _make_channel([plans])
    channel.stream_part = AsyncMock(side_effect=[(111, 500, 1.0), exc])
    capture = MagicMock()
    stack, m_rollback = _repo_patches()
    with stack, pytest.raises(type(exc)):
        await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=capture,
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    m_rollback.assert_not_awaited()
    capture.mark_rolled_back.assert_not_called()
    capture.fail_pending_parts.assert_called_once()


@pytest.mark.asyncio
async def test_cancelled_and_generic_exceptions_physically_rollback() -> None:
    """严格回滚谓词: 显式取消与未知异常 → 物理删除已发孤儿消息 + 标记回滚 + 清检查点。"""
    for stream_exc in (UploadCancelledError("cancelled"), RuntimeError("boom")):
        plans = [_make_plan(1, 2), _make_plan(2, 2)]
        channel = _make_channel([plans])
        channel.stream_part = AsyncMock(side_effect=[(111, 500, 1.0), stream_exc])
        capture = MagicMock()
        client = MagicMock()
        stack, m_rollback = _repo_patches()
        with stack, pytest.raises(type(stream_exc)):
            await execute_split_loop(
                channel=channel,
                item=_make_item(),
                context=_make_context(),
                threshold=100,
                client=client,
                capture_session=capture,
                link_provider=AsyncMock(),
                reporter=MagicMock(),
            )
        m_rollback.assert_awaited_once_with(client, -100123, [111])
        capture.mark_rolled_back.assert_called_once()


@pytest.mark.asyncio
async def test_aclose_always_runs_and_swallows_errors() -> None:
    """aclose 兜底: 成功路径必调用; aclose 自身异常不影响 outcome 交付。"""
    plans = [_make_plan(1, 1)]
    channel = _make_channel([plans])
    channel.stream_part = AsyncMock(return_value=(311, 500, 1.0))
    channel.aclose = AsyncMock(side_effect=RuntimeError("close failed"))
    stack, _ = _repo_patches()
    with stack:
        outcome = await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel.aclose.assert_awaited_once()
    assert outcome.message_ids == [311]


@pytest.mark.asyncio
async def test_get_saved_checkpoints_validates_strategy_shape_and_threshold() -> None:
    """检查点读取: strategy/total_parts/threshold 一致才采信; 空任务/畸形参数 → 空表。"""
    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "vsse", "total_parts": 3, "threshold": 100, "delivered": {"1": 11, "2": 22}}
            }
        }
    }
    with patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row):
        assert await get_saved_checkpoints("t1", "file-1", "vsse", 3, 100) == {1: 11, 2: 22}
        assert await get_saved_checkpoints("t1", "file-1", "fmp4", 3, 100) == {}  # strategy 不一致
        assert await get_saved_checkpoints("t1", "file-1", "vsse", 2, 100) == {}  # total_parts 不一致
        assert await get_saved_checkpoints("t1", "file-1", "vsse", 3, 200) == {}  # threshold 不一致
    assert await get_saved_checkpoints("", "file-1", "vsse", 3, 100) == {}  # 空 task_id


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_read", [1, 2])
async def test_checkpoint_read_failure_preserves_delivery_until_retry(failure_read: int) -> None:
    from app.core.scheduler import RetryableTaskError

    channel = _make_channel([[_make_plan(1, 2), _make_plan(2, 2)]])
    channel.stream_part = AsyncMock()
    reads = [RuntimeError("metadata unavailable")] if failure_read == 1 else [None, RuntimeError("read unavailable")]
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, side_effect=reads),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock) as record,
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as clear,
        patch(f"{CKPT_MODULE}.delete_published_messages", new_callable=AsyncMock) as delete,
        pytest.raises(RetryableTaskError),
    ):
        await execute_split_loop(
            channel=channel,
            item=_make_item(),
            context=_make_context(),
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel.stream_part.assert_not_awaited()
    record.assert_not_awaited()
    clear.assert_not_awaited()
    delete.assert_not_awaited()


@pytest.mark.asyncio
async def test_split_loop_resume_tracks_saved_ids_on_early_cancel() -> None:
    """恢复执行在首次分卷检查前即被取消时，仍必须回滚删除所有已保存分卷消息."""
    plans = [
        MagicMock(part_index=1, total_parts=2, part_name="p1.mp4"),
        MagicMock(part_index=2, total_parts=2, part_name="p2.mp4"),
    ]
    channel = MagicMock(
        channel_name="vsse",
        channel_label="VSSE",
        plan_volumes=MagicMock(return_value=plans),
        get_cached_volume_bytes=MagicMock(return_value=500),
        aclose=AsyncMock(),
    )
    del channel.get_plan_signature
    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "vsse", "total_parts": 2, "threshold": 100, "delivered": {"1": 101, "2": 102}}
            }
        }
    }
    ctx = PublishContext(task_id="t_r_cancel", target_chat_id=-1001, is_cancelled=lambda: True)
    client = MagicMock()
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock),
        patch(
            "app.core.pipeline.engines.pikpak.split_loop.delete_published_messages",
            new_callable=AsyncMock,
            return_value=True,
        ) as m_del,
        pytest.raises(UploadCancelledError),
    ):
        await execute_split_loop(
            channel=channel,
            item=PublishItem(item_id="file-1", name="m.mp4", size_bytes=1000, source_type="pikpak"),
            context=ctx,
            threshold=100,
            client=client,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    m_del.assert_awaited_once_with(client, -1001, [101, 102])


@pytest.mark.asyncio
async def test_split_loop_compensates_delivery_when_checkpoint_persist_fails() -> None:
    """stream_part 成功后若检查点持久化失败，先补偿删除当前分卷并转 RetryableTaskError."""
    from app.core.scheduler import RetryableTaskError

    plans = [
        MagicMock(part_index=1, total_parts=2, part_name="p1.mp4"),
        MagicMock(part_index=2, total_parts=2, part_name="p2.mp4"),
    ]
    channel = MagicMock(
        channel_name="vsse",
        channel_label="VSSE",
        plan_volumes=MagicMock(return_value=plans),
        get_cached_volume_bytes=MagicMock(return_value=500),
        prepare_part=AsyncMock(),
        stream_part=AsyncMock(side_effect=[(101, 500, 1.0), (202, 500, 1.0)]),
        aclose=AsyncMock(),
    )
    del channel.get_plan_signature
    client = MagicMock()
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=None),
        patch.object(
            TaskQueueRepository,
            "record_part_checkpoint_async",
            new_callable=AsyncMock,
            side_effect=[None, RuntimeError("db locked"), RuntimeError("db locked"), None],
        ),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as m_clr,
        patch("app.core.pipeline.engines.pikpak.split_loop._inter_part_breathing_delay", new_callable=AsyncMock),
        patch(
            "app.core.pipeline.engines.pikpak.split_loop.delete_published_messages",
            new_callable=AsyncMock,
            return_value=True,
        ) as m_del,
        pytest.raises(RetryableTaskError),
    ):
        await execute_split_loop(
            channel=channel,
            item=PublishItem(item_id="file-1", name="m.mp4", size_bytes=1000, source_type="pikpak"),
            context=PublishContext(task_id="t_cp_fail", target_chat_id=-1001),
            threshold=100,
            client=client,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    # 仅补偿删除未记账的 Part 2 (202)，Part 1 (101) 得以保全
    m_del.assert_awaited_once_with(client, -1001, [202])
    m_clr.assert_not_awaited()


@pytest.mark.asyncio
async def test_split_loop_preserves_checkpoint_when_dispose_delete_fails() -> None:
    from app.core.pipeline.engines.pikpak.split_loop import _dispose_failed_delivery

    store = AsyncMock()
    store.clear_part_checkpoint = AsyncMock()
    channel = MagicMock()
    channel.channel_name = "fmp4"
    channel.channel_label = "fMP4"
    ctx = PublishContext(task_id="t_sp_rb", target_chat_id=-1004)
    item = PublishItem(item_id="fid_1", name="m.mp4", size_bytes=100, source_type="pikpak")
    capture = MagicMock()

    client = AsyncMock()
    with patch(
        "app.core.pipeline.engines.pikpak.split_loop.delete_published_messages",
        new_callable=AsyncMock,
        return_value=False,
    ) as m_del:
        await _dispose_failed_delivery(
            channel=channel,
            item=item,
            context=ctx,
            client=client,
            capture_session=capture,
            delivered_message_ids=[11],
            last_split_exc=RuntimeError("boom"),
            task_store=store,
        )
    m_del.assert_awaited_once_with(client, ctx.target_chat_id, [11])
    capture.mark_rolled_back.assert_not_called()
    store.clear_part_checkpoint.assert_not_awaited()


@pytest.mark.asyncio
async def test_split_loop_resume_uses_saved_total_parts_and_cleans_mismatch():
    """恢复执行时沿用保存的分卷数 forced_parts; 若仍不匹配则清理旧消息与检查点."""
    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "fmp4", "total_parts": 3, "threshold": 100, "delivered": {"1": 111}}
            }
        }
    }
    plans_3 = [MagicMock(part_index=i, total_parts=3, part_name=f"p{i}.mp4") for i in (1, 2, 3)]
    channel = MagicMock()
    channel.channel_name = "fmp4"
    channel.channel_label = "fMP4"
    channel.plan_volumes = MagicMock(return_value=plans_3)
    channel.get_cached_volume_bytes = MagicMock(return_value=100)
    channel.prepare_part = AsyncMock()
    channel.stream_part = AsyncMock(side_effect=[(222, 100, 1.0), (333, 100, 1.0)])
    channel.aclose = AsyncMock()

    ctx = PublishContext(task_id="t_res", target_chat_id=-100123)
    item = PublishItem(item_id="file-1", name="v.mp4", size_bytes=300, source_type="pikpak")
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock),
        patch("app.core.pipeline.engines.pikpak.split_loop._inter_part_breathing_delay", new_callable=AsyncMock),
        patch("app.core.pipeline.engines.pikpak.split_loop.delete_published_messages", new_callable=AsyncMock) as m_del,
    ):
        out = await execute_split_loop(
            channel=channel,
            item=item,
            context=ctx,
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel.plan_volumes.assert_called_once_with(3)
    m_del.assert_not_awaited()
    assert out.message_ids == [111, 222, 333]

    events: list[str] = []

    async def _trace_clear(*args, **kwargs):
        events.append("clear")

    async def _trace_delete(*args, **kwargs):
        events.append("delete")
        return True

    async def _trace_stream(*args, job=None, **kwargs):
        part = job if job is not None else args[0]
        events.append(f"stream:{part.part_index}")
        return (444, 150, 1.0) if part.part_index == 1 else (555, 150, 1.0)

    plans_2 = [MagicMock(part_index=i, total_parts=2, part_name=f"p{i}.mp4") for i in (1, 2)]
    channel.plan_volumes = MagicMock(return_value=plans_2)
    channel.stream_part = AsyncMock(side_effect=_trace_stream)
    client2 = MagicMock()
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "record_part_checkpoint_async", new_callable=AsyncMock),
        patch.object(
            TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock, side_effect=_trace_clear
        ) as m_clr,
        patch("app.core.pipeline.engines.pikpak.split_loop._inter_part_breathing_delay", new_callable=AsyncMock),
        patch(
            "app.core.pipeline.engines.pikpak.split_loop.delete_published_messages",
            new_callable=AsyncMock,
            side_effect=_trace_delete,
        ) as m_del,
    ):
        out2 = await execute_split_loop(
            channel=channel,
            item=item,
            context=ctx,
            threshold=100,
            client=client2,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    m_del.assert_awaited_once_with(client2, ctx.target_chat_id, [111], propagate_flood_wait=True)
    m_clr.assert_awaited_once()
    assert events.index("delete") < events.index("stream:1")
    assert events.index("clear") < events.index("stream:1")
    assert out2.message_ids == [444, 555]


@pytest.mark.parametrize(
    ("error_type", "is_flood_wait"),
    [(FloodPremiumWaitError, False), (FloodWaitError, True)],
)
async def test_resume_plan_cleanup_preserves_checkpoint_on_telegram_throttle(error_type, is_flood_wait):
    from app.core.pipeline.engines.pikpak.split_loop import _reconcile_resume_plan_count
    from app.core.scheduler import RetryableTaskError

    context = _make_context()
    item = _make_item()
    store = AsyncMock()
    rejection = error_type(request=None, capture=23)
    client = MagicMock(delete_messages=AsyncMock(side_effect=rejection))

    with pytest.raises(RetryableTaskError) as raised:
        await _reconcile_resume_plan_count(
            replan_count=0,
            saved_total_parts=2,
            saved_delivered_ids=[111],
            has_manual_receipts=False,
            plans=[MagicMock()],
            channel=MagicMock(channel_label="fMP4"),
            client=client,
            context=context,
            item=item,
            task_store=store,
        )

    assert raised.value.__cause__ is rejection
    assert raised.value.retry_after == 23.0
    assert raised.value.is_flood_wait is is_flood_wait
    store.begin_part_rollback.assert_awaited_once_with(context.task_id, item.item_id)
    client.delete_messages.assert_awaited_once_with(context.target_chat_id, [111])
    store.clear_part_checkpoint.assert_not_awaited()


@pytest.mark.asyncio
async def test_split_loop_keeps_checkpoint_when_delete_fails_and_closes_on_peek_cancel():
    """删消息失败不清理检查点; peek 期间取消仍调用 channel.aclose()."""
    import asyncio

    from app.core.scheduler import RetryableTaskError

    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "fmp4", "total_parts": 3, "threshold": 100, "delivered": {"1": 111}}
            }
        }
    }
    plans_2 = [MagicMock(part_index=i, total_parts=2, part_name=f"p{i}.mp4") for i in (1, 2)]
    channel = MagicMock()
    channel.channel_name = "fmp4"
    channel.channel_label = "fMP4"
    channel.plan_volumes = MagicMock(return_value=plans_2)
    channel.get_cached_volume_bytes = MagicMock(return_value=100)
    channel.stream_part = AsyncMock()
    channel.aclose = AsyncMock()

    client = MagicMock()
    client.delete_messages = AsyncMock(side_effect=RuntimeError("tg forbid delete"))
    ctx = PublishContext(task_id="t_keep_cp", target_chat_id=-1001)
    item = PublishItem(item_id="file-1", name="v.mp4", size_bytes=300, source_type="pikpak")

    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as m_clr,
        pytest.raises(RetryableTaskError),
    ):
        await execute_split_loop(
            channel=channel,
            item=item,
            context=ctx,
            threshold=100,
            client=client,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    m_clr.assert_not_awaited()
    channel.stream_part.assert_not_awaited()
    channel.aclose.assert_awaited_once()

    channel2 = MagicMock()
    channel2.channel_name = "fmp4"
    channel2.aclose = AsyncMock()
    with (
        patch.object(
            TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, side_effect=asyncio.CancelledError()
        ),
        pytest.raises(asyncio.CancelledError),
    ):
        await execute_split_loop(
            channel=channel2,
            item=item,
            context=ctx,
            threshold=100,
            client=MagicMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel2.aclose.assert_awaited_once()


@pytest.mark.asyncio
async def test_split_loop_delete_messages_flood_wait_preserves_retry_after():
    """分卷变更清理旧消息遇 FloodWaitError 时必须透传 retry_after 与因果链, 不得被吞."""
    from telethon.errors import FloodWaitError

    from app.core.scheduler import RetryableTaskError

    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-1": {"strategy": "fmp4", "total_parts": 3, "threshold": 100, "delivered": {"1": 111}}
            }
        }
    }
    plans_2 = [MagicMock(part_index=i, total_parts=2, part_name=f"p{i}.mp4") for i in (1, 2)]
    channel = MagicMock()
    channel.channel_name = "fmp4"
    channel.channel_label = "fMP4"
    channel.plan_volumes = MagicMock(return_value=plans_2)
    channel.get_cached_volume_bytes = MagicMock(return_value=100)
    channel.prepare_part = AsyncMock()
    channel.stream_part = AsyncMock()
    channel.aclose = AsyncMock()

    fw = FloodWaitError(request=None)
    fw.seconds = 42
    mock_client = MagicMock()
    mock_client.delete_messages = AsyncMock(side_effect=fw)

    ctx = PublishContext(task_id="t_res_fw", target_chat_id=-100123)
    item = PublishItem(item_id="file-1", name="v.mp4", size_bytes=300, source_type="pikpak")
    with (
        patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row),
        patch.object(TaskQueueRepository, "clear_part_checkpoint_async", new_callable=AsyncMock) as m_clr,
        pytest.raises(RetryableTaskError) as exc_info,
    ):
        await execute_split_loop(
            channel=channel,
            item=item,
            context=ctx,
            threshold=100,
            client=mock_client,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    assert exc_info.value.retry_after == 42.0
    assert exc_info.value.__cause__ is fw
    m_clr.assert_not_awaited()


@pytest.mark.asyncio
async def test_send_volume_file_forbidden_releases_receipt_and_reraises() -> None:
    """分卷发送遇 ForbiddenError 时必须释放 -1 哨兵 (receipt(0)) 并原样上抛."""
    from unittest.mock import call

    from telethon.errors import ForbiddenError

    from app.core.pipeline.engines.part_delivery import part_receipt_scope, send_volume_file

    receipt = AsyncMock()
    client = MagicMock()
    client.send_file = AsyncMock(side_effect=ForbiddenError(request=None, message="CHAT_WRITE_FORBIDDEN"))

    with part_receipt_scope(receipt), pytest.raises(ForbiddenError):
        await send_volume_file(client, -100123, b"part-bytes")

    assert receipt.await_args_list == [call(-1), call(0)]


@pytest.mark.asyncio
async def test_split_loop_zero_only_delivered_checkpoint_treated_as_undelivered() -> None:
    """delivered 仅含 msg_id=0 (补偿回滚残留) 时，按未投递处理，不触发 incompatible-plan 或 UnconfirmedPartError."""
    from app.core.pipeline.engines.pikpak.split_loop import _peek_checkpoint_resume_info

    row = {
        "params": {
            "pikpak_part_checkpoints": {
                "file-0": {
                    "strategy": "fmp4",
                    "total_parts": 2,
                    "threshold": 100,
                    "plan_signature": "old-sig",
                    "delivered": {"1": 0},
                }
            }
        }
    }
    with patch.object(TaskQueueRepository, "get_by_id_async", new_callable=AsyncMock, return_value=row):
        checkpoint = await _peek_checkpoint_resume_info("t_zero_cp", "file-0", "vsse", 200)
        assert (checkpoint.total_parts, checkpoint.message_ids, checkpoint.plan_signature) == (None, [], None)
        assert not checkpoint.has_manual_receipts

        res = await get_saved_checkpoints(
            "t_zero_cp",
            "file-0",
            "vsse",
            2,
            200,
            plan_signature="new-sig",
            client=MagicMock(),
            chat_id=-100123,
        )
        assert res == {}


@pytest.mark.parametrize(
    ("failure", "keep_hint"), [(UploadCancelledError(), False), (RuntimeError(), False), (UploadPausedError(), True)]
)
async def test_fmp4_hint_cleanup_before_replacement_delivery(failure, keep_hint):
    item = _make_item()
    ctx = _make_context()
    TaskQueueRepository.create(ctx.task_id, "pikpak_publish", {})
    TaskQueueRepository.record_part_checkpoint(ctx.task_id, "other", "vsse", 2, 100, 1, 101)
    TaskQueueRepository.save_fmp4_replan(ctx.task_id, item.item_id, 3, 100)
    channel = _make_channel([[_make_plan(i, 3) for i in (1, 2, 3)]])
    channel.channel_name = "fmp4"
    channel.stream_part = AsyncMock(side_effect=failure)
    with pytest.raises(type(failure)):
        await execute_split_loop(
            channel=channel,
            item=item,
            context=ctx,
            threshold=100,
            client=AsyncMock(),
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    channel.plan_volumes.assert_called_once_with(3)
    checkpoints = TaskQueueRepository.get_by_id(ctx.task_id)["params"]["pikpak_part_checkpoints"]
    assert (item.item_id in checkpoints) == keep_hint
    assert checkpoints["other"]["delivered"] == {"1": 101}


@pytest.mark.parametrize("confirmed_id", [None, 333])
async def test_reconcile_then_resume_preserves_other_receipts(confirmed_id, fast_breathing):
    context = _make_context(breathing=fast_breathing)
    item = _make_item()
    params = {"target_channel": "-100123", "remote_files": [{"file_id": item.item_id}]}
    TaskQueueRepository.create(context.task_id, "pikpak_publish", params, status="failed")
    for index, msg_id in enumerate([111, 222, -1], start=1):
        await TaskQueueRepository.record_part_checkpoint_async(
            context.task_id, item.item_id, "vsse", 3, 100, index, msg_id, plan_signature="same-plan"
        )

    preview = await TaskLifecycleService.get_unconfirmed_parts(context.task_id)
    await TaskLifecycleService.reconcile_part(
        context.task_id,
        ReconcilePartRequest(
            file_id=item.item_id, part_index=3, expected_updated_at=preview.updated_at, msg_id=confirmed_id
        ),
    )
    expected = {"1": 111, "2": 222}
    if confirmed_id:
        expected["3"] = confirmed_id
    task = await TaskQueueRepository.get_by_id_async(context.task_id)
    checkpoint = task["params"]["pikpak_part_checkpoints"][item.item_id]
    assert checkpoint["delivered"] == expected
    assert checkpoint["plan_signature"] == "same-plan"
    assert checkpoint.get("manual_delivered", {}) == ({"3": confirmed_id} if confirmed_id else {})
    assert (await TaskLifecycleService.resume_task(context.task_id))["status"] == "queued"

    channel = _make_channel([[_make_plan(index, 3) for index in (1, 2, 3)]])
    channel.get_plan_signature.return_value = "same-plan"
    channel.stream_part = AsyncMock(return_value=(333, 500, 1.0))
    outcome = await execute_split_loop(
        channel=channel,
        item=item,
        context=context,
        threshold=100,
        client=MagicMock(),
        capture_session=MagicMock(),
        link_provider=AsyncMock(),
        reporter=MagicMock(),
    )
    sent = [call.kwargs["job"].part_index for call in channel.stream_part.await_args_list]
    assert sent == ([3] if confirmed_id is None else [])
    assert outcome.message_ids == [111, 222, 333]
    persisted = await TaskQueueRepository.get_by_id_async(context.task_id)
    assert persisted["params"]["pikpak_part_checkpoints"][item.item_id]["delivered"] == {"1": 111, "2": 222, "3": 333}


@pytest.mark.parametrize("failure", ["changed_plan", "oversize", "fatal_send", "cancel"])
async def test_manual_receipt_preserves_checkpoint_when_automatic_rollback_would_run(failure):
    context = _make_context()
    item = _make_item()
    params = {"target_channel": "-100123", "remote_files": [{"file_id": item.item_id}]}
    TaskQueueRepository.create(context.task_id, "pikpak_publish", params, status="failed")
    for index, msg_id in enumerate([111, -1], start=1):
        await TaskQueueRepository.record_part_checkpoint_async(
            context.task_id, item.item_id, "vsse", 3, 100, index, msg_id, plan_signature="same-plan"
        )
    preview = await TaskLifecycleService.get_unconfirmed_parts(context.task_id)
    await TaskLifecycleService.reconcile_part(
        context.task_id,
        ReconcilePartRequest(file_id=item.item_id, part_index=2, expected_updated_at=preview.updated_at, msg_id=222),
    )
    assert (await TaskLifecycleService.resume_task(context.task_id))["status"] == "queued"
    before = (await TaskQueueRepository.get_by_id_async(context.task_id))["params"]["pikpak_part_checkpoints"]
    channel = _make_channel([[_make_plan(index, 3) for index in (1, 2, 3)]])
    channel.get_plan_signature.return_value = "changed" if failure == "changed_plan" else "same-plan"
    send_error = {
        "changed_plan": None,
        "oversize": PartOversizeError(3, 501, 500),
        "fatal_send": RuntimeError("send failed"),
        "cancel": UploadCancelledError(),
    }[failure]
    channel.stream_part = AsyncMock(side_effect=send_error)
    expected_error = type(send_error) if failure in ("fatal_send", "cancel") else UnconfirmedPartError
    client = MagicMock()
    client.delete_messages = AsyncMock()
    with pytest.raises(expected_error):
        await execute_split_loop(
            channel=channel,
            item=item,
            context=context,
            threshold=100,
            client=client,
            capture_session=MagicMock(),
            link_provider=AsyncMock(),
            reporter=MagicMock(),
        )
    assert [call.kwargs["job"].part_index for call in channel.stream_part.await_args_list] == (
        [] if failure == "changed_plan" else [3]
    )
    client.delete_messages.assert_not_called()
    channel.handle_oversize.assert_not_called()
    persisted = await TaskQueueRepository.get_by_id_async(context.task_id)
    assert persisted["params"]["pikpak_part_checkpoints"] == before
