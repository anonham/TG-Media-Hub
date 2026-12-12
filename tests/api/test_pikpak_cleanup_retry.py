import asyncio
import errno
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest
from fastapi import HTTPException

from app.core.pikpak.taxonomy import (
    PikPakArchiveMoveError,
    PikPakCliStartCancelled,
    PikPakCliTimeoutError,
    PikPakNotFoundError,
    PikPakQuotaError,
    PikPakTransientError,
)
from app.db.task_repository import TaskQueueRepository
from app.services import pikpak_service, publish_runner
from app.services.pikpak_cleanup_service import retry_pending_cleanup
from app.services.pikpak_service import _run_cli as run_pikpak_cli
from app.services.task_lifecycle_service import TaskLifecycleService

from .test_tasks_api import auth_headers, client

URL = "/api/tasks/cleanup-test"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("Cleanup retry invoked the live CLI or publish runner")

    monkeypatch.setattr(pikpak_service, "_run_cli", forbidden)
    monkeypatch.setattr(publish_runner, "run_publish_pikpak_task", forbidden)


def create_task(ids, *, task_type="pikpak_publish", status="completed", **params):
    TaskQueueRepository.create(
        "cleanup-test",
        task_type,
        {
            "remote_files": [{"file_id": fid, "name": fid + ".mp4", "parent_id": "source"} for fid in ids],
            "pending_cleanup_ids": ids,
            **params,
        },
        status=status,
    )


def retry():
    response = client.post(URL + "/retry-cleanup", headers=auth_headers())
    assert response.status_code == 200, response.text
    return response.json()


def test_delete_retries_then_settles_only_ledger_leaves(monkeypatch):
    create_task(
        ["a", "b", "folder", "missing"],
        auto_cleanup_mode="delete",
        remote_files=[
            {"file_id": "a", "parent_id": "source"},
            {"file_id": "b", "parent_id": "source"},
            {"file_id": "unpublished"},
            {"file_id": "folder", "is_dir": True},
        ],
        force_republish=True,
    )
    # The recovered, already deleted file is settled individually after a batch 404.
    delete = AsyncMock(
        side_effect=[PikPakTransientError("offline"), PikPakNotFoundError(), PikPakNotFoundError(), None]
    )
    monkeypatch.setattr(pikpak_service, "delete_files", delete)
    before = client.get(URL, headers=auth_headers()).json()
    assert retry() == {"attempted": 2, "resolved": 0, "pending_cleanup_ids": before["pending_cleanup_ids"]}
    assert retry() == {"attempted": 2, "resolved": 2, "pending_cleanup_ids": ["folder", "missing"]}
    assert retry() == {"attempted": 0, "resolved": 0, "pending_cleanup_ids": ["folder", "missing"]}
    assert delete.await_args_list == [
        call(["a", "b"], parent_id="source"),
        call(["a", "b"], parent_id="source"),
        call(["a"], parent_id="source"),
        call(["b"], parent_id="source"),
    ]
    after = client.get(URL, headers=auth_headers()).json()
    assert after["pending_cleanup_ids"] == ["folder", "missing"]
    assert after["status"] == before["status"] == "completed"
    assert after["retry_count"] == before["retry_count"]
    assert after["progress"] == before["progress"]


@pytest.mark.parametrize("structured", [True, False])
@pytest.mark.parametrize("receipt_write_fails", [False, True])
def test_interrupted_archive_verifies_saved_destination_before_another_move(
    monkeypatch, structured, receipt_write_fails
):
    ids = ["a", "b"]
    create_task(ids, dir_tree={"source": "Season"})
    destination = "structured" if structured else "flat"
    resolve = AsyncMock(side_effect=["root" if structured else "", destination])
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", resolve)
    write_rows = TaskQueueRepository.overwrite_params_list

    def fail_receipt_write(task_id, key, rows, **kwargs):
        if rows and rows[0]["task_id"] is not None:
            return False
        return write_rows(task_id, key, rows, **kwargs)

    if receipt_write_fails:
        monkeypatch.setattr(TaskQueueRepository, "overwrite_params_list", fail_receipt_write)

    def saved_moves():
        return TaskQueueRepository.get_by_id("cleanup-test")["params"].get("pending_archive_moves")

    async def submit(args, **kwargs):
        assert args == ["mv", *ids, destination, "-F", "json"]
        assert saved_moves() == [{"file_id": fid, "folder_id": destination, "task_id": None} for fid in ids]
        return '{"task_id":"mv-1"}'

    move = AsyncMock(side_effect=submit)
    monkeypatch.setattr(pikpak_service, "_run_cli", move)
    saved_id = None if receipt_write_fails else "mv-1"

    async def interrupt(*args, **kwargs):
        assert saved_moves() == [{"file_id": fid, "folder_id": destination, "task_id": saved_id} for fid in ids]
        # The status/parent-check CLI can be cancelled while waiting for its own slot.
        raise PikPakCliStartCancelled

    with monkeypatch.context() as interrupted:
        interrupted.setattr(pikpak_service, "_verify_submitted_move", interrupt)
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(retry_pending_cleanup("cleanup-test"))

    # The next request builds a fresh strategy and can only recover the saved destination.
    pending = PikPakArchiveMoveError("pending", unconfirmed=True)
    verify = AsyncMock(side_effect=[1, pending, 1])
    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)
    assert retry() == {"attempted": 2, "resolved": 1, "pending_cleanup_ids": ["b"]}
    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert retry() == {"attempted": 0, "resolved": 0, "pending_cleanup_ids": []}
    assert [entry.args for entry in verify.await_args_list] == [([fid], destination) for fid in ("a", "b", "b")]
    assert [entry.kwargs["task_id"] for entry in verify.await_args_list] == [saved_id] * 3
    move.assert_awaited_once()
    assert resolve.await_count == 2
    detail = client.get(URL, headers=auth_headers()).json()
    assert detail["status"] == "completed"
    assert "pending_archive_moves" not in detail["params"]
    assert detail["pending_cleanup_ids"] == []


@pytest.mark.parametrize("structured", [True, False])
def test_archive_intent_write_failure_prevents_move_and_fallback(monkeypatch, structured):
    create_task(["a"], dir_tree={"source": "Season"})
    resolve = AsyncMock(side_effect=["root" if structured else "", "destination"])
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", resolve)
    monkeypatch.setattr(TaskQueueRepository, "overwrite_params_list", lambda *args, **kwargs: False)
    assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
    assert resolve.await_count == 2


@pytest.mark.parametrize("failure", ["slot timeout", "launch", "not a directory", "bad executable", "auth", "quota"])
def test_archive_can_retry_after_proven_non_submission(monkeypatch, failure):
    create_task(["a"], dir_tree={"source": "Season"})
    monkeypatch.setattr(pikpak_service, "_run_cli", run_pikpak_cli)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(side_effect=["root", "target"] * 2))
    sem = Mock(acquire=AsyncMock(side_effect=[TimeoutError(), True] if failure == "slot timeout" else [True, True]))
    monkeypatch.setattr(pikpak_service, "_get_spawn_semaphore", lambda: sem)
    probe = AsyncMock(return_value="auth")
    monkeypatch.setattr(pikpak_service, "_credential_recovery_barrier", probe)
    verify = AsyncMock(return_value=1)
    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)

    accepted = SimpleNamespace(returncode=0, communicate=AsyncMock(return_value=(b'{"task_id":"mv-1"}', b"")))
    outcomes = []
    if failure == "launch":
        outcomes.append(FileNotFoundError("CLI missing"))
    elif failure == "not a directory":
        outcomes.append(NotADirectoryError("CLI path component is not a directory"))
    elif failure == "bad executable":
        outcomes.append(OSError(errno.ENOEXEC, "CLI is not executable"))
    elif failure in ("auth", "quota"):
        code = b"UNAUTHORIZED" if failure == "auth" else b"CONNECTED_APPS_QUOTA_EXCEEDED"
        outcomes.append(SimpleNamespace(returncode=1, communicate=AsyncMock(return_value=(b"", b"Code: " + code))))
    spawn = AsyncMock(side_effect=[*outcomes, accepted])
    monkeypatch.setattr(pikpak_service.asyncio, "create_subprocess_exec", spawn)

    assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
    assert not TaskQueueRepository.get_by_id("cleanup-test")["params"].get("pending_archive_moves")
    assert spawn.await_count == len(outcomes)
    assert probe.await_count == (1 if failure == "auth" else 0)
    verify.assert_not_awaited()

    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert spawn.await_count == len(outcomes) + 1
    assert spawn.await_args.args[1:] == ("mv", "a", "target", "-F", "json")
    verify.assert_awaited_once()
    assert verify.await_args.args == (["a"], "target")
    assert verify.await_args.kwargs["task_id"] == "mv-1"


@pytest.mark.parametrize(
    "error",
    [PikPakCliTimeoutError("CLI timed out"), PikPakTransientError("transport lost"), OSError(errno.EIO, "I/O error")],
)
def test_archive_ambiguous_submission_preserves_original_target_and_skips_fallback(monkeypatch, error):
    create_task(["a"], dir_tree={"source": "Season"})
    resolve = AsyncMock(side_effect=["root", "structured"])
    move = AsyncMock(side_effect=error)
    verify = AsyncMock(return_value=1)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", resolve)
    monkeypatch.setattr(pikpak_service, "_run_cli", move)
    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)

    assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
    verify.assert_not_awaited()
    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert verify.await_args.args == (["a"], "structured")
    assert verify.await_args.kwargs["task_id"] is None
    assert resolve.await_count == 2
    move.assert_awaited_once()


@pytest.mark.parametrize("save_rejection", [True, False])
def test_rejected_move_retries_receipt_removal_before_another_move(monkeypatch, save_rejection):
    create_task(["a"], dir_tree={"source": "Season"})
    resolve = AsyncMock(side_effect=["root", "target"] * 2)
    move = AsyncMock(side_effect=[PikPakQuotaError("quota"), '{"task_id":"mv-1"}'])
    verify = AsyncMock(return_value=1)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", resolve)
    monkeypatch.setattr(pikpak_service, "_run_cli", move)
    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)
    write = TaskQueueRepository.overwrite_params_list

    def fail_rejection_writes(task_id, key, rows, **kwargs):
        if not rows or (rows[0].get("rejected") and not save_rejection):
            return False
        return write(task_id, key, rows, **kwargs)

    with monkeypatch.context() as failed_writes:
        failed_writes.setattr(TaskQueueRepository, "overwrite_params_list", fail_rejection_writes)
        assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
        saved = TaskQueueRepository.get_by_id("cleanup-test")["params"]["pending_archive_moves"]
        assert bool(saved[0].get("rejected")) is save_rejection
        assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
        move.assert_awaited_once()
        verify.assert_not_awaited()

    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert move.await_count == 2
    verify.assert_awaited_once()
    assert verify.await_args.kwargs["task_id"] == "mv-1"


async def test_cancel_while_waiting_for_cli_slot_clears_intent_and_allows_retry(monkeypatch):
    create_task(["a"], dir_tree={"source": "Season"})
    monkeypatch.setattr(pikpak_service, "_run_cli", run_pikpak_cli)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(side_effect=["root", "target"] * 2))
    waiting = asyncio.Event()

    async def wait_for_slot():
        waiting.set()
        await asyncio.Future()

    sem = Mock(acquire=AsyncMock(side_effect=wait_for_slot))
    monkeypatch.setattr(pikpak_service, "_get_spawn_semaphore", lambda: sem)
    accepted = SimpleNamespace(returncode=0, communicate=AsyncMock(return_value=(b'{"task_id":"mv-1"}', b"")))
    spawn = AsyncMock(return_value=accepted)
    monkeypatch.setattr(pikpak_service.asyncio, "create_subprocess_exec", spawn)
    verify = AsyncMock(return_value=1)
    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)

    first = asyncio.create_task(retry_pending_cleanup("cleanup-test"))
    try:
        await asyncio.wait_for(waiting.wait(), timeout=5)
        assert TaskQueueRepository.get_by_id("cleanup-test")["params"]["pending_archive_moves"]
    finally:
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
    spawn.assert_not_awaited()
    sem.release.assert_not_called()
    params = TaskQueueRepository.get_by_id("cleanup-test")["params"]
    assert not params.get("pending_archive_moves")
    assert params["pending_cleanup_ids"] == ["a"]

    sem.acquire.side_effect = None
    sem.acquire.return_value = True
    assert (await retry_pending_cleanup("cleanup-test")).resolved == 1
    spawn.assert_awaited_once()
    verify.assert_awaited_once()
    assert verify.await_args.kwargs["task_id"] == "mv-1"


async def test_cancel_during_intent_write_clears_record_after_write_finishes(monkeypatch):
    create_task(["a"], dir_tree={"source": "Season"})
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(side_effect=["root", "target"]))
    writing, finish = Event(), Event()
    write = TaskQueueRepository.overwrite_params_list

    def block_intent_write(task_id, key, rows, **kwargs):
        if rows:
            writing.set()
            assert finish.wait(timeout=5)
        return write(task_id, key, rows, **kwargs)

    monkeypatch.setattr(TaskQueueRepository, "overwrite_params_list", block_intent_write)
    cleanup = asyncio.create_task(retry_pending_cleanup("cleanup-test"))
    try:
        assert await asyncio.to_thread(writing.wait, 5)
        cleanup.cancel()
        # Give cancellation a turn while the DB write is still in progress.
        await asyncio.sleep(0)
        assert not cleanup.done()
    finally:
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await cleanup
    params = TaskQueueRepository.get_by_id("cleanup-test")["params"]
    assert not params.get("pending_archive_moves")
    assert params["pending_cleanup_ids"] == ["a"]


async def test_active_cleanup_blocks_single_delete_and_is_skipped_by_bulk_delete(monkeypatch):
    create_task(["a"], dir_tree={"source": "Season"})
    TaskQueueRepository.create("other", "pikpak_publish", {}, status="completed")
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(side_effect=["root", "target"]))
    move = AsyncMock(return_value='{"task_id":"mv-1"}')
    monkeypatch.setattr(pikpak_service, "_run_cli", move)
    verifying, finish = asyncio.Event(), asyncio.Event()

    async def verify(*args, **kwargs):
        verifying.set()
        await finish.wait()
        return 1

    monkeypatch.setattr(pikpak_service, "_verify_submitted_move", verify)
    cleanup = asyncio.create_task(retry_pending_cleanup("cleanup-test"))
    try:
        await asyncio.wait_for(verifying.wait(), timeout=5)
        with pytest.raises(HTTPException) as conflict:
            await TaskLifecycleService.delete_task("cleanup-test")
        assert conflict.value.status_code == 409
        assert conflict.value.detail == "任务正在清理或删除，请稍后重试"
        await TaskLifecycleService.clear_finished_tasks()
        assert TaskQueueRepository.get_by_id("other") is None
        assert TaskQueueRepository.get_by_id("cleanup-test")["params"]["pending_archive_moves"][0]["task_id"] == "mv-1"
    finally:
        finish.set()
        assert (await cleanup).resolved == 1
    assert (await TaskLifecycleService.delete_task("cleanup-test"))["status"] == "deleted"


@pytest.mark.parametrize("bulk", [False, True])
async def test_delete_claim_blocks_cleanup_until_commit(monkeypatch, bulk):
    from app.db import task_repository

    create_task(["a"])
    deleting, finish = Event(), Event()
    original = task_repository._cascade_task_cleanup

    def cascade(cursor, task_ids):
        deleting.set()
        assert finish.wait(timeout=5)
        original(cursor, task_ids)

    monkeypatch.setattr(task_repository, "_cascade_task_cleanup", cascade)
    delete = (
        TaskLifecycleService.clear_finished_tasks if bulk else lambda: TaskLifecycleService.delete_task("cleanup-test")
    )
    removal = asyncio.create_task(delete())
    try:
        assert await asyncio.to_thread(deleting.wait, 5)
        with pytest.raises(HTTPException) as conflict:
            await retry_pending_cleanup("cleanup-test")
        assert conflict.value.status_code == 409
    finally:
        finish.set()
        await removal
    assert TaskQueueRepository.get_by_id("cleanup-test") is None


def test_bounded_batches_make_progress_past_persistent_failures(monkeypatch):
    ids = [f"f{i:02}" for i in range(11)]
    create_task(ids, auto_cleanup_mode="delete")
    delete = AsyncMock(side_effect=[PikPakTransientError("retry"), None, None])
    monkeypatch.setattr(pikpak_service, "delete_files", delete)
    assert retry() == {"attempted": 10, "resolved": 0, "pending_cleanup_ids": ids}
    assert retry() == {"attempted": 10, "resolved": 10, "pending_cleanup_ids": ["f09"]}
    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert delete.await_args_list[0] == call(ids[:10], parent_id="source")
    assert "cleanup_retry_after_id" not in TaskQueueRepository.get_by_id("cleanup-test")["params"]


def test_verification_read_failure_preserves_accepted_move(monkeypatch):
    create_task(["a"], dir_tree={"source": "Season"})
    cli = AsyncMock(return_value='{"task_id":"mv-1"}')
    monkeypatch.setattr(pikpak_service, "_run_cli", cli)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(return_value="destination"))
    monkeypatch.setattr(
        pikpak_service, "get_task_status", AsyncMock(side_effect=[PikPakTransientError(), {"status": "DONE"}])
    )
    monkeypatch.setattr(pikpak_service, "get_file_raw", AsyncMock(side_effect=PikPakTransientError()))

    assert retry() == {"attempted": 1, "resolved": 0, "pending_cleanup_ids": ["a"]}
    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    cli.assert_awaited_once()
    assert cli.await_args.args[0] == ["mv", "a", "destination", "-F", "json"]


@pytest.mark.parametrize(
    ("task_type", "status", "mode"),
    [
        ("publish_folder", "completed", "archive"),
        ("pikpak_publish", "running", "archive"),
        ("pikpak_publish", "completed", "none"),
    ],
)
def test_cleanup_rejects_ineligible_tasks(task_type, status, mode):
    missing = client.post(URL + "/retry-cleanup", headers=auth_headers())
    assert missing.status_code == 404
    assert missing.json() == {"detail": "任务不存在"}
    create_task(["a"], task_type=task_type, status=status, auto_cleanup_mode=mode)
    ineligible = client.post(URL + "/retry-cleanup", headers=auth_headers())
    assert ineligible.status_code == 409
    assert ineligible.json() == {"detail": "仅可重试已完成的 PikPak 归档或删除任务的清理"}


async def test_overlapping_requests_cannot_submit_two_deletes(monkeypatch):
    create_task(["a"], auto_cleanup_mode="delete")
    started, release = asyncio.Event(), asyncio.Event()

    async def delete(*args, **kwargs):
        started.set()
        await release.wait()

    monkeypatch.setattr(pikpak_service, "delete_files", delete)
    first = asyncio.create_task(retry_pending_cleanup("cleanup-test"))
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        with pytest.raises(HTTPException) as conflict:
            await retry_pending_cleanup("cleanup-test")
        assert conflict.value.status_code == 409
    finally:
        release.set()
        assert (await first).resolved == 1
