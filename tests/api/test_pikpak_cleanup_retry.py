import asyncio
from unittest.mock import AsyncMock, call

import pytest
from fastapi import HTTPException

from app.core.pikpak.taxonomy import PikPakArchiveMoveError, PikPakNotFoundError, PikPakTransientError
from app.db.task_repository import TaskQueueRepository
from app.services import pikpak_service, publish_runner
from app.services.pikpak_cleanup_service import retry_pending_cleanup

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
@pytest.mark.parametrize("write_fails", [False, True])
def test_unconfirmed_group_verifies_original_receipt_before_another_move(monkeypatch, structured, write_fails):
    ids = ["a", "b"]
    create_task(ids, dir_tree={"source": "Season", "unrelated": "Other/Sub"} if structured else {})
    pending = PikPakArchiveMoveError("pending", unconfirmed=True, folder_id="destination", task_id="mv-1")
    move = AsyncMock(side_effect=pending)
    flat = AsyncMock(side_effect=pending)
    monkeypatch.setattr(pikpak_service, "resolve_archive_folder", AsyncMock(return_value="destination"))
    monkeypatch.setattr(pikpak_service, "archive_files_to_folder", move)
    monkeypatch.setattr(pikpak_service, "archive_files", flat)
    verify = AsyncMock(side_effect=[None, pending, None])
    monkeypatch.setattr(pikpak_service, "reconcile_archive_move", verify)

    result_pending = {"attempted": 2, "resolved": 0, "pending_cleanup_ids": ids}
    if write_fails:
        with monkeypatch.context() as failed_write:
            failed_write.setattr(TaskQueueRepository, "overwrite_params_list", lambda *args, **kwargs: False)
            assert retry() == result_pending
            assert retry() == result_pending
        assert "pending_archive_moves" not in TaskQueueRepository.get_by_id("cleanup-test")["params"]
        assert move.await_count + flat.await_count == 1
        verify.assert_not_awaited()

        # The next strategy persists the original receipt, then verifies it.
        verify.side_effect = [pending, pending, None, pending, None]
    assert retry() == result_pending
    assert TaskQueueRepository.get_by_id("cleanup-test")["params"]["pending_archive_moves"] == [
        {"file_id": fid, "folder_id": "destination", "task_id": "mv-1"} for fid in ids
    ]
    assert retry() == {"attempted": 2, "resolved": 1, "pending_cleanup_ids": ["b"]}
    assert retry() == {"attempted": 1, "resolved": 1, "pending_cleanup_ids": []}
    assert retry() == {"attempted": 0, "resolved": 0, "pending_cleanup_ids": []}
    assert verify.await_args_list == [
        call(fid, folder_id="destination", source_parent_id="source", task_id="mv-1")
        for fid in (("a", "b") if write_fails else ()) + ("a", "b", "b")
    ]
    if structured:
        move.assert_awaited_once_with(ids, folder_id="destination", source_parent_id="source")
        flat.assert_not_awaited()
    else:
        flat.assert_awaited_once_with(ids, source_parent_id="source")
        move.assert_not_awaited()
    detail = client.get(URL, headers=auth_headers()).json()
    assert detail["status"] == "completed"
    assert "pending_archive_moves" not in detail["params"]
    assert detail["pending_cleanup_ids"] == []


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
    assert client.post(URL + "/retry-cleanup", headers=auth_headers()).status_code == 404
    create_task(["a"], task_type=task_type, status=status, auto_cleanup_mode=mode)
    assert client.post(URL + "/retry-cleanup", headers=auth_headers()).status_code == 409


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
