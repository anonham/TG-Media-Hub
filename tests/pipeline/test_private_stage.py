"""Two independent Telegram channels with deliberately overlapping message numbers."""

import asyncio
import copy
from threading import Event
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import HTTPException
from telethon import errors
from telethon.tl import functions, types

from app.api.accounts import delete_account
from app.config import settings
from app.core import private_stage
from app.core.client_manager import client_manager
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.scheduler import RetryableTaskError, UploadCancelledError
from app.db import volume_receipts
from app.db import volume_staging as ledger
from app.db.account_repository import AccountRepository, SystemSettingsRepository
from app.db.task_repository import TaskDeletionBusyError
from app.db.task_repository import TaskQueueRepository as Repo
from app.models.task import StageAction, StageGapRequest, TaskResponse
from app.services import private_stage_service as service
from app.services.task_lifecycle_service import TaskLifecycleService
from app.volume_plan import card_binding
from pipeline import test_volume_recovery as recovery
from pipeline.test_volume_recovery import Telegram, nodes, params, pipe, repair

queue_case = recovery.case
PEER = -1000000000456


def stage_send(state, req):
    assert isinstance(req, functions.messages.SendMediaRequest)
    assert isinstance(req.media, types.InputMediaDocument)
    state.posts.append(req)
    if state.fault == "absent":
        raise TimeoutError
    if state.fault == "flood":
        raise errors.FloodWaitError(req, capture=12)
    msg = types.Message(
        id=100,
        peer_id=types.PeerChannel(456),
        out=True,
        message=req.message,
        media=types.MessageMediaDocument(
            document=types.Document(req.media.id.id, 74, b"renewed", None, "video/mp4", 500, 2, [])
        ),
    )
    state.messages[100] = msg
    if state.fault == "hidden":
        raise TimeoutError
    if state.fault == "cancel":
        raise asyncio.CancelledError
    return Obj(updates=[types.UpdateMessageID(100, req.random_id)])


def read_private(state, req):
    assert req.channel.channel_id == 456
    mid = req.id[0].id
    state.reads.append(mid)
    if mid in state.messages and len(state.reads) > 2:
        state.messages[mid].document.file_reference = getattr(state, "fresh_ref", b"post-expiry")
    if state.fault == "timeout":
        raise TimeoutError
    return Obj(messages=[state.messages.get(mid, types.MessageEmpty(mid, types.PeerChannel(456)))])


def private_history(state, *, limit, search=None):
    if search:
        assert search == state.posts[0].message
        if state.fault == "search_failed":
            raise TimeoutError
        return [m for m in state.messages.values() if m.message == search][:limit]
    return [] if state.fault in ("hidden", "older", "search_failed") else list(state.messages.values())[:limit]


@pytest.fixture
def pair(queue_case, monkeypatch):
    case = queue_case
    case.ctx.account_id = AccountRepository.create("stage", "", "stage.session", 1, "dummy")["id"]
    client = case.client
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", True)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_SENDER", "41")
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_CHANNEL", str(PEER))
    channel = types.Channel(456, "private", types.ChatPhotoEmpty(), None, broadcast=True, creator=True, access_hash=9)
    state = Obj(messages={}, posts=[], deletes=[], channel=channel, fault="", reads=[], expire=0, attempted=[])
    case.private = state

    async def entity(peer):
        assert peer == PEER
        return channel

    client.get_entity = AsyncMock(side_effect=entity)
    target_read = client.get_messages

    async def read(peer, **kwargs):
        if peer.channel_id == 456:
            return private_history(state, **kwargs)
        return await target_read(peer, **kwargs)

    client.get_messages = read
    send = Telegram.__call__

    async def rpc(self, req):
        if isinstance(req, functions.channels.GetMessagesRequest):
            return read_private(state, req)
        if isinstance(req, functions.channels.DeleteMessagesRequest):
            assert req.channel.channel_id == 456
            state.deletes.append(req.id)
            if state.fault == "delete":
                raise TimeoutError
            state.messages.pop(req.id[0])
            if state.fault == "lost-delete":
                raise TimeoutError
            return None
        if req.peer.channel_id == 456:
            return stage_send(state, req)
        if isinstance(req, functions.messages.UploadMediaRequest):
            result = await send(self, req)
            if isinstance(req.media, types.InputMediaUploadedDocument):
                doc = result.document
                return types.MessageMediaDocument(
                    document=types.Document(doc.id, doc.access_hash, doc.file_reference, None, "video/mp4", 500, 2, [])
                )
            return result
        if isinstance(req.media, types.InputMediaDocument) and "1/2" in req.message:
            state.attempted.append(req.media.id.file_reference)
        if isinstance(req.media, types.InputMediaDocument) and "1/2" in req.message and state.fault == "target":
            self.action = TimeoutError()
        if isinstance(req.media, types.InputMediaDocument) and "1/2" in req.message and state.expire:
            state.expire -= 1
            raise errors.FileReferenceExpiredError(req)
        return await send(self, req)

    monkeypatch.setattr(Telegram, "__call__", rpc)
    monkeypatch.setattr(
        service.client_manager, "get_account", lambda _: Obj(account_id=7, is_flood_locked=lambda: False)
    )
    monkeypatch.setattr(service.client_manager, "get_client_for_task", AsyncMock(return_value=client))
    case.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    case.fail["part003-02"] = TimeoutError()
    return case


async def resume(case):
    case.fail.clear()
    case.reads.clear()
    await repair()
    return await case.run()


@pytest.mark.parametrize(
    "mode", ["off", "empty", "wrong", "target", "protected", "immediate", "public", "linked", "rights", "transit"]
)
async def test_admission(pair, monkeypatch, mode):
    s = pair.private
    if mode == "off":
        monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", False)
    elif mode == "empty":
        monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_CHANNEL", "")
    elif mode == "wrong":
        monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_SENDER", "42")
    elif mode == "target":
        monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_CHANNEL", "-1000000000123")
    elif mode == "protected":
        s.channel.noforwards = True
    elif mode == "immediate":
        del pair.fail["part003-02"]
    elif mode == "public":
        s.channel.username = "public"
    elif mode == "linked":
        s.channel.has_link = True
    elif mode == "rights":
        s.channel.creator = False
    elif mode == "transit":
        SystemSettingsRepository.set("transit_chat_id", str(PEER))
    result = await pair.run()
    assert not s.posts
    if mode == "immediate":
        assert len(result.message_ids) == len(pair.client.uploads) == 6
        pair.client.get_entity.assert_not_awaited()
        assert not ledger.records()


@pytest.mark.parametrize("channel_id", [456, 789, None])
async def test_invite_checked_without_join_only_for_new_posts(pair, monkeypatch, channel_id):
    SystemSettingsRepository.set("transit_chat_id", "https://t.me/+PrivateExample")
    rpc = Telegram.__call__
    checks = []

    async def check(self, req):
        if isinstance(req, functions.messages.CheckChatInviteRequest):
            checks.append(req.hash)
            return Obj(chat=types.Channel(channel_id, "channel", types.ChatPhotoEmpty(), None) if channel_id else None)
        return await rpc(self, req)

    monkeypatch.setattr(Telegram, "__call__", check)
    await pair.run()
    assert checks == ["PrivateExample"]
    assert bool(pair.private.posts) == (channel_id == 789)


@pytest.mark.parametrize("destination", ["", str(PEER), "same", "other", "unresolved", "user"])
async def test_new_stage_checks_configured_transit_identity(pair, monkeypatch, destination):
    transit = {"same": "@same", "other": "@other", "unresolved": "@missing", "user": "@user"}.get(
        destination, destination
    )
    SystemSettingsRepository.set("transit_chat_id", transit)

    async def entity(peer):
        if peer == PEER:
            return pair.private.channel
        if peer == "@same":
            return pair.private.channel
        if peer == "@other":
            return types.Channel(789, "other", types.ChatPhotoEmpty(), None, broadcast=True, access_hash=10)
        if peer == "@user":
            return types.User(id=789)
        raise ValueError("unresolved")

    monkeypatch.setattr(pair.client, "get_entity", entity)
    await pair.run()
    assert bool(pair.private.posts) == (destination in ("", "other"))


@pytest.mark.parametrize("enabled", [True, False])
async def test_existing_stage_ignores_new_transit_invite(pair, monkeypatch, enabled):
    await pair.run()
    SystemSettingsRepository.set("transit_chat_id", "https://t.me/+ChangedInvite")
    SystemSettingsRepository.set("enable_transit_acceleration", str(enabled).lower())
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", False)
    assert len((await resume(pair)).message_ids) == 6
    await service.review_stage(StageAction(record_id=ledger.records()[0]["seal"], cleanup=True))
    assert pair.private.deletes == [[100]] and not ledger.records()


async def test_source_refresh_and_independent_reclaim(pair, monkeypatch):
    result = await pair.run()
    s = pair.private
    assert result.waiting_volumes == ["3.1"] and len(result.message_ids) == 4
    assert pair.client.messages[100].peer_id != s.messages[100].peer_id
    assert len(s.posts) == 1 and not nodes()["3.1"].get("message")
    op = nodes()["3.1"]["stage"]
    assert ledger.read(op)["phase"] == "held"
    view = (await service.inspect_stages("task"))[0]
    for public in (
        view.model_dump_json(),
        TaskResponse.model_validate(Repo.get_by_id("task")).model_dump_json(),
        str(SystemSettingsRepository.get_all_grouped()),
    ):
        assert str(PEER) not in public and op["caption"] not in public and "renewed" not in public
    action = StageAction(record_id=view.record_id, cleanup=True)
    with pytest.raises(HTTPException):
        await service.review_stage(action)
    with pytest.raises(TaskDeletionBusyError):
        Repo.delete("task")
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", False)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGE_CHANNEL", "-1000000000999")
    s.expire = 1
    result = await resume(pair)
    assert len(result.message_ids) == 6 and pair.reads == ["part003-02"]
    sent = next(r for r in pair.client.requests if "1/2" in r.message and isinstance(r.media, types.InputMediaDocument))
    assert s.attempted == [b"renewed", b"post-expiry"]
    assert sent.media.id.file_reference == b"post-expiry" and s.reads == [100] * 3
    assert ledger.read(op)["refreshed"] == 1 and ledger.pending(ledger.read(op))
    assert (await pair.run()).message_ids == result.message_ids
    assert len(s.posts) == 1
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
    Repo.update_status("task", "completed")
    assert not Repo.clear_finished()
    assert params()["pending_cleanup_ids"] == ["f"]
    saved = params()
    s.fault = "delete"
    with pytest.raises(HTTPException):
        await service.review_stage(action)
    assert ledger.pending(ledger.read(op))
    s.fault = "lost-delete"
    with pytest.raises(HTTPException):
        await service.review_stage(action)
    await service.review_stage(action)
    assert not ledger.records() and s.deletes == [[100], [100]] and pair.client.messages[100]
    assert params() == saved and pair.reads == ["part003-02"]
    assert Repo.delete("task")


@pytest.mark.parametrize(
    "fault", ["permission", "document", "peer", "manual", "protected", "timeout", "expired", "deleted"]
)
async def test_changed_source_never_reuploads_on_ambiguous_read(pair, fault):
    await pair.run()
    s = pair.private
    msg = s.messages[100]
    if fault == "permission":
        s.channel.creator = False
    elif fault == "document":
        msg.document.id += 1
    elif fault == "peer":
        msg.peer_id = types.PeerChannel(123)
    elif fault == "manual":
        msg.message = "changed"
    elif fault == "protected":
        msg.noforwards = True
    elif fault == "timeout":
        s.fault = "timeout"
    elif fault == "expired":
        s.expire = 2
    else:
        s.messages.clear()
        s.expire = 1
    await resume(pair)
    if fault == "deleted":
        assert nodes()["3.1"].get("gap") and pair.reads == ["part003-02"]
        assert len((await resume(pair)).message_ids) == 6
        assert pair.reads == ["part003-01"]
        # The independently validated sibling had to wait for this new gap.
        assert [s["stage"]["volume"] for s in ledger.records()] == ["3.2"]
        assert not s.deletes
        return
    assert not nodes()["3.1"].get("message") and nodes()["3.2"].get("message")
    assert pair.reads == ["part003-02"] and not s.deletes
    if fault == "expired":
        row = (await service.inspect_stages())[0]
        await service.review_stage(StageAction(record_id=row.record_id))
        assert (await service.inspect_stages("task"))[0].target_problem == "expired"
        await pair.run()
        assert (await service.inspect_stages("task"))[0].target_problem == ""
    else:
        assert ledger.records()[0]["problem"]


@pytest.mark.parametrize("fault", ["hidden", "cancel", "prepared", "flood"])
async def test_interrupted_send_never_duplicates(pair, monkeypatch, fault):
    s = pair.private
    s.fault = fault
    if fault == "prepared":
        with monkeypatch.context() as patch:
            patch.setattr(private_stage.Source, "connect", AsyncMock(side_effect=UploadCancelledError()))
            with pytest.raises(UploadCancelledError):
                await pair.run()
        assert ledger.records()[0]["phase"] == "prepared" and not s.posts
    elif fault == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await pair.run()
    elif fault == "flood":
        with pytest.raises(RetryableTaskError):
            await pair.run()
    else:
        await pair.run()
        assert ledger.records()[0]["phase"] == "sending"
        await pair.run()
    s.fault = ""
    await pair.run()
    assert len(s.posts) == 1 and not s.deletes
    if fault != "flood":
        assert ledger.records()[0]["phase"] == "held"


async def test_second_task_pins_the_same_verified_source(pair):
    await pair.run()
    plan = copy.deepcopy(params()["volume_plans"]["f"])
    plan["token"] = "000000000099"
    plan["revision"] = 0
    # Keep a clean copy of the layout and the waiting media, without target receipts.
    for v in plan["volumes"]:
        for key in ("message", "card", "request"):
            v.pop(key, None)
    v = next(v for v in plan["volumes"] if v["key"] == "3.1")
    op = await private_stage.intent("other", plan, v, PEER)
    assert op == v["stage"]
    Repo.create("other", "pikpak_publish", {}, status="running")
    Repo.save_volume_plan("other", "f", plan, 0)
    await resume(pair)
    assert not ledger.pending(ledger.read(op))
    action = StageAction(record_id=ledger.read(op)["seal"], cleanup=True)
    with pytest.raises(HTTPException):
        await service.review_stage(action)
    assert not pair.private.deletes


async def test_target_unknown_reconciles_before_replay_and_retirement(pair):
    await pair.run()
    pair.private.fault = "target"
    assert (await resume(pair)).pending_volumes == ["3.1"]
    old = nodes()["3.1"]["pending"]
    reads = pair.private.reads.copy()
    pair.private.fault = ""
    assert (await pair.run()).pending_volumes == ["3.1"]
    assert pair.private.reads == reads and not ledger.pending(ledger.records()[0])
    Repo.update_status("task", "failed")
    assert Repo.reconcile_unconfirmed_part("task", "f", 3, Repo.get_by_id("task")["updated_at"], None, "3.1")
    assert len((await pair.run()).message_ids) == 6
    assert nodes()["3.1"]["message"]["random_id"] == old["random_id"]
    assert ledger.pending(ledger.records()[0]) and len(pair.private.posts) == 1


@pytest.mark.parametrize("fault", ["account", "manual", "unmapped", "conflict"])
async def test_manual_cleanup_checks_origin_again(pair, fault):
    s = pair.private
    if fault == "unmapped":
        s.fault = "hidden"
    await pair.run()
    view = (await service.inspect_stages())[0]
    if fault == "unmapped":
        with pytest.raises(HTTPException):
            await service.review_stage(StageAction(record_id=view.record_id, message_id=101))
        await service.review_stage(StageAction(record_id=view.record_id, message_id=100))
    await resume(pair)
    if fault == "account":
        pair.client.account = 42
    elif fault == "manual":
        s.messages[100].edit_date = 1
    elif fault == "conflict":
        await pair.client.observe(types.UpdateMessageID(101, s.posts[0].random_id))
    action = StageAction(record_id=view.record_id, cleanup=True)
    with pytest.raises(HTTPException):
        await service.review_stage(action)
    assert not s.deletes and ledger.records()
    if fault == "unmapped":
        s.messages.clear()
        await service.review_stage(action)
        assert not ledger.records()


async def test_stage_binding_and_marker_cannot_be_swapped(pair):
    await pair.run()
    plan = params()["volume_plans"]["f"]
    v = next(v for v in plan["volumes"] if v["key"] == "3.1")
    v["stage"]["peer"] = plan["identity"]["peer"]
    with pytest.raises(ValueError, match="暂存"):
        Repo.save_volume_plan("task", "f", plan, plan["revision"])
    v["stage"]["peer"] = PEER
    v["stage"]["caption"] = "changed"
    with pytest.raises(ValueError, match="暂存"):
        Repo.save_volume_plan("task", "f", plan, plan["revision"])


async def test_stage_refresh_edit_refusal_appends_same_document(pair):
    await pair.run()
    plan = params()["volume_plans"]["f"]
    leaf = next(v for v in plan["volumes"] if v["key"] == "3.1")
    card = copy.deepcopy(nodes()["3"]["card"])
    msg = copy.copy(pair.client.messages[card["id"]])
    msg.id = card["id"] = 320
    card["binding"] = card_binding(plan, leaf, card)
    leaf["card"] = card
    pair.client.messages[320] = msg
    Repo.save_volume_plan("task", "f", plan, plan["revision"])
    pair.client.action = errors.MessageEditTimeExpiredError(None)
    assert len((await resume(pair)).message_ids) == 6
    edit, append = [
        r for r in pair.client.requests if "1/2" in r.message and isinstance(r.media, types.InputMediaDocument)
    ]
    assert edit.id == 320 and edit.media.id == append.media.id and append.media.id.file_reference == b"renewed"
    assert pair.reads == ["part003-02"] and pair.client.messages[320].photo


@pytest.mark.parametrize("expired", [False, True])
async def test_operator_release_and_late_mapping(pair, expired):
    pair.private.fault = "absent"
    await pair.run()
    row = ledger.records()[0]
    op = row["stage"]
    assert row["phase"] == "sending" and row["problem"] == "unknown"
    req = StageAction(record_id=row["seal"], confirm_absent=True)
    with pytest.raises(HTTPException):
        await service.review_stage(req)
    Repo.update_status("task", "failed")
    await service.review_stage(req)
    assert ledger.read(op)["phase"] == "released"
    pair.private.fault = ""
    pair.private.expire = int(expired)
    result = await resume(pair)
    assert pair.reads == ["part003-02"]
    if expired:
        assert "3.1" in result.missing_volumes and not nodes()["3.1"].get("pending")
        assert len((await resume(pair)).message_ids) == 6
        assert pair.reads == ["part003-01"]
    else:
        assert len(result.message_ids) == 6
    assert len([r for r in pair.private.posts if r.random_id == op["random_id"]]) == 1
    assert not pair.private.deletes and not any(r["stage"] == op for r in ledger.records())
    await pair.client.observe(types.UpdateMessageID(112, op["random_id"]))
    assert any(r["stage"] == op for r in ledger.records())


@pytest.mark.parametrize("fault", ["protected", "late", "changed", "permission", "older", "search_failed"])
async def test_operator_cannot_release_ambiguous_match(pair, fault):
    pair.private.fault = "hidden"
    await pair.run()
    row = ledger.records()[0]
    pair.private.fault = ""
    Repo.update_status("task", "failed")
    if fault in ("older", "search_failed"):
        pair.private.fault = fault
    elif fault == "protected":
        pair.private.messages[100].noforwards = True
    elif fault == "late":
        await pair.client.observe(types.UpdateMessageID(100, row["stage"]["random_id"]))
        pair.private.messages.clear()
    elif fault == "permission":
        pair.private.channel.creator = False
        pair.private.messages.clear()
    else:
        pair.private.messages[100].message = "manual"
    with pytest.raises(HTTPException):
        await service.review_stage(StageAction(record_id=row["seal"], confirm_absent=True))
    assert ledger.records()[0]["phase"] == "sending" and not pair.private.deletes


@pytest.mark.parametrize("timed_out", [False, True])
@pytest.mark.parametrize("write_failed", [False, True])
async def test_cancel_during_sending_commit(pair, monkeypatch, timed_out, write_failed):
    start, go = Event(), Event()
    original = ledger.update

    def blocked(op, **kwargs):
        if kwargs.get("phase") == "sending":
            start.set()
            assert go.wait(5)
            if write_failed:
                raise RuntimeError("commit failed")
        return original(op, **kwargs)

    monkeypatch.setattr(ledger, "update", blocked)
    deadline = asyncio.timeout(None)

    async def run():
        async with deadline:
            await pair.run()

    task = asyncio.create_task(run())
    assert await asyncio.to_thread(start.wait, 5)
    if timed_out:
        deadline.reschedule(asyncio.get_running_loop().time())
    else:
        task.cancel()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    go.set()
    with pytest.raises(TimeoutError if timed_out else asyncio.CancelledError):
        await task
    assert not pair.private.posts and ledger.records()[0]["phase"] == "prepared"
    monkeypatch.setattr(ledger, "update", original)
    await pair.run()
    assert len(pair.private.posts) == 1


async def test_retired_source_keeps_target_error_until_replacement(pair):
    await pair.run()
    pair.private.expire = 2
    await resume(pair)
    pair.private.messages.clear()
    pair.private.expire = 1
    await pair.run()
    assert nodes()["3.1"]["stage_retired"]
    assert (await service.inspect_stages("task"))[0].target_problem == "expired"
    assert len((await resume(pair)).message_ids) == 6
    assert not ledger.records()


async def test_stale_review_cannot_reopen_deleted_source(pair, monkeypatch):
    await pair.run()
    op = nodes()["3.1"]["stage"]
    source = private_stage.Source(pair.client, op)

    async def stale(mid):
        ledger.update(op, expected="held", phase="gone", problem="deleted", source=mid)
        return pair.private.messages[mid]

    monkeypatch.setattr(source, "exact", stale)
    assert await source.run() is None
    assert ledger.read(op)["phase"] == "gone"


@pytest.mark.parametrize("premium", [True, False])
async def test_telegram_cooldown_and_stats_isolation(pair, monkeypatch, premium):
    await pair.run()
    row = ledger.records()[0]
    monkeypatch.setattr(service, "_premium_until", {})
    monkeypatch.setattr(service.task_scheduler, "is_pikpak_in_cooldown", lambda: True)
    global_lock = Mock()
    mark = Mock()
    monkeypatch.setattr(service.task_scheduler, "set_pikpak_cooldown", global_lock)
    monkeypatch.setattr(service.client_manager, "mark_flood_wait", mark)
    exc = errors.FloodPremiumWaitError if premium else errors.FloodWaitError
    pair.client.get_entity.side_effect = exc(None, capture=9)
    monkeypatch.setattr(ledger, "update", Mock(side_effect=RuntimeError("metrics")))
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(StageAction(record_id=row["seal"]))
    assert caught.value.headers == {"Retry-After": "9"}
    global_lock.assert_not_called()
    if premium:
        mark.assert_not_called()
        assert service._premium_until[41] > 0
    else:
        mark.assert_called_once_with(7, 9)


async def test_concurrent_premium_wait_keeps_later_expiry(pair, monkeypatch):
    await pair.run()
    monkeypatch.setattr(service, "_premium_until", {})
    monkeypatch.setattr(service, "time", Obj(monotonic=lambda: 100))

    def concurrent_wait(peer):
        service._premium_until[41] = 160
        raise errors.FloodPremiumWaitError(None, capture=9)

    pair.client.get_entity.side_effect = concurrent_wait
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(StageAction(record_id=ledger.records()[0]["seal"]))
    assert service._premium_until[41] == 160
    assert caught.value.headers == {"Retry-After": "60"}


@pytest.mark.parametrize("phase", ["prepared", "rejected"])
async def test_no_source_is_not_a_successful_review(pair, monkeypatch, phase):
    if phase == "prepared":
        pair.private.channel.creator = False
        await pair.run()
    else:
        pair.private.fault = "flood"
        with pytest.raises(RetryableTaskError):
            await pair.run()
    row = ledger.records()[0]
    assert row["phase"] == phase
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(StageAction(record_id=row["seal"]))
    assert caught.value.status_code == 409 and "没有可核对" in caught.value.detail
    service.client_manager.get_client_for_task.assert_not_awaited()


async def test_confirmed_absence_allows_cleanup(pair):
    await pair.run()
    await resume(pair)
    pair.private.messages.clear()
    req = StageAction(record_id=ledger.records()[0]["seal"])
    assert "不存在" in (await service.review_stage(req))["message"]
    await pair.client.observe(types.UpdateMessageID(100, pair.private.posts[0].random_id))
    with pytest.raises(HTTPException):
        await service.review_stage(req)
    await service.review_stage(req.model_copy(update={"cleanup": True}))
    assert not ledger.records() and not pair.private.deletes


@pytest.mark.parametrize("mapped", [True, False])
async def test_late_mapping_blocks_retirement_of_absent_source(pair, mapped):
    if not mapped:
        pair.private.fault = "hidden"
    await pair.run()
    row = ledger.records()[0]
    op = row["stage"]
    req = StageAction(record_id=row["seal"])
    if not mapped:
        await service.review_stage(req.model_copy(update={"message_id": 100}))
    await resume(pair)
    pair.private.messages.clear()
    await service.review_stage(req)
    assert ledger.read(op)["phase"] == "gone"
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(req.model_copy(update={"cleanup": True}))
    assert caught.value.status_code == 409 and "人工核对" in caught.value.detail
    state = ledger.read(op)
    assert state["mid"] == (-1 if mapped else 101) and state["source"] == 100
    assert not pair.private.deletes
    assert (await service.inspect_stages())[0].problem == "mapping_conflict"


@pytest.mark.parametrize("deleted", [True, False])
async def test_mapping_during_retirement_preserves_latest_evidence(pair, monkeypatch, deleted):
    await pair.run()
    await resume(pair)
    row = ledger.records()[0]
    op = row["stage"]
    if not deleted:
        pair.private.messages.clear()
    retire = ledger.retire

    def late_mapping(stage):
        volume_receipts.record_update(stage["sender"], stage["random_id"], 101)
        retire(stage)

    monkeypatch.setattr(ledger, "retire", late_mapping)
    req = StageAction(record_id=row["seal"], cleanup=True)
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(req)
    assert caught.value.status_code == 409 and "人工核对" in caught.value.detail
    assert ledger.read(op)["mid"] == -1 and ledger.pending(ledger.read(op))
    with pytest.raises(HTTPException):
        await service.review_stage(req)
    assert pair.private.deletes == ([[100]] if deleted else [])


async def test_conflict_during_delete_readback_keeps_receipt(pair, monkeypatch):
    await pair.run()
    await resume(pair)
    row = ledger.records()[0]
    op = row["stage"]
    original = private_stage.Source.exact

    async def late_mapping(source, mid):
        msg = await original(source, mid)
        if msg is None:
            await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
        return msg

    monkeypatch.setattr(private_stage.Source, "exact", late_mapping)
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(StageAction(record_id=row["seal"], cleanup=True))
    assert caught.value.status_code == 409 and "人工核对" in caught.value.detail
    assert ledger.read(op)["mid"] == -1 and pair.private.deletes == [[100]]
    assert (await service.inspect_stages())[0].problem == "mapping_conflict"


@pytest.mark.parametrize("phase", ["prepared", "rejected"])
async def test_unexpected_receipt_pins_unsent_stage(pair, phase):
    if phase == "prepared":
        pair.private.channel.creator = False
        await pair.run()
    else:
        pair.private.fault = "flood"
        with pytest.raises(RetryableTaskError):
            await pair.run()
    row = ledger.records()[0]
    assert row["phase"] == phase
    op = row["stage"]
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    if phase == "prepared":
        with pytest.raises(ledger.StageConflict):
            ledger.update(op, expected="prepared", phase="sending")
    await resume(pair)
    assert nodes()["3.1"]["message"] and nodes()["3.2"]["message"]
    assert ledger.read(op)["mid"] == 101 and ledger.pending(ledger.read(op))
    assert (await service.inspect_stages())[0].problem == "mapping_conflict"


async def test_conflict_survives_final_target_confirmation(pair):
    await pair.run()
    row = ledger.records()[0]
    op = row["stage"]
    pair.private.messages.clear()
    await service.review_stage(StageAction(record_id=row["seal"]))
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    result = await resume(pair)
    assert len(result.message_ids) == 6
    state = ledger.read(op)
    assert state["mid"] == -1 and ledger.pending(state)
    assert (await service.inspect_stages("task"))[0].problem == "mapping_conflict"
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
    Repo.update_status("task", "completed")
    assert not Repo.clear_finished()
    with pytest.raises(TaskDeletionBusyError):
        Repo.delete("task")
    assert ledger.read(op) == state
    assert pair.reads == ["part003-02"] and not pair.private.deletes


async def test_immutable_receipt_fields_and_logging(pair, monkeypatch, caplog):
    await pair.run()
    state = ledger.records()[0]
    for field in ("stage", "deps", "seal", "mid", "target_errors", "refreshed"):
        with pytest.raises(TypeError):
            ledger.update(state["stage"], **{field: 1})
    assert ledger.read(state["stage"]) == state
    monkeypatch.setattr(
        service.client_manager, "get_client_for_task", AsyncMock(side_effect=RuntimeError("private-token"))
    )
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(StageAction(record_id=state["seal"]))
    assert "action=review failed (RuntimeError)" in caplog.text
    assert "private-token" not in caplog.text + str(caught.value.detail)


async def test_cleanup_success_survives_failed_backlog_scan(pair, monkeypatch):
    await pair.run()
    await resume(pair)
    rows = ledger.records()
    req = StageAction(record_id=rows[0]["seal"], cleanup=True)
    failing = Mock(side_effect=RuntimeError("statistics"))
    with monkeypatch.context() as patch:
        patch.setattr(ledger, "records", failing)
        assert (await service.review_stage(req))["message"] == "已回收"
    failing.assert_called_once_with()
    assert not ledger.records() and len(pair.private.deletes) == 1


async def conflict(pair):
    await pair.run()
    await resume(pair)
    row = ledger.records()[0]
    op = row["stage"]
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    status = (await service.inspect_stages())[0]
    assert status.candidate_count == 2 and status.problem == "mapping_conflict"
    return op, StageAction(record_id=row["seal"], conflict_version=status.conflict_version, message_id=100)


@pytest.mark.parametrize("manual", [False, True])
@pytest.mark.parametrize("late", [100, 101])
async def test_absent_unmapped_source_stays_indexed_after_settlement(pair, manual, late):
    pair.private.fault = "hidden"
    await pair.run()
    row = ledger.records()[0]
    op = row["stage"]
    req = StageAction(record_id=row["seal"])
    await service.review_stage(req.model_copy(update={"message_id": 100}))
    if manual:
        await resume(pair)
    pair.private.messages.clear()
    await service.review_stage(req)
    if manual:
        await service.review_stage(req.model_copy(update={"cleanup": True}))
    else:
        await resume(pair)
    assert not ledger.records() and ledger.read(op)["phase"] == "archived"
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
    Repo.update_status("task", "completed")
    assert Repo.delete("task")
    await pair.client.observe(types.UpdateMessageID(late, op["random_id"]))
    assert ledger.read(op)["mid"] == late
    if late == 100:
        assert not ledger.records()
    else:
        assert (await service.inspect_stages())[0].problem == "mapping_conflict"
        with pytest.raises(ledger.StageAccountBusy):
            AccountRepository.delete(op["account"])


@pytest.mark.parametrize("selected", [100, 102])
@pytest.mark.parametrize("late", [True, False])
async def test_unmapped_copy_requires_manual_absence_or_raw_receipt(pair, selected, late):
    op, req = await conflict(pair)
    copy_msg = copy.copy(pair.private.messages[100])
    copy_msg.id = 102
    pair.private.messages[102] = copy_msg
    await service.review_stage(req.model_copy(update={"message_id": selected}))
    clean = StageAction(record_id=req.record_id, cleanup=True)
    if selected == 100:
        await service.review_stage(clean)
    status = (await service.inspect_stages())[0]
    assert status.manual_cleanup_id == 102 and status.pending_cleanup
    assert not ledger.read(op)["mid"]
    verify = clean.model_copy(update={"message_id": 102})
    with pytest.raises(HTTPException):
        await service.review_stage(clean)
    with pytest.raises(HTTPException):
        await service.review_stage(verify.model_copy(update={"message_id": 100}))
    if late:
        await pair.client.observe(types.UpdateMessageID(102, op["random_id"]))
        assert (await service.inspect_stages())[0].manual_cleanup_id is None
    with pytest.raises(HTTPException):
        await service.review_stage(verify)
    assert [102] not in pair.private.deletes
    if late:
        await service.review_stage(clean)
        assert [102] in pair.private.deletes
    else:
        del pair.private.messages[102]
        await service.review_stage(verify)
        assert [102] not in pair.private.deletes
    if selected == 102:
        await service.review_stage(clean)
    assert not ledger.records() and ledger.read(op)["phase"] == "archived"


async def test_conflict_copy_cleanup_is_separate_and_idempotent(pair):
    op, req = await conflict(pair)
    other = copy.copy(pair.private.messages[100])
    other.id = 101
    pair.private.messages[101] = other
    with pytest.raises(HTTPException):
        await service.review_stage(req.model_copy(update={"message_id": None, "confirm_absent": True}))
    await service.review_stage(req)
    assert not pair.private.deletes
    assert (await service.inspect_stages())[0].remaining_copies == 1
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    clean = StageAction(record_id=req.record_id, cleanup=True)
    await service.review_stage(clean)
    assert pair.private.deletes == [[100]]
    assert ledger.read(op)["source"] == 101
    await service.review_stage(clean)
    assert not ledger.records() and pair.private.deletes == [[100], [101]]
    assert ledger.read(op)["decisions"][0]["live"] == [100, 101]
    await pair.client.observe(types.UpdateMessageID(102, op["random_id"]))
    assert (await service.inspect_stages())[0].problem == "mapping_conflict"


@pytest.mark.parametrize("fault", ["protected", "wrong", "search_failed", "account", "late", "stale", "invalid"])
async def test_conflict_refuses_unverified_or_stale_selection(pair, monkeypatch, fault):
    op, req = await conflict(pair)
    if fault == "protected":
        pair.private.messages[100].noforwards = True
    elif fault == "wrong":
        pair.private.messages[100].document.id += 1
    elif fault == "account":
        pair.client.account = 42
    elif fault == "late":
        original = ledger.reconcile

        def race(*args):
            volume_receipts.record_update(op["sender"], op["random_id"], 102)
            original(*args)

        monkeypatch.setattr(ledger, "reconcile", race)
    elif fault == "stale":
        await pair.client.observe(types.UpdateMessageID(102, op["random_id"]))
    elif fault == "invalid":
        req = req.model_copy(update={"cleanup": True})
    else:
        pair.private.fault = fault
    with pytest.raises(HTTPException) as caught:
        await service.review_stage(req)
    assert caught.value.status_code == 409 and not pair.private.deletes
    state = ledger.read(op)
    assert ledger.mapping_conflict(state) and not state.get("decisions")
    if fault in ("late", "stale"):
        assert state["observed"] == [100, 101, 102]


async def test_confirm_all_absent_preserves_conflict_history(pair):
    op, req = await conflict(pair)
    pair.private.messages.clear()
    await service.review_stage(req.model_copy(update={"message_id": None, "confirm_absent": True}))
    assert not pair.private.deletes and not ledger.records()
    assert ledger.read(op)["decisions"][0]["checked"] == [100, 101]
    assert set(pair.private.reads[-2:]) == {100, 101}
    await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    assert not ledger.records()
    await pair.client.observe(types.UpdateMessageID(102, op["random_id"]))
    assert ledger.records()[0]["mid"] == 102


@pytest.mark.parametrize("phase", ["waiting", "settled", "conflict"])
async def test_stage_owner_protected_before_disconnect_and_in_transaction(pair, monkeypatch, phase):
    await pair.run()
    account = pair.ctx.account_id
    acc = Obj(remove_record=AsyncMock(), session_file="stage.session")
    monkeypatch.setitem(client_manager._accounts, account, acc)
    if phase != "waiting":
        await resume(pair)
        assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
        Repo.update_status("task", "completed")
    if phase == "conflict":
        await pair.client.observe(types.UpdateMessageID(101, pair.private.posts[0].random_id))
    with pytest.raises(HTTPException) as caught:
        await delete_account(account, delete_session_file=True)
    assert caught.value.status_code == 409 and "暂存" in caught.value.detail
    acc.remove_record.assert_not_awaited()
    with pytest.raises(ledger.StageAccountBusy):
        AccountRepository.delete(account)
    assert AccountRepository.get_by_id(account)
    AccountRepository.update(account, is_active=0)
    assert not AccountRepository.get_by_id(account)["is_active"]
    if phase == "settled":
        await service.review_stage(StageAction(record_id=ledger.records()[0]["seal"], cleanup=True))
        AccountRepository.delete(account)
        assert AccountRepository.get_by_id(account) is None


@pytest.mark.parametrize("identity", [None, 41, 42])
async def test_conflict_during_disconnect_rechecks_session_identity(pair, monkeypatch, identity):
    from app.core.client_manager import TelegramAccountClient

    op, req = await conflict(pair)
    pair.private.messages.clear()
    await service.review_stage(req.model_copy(update={"message_id": None, "confirm_absent": True}))
    account = pair.ctx.account_id
    acc = TelegramAccountClient(
        account_id=account, account_name="stage", phone="", session_file="stage.session", api_id=1, api_hash="dummy"
    )
    monkeypatch.setitem(client_manager._accounts, account, acc)
    AccountRepository.commit_verified_login(
        account, user_id=op["sender"], username=None, first_name="", dc_id=2, is_premium=False
    )
    acc.user_id = op["sender"]
    acc.auth_state = "AUTHENTICATED"
    mock = Mock(
        is_connected=Mock(side_effect=[True, True, False, True]),
        connect=AsyncMock(),
        session=Obj(dc_id=2),
        is_user_authorized=AsyncMock(return_value=identity is not None),
        get_me=AsyncMock(return_value=Obj(id=identity)),
    )
    mock.disconnect = AsyncMock(side_effect=lambda: volume_receipts.record_update(op["sender"], op["random_id"], 102))
    acc.client = mock
    with pytest.raises(HTTPException) as caught:
        await delete_account(account, delete_session_file=True)
    assert caught.value.status_code == 409
    mock.connect.assert_awaited_once()
    mock.is_user_authorized.assert_awaited_once()
    if identity is not None:
        mock.get_me.assert_awaited_once()
    else:
        mock.get_me.assert_not_awaited()
    if identity == op["sender"]:
        assert acc.is_ready() and acc.auth_state == "AUTHENTICATED"
    else:
        assert not acc.is_ready() and acc.auth_state == "UNAUTHENTICATED"
    assert AccountRepository.get_by_id(account)["user_id"] == op["sender"] and ledger.records()


async def test_unverified_late_conflict_survives_client_replacement(pair, monkeypatch):
    from app.core.client_manager import TelegramAccountClient
    from app.core.volume_updates import observe_message_ids

    op, req = await conflict(pair)
    await service.review_stage(req)
    await service.review_stage(StageAction(record_id=req.record_id, cleanup=True))
    assert ledger.read(op)["phase"] == "archived" and not ledger.records()
    account = pair.ctx.account_id
    sender = op["sender"]
    AccountRepository.commit_verified_login(
        account, user_id=sender, username=None, first_name="", dc_id=2, is_premium=False
    )
    acc = TelegramAccountClient(
        account_id=account,
        account_name="stage",
        phone="",
        session_file="stage.session",
        api_id=1,
        api_hash="dummy",
        user_id=sender,
    )
    monkeypatch.setitem(client_manager._accounts, account, acc)

    def client():
        return Mock(
            is_connected=Mock(return_value=True),
            disconnect=AsyncMock(),
            session=Obj(dc_id=2, auth_key=Obj(key=b"synthetic-session")),
            is_user_authorized=AsyncMock(return_value=True),
            get_me=AsyncMock(return_value=Obj(id=sender)),
        )

    first = client()

    async def timeout_with_update():
        await observe_message_ids(first).receive(types.UpdateMessageID(102, op["random_id"]))
        raise RuntimeError("transient rpc timeout")

    first.get_me.side_effect = timeout_with_update
    acc.client = first
    await acc.connect()
    assert acc.client is None
    with pytest.raises(HTTPException) as caught:
        await delete_account(account, delete_session_file=True)
    assert caught.value.status_code == 409 and "回执" in caught.value.detail
    assert AccountRepository.get_by_id(account) and not ledger.records()

    replacement = client()
    acc.client = replacement
    await acc.connect()
    await observe_message_ids(replacement).bind(sender)
    assert ledger.mapping_conflict(ledger.read(op))
    with pytest.raises(HTTPException) as conflict_error:
        await delete_account(account, delete_session_file=True)
    assert conflict_error.value.status_code == 409 and "暂存" in conflict_error.value.detail


@pytest.mark.parametrize("mode", ["buffered", "cancelled", "failed"])
async def test_removal_drains_accepted_receipts_before_final_check(pair, monkeypatch, mode):
    from app.core import volume_updates
    from app.core.client_manager import TelegramAccountClient

    op, req = await conflict(pair)
    await service.review_stage(req)
    await service.review_stage(StageAction(record_id=req.record_id, cleanup=True))
    assert ledger.read(op)["phase"] == "archived" and not ledger.records()
    account = pair.ctx.account_id
    acc = TelegramAccountClient(
        account_id=account,
        account_name="stage",
        phone="",
        session_file="stage.session",
        api_id=1,
        api_hash="dummy",
        user_id=op["sender"],
    )
    monkeypatch.setitem(client_manager._accounts, account, acc)
    acc.client = pair.client
    pair.client.is_connected = Mock(return_value=False)
    observer = volume_updates.observe_message_ids(pair.client)
    started, release = Event(), Event()

    def blocked(*args):
        started.set()
        assert release.wait(5)
        if mode == "failed":
            raise OSError("busy")
        volume_receipts.record_update(*args)

    monkeypatch.setattr(volume_updates, "record_update", blocked)
    update = types.UpdateMessageID(102, op["random_id"])
    if mode == "buffered":
        observer.sender = None
        await observer.receive(update)
        observer.start_drain(op["sender"])
    else:
        handler = asyncio.create_task(observer.receive(update))
    assert await asyncio.to_thread(started.wait, 5)
    if mode != "buffered":
        handler.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handler
    removing = asyncio.create_task(delete_account(account, delete_session_file=True))
    await asyncio.sleep(0)
    assert not removing.done()
    release.set()
    with pytest.raises(HTTPException) as exc:
        await removing
    assert exc.value.status_code == 409 and AccountRepository.get_by_id(account)
    if mode == "failed":
        monkeypatch.setattr(volume_updates, "record_update", volume_receipts.record_update)
        with pytest.raises(HTTPException) as retry:
            await delete_account(account, delete_session_file=True)
        assert retry.value.status_code == 409
    assert ledger.mapping_conflict(ledger.read(op))


@pytest.mark.parametrize("decision", ["release", "reconcile"])
async def test_manual_decision_drains_outside_rpc_timeout(pair, monkeypatch, decision):
    if decision == "release":
        pair.private.fault = "absent"
        await pair.run()
        Repo.update_status("task", "failed")
        op = ledger.records()[0]["stage"]
        req = StageAction(record_id=ledger.read(op)["seal"], confirm_absent=True)
    else:
        op, req = await conflict(pair)
    deadline = asyncio.timeout(None)
    monkeypatch.setattr(asyncio, "timeout", lambda delay: deadline)
    started, release = Event(), Event()
    original = getattr(ledger, decision)

    def blocked(*args):
        started.set()
        assert release.wait(5)
        original(*args)

    monkeypatch.setattr(ledger, decision, blocked)
    review = asyncio.create_task(service.review_stage(req))
    assert await asyncio.to_thread(started.wait, 5)
    with pytest.raises(RuntimeError, match="finished"):
        deadline.reschedule(None)
    review.cancel()
    await asyncio.sleep(0)
    review.cancel()
    await asyncio.sleep(0)
    assert not review.done()
    with pytest.raises(HTTPException, match="暂存正在处理"):
        await service.review_stage(req)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await review
    assert ledger.read(op)["phase"] == ("held" if decision == "reconcile" else "released")


async def test_removal_reservation_prevents_new_intent(pair):
    async with ledger.reserve_removal(pair.ctx.account_id):
        with pytest.raises(UnconfirmedPartError) as error:
            await pair.run()
        assert isinstance(error.value.__cause__, ledger.StageConflict)
    assert not ledger.records() and not pair.private.posts


async def rejected_stage(pair):
    await pair.run()
    pair.private.expire = 2
    await resume(pair)
    Repo.update_status("task", "failed")
    task = Repo.get_by_id("task")
    assert TaskResponse.model_validate(task).volume_gaps[0].stage_expired
    return StageGapRequest(file_id="f", volume_key="3.1", expected_updated_at=task["updated_at"])


@pytest.mark.parametrize("retry", [True, False])
async def test_rejection_cannot_authorize_a_different_reference(pair, retry):
    req = await rejected_stage(pair)
    if retry:
        pair.private.fresh_ref = b"different"
        pair.client.action = errors.BadRequestError(None, "OTHER")
        with pytest.raises(errors.BadRequestError):
            await pair.run()
        assert pair.private.attempted[-1] == b"different"
        assert not nodes()["3.1"].get("pending")
        assert not (await service.inspect_stages("task"))[0].target_problem
        Repo.update_status("task", "failed")
        task = Repo.get_by_id("task")
        req.expected_updated_at = task["updated_at"]
        assert not any(v.stage_expired for v in TaskResponse.model_validate(task).volume_gaps)
    else:
        pair.private.messages[100].document.access_hash += 1
    with pytest.raises(HTTPException) as caught:
        await TaskLifecycleService.stage_gap("task", req)
    assert caught.value.status_code == 409
    assert nodes()["3.1"]["media"] and not nodes()["3.1"].get("gap")
    assert not pair.private.deletes


async def test_stage_gap_claim_precedes_ledger_read(pair, monkeypatch):
    req = await rejected_stage(pair)
    row = ledger.records()[0]
    read = Mock(wraps=ledger.read)
    monkeypatch.setattr(ledger, "read", read)
    with service.claim_idle_tasks([row["seal"]]) as claimed:
        assert claimed
        with pytest.raises(HTTPException) as caught:
            await TaskLifecycleService.stage_gap("task", req)
        assert caught.value.status_code == 409
    read.assert_not_called()


@pytest.mark.parametrize("missing", [True, False])
async def test_stage_gap_distinguishes_missing_source_from_changed_reference(pair, missing):
    req = await rejected_stage(pair)
    message = pair.private.messages[100]
    if missing:
        pair.private.messages.clear()
    else:
        message.document.access_hash += 1
        # The exact read returns a document with changed identity without modifying the plan.
        pair.private.reads.extend([100, 100])
    before = params()
    with pytest.raises(HTTPException) as caught:
        await TaskLifecycleService.stage_gap("task", req)
    expected = "原暂存消息已不存在，请核对暂存记录" if missing else "原暂存引用已变化，请先普通重试"
    assert caught.value.status_code == 409 and caught.value.detail == expected
    assert params() == before and not pair.private.deletes


async def test_stage_gap_allows_per_read_file_reference_rotation(pair):
    """Real Telegram signs file_reference with a per-second timestamp+MAC on every GetMessages read."""
    req = await rejected_stage(pair)
    op = nodes()["3.1"]["stage"]
    message = pair.private.messages[100]
    message.document.file_reference = b"rotated-ts-mac-ref"
    pair.private.fresh_ref = b"rotated-ts-mac-ref"
    await TaskLifecycleService.stage_gap("task", req)
    assert nodes()["3.1"]["stage_retired"] and nodes()["3.1"]["gap"]
    assert not ledger.pending(ledger.read(op)) and not pair.private.deletes
    assert len((await resume(pair)).message_ids) == 6
    assert ledger.pending(ledger.read(op))
    await service.review_stage(StageAction(record_id=ledger.read(op)["seal"], cleanup=True))
    assert pair.private.deletes == [[100]] and not ledger.records()


async def test_manual_stage_gap_preserves_source_until_replacement(pair):
    req = await rejected_stage(pair)
    op = nodes()["3.1"]["stage"]
    SystemSettingsRepository.set("transit_chat_id", "https://t.me/+NewTransit")
    sibling = nodes()["3.2"]["message"]
    posts = len(pair.client.requests)
    pair.reads.clear()
    await TaskLifecycleService.stage_gap("task", req)
    assert not pair.reads and len(pair.client.requests) == posts
    assert nodes()["3.1"]["stage_retired"] and nodes()["3.1"]["gap"]
    assert not ledger.pending(ledger.read(op))
    clean = StageAction(record_id=ledger.read(op)["seal"], cleanup=True)
    with pytest.raises(HTTPException):
        await service.review_stage(clean)
    with pytest.raises(HTTPException):
        await TaskLifecycleService.stage_gap("task", req)
    assert not pair.private.deletes and len(pair.private.posts) == 1
    assert len((await resume(pair)).message_ids) == 6
    assert pair.reads == ["part003-01"] and nodes()["3.2"]["message"] == sibling
    assert nodes()["3.1"]["message"]["media_id"] != op["media_id"]
    assert ledger.pending(ledger.read(op)) and not pair.private.deletes
    assert not (await service.inspect_stages())[0].target_problem
    await service.review_stage(clean)
    assert pair.private.deletes == [[100]] and not ledger.records()


@pytest.mark.parametrize(
    "fault", ["stale", "running", "sibling", "conflict", "protected", "target", "race", "permission"]
)
async def test_stage_gap_requires_definitive_rejection_and_current_identity(pair, monkeypatch, fault):
    req = await rejected_stage(pair)
    op = nodes()["3.1"]["stage"]
    if fault == "stale":
        req.expected_updated_at -= 1
    elif fault == "running":
        Repo.update_status("task", "running")
        req.expected_updated_at = Repo.get_by_id("task")["updated_at"]
    elif fault == "sibling":
        req.volume_key = "3.2"
    elif fault == "conflict":
        await pair.client.observe(types.UpdateMessageID(101, op["random_id"]))
    elif fault == "target":
        pair.private.fault = "target"
        await pair.run()
        assert nodes()["3.1"]["pending"]
        req.expected_updated_at = Repo.get_by_id("task")["updated_at"]
    elif fault == "race":
        original = ledger.mark_gap

        def racing(*args):
            volume_receipts.record_update(op["sender"], op["random_id"], 101)
            original(*args)

        monkeypatch.setattr(ledger, "mark_gap", racing)
    elif fault == "protected":
        pair.private.messages[100].noforwards = True
    else:
        pair.private.channel.creator = False
    before = params()
    with pytest.raises(HTTPException) as caught:
        await TaskLifecycleService.stage_gap("task", req)
    assert caught.value.status_code == 409 and params() == before
    assert not ledger.pending(ledger.read(op)) and not pair.private.deletes


async def test_stage_gap_cannot_discard_usable_staged_media(pair):
    await pair.run()
    Repo.update_status("task", "failed")
    req = StageGapRequest(file_id="f", volume_key="3.1", expected_updated_at=Repo.get_by_id("task")["updated_at"])
    with pytest.raises(HTTPException):
        await TaskLifecycleService.stage_gap("task", req)
    assert nodes()["3.1"]["media"] and not nodes()["3.1"].get("gap")


@pytest.mark.parametrize("key", [b"original", None])
async def test_quarantine_review_after_session_change(pair, key):
    from app.core.volume_updates import VolumeUpdates, drain_receipts, session_scope
    from app.db import receipt_spool as spool

    op, req = await conflict(pair)
    original = copy.copy(pair.private.messages[100])
    await service.review_stage(req)
    await service.review_stage(StageAction(record_id=req.record_id, cleanup=True))
    sender, rid = op["sender"], op["random_id"]
    scope = session_scope(op["account"], Obj(session=Obj(auth_key=Obj(key=key))))
    observer = VolumeUpdates()
    observer.verifying = (sender, scope)
    await observer.receive(types.UpdateMessageID(102, rid))
    observer.quarantine()
    with pytest.raises(ledger.StageAccountBusy):
        await drain_receipts(sender)
    replacement = VolumeUpdates()
    replacement.verifying = (sender, session_scope(op["account"], Obj(session=Obj(auth_key=Obj(key=b"new")))))
    await replacement.bind(sender)
    (status,) = await service.inspect_stages()
    assert ledger.read(op)["phase"] == "archived" and status.problem == "mapping_conflict"
    decision = StageAction(record_id=status.record_id, conflict_version=status.conflict_version, confirm_absent=True)
    pair.client.account = sender + 1
    with pytest.raises(HTTPException) as wrong:
        await service.review_stage(decision)
    pair.client.account = sender
    spool.save(sender, scope, ((rid, 103),))
    with pytest.raises(HTTPException) as stale:
        await service.review_stage(decision)
    assert wrong.value.status_code == 409 and stale.value.status_code == 409
    (status,) = await service.inspect_stages()
    decision = decision.model_copy(update={"conflict_version": status.conflict_version})
    if key:
        original.id = 102
        pair.private.messages[102] = original
        decision = decision.model_copy(update={"confirm_absent": False, "message_id": 102})
    await service.review_stage(decision)
    await drain_receipts(sender)
    assert not spool.review_candidates(sender, op["account"], rid) and not ledger.read(op)["mid"]
    assert pair.private.deletes == [[100]]
    if key:
        (status,) = await service.inspect_stages()
        assert status.manual_cleanup_id == 102
        with pytest.raises(ledger.StageAccountBusy):
            async with ledger.reserve_removal(op["account"]):
                pass
        pair.private.messages.pop(102)
        await service.review_stage(StageAction(record_id=status.record_id, cleanup=True, message_id=102))
    assert not await service.inspect_stages()


async def test_retire_preserves_intent_when_quarantined_receipt_arrives(pair):
    from app.db import receipt_spool as spool

    await pair.run()
    op = nodes()["3.1"]["stage"]
    assert len((await resume(pair)).message_ids) == 6
    await asyncio.to_thread(ledger.update, op, expected="held", phase="gone", source=100, problem="deleted")
    spool.save(op["sender"], f"{op['account']}:manual", ((op["random_id"], 102),))
    with pytest.raises(ledger.StageConflict):
        ledger.retire(op)
    assert ledger.read(op)["phase"] == "gone"
    (status,) = await service.inspect_stages()
    assert status.problem == "mapping_conflict"


async def test_quarantined_receipt_protects_task_and_batches_spool_reads(pair, monkeypatch):
    import sqlite3

    from app.db import receipt_spool as spool

    op, req = await conflict(pair)
    await service.review_stage(req)
    await service.review_stage(StageAction(record_id=req.record_id, cleanup=True))
    assert ledger.read(op)["phase"] == "archived" and not ledger.records()
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
    Repo.update_status("task", "completed")
    spool.save(op["sender"], f"{op['account']}:old", ((op["random_id"], 102),))
    real_connect = sqlite3.connect
    opens: list[str] = []
    chmods = Mock()

    def count_connect(target, *args, **kwargs):
        if "receipts.sqlite3" in str(target):
            opens.append(str(target))
        return real_connect(target, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(spool.sqlite3, "connect", count_connect)
        patch.setattr(spool, "secure_file_permissions", chmods)
        assert not Repo.clear_finished()
        with pytest.raises(TaskDeletionBusyError):
            Repo.delete("task")
        assert len(opens) == 2 and all("mode=rw" in target for target in opens)
        opens.clear()
        (status,) = await service.inspect_stages("task")
        assert status.problem == "mapping_conflict" and len(opens) == 1
        opens.clear()
        assert ledger.review_record("missing") is None and not opens
        assert ledger.review_record(status.record_id) is not None and len(opens) == 1
        chmods.assert_not_called()

    decision = StageAction(record_id=status.record_id, conflict_version=status.conflict_version, confirm_absent=True)
    await service.review_stage(decision)
    assert Repo.delete("task")


async def test_stage_capacity_pauses_before_sending(pair, monkeypatch):
    from app.core.scheduler import UploadPausedError
    from app.db import receipt_spool

    op = await conflict(pair)
    source = private_stage.Source(pair.client, op[0])
    monkeypatch.setattr(receipt_spool, "full", lambda _: True)
    with pytest.raises(UploadPausedError):
        await source.send(None)
    assert len(pair.private.posts) == 1
