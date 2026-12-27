"""Offline fMP4 delivery with real task transactions and real Telethon request types."""

import asyncio
import shutil
import subprocess
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock, Mock

import pytest
from telethon import errors
from telethon.tl import functions, types

from app.core import fmp4_pipe_uploader as pipe
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.engines.pikpak import engine as eng
from app.core.pipeline.engines.pikpak import volume_delivery as tg
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.scheduler import RetryableTaskError, UploadCancelledError
from app.core.volume_timing import UnsafeCut, nearby_keyframe, verify_join
from app.db.task_repository import TaskQueueRepository as Repo
from app.models.task import TaskResponse
from app.services.task_lifecycle_service import TaskLifecycleService

pytestmark = pytest.mark.asyncio


class Telegram:
    def __init__(self):
        self.messages = {}
        self.requests = []
        self.uploads = []
        self.action = None
        self.hidden = False
        self.account = 41

    def add_event_handler(self, fn, _):
        self.observe = fn

    async def get_input_entity(self, target):
        return types.InputPeerChannel(123, 0)

    async def get_me(self):
        return Obj(id=self.account)

    async def get_messages(self, peer, ids=None, limit=None):
        if ids:
            return self.messages.get(ids)
        return [] if self.hidden else list(self.messages.values())

    async def upload_file(self, *args, **kwargs):
        return "poster"

    async def __call__(self, req):
        photo = isinstance(req.media, (types.InputMediaPhoto, types.InputMediaUploadedPhoto))
        if isinstance(req, functions.messages.UploadMediaRequest):
            self.uploads.append(req.media.file)
            media = Obj(id=len(self.uploads), access_hash=12, file_reference=b"private")
            return Obj(photo=media, document=media)
        self.requests.append(req)
        action = self.action
        self.action = None
        if isinstance(action, Exception):
            raise action
        mid = getattr(req, "id", max(self.messages, default=99) + 1)
        obj = Obj(id=req.media.id.id, access_hash=12, file_reference=b"valid")
        msg = Obj(
            id=mid,
            peer_id=types.PeerChannel(123),
            message=req.message,
            photo=obj if photo else None,
            document=None if photo else obj,
        )
        self.messages[mid] = msg
        if action == "lost":
            raise TimeoutError
        if action == "duplicate":
            await self.observe(types.UpdateMessageID(id=mid, random_id=req.random_id))
            raise errors.RandomIdDuplicateError(req)
        return Obj(updates=[Obj(message=msg)])


def params():
    return Repo.get_by_id("task")["params"]


@pytest.fixture
def case(monkeypatch, fast_breathing):
    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", False)
    # Pin v1 binary-split baseline in shared fixture; v2 fanout/continuous tests override explicitly.
    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 0)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_CONTINUOUS", False)
    Repo.create(
        "task",
        "pikpak_publish",
        {
            "remote_files": [{"file_id": "f", "name": "movie.mp4", "size_bytes": 500}],
            "target_channel": "-1000000000123",
        },
        status="running",
    )
    client = Telegram()
    ctx = PublishContext(
        task_id="task",
        target_chat_id=-1000000000123,
        source_type="pikpak",
        breathing=fast_breathing,
        userbot_client=client,
        video_split_threshold_bytes=100,
        split_strategy="fmp4_universal",
    )
    engine = eng.PikPakStreamTransportEngine(link_provider=AsyncMock(return_value=["link"]))
    engine._probe_and_precheck_stream_url = AsyncMock(return_value="link")
    engine._fetch_engine_thumb = AsyncMock(return_value=None)
    probe = AsyncMock(return_value=(".mp4", True, 40.0, [4, 12, 20, 28, 36]))
    monkeypatch.setattr(eng, "probe_fmp4_media", probe)
    monkeypatch.setattr(tg, "load_static_poster", lambda: b"poster")
    plans = [Fmp4PartPlan(i, 5, (i - 1) * 8, i * 8, 8, "old.mp4") for i in range(1, 6)]
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: plans)
    reads = []
    fail = {}

    async def stream(self, **kw):
        name = kw["file_name"].split(".")[1]
        reads.append(name)
        if name in fail:
            raise fail[name]
        self.output_ranges = {"v0": [kw["start_sec"], kw["end_sec"]]}
        if settings.PIKPAK_FMP4_SPLIT_FANOUT or params().get("volume_plans", {}).get("f", {}).get("fanout"):
            self.output_ranges["v0"].extend([1000, 40])
        return name, kw["end_sec"] - kw["start_sec"]

    real_stream = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram
    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)

    async def run():
        state = params()
        ctx.volume_plans = state.get("volume_plans", {})
        ctx.volume_repair = state.get("volume_repair", {})
        ctx.repair_id = state.get("volume_repair_id", "")
        return await engine.send_item(PublishItem("f", "movie.mp4", 500, source_type="pikpak"), ctx)

    return Obj(
        client=client, ctx=ctx, reads=reads, fail=fail, run=run, probe=probe, engine=engine, real_stream=real_stream
    )


async def repair():
    Repo.update_status("task", "failed")
    sched = Mock(is_running=False)
    sched.is_task_running.return_value = False
    result = await TaskLifecycleService.retry_task("task", sched=sched, missing_only=True)
    assert result["status"] == "queued"
    Repo.update_status("task", "running")


async def test_restart_between_split_and_first_child(case):
    case.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    case.fail["part003-01"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await case.run()
    saved = params()["volume_plans"]["f"]
    assert [x["key"] for x in saved["volumes"]] == ["1", "2", "3", "4", "5", "3.1", "3.2"]
    assert len(case.client.messages) == 2
    case.reads.clear()
    case.fail.clear()
    result = await case.run()
    assert case.reads == ["part003-01", "part003-02", "part004", "part005"]
    assert result.message_ids == list(range(100, 106))
    assert case.client.messages[102].message == f"[03/05 · 1/2] movie.mp4\n#{saved['token']}_3_1"
    assert case.probe.await_count == 1
    assert not result.missing_volumes
    assert (await case.run()).message_ids == result.message_ids
    assert len(case.client.uploads) == 6
    assert case.engine._probe_and_precheck_stream_url.await_count == 1
    with pytest.raises(ValueError, match="账本冲突"):
        Repo.save_volume_plan("task", "f", saved, saved["revision"])


@pytest.mark.parametrize("action", ["lost", "refused", "expired"])
async def test_missing_backfill_and_atomic_cleanup(case, action):
    case.fail["part003"] = TimeoutError()
    result = await case.run()
    assert result.missing_volumes == ["3"] and result.message_ids == [100, 101, 103, 104]
    assert case.reads.count("part003") == 3
    assert case.client.messages[102].photo
    dto = TaskResponse.model_validate(Repo.get_by_id("task"))
    assert dto.volume_gaps[0].card_id == 102
    assert "volume_plans" not in dto.params
    history = Mock()

    def commit():
        return Repo.commit_pikpak_item_published(
            "task", record_history_fn=history, clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"]
        )

    with pytest.raises(ValueError, match="尚未全部确认"):
        commit()
    history.assert_not_called()
    Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="other", add_pending_cleanup_ids=["other"])
    assert params()["pending_cleanup_ids"] == ["other"]
    case.reads.clear()
    case.fail.clear()
    assert (await case.run()).missing_volumes == ["3"]
    assert not case.reads
    await repair()
    case.client.action = {
        "lost": "lost",
        "refused": errors.MessageEditTimeExpiredError(None),
        "expired": errors.FileReferenceExpiredError(None),
    }[action]
    result = await case.run()
    assert case.reads == ["part003"] * (2 if action == "expired" else 1)
    assert result.message_ids == [100, 101, 105 if action == "refused" else 102, 103, 104]
    if action == "refused":
        edit, send = case.client.requests[-2:]
        assert edit.media.id.id == send.media.id.id
    assert commit() and commit()
    history.assert_called_once()
    assert params()["pending_cleanup_ids"] == ["other", "f"]
    assert not params()["volume_plans"]
    assert params()["volume_history"]["f"]["messages"]["3"]["message"]["id"] == result.message_ids[2]


async def test_unknown_receipt_reconnect_and_scope(case):
    case.client.action = "lost"
    case.client.hidden = True
    assert (await case.run()).pending_volumes == ["1"]
    rid = case.client.requests[0].random_id
    assert params()["volume_plans"]["f"]["volumes"][0]["pending"]["random_id"] == rid
    case.client.account += 1
    with pytest.raises(UnconfirmedPartError):
        await case.run()
    case.client.account -= 1
    assert (await case.run()).pending_volumes == ["1"]
    assert len(case.client.requests) == 5
    await case.client.observe(types.UpdateMessageID(random_id=rid, id=100))
    assert (await case.run()).message_ids == list(range(100, 105))
    assert len(case.client.requests) == 5


async def test_flood_wait_reuses_media_and_random_id(case):
    case.client.action = errors.FloodWaitError(None, capture=42)
    with pytest.raises(RetryableTaskError):
        await case.run()
    assert params()["volume_gaps"] == []
    await case.run()
    assert len(case.reads) == 5
    assert case.client.requests[0].random_id == case.client.requests[1].random_id


@pytest.mark.parametrize("reject_final", [False, True])
async def test_directory_and_only_remaining_child(case, monkeypatch, reject_final):
    case.fail["part003"] = TimeoutError()
    await case.run()
    await repair()
    case.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    case.fail["part003-02"] = TimeoutError()
    result = await case.run()
    assert result.missing_volumes == ["3.2"] and result.waiting_volumes == ["3.1"]
    assert "0/2" in case.client.messages[102].message
    case.fail.clear()
    case.reads.clear()
    await repair()
    if reject_final:
        send = Telegram.__call__
        rejected = []

        async def reject_final_directory(client, request):
            if isinstance(request, functions.messages.EditMessageRequest) and "已补齐 2/2" in request.message:
                rejected.append(request)
                raise errors.BadRequestError(request, "TEST_REJECTED")
            return await send(client, request)

        with monkeypatch.context() as patch:
            patch.setattr(Telegram, "__call__", reject_final_directory)
            result = await case.run()
        assert len(rejected) == 2
        assert not (result.missing_volumes or result.pending_volumes or result.unfinished_volumes)
        assert result.unfinished_directories == ["3"]
        assert case.reads == ["part003-02"]
        assert "1/2" in case.client.messages[102].message

        history = Mock()
        with pytest.raises(ValueError, match="目录尚未更新"):
            Repo.commit_pikpak_item_published(
                "task", record_history_fn=history, clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"]
            )
        history.assert_not_called()
        assert not params().get("pending_cleanup_ids")
        assert "f" in params()["volume_plans"]

        Repo.merge_params("task", {"volume_repair": {}, "volume_repair_id": ""})
        n_uploads, n_requests = len(case.client.uploads), len(case.client.requests)
        resumed = await case.run()
        assert resumed.message_ids == result.message_ids
        assert not resumed.unfinished_directories
        assert (len(case.client.uploads), len(case.client.requests)) == (n_uploads, n_requests + 1)
        assert isinstance(case.client.requests[-1], functions.messages.EditMessageRequest)
        assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])
        assert params()["pending_cleanup_ids"] == ["f"]
    else:
        result = await case.run()
        assert not (result.missing_volumes or result.unfinished_directories)
    assert case.reads == ["part003-02"]
    assert "2/2" in case.client.messages[102].message
    assert "https://t.me/c/123/105" in case.client.messages[102].message
    assert any("1/2" in req.message and "分卷目录" in req.message for req in case.client.requests)


@pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="requires ffmpeg")
@pytest.mark.parametrize(
    ("ext", "b_frames", "count"), [("mp4", 0, 2), ("ts", 0, 2), ("mp4", 3, 2), ("mp4", 3, 3), ("ts", 0, 4)]
)
async def test_actual_output_packet_join(tmp_path, ext, b_frames, count):
    from app.volume_ranges import verify_range

    tracks = 2 if count == 4 else 1
    source = tmp_path / ("sample." + ext)
    await asyncio.to_thread(
        subprocess.run,
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=s=160x96:r=10:d=24",
            "-f",
            "lavfi",
            "-i",
            "sine=d=24:r=48000",
            *(
                ["-f", "lavfi", "-i", "sine=d=24:r=48000:f=700", "-map", "0:v", "-map", "1:a", "-map", "2:a"]
                if tracks == 2
                else []
            ),
            "-c:v",
            "libx264",
            "-crf",
            "22",
            "-sc_threshold",
            "0",
            "-g",
            "40",
            "-bf",
            str(b_frames),
            "-c:a",
            "aac",
            str(source),
        ],
        check=True,
    )
    cut = await nearby_keyframe(str(source), 4, 12, [])

    async def produce(a, b):
        chunks = {}

        async def sink(idx, total, data):
            chunks[idx] = data

        uploader = pipe.ZeroDiskFmp4StreamUploader(client=None, max_workers=2, queue_size=8)
        uploader.verify_audio_tracks = tracks
        await uploader.stream_to_telegram(
            pikpak_url=str(source),
            start_sec=a,
            end_sec=b,
            file_name="sample.mp4",
            copy_audio=True,
            inspect_sink=sink,
            audio_copy_tracks=tuple(range(tracks)) if ext == "ts" else None,
            force_single_input=ext == "ts",
        )
        output = tmp_path / f"{a}.mp4"
        output.write_bytes(b"".join(chunks[i] for i in sorted(chunks)))
        return uploader.output_ranges, output

    parts = []
    previous = None
    for i in range(count):
        a = cut - 4 + i * 4
        ranges, path = await produce(a, a + 4)
        assert len(ranges) == 1 + tracks
        verify_range(ranges, a, a + 4, legacy=False)
        if previous:
            verify_join(previous, ranges)
        previous = ranges
        parts.append(path)
    assert len({p.stat().st_size for p in parts}) > 1

    def frames(file):
        raw = subprocess.check_output(
            ["ffmpeg", "-v", "error", "-xerror", "-i", str(file), "-map", "0:v:0", "-f", "framemd5", "-"]
        )
        return [line.split(b",")[5] for line in raw.splitlines() if not line.startswith(b"#")]

    assert [frame for part in parts for frame in frames(part)] == frames(source)[40 : 40 * (count + 1)]

    def audio_packets(file, index):
        raw = subprocess.check_output(
            [
                "ffmpeg",
                "-v",
                "error",
                "-xerror",
                "-i",
                str(file),
                "-map",
                f"0:a:{index}",
                "-c:a",
                "copy",
                *(["-bsf:a", "aac_adtstoasc"] if file.suffix == ".ts" else []),
                "-f",
                "framemd5",
                "-",
            ]
        )
        if file.suffix == ".mp4":
            assert b"#extradata" in raw
        return [line.split(b",")[5] for line in raw.splitlines() if not line.startswith(b"#")]

    for index in range(tracks):
        original = audio_packets(source, index)
        joined = [packet for part in parts for packet in audio_packets(part, index)]
        assert abs(len(joined) - 4 * count * 48000 / 1024) <= 0.5
        # AAC priming and TS start time can shift the first packet.
        assert any(original[i : i + len(joined)] == joined for i in range(186, 191))
    with pytest.raises(UnsafeCut):
        await produce(cut - 2, cut + 2)


@pytest.mark.parametrize("delivered", [True, False])
async def test_manual_review_never_trusts_unverified_id(case, delivered):
    from app.models.task import ReconcilePartRequest

    case.client.hidden = True
    case.client.action = "lost" if delivered else TimeoutError()
    assert (await case.run()).pending_volumes == ["1"]
    Repo.update_status("task", "failed")
    preview = await TaskLifecycleService.get_unconfirmed_parts("task")
    part = preview.parts[0]
    assert part.volume_key == "1" and part.operation == "发送视频"
    req = ReconcilePartRequest(
        file_id="f",
        part_index=1,
        volume_key="1",
        msg_id=100 if delivered else None,
        expected_updated_at=preview.updated_at,
    )
    await TaskLifecycleService.reconcile_part("task", req)
    assert "pending" in params()["volume_plans"]["f"]["volumes"][0]
    result = await case.run()
    assert sorted(result.message_ids) == list(range(100, 105))
    assert len(case.reads) == 5
    assert len(case.client.requests) == (5 if delivered else 6)
    if not delivered:
        assert case.client.requests[0].random_id == case.client.requests[-1].random_id


async def test_card_response_lost_and_db_failure(case, monkeypatch):
    case.fail["part001"] = TimeoutError()
    case.client.action = "lost"
    save = Repo.save_volume_plan
    failed = False

    def once(task, file, plan, revision):
        nonlocal failed
        if not failed and plan["volumes"][0].get("card"):
            failed = True
            raise RuntimeError("simulated busy")
        save(task, file, plan, revision)

    monkeypatch.setattr(Repo, "save_volume_plan", staticmethod(once))
    assert (await case.run()).missing_volumes == ["1"]
    assert failed and len(case.client.messages) == 5
    assert params()["volume_gaps"][0]["card_id"] == 100
    assert len(case.client.uploads) == 5


async def test_source_change_and_unsafe_cut_block_cleanup(case, monkeypatch):
    metadata = {"id": "f", "size": "500", "hash": "first"}
    case.engine._source_metadata = AsyncMock(return_value=metadata)
    case.fail["part003"] = pipe.PartTtlExpiredError(3, 3000)
    monkeypatch.setattr(
        "app.core.pipeline.engines.pikpak.volume_publish.nearby_keyframe", AsyncMock(side_effect=UnsafeCut("无切点"))
    )
    assert (await case.run()).missing_volumes == ["3"]
    assert params()["volume_gaps"][0]["reason"] == "无切点"
    assert params()["volume_plans"]["f"]["volumes"][2]["needs_cut"] is True
    metadata["hash"] = "changed"
    with pytest.raises(UnconfirmedPartError):
        await case.run()
    assert len(case.reads) == 5
    assert not params().get("pending_cleanup_ids")
    Repo.update_status("task", "cancelled")
    assert "task" not in Repo.clear_finished()
    assert "f" in params()["volume_plans"]


async def test_cache_repairs_one_exact_block_only(case, monkeypatch):
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak.fmp4 import _stage_with_prefix_repair

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", True)

    client = AsyncMock(return_value=True)
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=client, max_workers=2, queue_size=8)
    uploader.prefix_cache = {1: b"bytes"}
    file = types.InputFileBig(uploader.file_id, 100, "1.mp4")
    stage = AsyncMock(side_effect=[errors.FilePartMissingError(None, capture=1), None])
    plan = Fmp4PartPlan(1, 2, 0, 4, 4, "1.mp4")
    await _stage_with_prefix_repair(stage, uploader, file, {}, case.ctx, plan, time.monotonic(), False)
    req = client.await_args.args[0]
    assert (req.file_id, req.file_part, req.bytes) == (uploader.file_id, 1, b"bytes")
    assert stage.await_count == 2
    assert not await uploader.repair_prefix_part(1, 100)
    uploader.prefix_cache = {1: b"bytes"}
    with pytest.raises(pipe.PartTtlExpiredError):
        await _stage_with_prefix_repair(
            AsyncMock(side_effect=errors.FilePartMissingError(None, capture=1)),
            uploader,
            file,
            {},
            case.ctx,
            plan,
            time.monotonic() - 3000,
            False,
        )
    client.assert_awaited_once()


async def test_mixed_batch_only_fully_confirmed_files_enter_cleanup(case, monkeypatch):
    from app.core.pipeline.models import PublishBatch, TransportOutcome
    from app.core.pipeline.pipeline import PublishPipeline
    from app.core.pipeline.sources import PikPakSnapshotSource
    from app.db.publish_repository import PublishHistoryRepository

    monkeypatch.setattr("app.core.pipeline.pipeline.phase1_preflight", AsyncMock(return_value=None))
    source = Mock(spec=PikPakSnapshotSource)
    source.reject_item.return_value = None
    source.audit_block_reason.return_value = None
    source.oversize_limit_bytes.return_value = None
    source.dedup_query.side_effect = lambda item, ctx: Obj(
        local_path="", size_bytes=item.size_bytes, file_hash="", source_type="pikpak", remote_file_id=item.item_id
    )
    source.get_batches = AsyncMock(
        return_value=[
            PublishBatch(
                "batch",
                "",
                items=[
                    PublishItem("f", "movie.mp4", 500, source_type="pikpak"),
                    PublishItem("ok", "other.mp4", 50, source_type="pikpak"),
                ],
            )
        ]
    )
    cleanup = AsyncMock()
    cleanup.archive_single_item.return_value = False
    cleanup.cleanup.return_value = ""
    engine = case.engine
    original = engine.send_item

    async def send(item, ctx):
        return await original(item, ctx) if item.item_id == "f" else TransportOutcome(message_ids=[1234])

    engine.send_item = AsyncMock(side_effect=send)
    pipeline = PublishPipeline(source, engine, cleanup=cleanup, notifier=AsyncMock())
    case.ctx.auto_cleanup_mode = "delete"
    case.ctx.delay_seconds = 0
    case.fail["part003"] = TimeoutError()
    initial = await pipeline.execute(case.ctx)
    assert initial.published_count == 1
    assert initial.failed_details[0]["missing_volumes"] == ["3"]
    assert params()["pending_cleanup_ids"] == ["ok"]
    assert [it.item_id for it in cleanup.cleanup.await_args.args[0]] == ["ok"]
    assert not PublishHistoryRepository.is_published(
        case.ctx.target_chat_id, "", 0, source_type="pikpak", remote_file_id="f"
    )
    case.fail.clear()
    case.reads.clear()
    await repair()
    source.get_batches.return_value[0].items.append(PublishItem("new", "new.mp4", 50, source_type="pikpak"))
    result = await pipeline.execute(case.ctx)
    assert result.published_count == 2 and len(result.failed_files) == 1
    assert len(result.failed_details) == 1
    assert result.failed_details[0]["file_name"] == "new.mp4"
    assert "普通重试" in result.failed_details[0]["reason"]
    from app.services.publish_runner import _publish_summary

    desc, summary = _publish_summary(result, 2, 3, result.failed_files, [], result.failed_details, True, True)
    assert "1 个文件未处理" in desc and "普通重试" in summary
    assert case.reads == ["part003"]
    assert params()["pending_cleanup_ids"] == ["ok", "f"]
    assert not params()["volume_plans"]


async def test_duplicate_random_id_uses_update_without_another_upload(case):
    case.client.hidden = True
    case.client.action = "duplicate"
    result = await case.run()
    assert result.message_ids == list(range(100, 105))
    assert len(case.client.uploads) == len(case.client.requests) == 5
    first = params()["volume_plans"]["f"]["volumes"][0]["message"]
    assert first["random_id"] == case.client.requests[0].random_id


async def test_unknown_card_does_not_block_other_volumes_or_get_reposted(case):
    from fastapi import HTTPException

    case.client.hidden = True
    case.client.action = "lost"
    case.fail["part001"] = TimeoutError()
    outcome = await case.run()
    assert outcome.pending_volumes == ["1"]
    assert outcome.message_ids == [101, 102, 103, 104]
    with pytest.raises(HTTPException) as err:
        await repair()
    assert err.value.status_code == 409
    assert (await case.run()).pending_volumes == ["1"]
    case.client.hidden = False
    assert (await case.run()).missing_volumes == ["1"]
    assert len(case.client.requests) == 5
    assert params()["volume_gaps"][0]["card_id"] == 100


async def test_poster_failure_keeps_gap_and_continues(case, monkeypatch):
    case.fail["part002"] = TimeoutError()
    monkeypatch.setattr(tg, "load_static_poster", lambda: None)
    outcome = await case.run()
    assert outcome.missing_volumes == ["2"] and len(outcome.message_ids) == 4
    assert params()["volume_gaps"][0]["card_id"] is None
    await repair()
    case.fail.clear()
    case.reads.clear()
    assert not (await case.run()).missing_volumes
    assert case.reads == ["part002"]


async def test_repair_does_not_consume_unsent_roots_after_cancel(case):
    case.fail["part001"] = TimeoutError()
    case.fail["part003"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await case.run()
    case.fail.clear()
    case.reads.clear()
    await repair()
    outcome = await case.run()
    assert outcome.unfinished_volumes == ["3", "4", "5"]
    assert not outcome.missing_volumes
    assert case.reads == ["part001"]
    with pytest.raises(ValueError, match="尚未全部确认"):
        Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")
    Repo.update_status("task", "failed")
    sched = Mock(is_running=False)
    sched.is_task_running.return_value = False
    await TaskLifecycleService.retry_task("task", sched=sched)
    assert (await case.run()).message_ids == list(range(100, 105))
    assert case.reads == ["part001", "part003", "part004", "part005"]


async def test_relink_exhaustion_is_local_and_quota_is_shared(case):
    from app.core.pikpak.taxonomy import PikPakPublishError, PikPakQuotaError

    case.engine._link_provider = AsyncMock(
        side_effect=[TimeoutError(), TimeoutError(), TimeoutError(), ["u"], ["u"], ["u"]]
    )
    assert (await case.run()).missing_volumes == ["2"]
    assert case.reads == ["part001", "part003", "part004", "part005"]
    await repair()
    case.engine._link_provider = AsyncMock(side_effect=PikPakQuotaError("quota"))
    with pytest.raises(PikPakPublishError) as err:
        await case.run()
    assert err.value.category == "quota"
    case.engine._link_provider.assert_awaited_once()
    assert len(case.client.messages) == 5


@pytest.mark.parametrize("conflict", ["media", "spec", "card", "scope", "legacy"])
async def test_conflicting_plan_or_request_stops_before_media_read(case, conflict):
    case.fail["part002"] = TimeoutError()
    case.client.hidden = True
    case.client.action = "lost"
    await case.run()
    state = params()
    first, second, third, *_ = state["volume_plans"]["f"]["volumes"]
    if conflict == "media":
        third["media"]["id"] += 1
    elif conflict == "spec":
        third["spec"]["start_sec"] += 0.1
    elif conflict == "card":
        second["card"]["id"] += 99
    elif conflict == "scope":
        first["pending"]["random_id"] += 1
    else:
        state["pikpak_part_checkpoints"] = {"f": {"delivered": {"1": 123}}}
    Repo.merge_params("task", state)
    case.reads.clear()
    with pytest.raises(UnconfirmedPartError):
        await case.run()
    assert not case.reads and len(case.client.requests) == 5
    assert params()["volume_plans"] == state["volume_plans"]


async def test_fresh_upload_after_unsafe_join_only_replaces_failed_children(case, monkeypatch):
    from app import volume_plan

    case.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    with monkeypatch.context() as context:
        context.setattr(volume_plan, "verify_join", Mock(side_effect=UnsafeCut("bad join")))
        assert (await case.run()).missing_volumes == ["3.1", "3.2"]
    assert len([msg for msg in case.client.messages.values() if msg.document]) == 4
    case.reads.clear()
    await repair()
    assert not (await case.run()).missing_volumes
    assert case.reads == ["part003-01", "part003-02"]


async def test_timestamp_validation_rejects_same_duration_duplicate_frame():
    from app.core.volume_timing import OutputTiming

    timing = OutputTiming()
    for dts, pts in enumerate((0, 1, 1, 3)):
        timing.consume(f"[vost#0:0/copy] muxer <- pts:{pts} dts:{dts} duration:1 duration_time:1")
    with pytest.raises(UnsafeCut, match="采样"):
        timing.verify(0, 4, [(10, 4, True)], 1, 0)


async def test_cancel_during_last_send_retains_all_receipts_before_settlement(case):
    case.ctx.is_cancelled = lambda: len(case.client.messages) == 5
    with pytest.raises(UploadCancelledError):
        await case.run()
    assert len(params()["volume_plans"]["f"]["volumes"]) == 5
    assert not params()["volume_gaps"] and not params().get("pending_cleanup_ids")
    case.ctx.is_cancelled = lambda: False
    case.reads.clear()
    assert (await case.run()).message_ids == list(range(100, 105))
    assert not case.reads and len(case.client.requests) == 5


async def test_cancel_after_preparing_send_reuses_request_and_staged_media(case, monkeypatch):
    saved = Repo.save_volume_plan
    interrupted = False

    def stop(task, file, plan, revision):
        nonlocal interrupted
        saved(task, file, plan, revision)
        if plan["volumes"][0].get("pending"):
            interrupted = True

    with monkeypatch.context() as context:
        context.setattr(Repo, "save_volume_plan", staticmethod(stop))
        case.ctx.is_cancelled = lambda: interrupted
        with pytest.raises(UploadCancelledError):
            await case.run()
    first = params()["volume_plans"]["f"]["volumes"][0]
    assert "pending" not in first and first["media"]
    assert not case.client.requests
    case.ctx.is_cancelled = lambda: False
    await case.run()
    assert len(case.reads) == 5
    assert case.client.requests[0].random_id == first["request"]["id"]


async def test_shared_channel_denial_stops_sends_without_creating_gaps(case):
    case.client.action = errors.ChatWriteForbiddenError(None)
    with pytest.raises(errors.ChatWriteForbiddenError):
        await case.run()
    assert not params()["volume_gaps"]
    assert case.reads == ["part001"]
    await case.run()
    assert len(case.reads) == 5
    assert case.client.requests[0].random_id == case.client.requests[1].random_id


async def test_second_expiry_keeps_staged_sibling_and_continues(case, monkeypatch):
    case.fail["part001"] = pipe.PartOversizeError(1, 101, 100)
    original = Telegram.__call__
    attempts = 0

    async def expire_twice(self, req):
        nonlocal attempts
        if isinstance(req, functions.messages.SendMediaRequest) and attempts < 2:
            attempts += 1
            raise errors.FileReferenceExpiredError(req)
        return await original(self, req)

    monkeypatch.setattr(Telegram, "__call__", expire_twice)
    outcome = await case.run()
    assert outcome.missing_volumes == ["1.1"] and outcome.waiting_volumes == ["1.2"]
    assert len(outcome.message_ids) == 4
    assert "0/2" in case.client.messages[100].message
    assert case.reads.count("part001-02") == 1
    case.reads.clear()
    await repair()
    assert not (await case.run()).missing_volumes
    assert case.reads == ["part001-01"]
    assert "2/2" in case.client.messages[100].message


async def test_clear_finished_preserves_active_raw_and_vsse_receipts():
    for name, delivered in (("raw", {"1": 52}), ("vsse", {"1": -1}), ("empty", {}), ("zero", {"1": 0})):
        cp = {"strategy": name, "delivered": delivered}
        Repo.create(name, "pikpak_publish", {"pikpak_part_checkpoints": {"f": cp}}, status="failed")
    cleared = set(Repo.clear_finished())
    assert {"empty", "zero"} <= cleared
    assert not {"raw", "vsse"} & cleared
    assert Repo.get_by_id("vsse")["params"]["pikpak_part_checkpoints"]["f"]["delivered"] == {"1": -1}


@pytest.mark.parametrize("status", ["failed", "cancelled", "paused"])
@pytest.mark.parametrize("mode", ["normal", "steady"])
async def test_resume_scope_only_survives_pause(case, status, mode, monkeypatch):
    from app.services import task_lifecycle_service as svc

    Repo.merge_params("task", {"volume_repair": {"f": ["1"]}, "volume_repair_id": "run"})
    Repo.update_status("task", status)
    sched = Mock(is_running=False)
    sched.is_task_running.return_value = False
    sched.get_max_global_concurrency.return_value = 1
    sched.get_running_task_count.return_value = sched.get_account_task_count.return_value = 0
    monkeypatch.setattr(svc.client_manager, "get_account", lambda _: None)
    result = await TaskLifecycleService.resume_task("task", mode, sched)
    assert result["status"] == "queued"
    assert params()["volume_repair"] == ({"f": ["1"]} if status == "paused" else {})
    assert params()["volume_repair_id"] == ("run" if status == "paused" else "")


@pytest.mark.parametrize("album", [True, False])
async def test_cancellation_settles_confirmed_slots_before_cleanup(case, album):
    from app.core.pipeline.models import TransportOutcome
    from app.core.pipeline.pipeline import PublishPipeline
    from app.core.pipeline.runtime import BatchState, Counters

    cleanup = AsyncMock()
    pipeline = PublishPipeline(Mock(), case.engine, cleanup=cleanup)
    pipeline._slot_coordinator = AsyncMock()
    case.ctx.auto_cleanup_mode = "delete"
    case.ctx.is_cancelled = lambda: True
    items = [PublishItem(fid, fid + ".jpg", 100, source_type="pikpak") for fid in ("a", "b")]
    outcomes = [TransportOutcome(message_ids=[mid]) for mid in (55, 56)]
    state = BatchState()
    if album:
        with pytest.raises(UploadCancelledError):
            await pipeline._route_album_outcomes(items, outcomes, case.ctx, Counters(2), state, is_pikpak=True)
        pipeline._slot_coordinator.flip_after_group_send.assert_awaited_once_with(
            [(items[0], 55), (items[1], 56)], case.ctx
        )
        assert params()["pending_cleanup_ids"] == ["a", "b"]
    else:
        pipeline._try_backfill = AsyncMock(return_value=None)
        case.engine.send_item = AsyncMock(return_value=outcomes[0])
        with pytest.raises(UploadCancelledError):
            await pipeline._transport_single(items[0], case.ctx, Counters(1), state, is_pikpak=True)
        pipeline._slot_coordinator.reconcile_post_send.assert_awaited_once()
        assert params()["pending_cleanup_ids"] == ["a"]
    cleanup.archive_single_item.assert_not_awaited()


async def test_source_metadata_retries_before_sending(case):
    from app.core.pikpak.taxonomy import PikPakCliTimeoutError, PikPakTransientError

    metadata = {"id": "f", "size": 500}
    source = AsyncMock(side_effect=[PikPakCliTimeoutError(), PikPakTransientError(), metadata])
    case.engine._source_metadata = source
    await case.run()
    assert source.await_count == 3
    before = params()["volume_plans"]
    source.reset_mock()
    source.side_effect = TimeoutError()
    with pytest.raises(RetryableTaskError):
        await case.run()
    assert source.await_count == 3
    assert params()["volume_plans"] == before
    assert len(case.client.requests) == 5


async def test_resume_interrupted_card_without_reupload(case, monkeypatch):
    case.fail["part001"] = TimeoutError()
    with monkeypatch.context() as patch:
        patch.setattr(tg.VolumeDelivery, "card", AsyncMock(side_effect=tg.UploadPausedError()))
        with pytest.raises(tg.UploadPausedError):
            await case.run()
    case.reads.clear()
    for _ in range(2):
        assert (await case.run()).missing_volumes == ["1"]
    assert case.reads == ["part002", "part003", "part004", "part005"]
    assert case.client.messages[100].photo
    assert len(case.client.requests) == 5


async def test_split_probes_url_refreshed_during_upload(case, monkeypatch):
    from app.core.pipeline.engines.pikpak import volume_publish as vp

    case.probe.return_value = (".mp4", True, 40.0, None)
    case.engine._link_provider = AsyncMock(return_value=["fresh"])
    original = vp.stream_fmp4_volume
    upstream = None

    async def stream(*args, **kwargs):
        nonlocal upstream
        if args[2].part_name == "movie.part001.mp4":
            upstream = kwargs["proxy"].provider
            assert upstream._current_url == "link"
            await kwargs["refresh_url"]()
            raise pipe.PartOversizeError(1, 101, 100)
        return await original(*args, **kwargs)

    async def inspect_probe(*args):
        assert upstream._current_url == "fresh"
        return 4

    probe = AsyncMock(side_effect=inspect_probe)
    monkeypatch.setattr(vp, "stream_fmp4_volume", stream)
    monkeypatch.setattr(vp, "nearby_keyframe", probe)
    await case.run()
    url, *args = probe.await_args.args
    assert url.startswith("http://127.0.0.1:") and args == [0, 8, []]
    assert probe.await_count == 1


async def test_keyframe_scan_uses_absolute_end_and_normalizes_pts(monkeypatch):
    probe = AsyncMock(
        side_effect=[
            {"format": {"start_time": "10"}},
            {"packets": [{"pts_time": "74", "flags": "K"}]},
        ]
    )
    monkeypatch.setattr("app.core.volume_timing._probe", probe)
    assert await nearby_keyframe("link", 0, 120, []) == 64
    assert "62.000000%80.000000" in probe.await_args.args
    assert await nearby_keyframe("link", 0, 120, [60]) == 60
    assert probe.await_count == 2


async def test_history_recovery_pages_without_duplicate_send(case):
    case.client.hidden = True
    case.client.action = "lost"
    assert (await case.run()).pending_volumes == ["1"]
    page = [Obj(id=i, document=None) for i in range(300, 200, -1)]
    case.client.get_messages = AsyncMock(side_effect=[page, [case.client.messages[100]]])
    result = await case.run()
    assert result.message_ids == list(range(100, 105))
    assert case.client.get_messages.await_args.kwargs == {"limit": 100, "offset_id": 201}
    assert len(case.client.requests) == 5


async def test_rpc_and_raw_updates_share_only_registered_intents(case):
    from app.db.database import db_cursor
    from app.db.volume_receipts import PREFIX, lookup

    case.client.action = "lost"
    case.client.hidden = True
    await case.run()
    for i in range(8):
        await case.client.observe(types.UpdateMessageID(random_id=-i, id=1))
    with db_cursor() as cursor:
        assert (
            cursor.execute("SELECT count(*) FROM system_settings WHERE key GLOB ?", (PREFIX + "*",)).fetchone()[0] == 1
        )
    plan = params()["volume_plans"]["f"]
    v = plan["volumes"][0]
    update = types.UpdateMessageID(random_id=v["pending"]["random_id"], id=100)
    delivery = tg.VolumeDelivery(case.client, types.InputPeerChannel(123, 0), case.ctx, plan, AsyncMock())
    await delivery.reconcile(v, Obj(updates=[update]))
    persisted = params()["volume_plans"]["f"]
    assert lookup("task", persisted, persisted["volumes"][0]["pending"]) == 100
    assert v["message"]["id"] == 100


@pytest.mark.parametrize("payload", ["{", "[]", '{"pikpak_part_checkpoints":["bad"]}'])
async def test_corrupt_task_checkpoint_is_not_overwritten(case, payload):
    from app.db.database import db_immediate_tx

    with db_immediate_tx() as cur:
        cur.execute("UPDATE task_queue SET params_json=? WHERE id='task'", (payload,))
    with pytest.raises(ValueError, match="拒绝覆盖"):
        Repo.record_part_checkpoint("task", "f", "raw", 2, 100, 1, 123)
    with db_immediate_tx() as cur:
        assert cur.execute("SELECT params_json FROM task_queue WHERE id='task'").fetchone()[0] == payload


async def test_other_unconfirmed_checkpoint_blocks_repair(case):
    from fastapi import HTTPException

    case.fail["part003"] = TimeoutError()
    await case.run()
    cp = {"total_parts": 2, "strategy": "raw", "delivered": {"1": -1}}
    Repo.merge_params("task", {"pikpak_part_checkpoints": {"other": cp}})
    with pytest.raises(HTTPException) as blocked:
        await repair()
    assert blocked.value.status_code == 409
    assert not params().get("volume_repair")


async def test_prefix_repair_disabled_does_not_cache_or_replay(case, monkeypatch):
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak.fmp4 import _stage_with_prefix_repair

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", False)
    original = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    async def stream(uploader, **kw):
        assert uploader.prefix_cache is None
        return await original(uploader, **kw)

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)
    assert len((await case.run()).message_ids) == 5
    uploader = AsyncMock()
    plan = Fmp4PartPlan(1, 2, 0, 4, 4, "1.mp4")
    stage = AsyncMock(side_effect=errors.FilePartMissingError(None, capture=1))
    with pytest.raises(pipe.PartTtlExpiredError):
        await _stage_with_prefix_repair(stage, uploader, Obj(parts=100), {}, case.ctx, plan, time.monotonic(), False)
    uploader.repair_prefix_part.assert_not_awaited()
    assert stage.await_count == 1


async def test_failed_poster_retried_on_resume_without_replaying_video(case, monkeypatch):
    case.fail["part001"] = TimeoutError()
    with monkeypatch.context() as patch:
        patch.setattr(tg, "load_static_poster", lambda: None)
        assert (await case.run()).missing_volumes == ["1"]
    assert params()["volume_plans"]["f"]["volumes"][0]["card_due"]
    case.reads.clear()
    for _ in range(2):
        assert (await case.run()).missing_volumes == ["1"]
    assert not case.reads
    assert len(case.client.requests) == 5 and case.client.messages[104].photo
    assert "card_due" not in params()["volume_plans"]["f"]["volumes"][0]


async def test_slow_volume_precut_then_recover_speed(case, monkeypatch):
    from app.core.fmp4_transfer import SlowVolumeError

    original = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    async def replay(self, **kw):
        name = kw["file_name"].split(".")[1]
        if name == "part002":
            self.transfer.history.record(500, slow=True)
            raise SlowVolumeError("persistent_slow_flow")
        if name == "part003-02":
            self.transfer.history.record(1, slow=False)
        return await original(self, **kw)

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", replay)
    result = await case.run()
    assert case.reads == ["part001", "part002-01", "part002-02", "part003-01", "part003-02", "part004", "part005"]
    assert result.message_ids == list(range(100, 107))
    assert not result.missing_volumes
    assert (await case.run()).message_ids == result.message_ids
    assert len(case.reads) == len(case.client.uploads) == 7


async def test_slow_child_gap_reuses_other_staged_child(case):
    from app.core.fmp4_transfer import SlowVolumeError

    case.fail.update({"part002": SlowVolumeError("stall"), "part002-02": SlowVolumeError("stall")})
    result = await case.run()
    assert result.missing_volumes == ["2.2"] and result.waiting_volumes == ["2.1"]
    assert case.reads == ["part001", "part002", "part002-01", "part002-02", "part003", "part004", "part005"]
    assert result.message_ids == [100, 102, 103, 104]
    await repair()
    case.fail.clear()
    case.reads.clear()
    final = await case.run()
    assert not final.missing_volumes
    assert case.reads == ["part002-02"]
    assert final.message_ids == [100, 105, 106, 102, 103, 104]


async def test_saved_direct_plan_keeps_identity_and_receipts(case, monkeypatch):
    original = eng.Fmp4SplitChannel.__init__

    def old_default(self, **kwargs):
        kwargs["use_paged_proxy"] = False
        original(self, **kwargs)

    with monkeypatch.context() as old:
        old.setattr(eng.Fmp4SplitChannel, "__init__", old_default)
        case.fail["part002"] = UploadCancelledError()
        with pytest.raises(UploadCancelledError):
            await case.run()
    saved = params()["volume_plans"]["f"]
    assert saved["identity"]["paged"] is False
    case.fail.clear()
    case.reads.clear()
    result = await case.run()
    assert result.message_ids == list(range(100, 105))
    assert case.reads == ["part002", "part003", "part004", "part005"]
    assert params()["volume_plans"]["f"]["signature"] == saved["signature"]


@pytest.mark.parametrize("error", [TimeoutError(), errors.TimedOutError(None, "TIMEOUT")])
async def test_ambiguous_assembly_does_not_restart_stream(case, monkeypatch, error):
    original = Telegram.__call__

    async def uncertain(self, req):
        result = await original(self, req)
        if isinstance(req, functions.messages.UploadMediaRequest) and req.media.file == "part001":
            raise error
        return result

    monkeypatch.setattr(Telegram, "__call__", uncertain)
    for _ in range(2):
        outcome = await case.run()
        assert outcome.assembly_volumes == ["1"] and not outcome.pending_volumes
        assert outcome.message_ids == [100, 101, 102, 103]
        assert case.reads == [f"part{i:03}" for i in range(1, 6)]
        assert len(case.client.uploads) == 5
        assert len(case.client.requests) == 4
        assert params()["volume_plans"]["f"]["volumes"][0]["assembly"]["phase"] == "requested"


async def test_assembly_preserves_unrelated_value_error(case, monkeypatch):
    error = ValueError("Request was unsuccessful for another reason")
    assemble = AsyncMock(side_effect=error)
    monkeypatch.setattr(Telegram, "__call__", assemble)
    delivery = tg.VolumeDelivery(case.client, types.InputPeerChannel(123, 0), case.ctx, {"identity": {}}, AsyncMock())
    with pytest.raises(ValueError, match="for another reason") as exc:
        await delivery.upload("part001", {}, "movie.part001.mp4")
    assert exc.value is error
    assemble.assert_awaited_once()


@pytest.mark.parametrize("error", [errors.ServerError(None, "internal"), errors.RpcCallFailError(None)])
async def test_telethon_exhausted_assembly_retries_do_not_restream(case, monkeypatch, error):
    from telethon import TelegramClient
    from telethon.client import users
    from telethon.sessions import MemorySession

    # Exercise the real Telethon retry loop, replacing only the sender and its sleep.
    client = TelegramClient(MemorySession(), 1, "dummy", request_retries=1)
    send = AsyncMock(side_effect=error)
    monkeypatch.setattr(client, "_sender", Obj(send=send))
    monkeypatch.setattr(users, "asyncio", Obj(sleep=AsyncMock()))

    async def assemble(self, req):
        assert isinstance(req, functions.messages.UploadMediaRequest)
        return await client(req)

    monkeypatch.setattr(Telegram, "__call__", assemble)
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda _: [Fmp4PartPlan(1, 1, 0, 40, 40, "old.mp4")])
    assert (await case.run()).assembly_volumes == ["1"]
    assert (await case.run()).assembly_volumes == ["1"]
    assert send.await_count == 2
    assert send.await_args_list[0].args[0] is send.await_args_list[1].args[0]
    assert case.reads == ["part001"]
    assert not case.client.messages


@pytest.mark.parametrize("interrupted", [False, True])
async def test_optional_precut_keeps_original_on_unsafe_or_pause(case, monkeypatch, interrupted):
    from app.core.fmp4_transfer import TransferHistory
    from app.core.pipeline.engines.pikpak import volume_publish as vp
    from app.core.scheduler import UploadPausedError

    probe = AsyncMock(side_effect=UploadPausedError() if interrupted else UnsafeCut("no keyframe"))
    with monkeypatch.context() as prediction:
        prediction.setattr(TransferHistory, "at_risk", Mock(side_effect=[False, True, False, False, False]))
        prediction.setattr(vp, "nearby_keyframe", probe)
        if interrupted:
            with pytest.raises(UploadPausedError):
                await case.run()
        else:
            result = await case.run()
    probe.assert_awaited_once()
    saved = params()["volume_plans"]["f"]["volumes"]
    assert len(saved) == 5
    assert not any(saved[1].get(k) for k in ("needs_cut", "gap", "card"))
    if interrupted:
        assert case.reads == ["part001"]
        result = await case.run()
    assert result.message_ids == list(range(100, 105))
    assert case.reads == [f"part{i:03}" for i in range(1, 6)]


async def test_failed_parent_after_optional_probe_still_requires_durable_cut(case, monkeypatch):
    from app.core.fmp4_transfer import TransferHistory
    from app.core.pipeline.engines.pikpak import volume_publish as vp

    monkeypatch.setattr(TransferHistory, "at_risk", Mock(side_effect=[True, False, False, False, False]))
    probe = AsyncMock(side_effect=UnsafeCut("no keyframe"))
    monkeypatch.setattr(vp, "nearby_keyframe", probe)
    case.fail["part001"] = pipe.PartOversizeError(1, 101, 100)
    result = await case.run()
    assert result.missing_volumes == ["1"]
    assert case.reads.count("part001") == 1
    assert probe.await_count == 2
    assert params()["volume_plans"]["f"]["volumes"][0]["needs_cut"] is True


async def test_optional_precut_preserves_shared_throttle(case, monkeypatch):
    from app.core.fmp4_transfer import TransferHistory
    from app.core.pikpak.taxonomy import PikPakPublishThrottledError
    from app.core.pipeline.engines.pikpak import volume_publish as vp

    monkeypatch.setattr(TransferHistory, "at_risk", Mock(return_value=True))
    monkeypatch.setattr(vp, "nearby_keyframe", AsyncMock(side_effect=PikPakPublishThrottledError(retry_after=60)))
    with pytest.raises(PikPakPublishThrottledError):
        await case.run()
    assert not case.reads
    assert not case.client.requests
    assert not params()["volume_plans"]["f"]["volumes"][0].get("needs_cut")


@pytest.fixture
def fault(case, monkeypatch):
    """One logical volume. Keep real queue routing, input preparation, repair, CAS and delivery."""
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak import volume_publish

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", True)
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda _: [Fmp4PartPlan(1, 1, 0, 40, 40, "old.mp4")])
    # Repeated missing parts enter explicit local recovery. No safe child cut in this fixture.
    cut = AsyncMock(side_effect=UnsafeCut("unsafe"))
    monkeypatch.setattr(volume_publish, "nearby_keyframe", cut)
    case.engine._fetch_engine_thumb.return_value = b"cover"
    refresh = AsyncMock(return_value="new-link")
    monkeypatch.setattr(eng.Fmp4SplitChannel, "refresh_url", refresh)
    state = Obj(
        streams=[],
        stream_inputs=[],
        covers=[],
        repairs=[],
        assemblies=[],
        refresh=refresh,
        cut=cut,
        block=bytes(range(256)) * (pipe.PART_SIZE // 256),
        thumb_errors=[],
        assembly_errors=[],
        repair_error=None,
        repair_result=True,
        stream_errors=[],
    )

    async def stream(uploader, **kw):
        state.streams.append(uploader)
        state.stream_inputs.append(kw["pikpak_url"])
        if state.stream_errors:
            raise state.stream_errors.pop(0)
        assert uploader.prefix_cache == {}
        uploader.prefix_cache[1] = state.block
        uploader.transfer.first_part = time.monotonic()
        uploader.video_width, uploader.video_height = 1280, 720
        uploader.total_emitted_bytes = 24 * pipe.PART_SIZE
        state.file = types.InputFileBig(uploader.file_id, 24, kw["file_name"])
        return state.file, 39

    async def thumb(stream, **kwargs):
        if kwargs.get("file_name") == "placeholder.jpg":
            return "poster"
        state.covers.append(stream.read())
        if state.thumb_errors:
            raise state.thumb_errors.pop(0)
        return "uploaded-thumb"

    original = Telegram.__call__

    async def rpc(self, req):
        if isinstance(req, functions.upload.SaveBigFilePartRequest):
            state.repairs.append(req)
            if state.repair_error:
                raise state.repair_error
            return state.repair_result
        if isinstance(req, functions.messages.UploadMediaRequest) and isinstance(
            req.media, types.InputMediaUploadedDocument
        ):
            state.assemblies.append(req.media)
            if state.assembly_errors:
                raise state.assembly_errors.pop(0)
        return await original(self, req)

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)
    monkeypatch.setattr(case.client, "upload_file", thumb)
    monkeypatch.setattr(Telegram, "__call__", rpc)
    return state


def assert_calls(case, fault, *, streams=1, refreshes=0, covers=1, repairs=0, assemblies=1, posts=1, edits=0):
    assert len(fault.streams) == streams
    assert fault.refresh.await_count == refreshes
    assert fault.covers == [b"cover"] * covers
    assert len(fault.repairs) == repairs
    assert len(fault.assemblies) == assemblies
    assert sum(isinstance(r, functions.messages.SendMediaRequest) for r in case.client.requests) == posts
    assert sum(isinstance(r, functions.messages.EditMessageRequest) for r in case.client.requests) == edits
    budget = fault.streams[-1].transfer
    assert (budget.stream_attempt, budget.thumb_attempts, budget.repair_attempts, budget.assembly_attempts) == (
        streams,
        covers,
        repairs,
        assemblies,
    )
    assert budget.thumb_sent == covers * len(b"cover")


@pytest.mark.parametrize(
    ("failures", "covers", "expected"),
    [
        ([TimeoutError()], 2, "uploaded-thumb"),
        ([errors.TimedOutError(None, "TIMEOUT")], 2, "uploaded-thumb"),
        ([TimeoutError(), ConnectionError()], 2, None),
        ([errors.FilePartMissingError(None, capture=1)], 1, None),
        ([ValueError("Request was unsuccessful 6 time(s)")], 1, None),
    ],
)
async def test_optional_thumbnail_has_its_own_budget(case, fault, failures, covers, expected):
    fault.thumb_errors = list(failures)
    assert (await case.run()).message_ids == [100]
    assert_calls(case, fault, covers=covers)
    assert fault.assemblies[0].thumb == expected
    fault.cut.assert_not_awaited()


async def test_telethon_negative_thumbnail_part_allows_assembly(case, fault, monkeypatch):
    import logging

    from telethon.client.uploads import UploadMethods

    rpc = Telegram.__call__

    async def reject_thumbnail(client, req):
        if isinstance(req, functions.upload.SaveFilePartRequest):
            fault.covers.append(req.bytes)
            return False
        return await rpc(client, req)

    monkeypatch.setattr(Telegram, "__call__", reject_thumbnail)
    monkeypatch.setattr(case.client, "_log", {"telethon.client.uploads": logging.getLogger(__name__)}, raising=False)
    monkeypatch.setattr(case.client, "upload_file", UploadMethods.upload_file.__get__(case.client))
    assert (await case.run()).message_ids == [100]
    assert_calls(case, fault)
    assert fault.assemblies[0].thumb is None


async def test_unrelated_thumbnail_runtime_error_surfaces(case, fault):
    error = RuntimeError("unrelated client failure")
    fault.thumb_errors.append(error)
    with pytest.raises(UnconfirmedPartError) as caught:
        await case.run()
    assert caught.value.__cause__ is error
    assert_calls(case, fault, assemblies=0, posts=0)


@pytest.mark.parametrize(
    "error", [TimeoutError(), ValueError("Request was unsuccessful 6 time(s)"), RuntimeError("503")]
)
async def test_assembly_unknown_is_not_scheduler_retryable(case, fault, error):
    from app.core.scheduler import FatalTaskError

    fault.assembly_errors.append(error)
    if isinstance(error, RuntimeError):
        with pytest.raises(UnconfirmedPartError) as caught:
            await case.run()
        assert isinstance(caught.value, FatalTaskError)
        assert caught.value.__cause__ is error
    else:
        assert (await case.run()).assembly_volumes == ["1"]
    assert (await case.run()).assembly_volumes == ["1"]
    assert_calls(case, fault, posts=0)
    assert "gap" not in params()["volume_plans"]["f"]["volumes"][0]
    assert not params().get("pending_cleanup_ids")


@pytest.mark.parametrize("received", [True, False])
async def test_lost_repair_response_confirms_only_original_input(case, fault, received):
    fault.assembly_errors = [errors.FilePartMissingError(None, capture=1) for _ in range(1 if received else 2)]
    fault.repair_error = TimeoutError()
    result = await case.run()
    assert_calls(case, fault, repairs=1, assemblies=2)
    req = fault.repairs[0]
    assert (req.file_id, req.file_part, req.file_total_parts, req.bytes) == (fault.file.id, 1, 24, fault.block)
    first, second = fault.assemblies
    assert first.file is second.file is fault.file
    assert first.thumb == second.thumb == "uploaded-thumb"
    assert first.attributes == second.attributes
    video, filename = first.attributes
    assert (video.duration, video.w, video.h) == (39, 1280, 720)
    assert filename.file_name == fault.file.name == "movie.part001.mp4"
    assert fault.streams[0].prefix_cache is None
    if received:
        fault.cut.assert_not_awaited()
        assert result.message_ids == [100] and case.client.messages[100].document
    else:
        fault.cut.assert_awaited_once()
        assert result.missing_volumes == ["1"] and case.client.messages[100].photo
        assert not params().get("pending_cleanup_ids")
        assert (await case.run()).missing_volumes == ["1"]
        assert_calls(case, fault, repairs=1, assemblies=2)


async def test_rejected_prefix_repair_returns_to_local_recovery(case, fault, monkeypatch, caplog):
    import time

    base = time.monotonic()
    clock = Mock(side_effect=[base + 11, base + 13, base + 35, base + 38])
    monkeypatch.setattr(tg, "time", Obj(time=time.time, monotonic=clock))
    plans = [Fmp4PartPlan(i, 2, (i - 1) * 20, i * 20, 20, "old.mp4") for i in (1, 2)]
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda _: plans)
    fault.assembly_errors.append(errors.FilePartMissingError(None, capture=1))
    fault.repair_result = False
    with caplog.at_level("INFO", logger="app.core.fmp4_transfer"):
        result = await case.run()
    assert result.missing_volumes == ["1"] and result.message_ids == [101]
    fault.cut.assert_awaited_once()
    assert "reason=repair_rejected" in caplog.text
    failed = next(record.message for record in caplog.records if "result=PartTtlExpiredError" in record.message)
    assert " assembly_s=2.00 " in failed
    assert len(fault.streams) == len(fault.assemblies) == len(case.client.requests) == 2
    assert len(fault.repairs) == fault.refresh.await_count == 1
    rejected, delivered = fault.assemblies
    assert fault.repairs[0].file_id == rejected.file.id != delivered.file.id
    assert case.client.messages[100].photo and case.client.messages[101].document
    assert not params().get("pending_cleanup_ids")


async def test_assembly_timing_measures_last_rpc_without_thumbnail_or_repair(case, fault, monkeypatch, caplog):
    import time

    base = time.monotonic()
    clock = Mock(side_effect=[base + 11, base + 13, base + 35, base + 37])
    monkeypatch.setattr(tg, "time", Obj(time=time.time, monotonic=clock))
    fault.assembly_errors.append(errors.FilePartMissingError(None, capture=1))
    with caplog.at_level("INFO", logger="app.core.fmp4_transfer"):
        assert (await case.run()).message_ids == [100]
    assert_calls(case, fault, repairs=1, assemblies=2)
    assert " assembly_s=2.00 " in caplog.text


async def test_transport_disconnect_still_refreshes_before_confirming(case, fault):
    fault.stream_errors.append(ConnectionError())
    assert (await case.run()).message_ids == [100]
    assert_calls(case, fault, streams=2, refreshes=1)
    original, retried = fault.stream_inputs
    assert original != retried == "new-link"


@pytest.mark.parametrize("phase", ["thumb", "repair", "assembly"])
async def test_post_stream_flood_uses_existing_cooldown(case, fault, phase):
    error = errors.FloodWaitError(None, capture=42)
    if phase == "thumb":
        fault.thumb_errors.append(error)
    elif phase == "repair":
        fault.assembly_errors.append(errors.FilePartMissingError(None, capture=1))
        fault.repair_error = error
    else:
        fault.assembly_errors.append(error)
    with pytest.raises(RetryableTaskError) as caught:
        await case.run()
    assert caught.value.retry_after == 42 and caught.value.is_flood_wait
    assert_calls(case, fault, repairs=int(phase == "repair"), assemblies=int(phase != "thumb"), posts=0)


@pytest.mark.parametrize("pause", [False, True])
async def test_stop_after_ambiguous_repair_does_not_reassemble(case, fault, pause):
    from app.core.scheduler import UploadPausedError

    fault.assembly_errors.append(errors.FilePartMissingError(None, capture=1))
    fault.repair_error = TimeoutError()
    setattr(case.ctx, "is_paused" if pause else "is_cancelled", lambda: bool(fault.repairs))
    with pytest.raises(UploadPausedError if pause else UploadCancelledError):
        await case.run()
    assert_calls(case, fault, repairs=1, posts=0)
    fault.cut.assert_not_awaited()


async def test_rejected_volume_keeps_receipts_continues_and_repairs_in_place(case, monkeypatch):
    original = Telegram.__call__

    async def reject(self, req):
        if isinstance(req, functions.messages.UploadMediaRequest) and req.media.file == "part003":
            raise errors.MediaInvalidError(req)
        return await original(self, req)

    with monkeypatch.context() as patch:
        patch.setattr(Telegram, "__call__", reject)
        result = await case.run()
    assert case.reads == [f"part{i:03}" for i in range(1, 6)]
    assert result.missing_volumes == ["3"] and result.message_ids == [100, 101, 103, 104]
    before = params()["volume_plans"]["f"]["volumes"]
    assert "MediaInvalidError" in before[2]["gap"]
    assert not params().get("pending_cleanup_ids")
    await repair()
    case.reads.clear()
    assert (await case.run()).message_ids == [100, 101, 102, 103, 104]
    assert case.reads == ["part003"]
    assert len(case.client.requests) == 6
    assert isinstance(case.client.requests[-1], functions.messages.EditMessageRequest)
    after = params()["volume_plans"]["f"]["volumes"]
    assert before[:2] + before[3:] == after[:2] + after[3:]


@pytest.mark.parametrize(
    ("error", "category"),
    [
        (errors.PeerIdInvalidError, "permission"),
        (errors.UserBannedInChannelError, "permission"),
        (errors.ChannelInvalidError, "permission"),
        (errors.ChannelPrivateError, "permission"),
        (errors.ChatWriteForbiddenError, "permission"),
        (errors.MsgIdInvalidError, "telegram_send_failed"),
    ],
)
async def test_destination_or_unclassified_rejection_stops_remaining_volumes(case, monkeypatch, error, category):
    from app.core.pikpak.taxonomy import PikPakPublishFatalError

    original = Telegram.__call__

    async def reject(client, req):
        if isinstance(req, functions.messages.UploadMediaRequest) and req.media.file == "part002":
            raise error(req)
        return await original(client, req)

    monkeypatch.setattr(Telegram, "__call__", reject)
    with pytest.raises(PikPakPublishFatalError) as caught:
        await case.run()
    assert caught.value.category == category
    assert isinstance(caught.value.__cause__, error)
    assert case.reads == ["part001", "part002"]
    assert len(case.client.requests) == 1
    saved = params()["volume_plans"]["f"]["volumes"]
    assert saved[0]["message"]["id"] == 100
    assert all("gap" not in volume and "pending" not in volume for volume in saved)
    assert not params().get("pending_cleanup_ids")


@pytest.mark.parametrize(("age", "expected"), [(2670, "repair_window_closed"), (2669, "confirmation_window_closed")])
async def test_prefix_repair_deadlines_use_first_part_age(case, monkeypatch, age, expected):
    from app.config import settings
    from app.core.pipeline.engines.pikpak import fmp4

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", True)
    monkeypatch.setattr(fmp4, "time", Obj(monotonic=Mock(side_effect=[age, 2700, 2700])))
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=AsyncMock(side_effect=TimeoutError()))
    uploader.prefix_cache = {1: b"original"}
    file = types.InputFileBig(uploader.file_id, 24, "clip.mp4")
    plan = Fmp4PartPlan(1, 1, 0, 40, 40, file.name)
    stage = AsyncMock(side_effect=errors.FilePartMissingError(None, capture=1))
    with pytest.raises(pipe.PartTtlExpiredError, match=expected):
        await fmp4._stage_with_prefix_repair(stage, uploader, file, {}, case.ctx, plan, 0, False)
    assert stage.await_count == 1
    assert uploader.client.await_count == int(age < 2670)


@pytest.mark.parametrize("invalid", ["small", "foreign", "miss"])
async def test_prefix_repair_requires_same_big_upload_and_exact_cached_part(case, monkeypatch, invalid):
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak import fmp4

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", True)
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=AsyncMock())
    uploader.prefix_cache = {1: b"original"}
    if invalid == "small":
        file = types.InputFile(uploader.file_id, 3, "clip.mp4", "")
    else:
        file = types.InputFileBig(uploader.file_id + int(invalid == "foreign"), 24, "clip.mp4")
    stage = AsyncMock(side_effect=errors.FilePartMissingError(None, capture=2 if invalid == "miss" else 1))
    plan = Fmp4PartPlan(1, 1, 0, 40, 40, file.name)
    with pytest.raises(pipe.PartTtlExpiredError, match="uncached_part" if invalid == "miss" else "ineligible_input"):
        await fmp4._stage_with_prefix_repair(stage, uploader, file, {}, case.ctx, plan, time.monotonic(), False)
    stage.assert_awaited_once()
    uploader.client.assert_not_awaited()


@pytest.mark.parametrize("field", ["media", "message"])
@pytest.mark.parametrize("cancel_count", [1, 2])
async def test_cancel_during_receipt_write_drains_cas_before_exit(case, monkeypatch, field, cancel_count):
    started, release = asyncio.Event(), asyncio.Event()
    original = case.engine._store.save_volume_plan

    async def delay(task_id, item_id, plan, revision):
        if field in plan["volumes"][0]:
            started.set()
            await release.wait()
        await original(task_id, item_id, plan, revision)

    monkeypatch.setattr(case.engine._store, "save_volume_plan", delay)
    task = asyncio.create_task(case.run())
    try:
        await asyncio.wait_for(started.wait(), timeout=5)
        for attempt in range(cancel_count):
            task.cancel(f"cancel {attempt + 1}")
            await asyncio.sleep(0)
            assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError, match="cancel 1"):
        await task
    assert params()["volume_plans"]["f"]["volumes"][0][field]
    assert len(case.client.requests) == int(field == "message")
    assert (await case.run()).message_ids == list(range(100, 105))
    assert len(case.reads) == len(case.client.requests) == 5


async def test_failed_receipt_write_preserves_cancellation_and_pending_request(case, monkeypatch, caplog):
    started, release = asyncio.Event(), asyncio.Event()
    original = case.engine._store.save_volume_plan

    async def fail_confirmation(task_id, item_id, plan, revision):
        if plan["volumes"][0].get("message"):
            started.set()
            await release.wait()
            raise ValueError("injected receipt CAS failure")
        await original(task_id, item_id, plan, revision)

    with monkeypatch.context() as patch:
        patch.setattr(case.engine._store, "save_volume_plan", fail_confirmation)
        task = asyncio.create_task(case.run())
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            task.cancel("stop publisher")
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError, match="stop publisher"):
            await task
    assert "injected receipt CAS failure" in caplog.text
    first = params()["volume_plans"]["f"]["volumes"][0]
    assert first["pending"]["random_id"] == case.client.requests[0].random_id
    assert "message" not in first
    assert (await case.run()).message_ids == list(range(100, 105))
    assert len(case.reads) == len(case.client.requests) == 5


def first_volume():
    return params()["volume_plans"]["f"]["volumes"][0]


@pytest.mark.parametrize("point", ["uploaded", "requested", "media", "pending", "message"])
@pytest.mark.parametrize("committed", [True, False])
async def test_crash_at_journal_boundary(case, fault, monkeypatch, point, committed):
    """Simulate process death on either side of the SQLite COMMIT, including a lost write response."""
    original = case.engine._store.save_volume_plan

    async def crash(task_id, item_id, plan, revision):
        v = plan["volumes"][0]
        phase = v.get("assembly", {}).get("phase") or next((k for k in ("message", "pending", "media") if k in v), None)
        if phase != point or committed:
            await original(task_id, item_id, plan, revision)
        if phase == point:
            raise asyncio.CancelledError("process stopped")

    with monkeypatch.context() as patch:
        patch.setattr(case.engine._store, "save_volume_plan", crash)
        with pytest.raises(asyncio.CancelledError):
            await case.run()
    if point == "uploaded":
        assert not fault.covers
    if point in ("uploaded", "requested"):
        assert not fault.assemblies
    if point != "message":
        assert not case.client.requests
    # Use a fresh handler. Only the durable request and the simulated channel survive.
    del case.client._volume_updates
    result = await case.run()
    if point == "uploaded" and not committed:
        # Nothing after the stream was ever committed or sent.
        assert len(fault.streams) == 2 and result.message_ids == [100]
        return
    assert len(fault.streams) == 1
    if point in ("uploaded", "requested") or (point == "media" and not committed):
        assert result.assembly_volumes == ["1"]
        assert not case.client.requests
        assert not (await TaskLifecycleService.get_unconfirmed_parts("task")).parts
        assert not params().get("pending_cleanup_ids")
    elif point == "pending" and committed:
        assert result.pending_volumes == ["1"] and not case.client.requests
    else:
        assert result.message_ids == [100]
        assert len(case.client.requests) == len(fault.assemblies) == 1
        history = Mock()
        for _ in range(2):
            assert Repo.commit_pikpak_item_published(
                "task", clear_checkpoint_fid="f", record_history_fn=history, add_pending_cleanup_ids=["f"]
            )
        history.assert_called_once()
        assert params()["pending_cleanup_ids"] == ["f"]


@pytest.mark.parametrize(
    "mode", ["off", "enabled", "backward", "expired", "timeout", "invalid", "unbounded", "more_retries"]
)
async def test_original_input_recovery_is_bounded(case, fault, monkeypatch, mode):
    from app.config import settings
    from app.core.pipeline.engines.pikpak import volume_input

    fault.assembly_errors.append(TimeoutError())
    assert (await case.run()).assembly_volumes == ["1"]
    state = first_volume()["assembly"]
    assert state["file_id"] == fault.file.id and state["parts"] == 24 and state["size"] == 24 * pipe.PART_SIZE
    assert state["reserved"] == 6 and state["generation"] == 1
    assert state["attributes"][0]["duration"] == 39
    assert "thumb" not in state
    assert not (await TaskLifecycleService.get_unconfirmed_parts("task")).parts
    dto = TaskResponse.model_validate(Repo.get_by_id("task"))
    assert dto.volume_gaps[0].assembly and not dto.volume_gaps[0].pending
    assert str(fault.file.id) not in dto.model_dump_json()
    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", mode != "off")
    if mode in ("backward", "expired"):
        now = state["confirmed_at"] + (-1 if mode == "backward" else 2400)
        monkeypatch.setattr(volume_input, "time", Obj(time=lambda: now))
    if mode == "timeout":
        fault.assembly_errors.append(TimeoutError())
    if mode == "invalid":
        fault.assembly_errors.append(errors.FilePartMissingError(None, capture=3))
    if mode in ("unbounded", "more_retries"):
        case.client._request_retries = -1 if mode == "unbounded" else 6
    for _ in range(2):
        result = await case.run()
        if mode == "backward":
            assert first_volume()["assembly"]["clock_rollback"] is True
            now = state["updated_at"] + 1
        if mode == "enabled":
            assert result.message_ids == [100]
            assert "assembly" not in first_volume()
        elif mode == "invalid":
            assert result.missing_volumes == ["1"] and not result.message_ids
        else:
            assert result.assembly_volumes == ["1"] and not case.client.requests
    assert len(fault.streams) == len(fault.covers) == 1
    assert len(fault.assemblies) == (2 if mode in ("enabled", "timeout", "invalid") else 1)
    assert all(x.file == fault.file and x.attributes == fault.assemblies[0].attributes for x in fault.assemblies)
    fault.refresh.assert_not_awaited()


async def test_explicit_release_is_single_volume_and_versioned(case, fault):
    from fastapi import HTTPException

    from app.api.tasks import release_assembly
    from app.db.database import db_immediate_tx
    from app.models.task import ReleaseAssemblyRequest
    from app.services.task_lifecycle_service import _volume_retry_patch

    fault.assembly_errors.append(TimeoutError())
    await case.run()
    Repo.update_status("task", "failed")
    row = Repo.get_by_id("task")
    with pytest.raises(HTTPException):
        _volume_retry_patch(row, True, "failed")
    with pytest.raises(ValueError, match="尚未全部确认"):
        Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")
    assert "task" not in Repo.clear_finished()
    request = ReleaseAssemblyRequest(file_id="f", volume_key="1", expected_updated_at=row["updated_at"])
    assert not Repo.release_assembly("task", "f", "2", row["updated_at"])
    original = first_volume()["assembly"]
    with db_immediate_tx() as cursor:
        cursor.execute("UPDATE task_queue SET updated_at=updated_at+1 WHERE id='task'")
    with pytest.raises(HTTPException) as stale:
        await release_assembly("task", request)
    assert stale.value.status_code == 409 and first_volume()["assembly"] == original
    request.expected_updated_at = Repo.get_by_id("task")["updated_at"]
    assert (await release_assembly("task", request)).task_id == "task"
    assert (await case.run()).missing_volumes == ["1"] and len(fault.streams) == 1
    await repair()
    assert (await case.run()).message_ids == [100]
    assert len(fault.streams) == first_volume()["generation"] == 2


async def test_early_update_survives_reconnect_only_for_registered_sender(case):
    from app.db.account_repository import SystemSettingsRepository
    from app.db.volume_receipts import PREFIX, UNTRUSTED, lookup, record_update

    case.client.action = "lost"
    case.client.hidden = True
    await case.run()
    plan = params()["volume_plans"]["f"]
    op = plan["volumes"][0]["pending"]
    rid = op["random_id"]
    before = Repo.get_by_id("task")["updated_at"]
    record_update(42, rid, 111)
    early = tg.observe_message_ids(Telegram())
    await early.receive(types.UpdateMessageID(random_id=rid, id=100))
    assert not lookup("task", plan, op)
    await early.bind(41)
    assert lookup("task", plan, op) == 100
    await early.receive(types.UpdateMessageID(random_id=rid, id=100))
    assert lookup("task", plan, op) == 100
    assert Repo.get_by_id("task")["updated_at"] == before
    assert not any(key.startswith(PREFIX) for key in SystemSettingsRepository.get_all_grouped()["all_settings"])
    del case.client._volume_updates
    case.reads.clear()
    assert (await case.run()).message_ids == list(range(100, 105))
    assert not case.reads and len(case.client.requests) == 5
    record_update(41, rid, 100)
    assert lookup("task", plan, op) == UNTRUSTED


@pytest.mark.parametrize("conflict", ["mapping", "peer", "caption", "duplicate", "limit"])
async def test_conflicting_evidence_never_posts_again(case, conflict):
    case.client.action = "lost"
    case.client.hidden = True
    assert (await case.run()).pending_volumes == ["1"]
    op = first_volume()["pending"]
    msg = case.client.messages[100]
    if conflict in ("mapping", "peer", "caption"):
        for mid in [100, 105, 100] if conflict == "mapping" else [100]:
            await case.client.observe(types.UpdateMessageID(random_id=op["random_id"], id=mid))
        if conflict == "peer":
            msg.peer_id = types.PeerChannel(456)
        elif conflict == "caption":
            msg.message = "modified"
    elif conflict == "duplicate":
        case.client.hidden = False
        case.client.messages[105] = Obj(**{**vars(msg), "id": 105})
    else:
        pages = [[Obj(id=i, document=None) for i in range(n, n - 100, -1)] for n in range(1100, 100, -100)]
        pages[-1][0] = msg
        case.client.get_messages = AsyncMock(side_effect=pages)
    assert (await case.run()).pending_volumes == ["1"]
    assert first_volume()["pending"] == op
    assert len(case.reads) == len(case.client.requests) == 5


async def test_stale_recovery_cannot_commit_or_send(case, fault, monkeypatch):
    from app.config import settings

    fault.assembly_errors.append(TimeoutError())
    await case.run()
    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", True)
    original = case.engine._store.save_volume_plan

    async def competing_write(task_id, fid, plan, revision):
        other = params()["volume_plans"][fid]
        await original(task_id, fid, other, revision)
        await original(task_id, fid, plan, revision)

    monkeypatch.setattr(case.engine._store, "save_volume_plan", competing_write)
    with pytest.raises(UnconfirmedPartError):
        await case.run()
    assert first_volume()["assembly"]["attempts"] == len(fault.assemblies) == 1
    assert not case.client.requests


async def test_edit_unknown_never_overwrites_a_manual_change(case):
    case.fail["part001"] = TimeoutError()
    await case.run()
    await repair()
    case.fail.clear()
    case.client.action = errors.MessageNotModifiedError(None)
    assert (await case.run()).pending_volumes == ["1"]
    op = first_volume()["pending"]
    assert op["random_id"] is None and op["edit"] == 100
    case.client.messages[100].message = "manual"
    Repo.update_status("task", "failed")
    assert Repo.reconcile_unconfirmed_part("task", "f", 1, Repo.get_by_id("task")["updated_at"], None, "1")
    assert (await case.run()).pending_volumes == ["1"]
    assert len(case.client.requests) == 6 and case.client.messages[100].message == "manual"


async def test_unversioned_request_keeps_identity_on_upgrade(case):
    from app.db.database import db_immediate_tx
    from app.db.volume_receipts import PREFIX

    case.client.hidden = True
    case.client.action = "lost"
    await case.run()
    state = params()
    plan = state["volume_plans"]["f"]
    del plan["journal_version"]
    v = plan["volumes"][0]
    op = v["pending"]
    del op["binding"]
    op["caption"] = v["request"]["scope"][1] = case.client.messages[100].message = "[01/05] movie.mp4"
    with db_immediate_tx() as cursor:
        cursor.execute("DELETE FROM system_settings WHERE key GLOB ?", (PREFIX + "*",))
    Repo.merge_params("task", state)
    assert (await case.run()).pending_volumes == ["1"]
    assert first_volume()["pending"]["random_id"] == op["random_id"]
    await case.client.observe(types.UpdateMessageID(random_id=op["random_id"], id=100))
    assert (await case.run()).message_ids == list(range(100, 105))
    assert len(case.client.requests) == len(case.reads) == 5
    assert params()["volume_plans"]["f"]["signature"] == plan["signature"]


async def test_two_concurrent_tasks_cannot_share_an_intent(case):
    import copy

    from app.db.volume_receipts import UNTRUSTED, lookup, record_update

    case.client.hidden = True
    case.client.action = "lost"
    await case.run()
    plan = params()["volume_plans"]["f"]
    op = plan["volumes"][0]["pending"]
    Repo.create("other", "pikpak_publish", {}, status="running")
    copy_plan = copy.deepcopy(plan)
    copy_plan["revision"] = 0
    with pytest.raises(ValueError, match="已被占用"):
        Repo.save_volume_plan("other", "f", copy_plan, 0)
    assert not Repo.get_by_id("other")["params"].get("volume_plans")
    record_update(41, op["random_id"], 100)
    assert lookup("task", plan, op) == 100
    assert lookup("other", copy_plan, op) == UNTRUSTED
    Repo.update_status("task", "cancelled")
    assert "task" not in Repo.clear_finished()
    assert lookup("task", plan, op) == 100
    assert Repo.delete("task")
    assert lookup("task", plan, op) == UNTRUSTED


async def test_child_assembly_preserves_verified_ranges_and_directory(case, monkeypatch):
    original = Telegram.__call__
    case.fail["part002"] = pipe.PartOversizeError(2, 101, 100)

    async def timeout(client, req):
        if isinstance(req, functions.messages.UploadMediaRequest) and req.media.file == "part002-01":
            raise TimeoutError
        return await original(client, req)

    with monkeypatch.context() as patch:
        patch.setattr(Telegram, "__call__", timeout)
        result = await case.run()
    children = params()["volume_plans"]["f"]["volumes"][-2:]
    assert children[0]["assembly"]["ranges"] == {"v0": [8, 12]}
    assert result.assembly_volumes == ["2.1"] and children[1]["media"]
    assert "组装待处理" in case.client.messages[101].message
    case.reads.clear()
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as conflict:
        await repair()
    assert conflict.value.status_code == 409
    assert result.waiting_volumes == ["2.2"]
    assert (await case.run()).assembly_volumes == ["2.1"]
    assert not case.reads
    Repo.update_status("task", "failed")
    assert Repo.release_assembly("task", "f", "2.1", Repo.get_by_id("task")["updated_at"])
    await repair()
    result = await case.run()
    assert not (result.assembly_volumes or result.missing_volumes or result.unfinished_directories)
    assert case.reads == ["part002-01"]
    assert "2/2" in case.client.messages[101].message


async def test_recovery_rejects_input_substitution_and_budget_reset(case, fault):
    from app.volume_plan import input_binding

    fault.assembly_errors.append(TimeoutError())
    await case.run()
    for key in ("file_id", "reserved"):
        plan = params()["volume_plans"]["f"]
        v = plan["volumes"][0]
        v["assembly"][key] = 0
        v["input_binding"] = input_binding(plan, v)
        with pytest.raises(ValueError, match="组装输入"):
            Repo.save_volume_plan("task", "f", plan, plan["revision"])
    assert first_volume()["assembly"]["file_id"] == fault.file.id


async def test_same_document_in_another_publication_is_not_a_receipt(case):
    case.client.action = "lost"
    case.client.hidden = True
    await case.run()
    msg = case.client.messages.pop(100)
    token = params()["volume_plans"]["f"]["token"]
    other_token = f"{int(token, 16) ^ 1:012x}"
    assert msg.message.endswith(f"\n#{token}_1")
    other = Obj(**{**vars(msg), "id": 333, "message": msg.message.replace(token, other_token)})
    case.client.messages[333] = other
    case.client.hidden = False
    assert (await case.run()).pending_volumes == ["1"]
    case.client.messages[100] = msg
    assert (await case.run()).message_ids == list(range(100, 105))
    assert len(case.client.requests) == 5


async def test_first_edit_does_not_overwrite_changed_poster(case):
    case.fail["part001"] = TimeoutError()
    await case.run()
    await repair()
    case.fail.clear()
    case.client.messages[100].message = "manually edited"
    with pytest.raises(UnconfirmedPartError, match="已停止编辑"):
        await case.run()
    assert first_volume()["media"] and not first_volume().get("pending")
    assert len(case.client.requests) == 5


async def test_conflicting_receipt_requires_verified_selection_and_atomic_commit(case, monkeypatch):
    from app.db import task_repository, volume_receipts

    case.client.action = "lost"
    case.client.hidden = True
    await case.run()
    plan = params()["volume_plans"]["f"]
    op = first_volume()["pending"]
    for mid in (100, 199):
        volume_receipts.record_update(41, op["random_id"], mid)
    Repo.update_status("task", "failed")
    msg = case.client.messages[100]
    for selected in (None, 199, 100):
        assert Repo.reconcile_unconfirmed_part("task", "f", 1, Repo.get_by_id("task")["updated_at"], selected, "1")
        if selected == 100:
            case.client.messages[100] = Obj(**{**vars(msg), "peer_id": types.PeerChannel(456)})
        assert (await case.run()).pending_volumes == ["1"]
        assert volume_receipts.lookup("task", plan, op) == volume_receipts.CONFLICT

    case.client.messages[100] = msg

    def interrupted(*args):
        volume_receipts.sync_intents(*args)
        raise ValueError("abort after intent retirement")

    with monkeypatch.context() as patch:
        patch.setattr(task_repository, "sync_intents", interrupted)
        with pytest.raises(UnconfirmedPartError):
            await case.run()
    assert volume_receipts.lookup("task", plan, op) == volume_receipts.CONFLICT
    assert first_volume()["pending"]["reviewed_id"] == 100
    assert (await case.run()).message_ids == list(range(100, 105))
    assert volume_receipts.lookup("task", plan, op) == volume_receipts.UNTRUSTED
    assert len(case.reads) == len(case.client.requests) == 5


@pytest.mark.parametrize("evidence", ["deleted", "ambiguous", "other_id", "other_peer", "left", "pending", "refused"])
async def test_deleted_card_requires_positive_evidence_before_appending(case, monkeypatch, evidence):
    case.fail["part001"] = TimeoutError()
    await case.run()
    await repair()
    case.fail.clear()
    if evidence == "pending":
        case.client.action = TimeoutError()
        assert (await case.run()).pending_volumes == ["1"]
        Repo.update_status("task", "failed")
        assert Repo.reconcile_unconfirmed_part("task", "f", 1, Repo.get_by_id("task")["updated_at"], None, "1")
    if evidence != "refused":
        del case.client.messages[100]
    case.client.get_entity = AsyncMock(
        return_value=types.Channel(123, "target", types.ChatPhotoEmpty(), None, left=evidence == "left")
    )
    original = Telegram.__call__

    async def rpc(client, req):
        if isinstance(req, functions.channels.GetMessagesRequest):
            assert req.channel.channel_id == 123 and req.id == [types.InputMessageID(100)]
            empty = types.MessageEmpty(
                199 if evidence == "other_id" else 100, types.PeerChannel(456 if evidence == "other_peer" else 123)
            )
            return Obj(messages=[] if evidence == "ambiguous" else [empty])
        if isinstance(req, functions.messages.EditMessageRequest):
            assert evidence == "refused"
            del client.messages[100]
            raise errors.MessageIdInvalidError(req)
        if isinstance(req, functions.messages.SendMediaRequest):
            assert "card" not in first_volume()
            assert first_volume()["pending"]["random_id"] == req.random_id
        return await original(client, req)

    monkeypatch.setattr(Telegram, "__call__", rpc)
    if evidence in ("deleted", "refused"):
        result = await case.run()
        assert set(result.message_ids) == set(range(101, 106))
        assert first_volume()["message"]["id"] == 105 and "card" not in first_volume()
        assert isinstance(case.client.requests[-1], functions.messages.SendMediaRequest)
        assert len(case.client.requests) == 6
    elif evidence == "pending":
        assert (await case.run()).pending_volumes == ["1"]
        assert first_volume()["pending"]["edit"] == 100
        case.client.get_entity.assert_not_awaited()
        assert len(case.client.requests) == 6
    else:
        with pytest.raises(UnconfirmedPartError, match="已停止编辑"):
            await case.run()
        assert first_volume()["card"]["id"] == 100
        assert len(case.client.requests) == 5
    assert case.client.uploads.count("part001") == 1


async def test_deleted_card_can_be_replaced_by_one_directory(case, monkeypatch):
    case.fail["part001"] = TimeoutError()
    await case.run()
    del case.client.messages[100]
    case.client.get_entity = AsyncMock(return_value=types.Channel(123, "target", types.ChatPhotoEmpty(), None))
    original = Telegram.__call__

    async def rpc(client, req):
        if isinstance(req, functions.channels.GetMessagesRequest):
            return Obj(messages=[types.MessageEmpty(100, None)])
        return await original(client, req)

    monkeypatch.setattr(Telegram, "__call__", rpc)
    await repair()
    case.fail["part001"] = pipe.PartOversizeError(1, 101, 100)
    result = await case.run()
    assert len(result.message_ids) == 6 and not result.unfinished_directories
    directory = first_volume()["card"]["id"]
    assert directory != 100 and "2/2" in case.client.messages[directory].message
    assert sum(bool(msg.photo) for msg in case.client.messages.values()) == 1
    assert all(getattr(req, "id", None) != 100 for req in case.client.requests)


async def test_startup_drain_is_independent_but_reconciliation_waits(monkeypatch):
    import app.core.client_manager as cm
    from tests._cm_seed import build_default_account

    client = Telegram()
    client.session = Obj(dc_id=1)
    client.is_connected = Mock(return_value=True)
    client.is_user_authorized = AsyncMock(return_value=True)
    account = build_default_account(client, auth_state="UNAUTHENTICATED")
    client.get_me = AsyncMock(return_value=Obj(id=41))
    account.user_id = 41
    monkeypatch.setattr(cm, "AccountRepository", Mock())
    monkeypatch.setattr(cm, "_resolve_session_target_sync", lambda _: "test")
    observer = tg.observe_message_ids(client)
    await observer.receive(types.UpdateMessageID(random_id=42, id=100))
    release = asyncio.Event()

    async def slow_write(sender, rid, mid):
        assert (sender, rid, mid) == (41, 42, 100)
        await release.wait()

    observer.persist = AsyncMock(side_effect=slow_write)
    await asyncio.wait_for(account.connect(require_session_file=True), timeout=2)
    assert account.auth_state == "AUTHENTICATED" and account.client is client
    waiter = asyncio.create_task(observer.bind(41))
    await asyncio.sleep(0)
    assert not waiter.done()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    release.set()
    await observer.bind(41)
    observer.persist.assert_awaited_once_with(41, 42, 100)


async def test_release_and_review_accept_only_canonical_volume_keys():
    from pydantic import ValidationError

    from app.models.task import ReconcilePartRequest, ReleaseAssemblyRequest

    for model, extra in ((ReleaseAssemblyRequest, {}), (ReconcilePartRequest, {"part_index": 1, "msg_id": None})):
        for key in ("1", "10.1", "23.2", "1.3", "1.4", "1.1.2"):
            assert model(file_id="f", volume_key=key, expected_updated_at=1, **extra).volume_key == key
        for key in ("", "0", "01", "-1", "1.0", "1.5", "1.1.2.1", " 1", "1 "):
            with pytest.raises(ValidationError):
                model(file_id="f", volume_key=key, expected_updated_at=1, **extra)


@pytest.fixture
def multi(case, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 3)
    case.probe.return_value = (".mp4", True, 40.0, list(range(1, 40)))
    case.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    return case


def nodes():
    return {v["key"]: v for v in params()["volume_plans"]["f"]["volumes"]}


async def test_required_split_survives_probe_timeout_and_realigns_before_retry(multi, monkeypatch):
    from app.core.pipeline.engines.pikpak import volume_publish as vp

    # Blind join on an oversized root. The first two roots already have durable receipts.
    plans = [Fmp4PartPlan(i, 5, (i - 1) * 8, i * 8, 8, "old.mp4", is_blind=i == 4) for i in range(1, 6)]
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: plans)
    probe = AsyncMock(side_effect=[TimeoutError(), TimeoutError(), 23.0])
    monkeypatch.setattr(vp, "probe_keyframe_before", probe)
    with pytest.raises(RetryableTaskError, match="盲切边界"):
        await multi.run()
    saved = nodes()
    assert saved["3"]["needs_cut"] is True and "gap" not in saved["3"]
    assert multi.reads == ["part001", "part002", "part003"]
    assert not (await multi.run()).missing_volumes
    assert multi.reads.count("part003") == 1
    assert probe.await_count == 3
    final = nodes()
    assert final["3"]["spec"]["end_sec"] == final["4"]["spec"]["start_sec"] == 23.0
    assert "needs_cut" not in final["3"] and final["3.3"]["message"]
    assert [final[k] for k in ("1", "2")] == [saved[k] for k in ("1", "2")]


@pytest.mark.parametrize("fault", ["once", "persistent", "throttled", "partial"])
async def test_blind_proxy_retry_respects_global_errors_and_preserves_join(case, monkeypatch, fault):
    from app.core.pikpak.taxonomy import PikPakPublishThrottledError
    from app.core.pipeline.engines.pikpak import volume_publish as vp
    from app.core.stream_chunk_provider import ChunkFetchTransientError, PikPakThrottledError

    proxy = Obj(read_error=None, set_backpressure=Mock(), end_read=AsyncMock())
    publisher = vp.VolumePublisher(Obj(context=case.ctx, item=Obj(item_id="f"), proxy=proxy), None, None, None)
    calls = 0

    async def probe(*_args):
        nonlocal calls
        calls += 1
        assert proxy.read_error is None
        if fault == "throttled":
            proxy.read_error = PikPakThrottledError("cooldown", retry_after=60)
            raise TimeoutError
        if calls == 1 or fault == "persistent":
            proxy.read_error = ChunkFetchTransientError("interrupted")
            if fault == "partial":
                return None
            raise UnsafeCut("short read")
        return 7.0

    monkeypatch.setattr(vp, "probe_keyframe_before", probe)
    if fault in ("once", "partial"):
        assert await publisher._probe_blind_right_cut("1", "mock", 6, 8) == 7
    else:
        error = PikPakPublishThrottledError if fault == "throttled" else RetryableTaskError
        with pytest.raises(error):
            await publisher._probe_blind_right_cut("1", "mock", 6, 8)
    assert calls == proxy.end_read.await_count == (1 if fault == "throttled" else 2)


async def test_blind_probe_rejects_reversed_window_before_read(monkeypatch):
    from app.core import volume_timing

    probe = AsyncMock()
    monkeypatch.setattr(volume_timing, "_probe", probe)
    with pytest.raises(UnsafeCut, match="探测区间无效"):
        await volume_timing.probe_keyframe_before("mock", low=2, high=1)
    probe.assert_not_called()


@pytest.mark.parametrize("header", [None, {"start_time": "nan"}, {"start_time": "0"}])
async def test_blind_probe_needs_verified_keyframe(monkeypatch, header):
    from app.core import volume_timing

    monkeypatch.setattr(volume_timing, "_probe", AsyncMock(side_effect=[{"format": header}, {"packets": []}]))
    with pytest.raises(UnsafeCut):
        await volume_timing.probe_keyframe_before("mock", 1, 1)


@pytest.fixture
def sized(multi, monkeypatch):
    import time

    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SIZING", "apply")
    multi.fail.clear()
    plans = eng.Fmp4SplitChannel.plan_volumes
    original = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    def realistic_cap(channel):
        # The fixture's 100-byte routing threshold is smaller than sidx alone.
        channel.threshold = 200 * 1024**2
        return plans(channel)

    async def replay(self, **kw):
        budget = self.transfer
        first = "part001." in kw["file_name"]
        age = multi.seconds if first else 10
        start = budget.started = budget.first_part = time.monotonic() - age
        if first:
            for t in range(0, 395, 5):
                budget.media_s = 8 * t / age
                budget.emitted = int(100 * 1024**2 * t / age)
                budget.confirmed = max(0, budget.emitted - pipe.PART_SIZE)
                budget.check(start + t)
        budget.emitted = budget.confirmed = 100 * 1024**2
        return await original(self, **kw)

    multi.seconds = 2100
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", realistic_cap)
    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", replay)
    return multi


@pytest.mark.parametrize("mode", ["off", "observe", "apply"])
async def test_preflight_sizing_modes_and_fast_children(sized, monkeypatch, mode, caplog):
    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SIZING", mode)
    with caplog.at_level("INFO", logger="app.core"):
        result = await sized.run()
    assert not result.missing_volumes
    assert len(result.message_ids) == (6 if mode == "apply" else 5)
    assert ("suggested_parts=2" in caplog.text) == (mode != "off")
    assert ("applied_parts=2" in caplog.text) == (mode == "apply")
    assert sized.reads[-3:] == ["part003", "part004", "part005"]
    if mode == "apply":
        assert sized.reads[:3] == ["part001", "part002-01", "part002-02"]
    else:
        assert sized.reads[:2] == ["part001", "part002"]


async def test_cold_slow_prediction_saved_before_child_and_resumed_while_off(sized, monkeypatch):
    from app.config import settings

    sized.seconds = 3003
    sized.fail["part001-02"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await sized.run()
    before = nodes()
    assert len(before) == 7 and before["1.1"]["media"]
    assert before["1.1"]["spec"]["end_sec"] == before["1.2"]["spec"]["start_sec"] == 4
    monkeypatch.setattr(settings, "PIKPAK_FMP4_SIZING", "off")
    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 0)
    sized.fail.clear()
    result = await sized.run()
    assert len(result.message_ids) == 6 and not result.missing_volumes
    assert sized.reads.count("part001-01") == 1 and "part001" not in sized.reads
    assert sized.probe.await_count == 1


async def test_sizing_does_not_reinterpret_older_n_way_journal(sized, monkeypatch):
    from app.config import settings

    with monkeypatch.context() as old:
        old.setattr(settings, "PIKPAK_FMP4_SIZING", "off")
        sized.fail["part001"] = UploadCancelledError()
        with pytest.raises(UploadCancelledError):
            await sized.run()
    assert "sizing_version" not in params()["volume_plans"]["f"]["identity"]
    sized.fail.clear()
    assert len((await sized.run()).message_ids) == 5
    assert len(nodes()) == 5


@pytest.mark.parametrize("mode", ["off", "observe", "apply"])
async def test_sizing_keeps_manual_repair_scoped_to_selected_gap(sized, mode, monkeypatch):
    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SIZING", mode)
    sized.fail.update(part001=TimeoutError(), part003=UploadCancelledError())
    with pytest.raises(UploadCancelledError):
        await sized.run()
    sized.fail.clear()
    sized.reads.clear()
    await repair()
    result = await sized.run()
    assert result.unfinished_volumes == ["3", "4", "5"]
    assert sized.reads == ["part001"] and len(nodes()) == 5


@pytest.mark.parametrize("refreshed", [False, True])
async def test_sizing_probe_rechecks_link_before_committing_cuts(sized, monkeypatch, refreshed):
    from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher

    sized.probe.return_value = (".ts", False, 40.0, None)

    async def probe(publisher, low, high, cached, *, single):
        assert single and not cached and (low, high) == (8, 16)
        if refreshed:
            publisher.ch.proxy.provider.expired_links += 1
        return [12.0]

    monkeypatch.setattr(VolumePublisher, "probe_cuts", probe)
    result = await sized.run()
    assert not result.missing_volumes
    if refreshed:
        assert len(nodes()) == 5 and sized.reads[1] == "part002"
        assert "needs_cut" not in nodes()["2"]
    else:
        assert sized.reads[1:3] == ["part002-01", "part002-02"]
        assert nodes()["2.1"]["spec"]["end_sec"] == 12.0


async def test_no_safe_cue_keeps_original_and_probe_is_bounded(sized, monkeypatch):
    from app.core.pipeline.engines.pikpak import volume_publish

    sized.probe.return_value = (".ts", False, 40.0, None)
    probe = AsyncMock(side_effect=UnsafeCut("no keyframe"))
    monkeypatch.setattr(volume_publish, "nearby_keyframe", probe)
    sized.seconds = 3003
    result = await sized.run()
    assert len(result.message_ids) == 5 and len(nodes()) == 5
    assert probe.await_count == 1 and probe.await_args.args[0].startswith("http://127.0.0.1")


@pytest.mark.parametrize("count", [2, 3, 4])
@pytest.mark.parametrize("staged", [0, 1])
async def test_n_way_restart_preserves_order_and_scope(multi, monkeypatch, count, staged):
    from app.config import settings

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", count)
    multi.fail[f"part003-{staged + 1:02}"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await multi.run()
    saved = nodes()
    assert len(saved) == 5 + count
    assert saved["3"]["directory"]
    assert len(multi.client.messages) == 2
    assert [k for k, v in saved.items() if v.get("media") and v["parent"]] == (["3.1"] if staged else [])
    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 0)
    multi.fail.clear()
    multi.reads.clear()
    result = await multi.run()
    assert multi.reads == [*(f"part003-{i:02}" for i in range(staged + 1, count + 1)), "part004", "part005"]
    assert len(result.message_ids) == count + 4
    current = nodes()
    for k in ("1", "2", "4", "5"):
        assert current[k]["spec"] == saved[k]["spec"]
    assert current["1"] == saved["1"]
    card = current["3"]["card"]
    assert f"已补齐 {count}/{count}" in card["caption"]
    for i in range(1, count + 1):
        msg = current[f"3.{i}"]["message"]
        assert f"{i}/{count}]" in msg["caption"]
        assert msg["link"] in card["caption"]
    assert (await multi.run()).message_ids == result.message_ids
    history = Mock()
    for _ in range(2):
        assert Repo.commit_pikpak_item_published(
            "task", clear_checkpoint_fid="f", record_history_fn=history, add_pending_cleanup_ids=["f"]
        )
    history.assert_called_once()
    assert not params()["volume_plans"] and params()["pending_cleanup_ids"] == ["f"]
    mapping = params()["volume_history"]["f"]["messages"]
    assert mapping["3"]["card"]["id"] == card["id"] and "access_hash" not in str(mapping)


@pytest.mark.parametrize("again", [False, True])
async def test_middle_gap_reuses_both_neighbors_and_only_replaces_selected_leaf(multi, again):
    multi.fail["part003-02"] = TimeoutError()
    result = await multi.run()
    assert result.missing_volumes == ["3.2"]
    assert result.waiting_volumes == ["3.1", "3.3"]
    original = nodes()
    assert original["5"]["message"]
    assert "已有媒体，等待验证" in original["3"]["card"]["caption"]
    assert [v.volume for v in TaskResponse.model_validate(Repo.get_by_id("task")).volume_gaps if v.waiting] == [
        "3.1",
        "3.3",
    ]
    multi.reads.clear()
    multi.fail.clear()
    if again:
        multi.fail["part003-02"] = pipe.PartOversizeError(3, 101, 100)
    await repair()
    assert params()["volume_repair"] == {"f": ["3.2"]}
    result = await multi.run()
    assert not (result.missing_volumes or result.waiting_volumes or result.unfinished_directories)
    assert multi.reads == (["part003-02", "part003-02-01", "part003-02-02"] if again else ["part003-02"])
    current = nodes()
    assert current["3"]["card"]["id"] == original["3"]["card"]["id"]
    assert current["5"] == original["5"]
    for k in ("3.1", "3.3"):
        assert current[k]["binding"] == original[k]["binding"]
        assert current[k]["message"]["link"] in current["3"]["card"]["caption"]
    if again:
        assert "第 3.2.2 卷" in current["3"]["card"]["caption"]
        assert current["3.2.1"]["spec"]["end_sec"] == current["3.2.2"]["spec"]["start_sec"]
        assert current["3.3"]["message"]["id"] > current["3.2.2"]["message"]["id"]
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")


async def test_missing_only_reuses_sibling_saved_without_waiting_marker(multi, monkeypatch):
    from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher

    multi.fail["part003-02"] = TimeoutError()
    with monkeypatch.context() as interrupted:
        interrupted.setattr(VolumePublisher, "wait_for_group", AsyncMock(side_effect=UploadCancelledError()))
        with pytest.raises(UploadCancelledError):
            await multi.run()
    saved = nodes()
    assert saved["3.1"]["media"] and not saved["3.1"].get("waiting")
    assert saved["3.2"].get("gap")
    multi.reads.clear()
    multi.fail.clear()
    await repair()
    assert params()["volume_repair"] == {"f": ["3.2"]}
    await multi.run()
    assert "part003-01" not in multi.reads and "part003-03" not in multi.reads
    current = nodes()
    assert current["3.1"]["binding"] == saved["3.1"]["binding"] and current["3.1"]["message"]
    assert current["3.2"]["message"] and current["3.3"]["message"]


async def test_middle_gap_repair_does_not_send_unstarted_siblings(multi):
    multi.fail["part003-02"] = TimeoutError()
    multi.fail["part003-03"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await multi.run()
    await repair()
    multi.fail.clear()
    multi.reads.clear()
    result = await multi.run()
    assert multi.reads == ["part003-02"]
    assert "3.3" in result.unfinished_volumes and result.message_ids == [100, 101]
    assert not nodes()["3.3"].get("media")
    with pytest.raises(ValueError, match="尚未全部确认"):
        Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")


async def test_last_boundary_mismatch_keeps_independent_staged_output(multi, monkeypatch):
    stream = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    async def mismatch(uploader, **kw):
        result = await stream(uploader, **kw)
        if "part003-03" in kw["file_name"]:
            uploader.output_ranges["v0"][0] -= 0.04
        return result

    with monkeypatch.context() as patch:
        patch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", mismatch)
        result = await multi.run()
    assert result.missing_volumes == ["3.3"]
    assert result.waiting_volumes == ["3.1", "3.2"]
    assert len(result.message_ids) == 4
    await repair()
    multi.reads.clear()
    assert len((await multi.run()).message_ids) == 7
    assert multi.reads == ["part003-03"]


async def test_nested_depth_stop_and_manual_retry(multi):
    multi.fail["part003-02"] = multi.fail["part003"]
    multi.fail["part003-02-01"] = multi.fail["part003"]
    assert (await multi.run()).missing_volumes == ["3.2.1"]
    assert "层数" in nodes()["3.2.1"]["gap"]
    await repair()
    multi.fail.clear()
    multi.reads.clear()
    assert len((await multi.run()).message_ids) == 8
    assert multi.reads == ["part003-02-01"]


async def test_directory_edit_unknown_restart_reconciles_without_duplicate(multi, monkeypatch):
    original = Telegram.__call__

    async def interrupt(client, request):
        if isinstance(request, functions.messages.EditMessageRequest) and "已补齐 2/3" in request.message:
            await original(client, request)
            raise asyncio.CancelledError
        return await original(client, request)

    with monkeypatch.context() as patch:
        patch.setattr(Telegram, "__call__", interrupt)
        with pytest.raises(asyncio.CancelledError):
            await multi.run()
    mid = nodes()["3"]["pending"]["edit"]
    assert "已补齐 2/3" in multi.client.messages[mid].message
    multi.reads.clear()
    result = await multi.run()
    assert multi.reads == ["part004", "part005"]
    assert not result.pending_volumes
    assert nodes()["3"]["card"]["id"] == mid
    assert "已补齐 3/3" in multi.client.messages[mid].message
    assert len(multi.client.messages) == 8


async def test_maximum_directory_and_compact_links(multi, monkeypatch):
    from app.config import settings
    from app.volume_plan import card_caption, children_by_parent, leaves

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 4)
    for i in range(1, 5):
        multi.fail[f"part003-{i:02}"] = multi.fail["part003"]
    assert len((await multi.run()).message_ids) == 12
    plan = params()["volume_plans"]["f"]
    root = plan["volumes"][2]
    plan["identity"]["name"] = "🎬" * 300
    group = leaves(children_by_parent(plan), root)
    for child in group:
        child["message"]["link"] = "https://t.me/c/1234567890123456789/2147483647"
        child["spec"].update(start_sec=100000000.1, end_sec=100000000.2)
    text = card_caption(plan, root, group)
    assert "8/8" in text and len(text.encode("utf-16-le")) <= 2048
    assert all(c["key"] in text for c in group) and text.count("https://") == 8


@pytest.mark.parametrize("damage", ["hole", "overlap", "orphan", "cycle", "duplicate", "short", "version", "order"])
async def test_malformed_tree_fails_before_recovery(multi, damage):
    from app.volume_plan import signature

    multi.fail["part003-01"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await multi.run()
    plan = params()["volume_plans"]["f"]
    first, middle, last = plan["volumes"][-3:]
    if damage in ("hole", "overlap"):
        middle["spec"]["start_sec"] += 1 if damage == "hole" else -1
        middle["spec"]["duration_sec"] = middle["spec"]["end_sec"] - middle["spec"]["start_sec"]
    elif damage == "orphan":
        last["parent"] = "6"
    elif damage == "cycle":
        middle["parent"] = last["key"]
        last["parent"] = middle["key"]
    elif damage == "duplicate":
        middle["key"] = first["key"]
    elif damage == "short":
        first["spec"].update(end_sec=16.5, duration_sec=0.5)
        middle["spec"].update(start_sec=16.5, duration_sec=middle["spec"]["end_sec"] - 16.5)
    elif damage == "version":
        plan["layout_version"] = 3
    else:
        plan["volumes"][-2:] = [last, middle]
    plan["signature"] = signature(plan)
    Repo.merge_params("task", {"volume_plans": {"f": plan}})
    multi.reads.clear()
    with pytest.raises(UnconfirmedPartError):
        await multi.run()
    assert not multi.reads and params()["volume_plans"]["f"] == plan


async def test_replacement_bounds_and_protected_nodes(multi, monkeypatch):
    from app import volume_plan

    multi.fail["part003-01"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await multi.run()
    plan = params()["volume_plans"]["f"]
    root = plan["volumes"][3]
    for cuts in ([], [25, 26, 27, 28], [25, 25], [28, 27], [24.5], [float("nan")]):
        with pytest.raises(ValueError, match="子卷"):
            volume_plan.replacement(plan, root, cuts)
    for field in ("media", "message", "pending", "assembly"):
        with pytest.raises(ValueError, match="已有成果"):
            volume_plan.replacement(plan, {**root, field: {"id": 1}}, [28])
    monkeypatch.setattr(volume_plan, "MAX_VOLUMES", len(plan["volumes"]) + 2)
    assert len(volume_plan.replacement(plan, root, [28])) == 2
    with pytest.raises(ValueError, match="卷数"):
        volume_plan.replacement(plan, root, [26, 29])


@pytest.mark.parametrize("boundary", ["head", "tail", "missing", "clock", "overlap", "duplicate"])
async def test_audio_evidence_at_last_join(boundary):
    from app.volume_plan import coverage_errors

    group = [
        dict(
            key=str(i),
            spec=dict(start_sec=i, end_sec=i + 1),
            ranges={"v0": [i, i + 1, 1000, 40], "a1": [i, i + 1, 48000, 1024], "a2": [i, i + 1, 44100, 1024]},
        )
        for i in range(4)
    ]
    last = group[-1]["ranges"]
    if boundary == "head":
        last["a2"][0] += 1024 / 44100
    elif boundary == "tail":
        last["a2"][1] -= 1 / 44100
    elif boundary == "missing":
        last.pop("a2")
    elif boundary == "clock":
        last["a2"][2] = 48000
    elif boundary == "overlap":
        group[2]["ranges"]["a2"][1] += 1 / 44100
    else:
        last["a2"] = group[2]["ranges"]["a2"]
    faults = coverage_errors({"fanout": 4}, group)
    assert "3" in faults and "0" not in faults and "1" not in faults


async def test_cut_sequence_keeps_alternatives_instead_of_picking_each_nearest():
    from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher
    from app.core.volume_timing import cut_candidates

    cached = VolumePublisher.cached_cuts(0, 8, 4, [2.75, 3.25, 4.75, 6.0])
    windows = VolumePublisher.cut_windows(0, 8, 4)
    options = [cut_candidates(lo, hi, cached) for lo, hi in windows]
    assert VolumePublisher.cut_sequence(0, 8, windows, options) == [2.75, 4.75, 6.0]


@pytest.mark.parametrize("start", [0, 32768, 65536])
@pytest.mark.parametrize("key", ["a1", "a2"])
@pytest.mark.parametrize("edge", [0, 1])
@pytest.mark.parametrize(
    ("delta", "accepted"), [(-1, False), (0, True), (1023.5625, True), (1024, False), (1025, False)]
)
async def test_audio_packet_limit_uses_unrounded_tick_offset(start, key, edge, delta, accepted):
    from app.volume_ranges import verify_range

    end = start + 32
    ranges = {"v0": [start, end, 90000, 3003], "a1": [start, end, 48000, 1024], "a2": [start, end, 44100, 1024]}
    ranges[key][edge] += delta / ranges[key][2]
    if accepted:
        verify_range(ranges, start, end, legacy=False)
    else:
        with pytest.raises(UnsafeCut):
            verify_range(ranges, start, end, legacy=False)


@pytest.mark.parametrize("start", [0, 32768, 65536])
@pytest.mark.parametrize("first", [0, 1023, 1024])
async def test_relative_audio_ticks_before_rebase(start, first):
    from app.core.volume_timing import OutputTiming

    timing = OutputTiming()
    # 32 s is exactly 1500 AAC packets. Keep the end fixed even if packet 0 is missing.
    timing.consume("[vost#0:0/h264] muxer <- pts:0 dts:0 duration:960000 duration_time:32")
    for pts in range(first, 32 * 48000, 1024):
        timing.consume(f"[aost#0:1/aac] muxer <- pts:{pts} dts:{pts} duration:1024 duration_time:0.0213333")
    args = start, start + 32, [(0, 960000, True)], 30000, 1
    if first == 1024:
        with pytest.raises(UnsafeCut):
            timing.verify(*args)
    else:
        assert timing.verify(*args)["a1"][0] == start + first / 48000


async def test_source_keyframe_retains_fractional_pts_for_exact_video_range():
    from app.core.keyframe_prober import Mp4StssProber
    from app.volume_ranges import verify_range

    start, end = Mp4StssProber._compute_keyframe_pts([(120, 3003)], [49, 97], 90000)
    assert start == 144144 / 90000
    ranges = {"v0": [start, end, 90000, 3003]}
    verify_range(ranges, start, end, legacy=False)
    with pytest.raises(UnsafeCut):
        verify_range(ranges, round(start, 3), round(end, 3), legacy=False)


async def test_legacy_video_range_accepts_exactly_one_millisecond():
    from app.volume_ranges import verify_range

    verify_range({"v0": [4.001, 8.001]}, 4, 8, legacy=True)
    with pytest.raises(UnsafeCut):
        verify_range({"v0": [4.00101, 8.001]}, 4, 8, legacy=True)


async def test_partial_prediction_is_not_committed_on_long_gop(multi, monkeypatch):
    from app.core.fmp4_transfer import TransferHistory
    from app.core.pipeline.engines.pikpak import volume_publish

    monkeypatch.setattr(TransferHistory, "at_risk", Mock(side_effect=[False, False, True, False, False]))
    multi.probe.return_value = (".mp4", True, 40.0, None)
    monkeypatch.setattr(volume_publish, "probe_cut_candidates", AsyncMock(side_effect=[[19], UnsafeCut("长 GOP")]))
    multi.fail.clear()
    assert len((await multi.run()).message_ids) == 5
    assert len(nodes()) == 5 and "needs_cut" not in nodes()["3"]


@pytest.mark.parametrize("reload_fails", [False, True])
async def test_conflicting_layout_rereads_winner_and_stops_before_first_child(multi, monkeypatch, reload_fails):
    store = multi.engine._store
    save = store.save_volume_plan
    original_get = store.get_by_id
    conflicted = False

    async def get(tid):
        if reload_fails and conflicted:
            raise OSError("cannot read snapshot")
        return await original_get(tid)

    fetch = AsyncMock(side_effect=get)
    monkeypatch.setattr(store, "get_by_id", fetch)

    async def race(tid, fid, plan, revision):
        nonlocal conflicted
        if len(plan["volumes"]) > 5:
            await save(tid, fid, params()["volume_plans"][fid], revision)
            conflicted = True
        await save(tid, fid, plan, revision)

    monkeypatch.setattr(store, "save_volume_plan", race)
    with pytest.raises(UnconfirmedPartError):
        await multi.run()
    assert fetch.await_count >= 2
    if not reload_fails:
        assert multi.ctx.volume_plans["f"] == params()["volume_plans"]["f"]
    assert multi.reads == ["part001", "part002", "part003"]
    assert nodes()["3"]["needs_cut"] and len(nodes()) == 5


async def test_cancel_on_last_n_way_receipt_then_resume_without_media_io(multi):
    multi.ctx.is_cancelled = lambda: len(multi.client.messages) == 8
    with pytest.raises(UploadCancelledError):
        await multi.run()
    assert nodes()["5"]["message"] and not params().get("pending_cleanup_ids")
    Repo.update_status("task", "cancelled")
    assert "task" not in Repo.clear_finished()
    multi.ctx.is_cancelled = lambda: False
    multi.reads.clear()
    Repo.update_status("task", "running")
    assert len((await multi.run()).message_ids) == 7
    assert not multi.reads and len(multi.client.messages) == 8


async def test_n_way_manual_receipt_recovery_and_skip_guard(multi, monkeypatch):
    from fastapi import HTTPException

    from app.models.task import ReconcilePartRequest

    original = Telegram.__call__

    async def lose_response(client, request):
        if isinstance(request, functions.messages.SendMediaRequest) and " · 3/3]" in request.message:
            client.action = "lost"
            client.hidden = True
        return await original(client, request)

    monkeypatch.setattr(Telegram, "__call__", lose_response)
    assert (await multi.run()).pending_volumes == ["3.3"]
    Repo.update_status("task", "failed")
    with pytest.raises(HTTPException) as blocked:
        await TaskLifecycleService.get_skip_candidate("task")
    assert blocked.value.status_code == 409
    preview = await TaskLifecycleService.get_unconfirmed_parts("task")
    assert [p.volume_key for p in preview.parts] == ["3.3"]
    mid = next(m.id for m in multi.client.messages.values() if " · 3/3]" in m.message)
    await TaskLifecycleService.reconcile_part(
        "task",
        ReconcilePartRequest(
            file_id="f", part_index=3, volume_key="3.3", msg_id=mid, expected_updated_at=preview.updated_at
        ),
    )
    multi.reads.clear()
    assert not (await multi.run()).pending_volumes
    assert not multi.reads and len(multi.client.messages) == 8
    assert nodes()["3.3"]["message"]["link"] in nodes()["3"]["card"]["caption"]


async def test_directory_edit_refused_reuses_children_and_tracks_new_card(multi):
    multi.fail["part003"] = TimeoutError()
    assert (await multi.run()).missing_volumes == ["3"]
    original = nodes()["3"]["card"]
    await repair()
    multi.fail["part003"] = pipe.PartOversizeError(3, 101, 100)
    multi.client.action = errors.MessageEditTimeExpiredError(None)
    multi.reads.clear()
    assert len((await multi.run()).message_ids) == 7
    updated = nodes()["3"]["card"]
    assert updated["id"] != original["id"] and updated["media_id"] == original["media_id"]
    assert "已补齐 3/3" in updated["caption"]
    assert multi.reads == ["part003", "part003-01", "part003-02", "part003-03"]
    assert multi.client.messages[original["id"]].message == original["caption"]


@pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="requires ffmpeg")
@pytest.mark.parametrize(("ext", "scale", "frames", "edit"), [("mp4", 30000, 301, 0), ("mov", 24000, 241, 1)])
async def test_precise_tail_from_probe_to_copied_frames(tmp_path, ext, scale, frames, edit):
    from dataclasses import asdict

    from app.core.iso_bmff.fragmented import plan_video_fmp4_parts
    from app.volume_plan import coverage_errors, replacement

    source = tmp_path / f"source.{ext}"
    await asyncio.to_thread(
        subprocess.run,
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"testsrc2=s=96x64:r={scale}/1001",
            "-frames:v",
            str(frames),
            "-c:v",
            "libx264",
            "-bf",
            "0",
            "-g",
            str(scale // 500),
            "-sc_threshold",
            "0",
            "-video_track_timescale",
            str(scale),
            "-movie_timescale",
            str(scale),
            "-use_editlist",
            str(edit),
            str(source),
        ],
        check=True,
    )
    item = PublishItem("f", source.name, source.stat().st_size)
    _, _, duration, cues = await eng.probe_fmp4_media(str(source), item, PublishContext("task", 123))
    assert duration == item.duration_s == frames * 1001 / scale
    assert cues and duration != round(duration, 3)
    parts = plan_video_fmp4_parts(
        total_bytes=100,
        threshold_bytes=100,
        safety_margin=1.0,
        total_duration_s=duration,
        keyframe_pts_s=cues,
        file_name=source.name,
    )
    root = dict(key="2", parent="", spec=asdict(parts[-1]))
    plan = {"volumes": [root]}
    cut = next(t for t in cues if root["spec"]["start_sec"] + 1 < t < duration - 1)
    children = replacement(plan, root, [cut])
    assert children[-1]["spec"]["end_sec"] == duration

    def hashes(path):
        raw = subprocess.check_output(
            ["ffmpeg", "-v", "error", "-xerror", "-i", str(path), "-map", "0:v:0", "-f", "framemd5", "-"]
        )
        return [line.split(b",")[5] for line in raw.splitlines() if not line.startswith(b"#")]

    async def copy(spec):
        chunks = {}

        async def sink(index, total, data):
            chunks[index] = data

        uploader = pipe.ZeroDiskFmp4StreamUploader(client=None, max_workers=2, queue_size=8)
        uploader.verify_audio_tracks = 0
        await uploader.stream_to_telegram(
            pikpak_url=str(source),
            start_sec=spec["start_sec"],
            end_sec=spec["end_sec"],
            file_name=spec["part_name"],
            copy_audio=True,
            inspect_sink=sink,
        )
        output = tmp_path / spec["part_name"]
        output.write_bytes(b"".join(chunks[i] for i in sorted(chunks)))
        return uploader.output_ranges, hashes(output)

    _, decoded = await copy(asdict(parts[0]))
    for child in children:
        child["ranges"], batch = await copy(child["spec"])
        decoded.extend(batch)
    assert len(decoded) == frames and decoded == hashes(source)
    assert not coverage_errors(plan, children)
    for child in children:
        span = child["ranges"]["v0"]
        actual = span[1]
        for ticks in (-1001, -1, 1, 1001):
            span[1] = actual + ticks / scale
            assert child["key"] in coverage_errors(plan, children)
        span[1] = actual


@pytest.mark.parametrize("duration", [40.00036666666667, 39.9997, 40.001, 0])
async def test_legacy_tail_reprobe_only_on_missing_stream(case, monkeypatch, duration):
    from app.core.pipeline.engines.pikpak import volume_publish
    from app.volume_plan import validate

    create = volume_publish.create_plan

    def old_plan(channel, identity):
        identity.pop("timing_version")
        return create(channel, identity)

    monkeypatch.setattr(volume_publish, "create_plan", old_plan)
    probe = AsyncMock(return_value=Obj(duration_s=duration))
    monkeypatch.setattr(volume_publish.Mp4StssProber, "probe_from_url", probe)
    original = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    async def stream(self, **kwargs):
        result = await original(self, **kwargs)
        self.output_ranges["v0"].extend([30000, 1001])
        return result

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)
    case.fail["part005"] = pipe.PartOversizeError(5, 101, 100)
    # Stop at the first child, before the tail needs a stream.
    case.fail["part005-01"] = UploadCancelledError()
    with pytest.raises(UploadCancelledError):
        await case.run()
    probe.assert_not_awaited()
    saved = params()["volume_plans"]["f"]
    case.reads.clear()
    case.fail.clear()
    case.fail["part005-01"] = TimeoutError()
    result = await case.run()
    probe.assert_awaited_once()
    assert nodes()["1"]["message"] == saved["volumes"][0]["message"]
    assert params()["volume_plans"]["f"]["signature"] == saved["signature"]
    if round(duration, 3) != 40:
        assert "5.2" in result.missing_volumes and "part005-02" not in case.reads
        return
    last = nodes()["5.2"]
    assert last["waiting"] and last["source_end"] == duration == last["ranges"]["v0"][1]
    assert last["spec"]["end_sec"] == 40
    tampered = params()["volume_plans"]["f"]
    tampered["volumes"][-1]["source_end"] = 40.0001
    with pytest.raises(ValueError, match="媒体"):
        validate(tampered)
    case.reads.clear()
    case.fail.clear()
    await repair()
    assert not (await case.run()).missing_volumes
    assert case.reads == ["part005-01"]
    assert nodes()["5.2"]["binding"] == last["binding"]
    probe.assert_awaited_once()
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f", add_pending_cleanup_ids=["f"])


async def test_long_audio_gap_blocks_publication_and_settlement_until_repair(multi, monkeypatch):
    from app.core.keyframe_prober import Mp4StssProber
    from app.volume_plan import media_binding

    plans = [Fmp4PartPlan(1, 2, 0, 32768, 32768, "a.mp4"), Fmp4PartPlan(2, 2, 32768, 32864, 96, "b.mp4")]
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: plans)
    multi.probe.return_value = (".mp4", True, 32864.0, [32800, 32832])
    multi.fail.clear()
    multi.fail["part002"] = pipe.PartOversizeError(2, 101, 100)
    probe = AsyncMock()
    monkeypatch.setattr(Mp4StssProber, "probe_from_url", probe)
    original = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram
    missing = True

    async def stream(self, **kwargs):
        result = await original(self, **kwargs)
        a, b = kwargs["start_sec"], kwargs["end_sec"]
        self.output_ranges.update(a1=[a, b, 48000, 1024], a2=[a, b, 44100, 1024])
        if missing and a == 32768:
            self.output_ranges["a1"][0] += 1024 / 48000
        return result

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)
    result = await multi.run()
    assert result.missing_volumes == ["2.1"] and result.waiting_volumes == ["2.2", "2.3"]
    saved = nodes()
    assert not any(v.get("message") for v in saved.values() if v["parent"])
    with pytest.raises(ValueError, match="尚未全部确认"):
        Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")
    multi.reads.clear()
    missing = False
    await repair()
    assert not (await multi.run()).missing_volumes
    assert multi.reads == ["part002-01"]
    assert all(nodes()[key]["binding"] == saved[key]["binding"] for key in ("2.2", "2.3"))
    probe.assert_not_awaited()

    # Even a previously confirmed, consistently bound but defective range must
    # be rejected again before the recovery journal can be cleared.
    healthy_plans = params()["volume_plans"]
    plan = params()["volume_plans"]["f"]
    first = next(v for v in plan["volumes"] if v["key"] == "2.1")
    first["ranges"]["a1"][0] += 1024 / 48000
    first["message"]["binding"] = first["binding"] = media_binding(plan, first)
    checkpoint = {"f": {"delivered": {"1": 123}}}
    Repo.merge_params("task", {"volume_plans": {"f": plan}, "pikpak_part_checkpoints": checkpoint})
    with pytest.raises(UnsafeCut):
        Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")

    retained = params()
    assert retained["volume_plans"]["f"] == plan
    assert retained["pikpak_part_checkpoints"] == checkpoint
    assert "f" not in retained.get("volume_history", {})

    Repo.merge_params("task", {"volume_plans": healthy_plans})
    assert Repo.commit_pikpak_item_published("task", clear_checkpoint_fid="f")
    settled = params()
    assert "f" in settled["volume_history"]
    assert "f" not in settled["volume_plans"]
    assert "f" not in settled["pikpak_part_checkpoints"]


def _early_queue(case, monkeypatch, tmp_path, stop):
    from app.config import settings
    from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher

    monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 3)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_EARLY_CLOSE", "apply")
    path = tmp_path / "in.mp4"

    def generate(pattern):
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=s=640x360:r=25:d=8",
                "-vf",
                pattern,
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-b:v",
                "2100k",
                "-g",
                "50",
                "-bf",
                "0",
                "-sc_threshold",
                "0",
                str(path),
            ],
            check=True,
        )

    generate("null")
    case.probe.return_value = (".mp4", True, 8.0, [0, 2, 4, 6])
    monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: [Fmp4PartPlan(1, 1, 0, 8, 8, "in.mp4")])

    async def local(self):
        self.ch.stream_input_url = str(path)
        self.ch.threshold = 1450000

    monkeypatch.setattr(VolumePublisher, "url", local)
    original = Telegram.__call__
    save = VolumePublisher.save
    attempts = []
    chunks = []
    interrupted = False

    async def stream(self, **kw):
        attempts.append((kw["start_sec"], kw["end_sec"], self.file_id))
        return await case.real_stream(self, **kw)

    async def transaction(self):
        nonlocal interrupted
        children = self.plan["volumes"][1:]
        staged = children and children[0].get("media")
        if not interrupted and stop == "assembled" and staged:
            interrupted = True
            raise OSError("simulated post-assembly write failure")
        await save(self)
        if (
            not interrupted
            and stop == "uploaded"
            and children
            and children[0].get("assembly", {}).get("phase") == "uploaded"
        ):
            interrupted = True
            raise asyncio.CancelledError
        if not interrupted and ((stop == "cas" and children) or (stop in ("staged", "changed") and staged)):
            interrupted = True
            raise asyncio.CancelledError

    async def send(self, req):
        nonlocal interrupted
        if isinstance(req, functions.upload.SaveFilePartRequest):
            # For this small sample all chunks wait until after the split CAS.
            assert nodes()["1.2"]["spec"]["start_sec"] == 4
            chunks.append(req.file_id)
            if not interrupted and ((stop == "head" and req.file_part == 0) or (stop == "tail" and req.file_part == 2)):
                interrupted = True
                raise asyncio.CancelledError
            return True
        if isinstance(req, functions.messages.UploadMediaRequest) and isinstance(
            req.media, types.InputMediaUploadedDocument
        ):
            assert req.media.file.name.endswith(("-01.mp4", "-02.mp4"))
            assert req.media.attributes[0].supports_streaming
            assert req.media.attributes[0].duration == 4
        return await original(self, req)

    monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)
    monkeypatch.setattr(VolumePublisher, "save", transaction)
    monkeypatch.setattr(Telegram, "__call__", send)
    return attempts, chunks, generate


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="requires FFmpeg")
@pytest.mark.parametrize("stop", ["cas", "head", "tail", "assembled", "staged", "changed", "complete"])
async def test_early_close_queue_restart(case, monkeypatch, tmp_path, stop):
    from app.config import settings

    attempts, chunks, generate = _early_queue(case, monkeypatch, tmp_path, stop)
    if stop != "complete":
        with pytest.raises(UnconfirmedPartError if stop == "assembled" else asyncio.CancelledError):
            await case.run()
        assert not case.client.requests
        assert nodes()["1"]["directory"]
        assert "media" not in nodes()["1"]
        assert nodes()["1.1"]["boundary"]["idr"] != nodes()["1.2"]["boundary"]["idr"]
        monkeypatch.setattr(settings, "PIKPAK_FMP4_EARLY_CLOSE", "off")
        monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 0)
    if stop == "changed":
        generate("hflip")
        result = await case.run()
        assert result.missing_volumes == ["1.2"]
        assert nodes()["1.1"]["waiting"]
        assert not any(x.document for x in case.client.messages.values())
        generate("null")
        await repair()
    result = await case.run()
    assert [x[:2] for x in attempts].count((0, 8)) == 1
    assert len(set(chunks)) >= 2
    if stop == "assembled":
        assert result.assembly_volumes == ["1.1"] and not result.message_ids
        assert nodes()["1.1"]["assembly"]["phase"] == "requested"
        return
    assert len(result.message_ids) == 2 and not result.missing_volumes
    if stop in ("staged", "changed", "complete"):
        assert (0, 4) not in [x[:2] for x in attempts]
        assert case.client.uploads[0].id == attempts[0][2]
    assert nodes()["1"]["card"] and nodes()["1.1"]["message"] and nodes()["1.2"]["message"]


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="requires FFmpeg")
@pytest.mark.parametrize(("stop", "phase"), [("uploaded", "uploaded"), ("assembled", "requested")])
async def test_early_close_small_checkpoint_with_reuse(case, monkeypatch, tmp_path, stop, phase):
    from app.config import settings

    attempts, chunks, _ = _early_queue(case, monkeypatch, tmp_path, stop)
    monkeypatch.setattr(settings, "PIKPAK_FMP4_REUSE_INPUT", True)
    with pytest.raises(UnconfirmedPartError if stop == "assembled" else asyncio.CancelledError):
        await case.run()
    saved = nodes()["1.1"]["assembly"]
    prefix = attempts[0][2]
    assert saved["phase"] == phase and saved["big"] is False
    assert saved["file_id"] == prefix
    sent = chunks.count(prefix)
    assert sent > 0
    for _ in range(2):
        result = await case.run()
        assert result.assembly_volumes == ["1.1"] and not result.message_ids
        assert nodes()["1.1"]["assembly"] == saved
        assert nodes()["1.2"]["waiting"]
        assert len(case.client.requests) == 1 and nodes()["1"]["card"]
        assert not any(message.document for message in case.client.messages.values())
        assert [x[:2] for x in attempts] == [(0, 8), (4, 8)]
        assert chunks.count(prefix) == sent
        assert sum(getattr(file, "id", None) == prefix for file in case.client.uploads) == int(stop == "assembled")


async def test_receipt_capacity_preserves_reviewed_retry(case, monkeypatch):
    from app.db import receipt_spool
    from app.models.task import ReconcilePartRequest

    case.client.hidden = True
    case.client.action = TimeoutError()
    assert (await case.run()).pending_volumes == ["1"]
    Repo.update_status("task", "failed")
    preview = await TaskLifecycleService.get_unconfirmed_parts("task")
    await TaskLifecycleService.reconcile_part(
        "task",
        ReconcilePartRequest(
            file_id="f", part_index=1, volume_key="1", msg_id=None, expected_updated_at=preview.updated_at
        ),
    )
    original = first_volume()
    count = len(case.client.requests)
    with monkeypatch.context() as patch:
        patch.setattr(receipt_spool, "full", lambda _: True)
        with pytest.raises(tg.UploadPausedError):
            await case.run()
    assert len(case.client.requests) == count
    assert first_volume()["pending"] == original["pending"]
    assert first_volume()["request"] == original["request"]
    assert sorted((await case.run()).message_ids) == list(range(100, 105))
    assert case.client.requests[-1].random_id == original["pending"]["random_id"]


async def test_prefix_repair_handles_file_part_0_missing_with_exact_cached_part0(case, fault):
    fault.streams.clear()
    part0_bytes = b"ftyp_moov_sidx_patched_part0"
    orig_stream = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram

    async def stream_with_part0(self, **kw):
        res = await orig_stream(self, **kw)
        self.prefix_cache[0] = part0_bytes
        return res

    fault.assembly_errors = [errors.FilePart0MissingError(None)]
    orig_method = pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram
    pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram = stream_with_part0
    try:
        result = await case.run()
    finally:
        pipe.ZeroDiskFmp4StreamUploader.stream_to_telegram = orig_method
    assert result.message_ids == [100]
    assert len(fault.repairs) == 1
    req = fault.repairs[0]
    assert (req.file_id, req.file_part, req.file_total_parts, req.bytes) == (fault.file.id, 0, 24, part0_bytes)
    assert fault.streams[0].prefix_cache is None


async def test_prefix_cache_rejects_index_8_and_bounds_memory(case, monkeypatch):
    import time

    from app.config import settings
    from app.core.pipeline.engines.pikpak import fmp4

    monkeypatch.setattr(settings, "PIKPAK_FMP4_PREFIX_REPAIR", True)
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=AsyncMock())
    uploader.prefix_cache = {i: bytes([i]) * pipe.PART_SIZE for i in range(8)}
    assert sum(len(v) for v in uploader.prefix_cache.values()) == 8 * pipe.PART_SIZE
    file = types.InputFileBig(uploader.file_id, 24, "clip.mp4")
    plan = Fmp4PartPlan(1, 1, 0, 40, 40, file.name)
    stage = AsyncMock(side_effect=errors.FilePartMissingError(None, capture=8))
    with pytest.raises(pipe.PartTtlExpiredError, match="uncached_part"):
        await fmp4._stage_with_prefix_repair(stage, uploader, file, {}, case.ctx, plan, time.monotonic(), False)
    stage.assert_awaited_once()
    uploader.client.assert_not_awaited()
    assert uploader.prefix_cache is None


async def test_cancelled_reviewed_operation_never_initiates_new_send(case):
    from app.models.task import ReconcilePartRequest

    case.client.hidden = True
    case.client.action = TimeoutError()
    assert (await case.run()).pending_volumes == ["1"]
    Repo.update_status("task", "failed")
    preview = await TaskLifecycleService.get_unconfirmed_parts("task")
    await TaskLifecycleService.reconcile_part(
        "task",
        ReconcilePartRequest(
            file_id="f", part_index=1, volume_key="1", msg_id=None, expected_updated_at=preview.updated_at
        ),
    )
    requests_before = len(case.client.requests)
    case.ctx.is_cancelled = lambda: True
    with pytest.raises(UploadCancelledError):
        await case.run()
    assert len(case.client.requests) == requests_before
