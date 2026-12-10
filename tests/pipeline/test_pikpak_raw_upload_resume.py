"""Raw upload recovery with real checkpoint files and SQLite receipts, and mocked network I/O."""

import asyncio
import json
import time
from collections import Counter
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from telethon.errors import FilePartsInvalidError

from app.core.fast_telethon import breakpoints, sender_pool, upload_engine
from app.core.pikpak.meta import meta_path
from app.core.pipeline.engines.part_delivery import UnconfirmedPartError
from app.core.pipeline.engines.pikpak import single
from app.core.pipeline.engines.pikpak.engine import PikPakStreamTransportEngine
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.scheduler import UploadPausedError
from app.db.task_repository import TaskQueueRepository

CHUNK_BYTES = 512 * 1024
VOLUME_BYTES = 11 * 1024 * 1024
CHUNKS_PER_VOLUME = VOLUME_BYTES // CHUNK_BYTES


@pytest.fixture
def raw_publish(monkeypatch):
    task_id = "raw_resume"
    item = PublishItem(item_id="movie", name="movie.mp4", size_bytes=2 * VOLUME_BYTES, source_type="pikpak")
    TaskQueueRepository.create(task_id, "pikpak_publish", {})
    paths = [Path(meta_path(task_id, item.item_id, index)) for index in (1, 2)]

    # Every source chunk has a distinct marker, including equal-sized chunks in different volumes.
    read_chunk = AsyncMock(side_effect=lambda offset, size: bytes([offset // CHUNK_BYTES]) * size)
    monkeypatch.setattr(
        single.scp_mod,
        "PikPakStreamChunkProvider",
        lambda **kwargs: SimpleNamespace(**kwargs, read_chunk=read_chunk, aclose=AsyncMock()),
    )
    monkeypatch.setattr(sender_pool, "_prepare_upload_dc_options", AsyncMock(return_value=[]))
    monkeypatch.setattr(upload_engine, "_init_upload_worker_sender", AsyncMock(return_value=object()))
    monkeypatch.setattr(sender_pool, "_close_worker_sender", AsyncMock())

    server_parts = {}
    uploads = Counter()
    received = []

    async def save_part(_sender, request):
        server_parts.setdefault(request.file_id, {})[request.file_part] = request.bytes[0]
        uploads[request.file_id] += 1
        return True

    async def send(_chat, media, **_kwargs):
        chunks = server_parts.get(media.id, {})
        if set(chunks) != set(range(media.parts)):
            raise FilePartsInvalidError(request=None)
        index = int(media.name[-3:])
        assert paths[index - 1].is_file()
        assert chunks == {part: (index - 1) * CHUNKS_PER_VOLUME + part for part in range(media.parts)}
        assert delivered().get(str(index)) == -1
        received.append((index, media.id))
        return SimpleNamespace(id=100 + index)

    def delivered():
        row = TaskQueueRepository.get_by_id(task_id)
        return row["params"].get("pikpak_part_checkpoints", {}).get(item.item_id, {}).get("delivered", {})

    client = MagicMock()
    client.session.dc_id = 4
    client._call = save_part
    client.send_file = AsyncMock(side_effect=send)

    async def publish(thumb_provider=None, *, is_paused=None):
        # Each invocation reconstructs the engine, provider and context as after a restart.
        engine = PikPakStreamTransportEngine(link_provider=AsyncMock(return_value=["https://cdn.example/media"]))
        monkeypatch.setattr(engine, "_make_thumb_provider", lambda *_args, **_kwargs: thumb_provider)
        context = PublishContext(
            task_id=task_id,
            target_chat_id=-1001,
            userbot_client=client,
            split_strategy="raw",
            video_split_threshold_bytes=VOLUME_BYTES,
            is_paused=is_paused,
        )
        return await engine.send_item(item, context)

    return SimpleNamespace(
        publish=publish,
        delivered=delivered,
        client=client,
        paths=paths,
        server_parts=server_parts,
        uploads=uploads,
        received=received,
        read_chunk=read_chunk,
    )


async def _pause_after_upload(raw_publish):
    paused = False

    async def thumbnail():
        nonlocal paused
        paused = True

    with pytest.raises(UploadPausedError):
        await raw_publish.publish(thumbnail, is_paused=lambda: paused)


def _read_checkpoint(path):
    meta = json.loads(path.read_text(encoding="utf-8"))
    assert set(meta["completed_parts"]) == set(range(CHUNKS_PER_VOLUME))
    return meta


@pytest.mark.parametrize("interrupt", ["pause", "restart"])
async def test_raw_resume_reuses_completed_chunks_before_send(raw_publish, interrupt):
    first, second = raw_publish.paths
    if interrupt == "pause":
        await _pause_after_upload(raw_publish)
    else:
        thumbnail_started = asyncio.Event()

        async def thumbnail():
            thumbnail_started.set()
            await asyncio.Future()

        task = asyncio.create_task(raw_publish.publish(thumbnail))
        try:
            await asyncio.wait_for(thumbnail_started.wait(), timeout=5)
            assert first.is_file()
            raw_publish.client.send_file.assert_not_awaited()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    checkpoint = _read_checkpoint(first)
    raw_publish.client.send_file.assert_not_awaited()
    assert raw_publish.delivered() == {}
    assert not second.exists()

    # Interrupt again after restoring the complete handle. This path must keep the same checkpoint and TTL.
    await _pause_after_upload(raw_publish)
    assert _read_checkpoint(first) == checkpoint
    first_file_id = checkpoint["file_id"]
    assert raw_publish.uploads == {first_file_id: CHUNKS_PER_VOLUME}
    assert raw_publish.read_chunk.await_count == CHUNKS_PER_VOLUME

    outcome = await raw_publish.publish()

    assert outcome.message_ids == [101, 102]
    assert raw_publish.delivered() == {"1": 101, "2": 102}
    (_, sent_first_id), (second_index, second_file_id) = raw_publish.received
    assert (sent_first_id, second_index) == (first_file_id, 2)
    assert first_file_id != second_file_id
    assert raw_publish.uploads == {first_file_id: CHUNKS_PER_VOLUME, second_file_id: CHUNKS_PER_VOLUME}
    assert raw_publish.client.send_file.await_count == 2
    assert raw_publish.read_chunk.await_count == 2 * CHUNKS_PER_VOLUME
    assert not first.exists() and not second.exists()


@pytest.mark.parametrize("invalidated_by", ["server", "local-ttl", "different-source-range"])
async def test_raw_resume_reuploads_invalid_chunks(raw_publish, invalidated_by):
    await _pause_after_upload(raw_publish)
    first, second = raw_publish.paths
    checkpoint = _read_checkpoint(first)
    stale_id = checkpoint["file_id"]
    if invalidated_by == "server":
        del raw_publish.server_parts[stale_id]
    else:
        if invalidated_by == "local-ttl":
            checkpoint["updated_at"] = time.time() - breakpoints.UPLOAD_PART_TTL_SECONDS - 1
        else:
            checkpoint["source_fingerprint"] = f"pikpak-raw:{2 * VOLUME_BYTES}:{CHUNK_BYTES}"
        await asyncio.to_thread(first.write_text, json.dumps(checkpoint), encoding="utf-8")

    outcome = await raw_publish.publish()

    assert outcome.message_ids == [101, 102]
    assert raw_publish.delivered() == {"1": 101, "2": 102}
    assert [index for index, _ in raw_publish.received] == [1, 2]
    fresh_ids = [file_id for _, file_id in raw_publish.received]
    assert stale_id not in fresh_ids
    assert raw_publish.uploads == dict.fromkeys([stale_id, *fresh_ids], CHUNKS_PER_VOLUME)
    attempted_ids = [call.args[1].id for call in raw_publish.client.send_file.await_args_list]
    assert attempted_ids == ([stale_id, *fresh_ids] if invalidated_by == "server" else fresh_ids)
    assert not first.exists() and not second.exists()


async def test_raw_retry_stops_and_cleans_after_second_parts_rejection(raw_publish):
    await _pause_after_upload(raw_publish)
    first, second = raw_publish.paths
    stale_id = _read_checkpoint(first)["file_id"]
    raw_publish.client.send_file.side_effect = FilePartsInvalidError(request=None)

    with pytest.raises(FilePartsInvalidError):
        await raw_publish.publish()

    first_attempt, retry = [call.args[1].id for call in raw_publish.client.send_file.await_args_list]
    assert first_attempt == stale_id and retry != stale_id
    assert raw_publish.uploads == {stale_id: CHUNKS_PER_VOLUME, retry: CHUNKS_PER_VOLUME}
    assert raw_publish.delivered() == {}
    assert not first.exists() and not second.exists()


async def test_raw_resume_reuses_legacy_partial_checkpoint(raw_publish):
    await _pause_after_upload(raw_publish)
    first, second = raw_publish.paths
    checkpoint = _read_checkpoint(first)
    file_id = checkpoint["file_id"]
    missing_chunk = CHUNKS_PER_VOLUME - 1
    checkpoint.pop("source_fingerprint")
    checkpoint["completed_parts"].remove(missing_chunk)
    del raw_publish.server_parts[file_id][missing_chunk]
    await asyncio.to_thread(first.write_text, json.dumps(checkpoint), encoding="utf-8")

    outcome = await raw_publish.publish()

    assert outcome.message_ids == [101, 102]
    assert raw_publish.received[0] == (1, file_id)
    assert raw_publish.uploads[file_id] == CHUNKS_PER_VOLUME + 1
    assert not first.exists() and not second.exists()


@pytest.mark.parametrize("send_error", [TimeoutError, asyncio.CancelledError])
async def test_raw_completed_chunks_cannot_bypass_unconfirmed_receipt(raw_publish, monkeypatch, send_error):
    await _pause_after_upload(raw_publish)
    first, second = raw_publish.paths
    checkpoint = _read_checkpoint(first)
    send = raw_publish.client.send_file.side_effect

    async def lose_send_result(*args, **kwargs):
        await send(*args, **kwargs)  # The server accepted the message before the caller lost the result.
        raise send_error()

    monkeypatch.setattr(raw_publish.client.send_file, "side_effect", lose_send_result)
    expected_error = asyncio.CancelledError if send_error is asyncio.CancelledError else UnconfirmedPartError
    with pytest.raises(expected_error):
        await raw_publish.publish()
    assert raw_publish.delivered() == {"1": -1}
    assert _read_checkpoint(first) == checkpoint

    with pytest.raises(UnconfirmedPartError):
        await raw_publish.publish()
    assert raw_publish.delivered() == {"1": -1}
    assert raw_publish.received == [(1, checkpoint["file_id"])]
    raw_publish.client.send_file.assert_awaited_once()
    assert raw_publish.uploads == {checkpoint["file_id"]: CHUNKS_PER_VOLUME}
    assert not second.exists()


@pytest.mark.parametrize("interruption", ["process-exit", "cancel"])
async def test_raw_resume_cleans_checkpoint_left_after_confirmed_send(raw_publish, monkeypatch, interruption):
    class ProcessInterrupted(BaseException):
        pass

    first, second = raw_publish.paths

    def interrupt_cleanup(_path):
        assert raw_publish.delivered() == {"1": 101}
        raise ProcessInterrupted()

    with monkeypatch.context() as patch:
        if interruption == "process-exit":
            patch.setattr(single, "_discard_stale_upload_meta_sync", interrupt_cleanup)
            with pytest.raises(ProcessInterrupted):
                await raw_publish.publish()
        else:
            loop = asyncio.get_running_loop()
            cleanup_started = asyncio.Event()
            cleanup_finished = asyncio.Event()
            release_cleanup = Event()

            def stall_cleanup(_path):
                loop.call_soon_threadsafe(cleanup_started.set)
                release_cleanup.wait(timeout=5)
                loop.call_soon_threadsafe(cleanup_finished.set)

            patch.setattr(single, "_discard_stale_upload_meta_sync", stall_cleanup)
            task = asyncio.create_task(raw_publish.publish())
            try:
                await asyncio.wait_for(cleanup_started.wait(), timeout=5)
                assert raw_publish.delivered() == {"1": 101}
                assert not cleanup_finished.is_set()
            finally:
                task.cancel()
                try:
                    with pytest.raises(asyncio.CancelledError):
                        await task
                finally:
                    release_cleanup.set()
                    await asyncio.wait_for(cleanup_finished.wait(), timeout=5)

    first_file_id = _read_checkpoint(first)["file_id"]
    assert not second.exists()
    outcome = await raw_publish.publish()
    assert outcome.message_ids == [101, 102]
    assert raw_publish.received[0] == (1, first_file_id)
    assert [index for index, _ in raw_publish.received] == [1, 2]
    assert raw_publish.uploads[first_file_id] == CHUNKS_PER_VOLUME
    assert raw_publish.client.send_file.await_count == 2
    assert not first.exists() and not second.exists()
