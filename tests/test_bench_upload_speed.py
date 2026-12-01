import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.config import settings
from app.core.fast_telethon import upload_engine
from scripts.benchmarks import bench_upload_speed as bench

MIB = 1024 * 1024
PART = MIB // 2


@pytest.fixture
def offline_upload_client(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "PIKPAK_META_DIR", str(tmp_path / "meta"))
    monkeypatch.setattr(upload_engine.sender_pool, "_prepare_upload_dc_options", AsyncMock(return_value=[]))
    monkeypatch.setattr(upload_engine, "_init_upload_worker_sender", AsyncMock(return_value=object()))
    monkeypatch.setattr(upload_engine.sender_pool, "_close_worker_sender", AsyncMock())
    return SimpleNamespace(session=SimpleNamespace(dc_id=4))


@pytest.mark.parametrize(("budget", "expected"), [(0, 3 * PART + 7), (0.25, 2 * PART)])
async def test_bench_upload_speed_without_heartbeat(tmp_path, monkeypatch, offline_upload_client, budget, expected):
    source = tmp_path / "sample.bin"
    source.write_bytes(bytes(3 * PART + 7))
    monkeypatch.setattr(upload_engine._UploadSessionState, "_start_heartbeat", lambda self: None)
    requests = []
    both_in_flight = asyncio.Event()

    async def acknowledge(client, sender, req):
        requests.append(len(req.bytes))
        if len(requests) == 2:
            both_in_flight.set()
        await asyncio.wait_for(both_in_flight.wait(), timeout=2)

    monkeypatch.setattr(upload_engine, "_execute_upload_part_rpc", acknowledge)
    result = await bench.run_single_benchmark(offline_upload_client, "test", str(source), 1, 2, budget)
    assert result["error"] is None
    assert sum(requests) == expected
    assert result["uploaded_mb"] == expected / MIB
    assert result["avg_speed"] == pytest.approx(expected / MIB / result["elapsed_s"])


async def test_bench_upload_speed_task_cancel_during_sample_cleanup(tmp_path, monkeypatch, offline_upload_client):
    source = tmp_path / "sample.bin"
    source.write_bytes(bytes(2 * PART))
    closing = asyncio.Event()

    async def heartbeat(self):
        try:
            await asyncio.Future()
        finally:
            closing.set()
            await asyncio.Future()

    monkeypatch.setattr(upload_engine._UploadSessionState, "_heartbeat_loop", heartbeat)
    rpc = AsyncMock()
    monkeypatch.setattr(upload_engine, "_execute_upload_part_rpc", rpc)
    run = asyncio.create_task(bench.run_single_benchmark(offline_upload_client, "test", str(source), 1, 1, 0.5))
    try:
        await asyncio.wait_for(closing.wait(), timeout=5)
    finally:
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
    rpc.assert_awaited_once()


@pytest.mark.parametrize("outcome", ["success", "sample", "error"])
async def test_bench_upload_speed_direct_upload(tmp_path, outcome):
    source = tmp_path / "small.bin"
    source.write_bytes(bytes(4096))

    async def upload_file(path, progress_callback):
        if outcome == "success":
            return object()  # Successful upload without a final progress callback.
        progress_callback(1024, 4096)
        if outcome == "error":
            raise OSError
        pytest.fail("budget reached before the next direct-upload part")

    client = SimpleNamespace(session=SimpleNamespace(dc_id=4), upload_file=upload_file)
    budget = 1 / MIB if outcome == "sample" else 0
    result = await bench.run_single_benchmark(client, "test", str(source), 1, 1, budget)
    assert result["error"] == ("OSError" if outcome == "error" else None)
    assert result["uploaded_mb"] == (4096 if outcome == "success" else 1024) / MIB


@pytest.mark.parametrize("interrupt", [asyncio.CancelledError, KeyboardInterrupt])
async def test_bench_upload_speed_interrupt_after_budget(tmp_path, monkeypatch, interrupt):
    source = tmp_path / "sample.bin"
    source.write_bytes(bytes(16))

    async def interrupted_upload(*, metrics_out, is_cancelled, **kwargs):
        metrics_out["confirmed_bytes"] = 8
        assert is_cancelled()
        raise interrupt

    monkeypatch.setattr(bench, "upload_file_parallel", interrupted_upload)
    with pytest.raises(interrupt):
        await bench.run_single_benchmark(None, "test", str(source), 1, 1, 8 / MIB)


@pytest.mark.parametrize("matrix", ["", "   ", " , , "])
async def test_bench_upload_speed_empty_matrix_exits_before_connect(tmp_path, monkeypatch, matrix):
    source = tmp_path / "sample.bin"
    source.touch()
    initialize = AsyncMock()
    monkeypatch.setattr(bench.client_manager, "initialize", initialize)
    args = SimpleNamespace(file=str(source), settings=matrix, concurrency=2, in_flight=1)
    assert await bench.main_async(args) == 2
    initialize.assert_not_awaited()
