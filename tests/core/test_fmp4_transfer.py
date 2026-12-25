"""No accounts, external network or production media."""

import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core import fmp4_pipe_uploader as pipe
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget, TransferHistory
from app.core.pipeline.engines.pikpak.fmp4 import Fmp4SplitChannel
from app.core.pipeline.models import PublishContext, PublishItem
from app.core.scheduler import UploadCancelledError, UploadPausedError
from app.core.stream_chunk_provider import PikPakThrottledError
from app.core.stream_readahead_proxy import LocalPagedRangeProxy


def sample(budget, seconds, media):
    budget.media_s = media
    budget.emitted = int(media * 100_000)
    budget.confirmed = max(0, budget.emitted - 512_000)
    budget.check(seconds)


@pytest.mark.parametrize("seconds", [5872, 4078, 3361, 3003])
def test_sustained_slow_flow(seconds):
    history = TransferHistory()
    budget = TransferBudget(900, True, None, history)
    budget.started = budget.first_part = 0
    for t in range(0, 390, 5):
        sample(budget, t, t * 900 / seconds)
    with pytest.raises(SlowVolumeError, match="persistent_slow_flow"):
        sample(budget, 390, 390 * 900 / seconds)
    assert history.at_risk(900)
    assert not history.at_risk(90)
    history.record(1.0, slow=False)
    assert not history.at_risk(900)


def test_periodic_premium_wait_preserves_evidence_and_wall_time():
    budget = TransferBudget(900, True, None, None)
    budget.started = budget.first_part = 0
    # Recurrent waits interrupt both the sample window and the 90s risk period.
    for t in range(0, 395, 5):
        if t % 130 < 10:
            budget.check(t, cooling=True)
        else:
            sample(budget, t, t / 5)
    with pytest.raises(SlowVolumeError, match="persistent_slow_flow"):
        sample(budget, 400, 80)


def test_premium_backoff_suspends_stall_only():
    budget = TransferBudget(900, True, None, None)
    budget.started = budget.first_part = budget.created
    budget.check(budget.created + 241, waiting=True)
    assert budget.close_reason(budget.created + 242, 1000, 500, 1200) == "size"
    budget.check(budget.created + 250)
    with pytest.raises(SlowVolumeError, match="stall"):
        budget.check(budget.created + 482)


def test_first_part_starts_ttl_but_not_media_processing():
    history = TransferHistory()
    history.record(5, slow=True)
    budget = TransferBudget(900, True, None, history)
    budget.started, budget.first_part = 100, 200
    for now in range(200, 500, 5):
        sample(budget, now, (now - 100) / 4)
    assert budget.eta is None  # only 295 seconds since first RPC
    sample(budget, 500, 100)
    assert budget.eta == pytest.approx(800 * 4 + 512000 / (budget.confirmed / 300))
    budget.assembled = 550
    budget.finish(1, "ok")
    assert history.seconds_per_media_second == 450 / 900


def test_recovery_tail_stall_and_flood_wait():
    budget = TransferBudget(900, True, None, None)
    budget.check(10000)  # still waiting on the global semaphore
    budget.started = budget.first_part = 0
    for t in range(0, 600, 5):
        sample(budget, t, t / 5 if t < 340 else 68 + (t - 340))
    budget.check(1200, cooling=True)
    for t in range(2400, 2700, 5):
        sample(budget, t, 860 + (t - 2400) / 20)
    with pytest.raises(SlowVolumeError, match="stall"):
        budget.check(3000)


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [UploadPausedError, UploadCancelledError, SlowVolumeError, PikPakThrottledError])
async def test_silent_stream_control_and_cleanup(error):
    proxy = LocalPagedRangeProxy(SimpleNamespace(file_id="mock", total_bytes=100000), adaptive=True)
    budget = TransferBudget(900, True, proxy, None)
    stopped = asyncio.Event()

    async def silent():
        budget.started = time.monotonic() - 500
        budget._last_progress = budget.started
        if error is PikPakThrottledError:
            proxy.read_error = error("overload", status=429, retry_after=42)
        try:
            await asyncio.Event().wait()
        finally:
            stopped.set()

    def control():
        if error in (UploadPausedError, UploadCancelledError):
            raise error()

    with pytest.raises(error):
        await asyncio.wait_for(budget.watch(silent(), control, lambda: False, lambda: False), 3)
    assert stopped.is_set()


@pytest.mark.asyncio
async def test_rpc_counter_includes_retry_and_starts_before_ack():
    client = AsyncMock(side_effect=[TimeoutError(), True])
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=client)
    budget = uploader.transfer = TransferBudget(30, True, None, None)
    req = SimpleNamespace(bytes=b"abcdefgh")
    with pytest.raises(TimeoutError):
        await uploader._send_part_request(None, req)
    first = budget.first_part
    assert first is not None and budget.sent == 8 and budget.confirmed == 0
    await uploader._send_part_request(None, req)
    assert budget.first_part == first and budget.sent == 16 and budget.confirmed == 8


@pytest.mark.asyncio
@pytest.mark.parametrize("ext", [".ts", ".m2ts", ".mts", ".mp4", ".mov", ".m4v", ".mkv", ".webm"])
async def test_proxy_ffmpeg_inputs_on_refresh(ext, monkeypatch):
    monkeypatch.setattr(
        "app.core.pipeline.engines.pikpak.fmp4._resolve_fmp4_proxy_cache_budget_bytes", AsyncMock(return_value=None)
    )
    ts = ext in {".ts", ".m2ts", ".mts"}
    ch = Fmp4SplitChannel(
        item=PublishItem("mock", "video" + ext, 100000, source_type="pikpak"),
        context=PublishContext("mock", 1),
        threshold=50000,
        get_fresh_url=AsyncMock(return_value="fresh"),
        initial_url="initial",
        ext=ext,
        copy_audio=False,
        total_duration=60,
        keyframe_pts=None,
        thumb_bytes=None,
    )
    try:
        await ch.init_proxy()
        assert ch.proxy.max_shared_pages * ch.proxy.page_size == 8 * 1024**2
        initial = ch.stream_input_url
        assert await ch.refresh_url() == initial
        assert ch.inner_provider._current_url == "fresh"
        v, a, dual = pipe._resolve_stream_urls(initial, None, False, force_single_input=ts)
        cmd, _, _ = pipe._build_ffmpeg_command(
            video_url=v,
            audio_url=a,
            is_dual=dual,
            start_sec=0,
            end_sec=30,
            file_name="volume.mp4",
            copy_audio=False,
            is_mkv=ext in (".mkv", ".webm"),
            audio_copy_tracks=(0,) if ts else None,
        )
        assert cmd.count("-i") == (1 if ts else 2)
        if ts:
            assert v == ch.proxy.main_url and "0:a?" in cmd
        else:
            assert (v, a) == (ch.proxy.video_url, ch.proxy.audio_url)
    finally:
        await ch.aclose()


@pytest.mark.asyncio
async def test_adaptive_range_replay_and_foreground_promotion():
    gate = asyncio.Event()
    started = asyncio.Event()
    calls = []

    async def read(offset, size):
        calls.append(offset // 4096)
        if offset == 3 * 4096:
            started.set()
            await gate.wait()
        return bytes(size)

    proxy = LocalPagedRangeProxy(
        SimpleNamespace(file_id="mock", total_bytes=4096 * 40, read_chunk=read),
        page_size=4096,
        adaptive=True,
        page_prefetch_window=2,
    )
    video, audio = (proxy._get_channel_state(k) for k in ("video", "audio"))
    try:
        for idx in range(2):
            await proxy._get_page_bytes(video, idx)
        assert calls == [0, 1]
        await proxy._get_page_bytes(video, 2)
        await asyncio.wait_for(started.wait(), 1)
        shared = asyncio.create_task(proxy._get_page_bytes(audio, 3))
        await asyncio.sleep(0)
        proxy.set_backpressure(True)
        await proxy._get_page_bytes(video, 20)
        gate.set()
        assert await shared == bytes(4096)
        assert calls.count(3) == 1
        await proxy.end_read()
        assert not video.in_flight and 3 in video.pages
    finally:
        await proxy.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("adaptive", "expected"), [(False, 4), (True, 2)])
async def test_fixed_vs_adaptive_probe(adaptive, expected):
    provider = SimpleNamespace(file_id="mock", total_bytes=4096 * 30, read_chunk=AsyncMock(return_value=bytes(4096)))
    proxy = LocalPagedRangeProxy(provider, page_size=4096, adaptive=adaptive, page_prefetch_window=2)
    state = proxy._get_channel_state("main")
    try:
        for idx in range(2):
            await proxy._get_page_bytes(state, idx)
        await asyncio.gather(*proxy._background_tasks)
        assert proxy.bytes_fetched == 4096 * expected
    finally:
        await proxy.close()


@pytest.mark.asyncio
async def test_proxy_throttle_survives_ffmpeg_failure():
    failure = PikPakThrottledError("overload", status=503, retry_after=55)
    provider = SimpleNamespace(file_id="mock", total_bytes=40960, read_chunk=AsyncMock(side_effect=failure))
    proxy = LocalPagedRangeProxy(provider, page_size=4096, adaptive=True)
    budget = TransferBudget(900, True, proxy, None)

    async def read():
        try:
            await proxy._get_page_bytes(proxy._get_channel_state("main"), 0)
        except PikPakThrottledError:
            raise RuntimeError("FFmpeg exited") from None

    try:
        with pytest.raises(PikPakThrottledError) as exc:
            await budget.watch(read(), lambda: None, lambda: False, lambda: False)
        assert exc.value.retry_after == 55
        assert provider.read_chunk.await_count == 1
    finally:
        await proxy.close()


@pytest.mark.asyncio
async def test_seek_drops_unused_work_and_retains_completed_pages():
    gate = asyncio.Event()

    async def read(offset, size):
        if offset == 3 * 4096:
            gate.set()
            await asyncio.Event().wait()
        return bytes(size)

    provider = SimpleNamespace(file_id="mock", total_bytes=409600, read_chunk=read)
    proxy = LocalPagedRangeProxy(provider, page_size=4096, adaptive=True, page_prefetch_window=2)
    state = proxy._get_channel_state("main")
    try:
        for idx in range(3):
            await proxy._get_page_bytes(state, idx)
        await asyncio.wait_for(gate.wait(), 1)
        abandoned = state.in_flight[3]
        await proxy._get_page_bytes(state, 15)
        assert abandoned.cancelled()
        await proxy.end_read()
        assert proxy.peak_fetches <= 3
        assert 2 in state.pages and 3 not in state.pages
        for idx in range(20, 23):
            await proxy._get_page_bytes(state, idx)
        await asyncio.gather(*state.in_flight.values())
        assert proxy.unused_bytes == 4096
        await proxy._get_page_bytes(state, 27)
        await proxy._get_page_bytes(state, 30)
        await proxy._get_page_bytes(state, 33)
        await proxy._get_page_bytes(state, 36)
        assert proxy.wasted_bytes == 4096 and proxy.unused_bytes == 0
    finally:
        await proxy.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("received", [True, False])
async def test_repair_counts_payload_without_advancing_unique_progress(received, caplog):
    client = AsyncMock(side_effect=[True, True if received else TimeoutError()])
    uploader = pipe.ZeroDiskFmp4StreamUploader(client=client)
    budget = uploader.transfer = TransferBudget(30, True, None, None)
    data = bytes(pipe.PART_SIZE)
    uploader.prefix_cache = {1: data}
    with caplog.at_level("INFO", logger="app.core.fmp4_transfer"), budget:
        await uploader._send_part_request(None, SimpleNamespace(bytes=data))
        first = budget.first_part
        if received:
            assert await uploader.repair_prefix_part(1, 24)
        else:
            with pytest.raises(TimeoutError):
                await uploader.repair_prefix_part(1, 24)
        assert not await uploader.repair_prefix_part(1, 24)
    assert budget.first_part == first
    assert budget.sent == len(data) * 2
    assert budget.confirmed == len(data)
    assert budget.repair_attempts == 1 and budget.repair_sent == len(data)
    assert budget.repair_confirmed == (len(data) if received else 0)
    assert f"repair_ack_B={budget.repair_confirmed}" in caplog.text
    assert f" ack_B={len(data)} " in caplog.text
