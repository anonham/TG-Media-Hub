"""Synthetic FFmpeg input, real HTTP on loopback and the production bounded provider."""

import asyncio
import shutil
import subprocess
from itertools import pairwise
from unittest.mock import AsyncMock

import aiohttp
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from app.core.fmp4_early_close import ClosePolicy
from app.core.fmp4_pipe_uploader import ZeroDiskFmp4StreamUploader
from app.core.fmp4_sizing import Flow, recommend
from app.core.fmp4_transfer import TransferBudget, TransferHistory
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.stream_chunk_provider import PikPakStreamChunkProvider
from app.core.stream_readahead_proxy import LocalPagedRangeProxy

PAGE = 65536


async def frame_hashes(source):
    output = await asyncio.to_thread(
        subprocess.check_output,
        [
            "ffmpeg",
            "-v",
            "error",
            "-xerror",
            "-i",
            "pipe:0" if isinstance(source, bytes) else str(source),
            "-map",
            "0:v:0",
            "-f",
            "framehash",
            "-hash",
            "sha256",
            "-",
        ],
        input=source if isinstance(source, bytes) else None,
        timeout=20,
    )
    return [line.split(b",")[-1] for line in output.splitlines() if not line.startswith(b"#")]


async def copy_children(proxy, ext, size):
    advice = recommend(Flow(0.003, size, size / 12, "source"), 0, 12, [2, 4, 6, 8, 10], 4 * 1024**2)
    assert advice.cuts == (4, 8)
    decoded = []
    for start, end in pairwise([0, *advice.cuts, 12]):
        chunks = {}

        async def collect(index, total, data, chunks=chunks):
            chunks[index] = data

        uploader = ZeroDiskFmp4StreamUploader(client=None, max_workers=2, queue_size=8)
        uploader.verify_audio_tracks = 0
        budget = uploader.transfer = TransferBudget(end - start, True, proxy, TransferHistory(mode="observe"))
        with budget:
            stream = uploader.stream_to_telegram(
                pikpak_url=proxy.main_url,
                start_sec=start,
                end_sec=end,
                file_name="out.mp4",
                copy_audio=True,
                force_single_input=True,
                is_mkv=ext == "mkv",
                inspect_sink=collect,
            )
            await budget.watch(stream, lambda: None, lambda: False, lambda: False)
        assert budget.media_s == end - start and budget.fragment_bytes > 0
        decoded.extend(await frame_hashes(b"".join(chunks[i] for i in sorted(chunks))))
    return decoded


async def close_and_seek(proxy, cap):
    plans = [Fmp4PartPlan(1, 1, 0, 12, 12, "root.mp4")]
    proofs = []

    async def commit(end, first, following):
        plans.append(Fmp4PartPlan(1, 1, end, 12, 12 - end, "right.mp4"))
        proofs.append(following)
        return Fmp4PartPlan(1, 1, 0, end, end, "left.mp4")

    decoded = []
    for plan in plans:
        chunks = {}

        async def collect(index, total, data, chunks=chunks):
            chunks[index] = data

        uploader = ZeroDiskFmp4StreamUploader(None)
        if proofs:
            uploader.early = ClosePolicy(plan, expected=proofs[0])
            uploader.verify_audio_tracks = 0
        else:
            uploader.early = ClosePolicy(plan, commit=commit)
        budget = uploader.transfer = TransferBudget(plan.duration_sec, True, proxy, None)
        with budget:
            stream = uploader.stream_to_telegram(
                proxy.main_url,
                plan.start_sec,
                plan.end_sec,
                plan.part_name,
                copy_audio=True,
                force_single_input=True,
                inspect_sink=collect,
                max_part_bytes=None if proofs else cap,
            )
            await budget.watch(stream, lambda: None, lambda: False, lambda: False)
        decoded.extend(await frame_hashes(b"".join(chunks[i] for i in sorted(chunks))))
    assert len(plans) == 2 and plans[1].start_sec in (4, 6, 8)
    return decoded


async def check_shared_pages(proxy, data, requests, refresh):
    provider = proxy.provider
    async with aiohttp.ClientSession() as client:

        async def page(url, index):
            start = index * PAGE
            async with client.get(url, headers={"Range": f"bytes={start}-{start + PAGE - 1}"}) as response:
                assert response.status == 206
                assert await response.read() == data[start : start + PAGE]

        await asyncio.gather(page(proxy.video_url, 0), page(proxy.audio_url, 0))
        assert requests == [(0, PAGE - 1)] * 2
        refresh.assert_awaited_once()
        assert provider.expired_links == 1 and provider.repeat_bytes == 0
        await page(proxy.video_url, 1)
        await page(proxy.video_url, 2)
        # Adaptive reads run in the shared page pool. The foreground
        # HTTP response may arrive before page 3 has finished loading.
        video = proxy._get_channel_state("video")
        await asyncio.wait_for(asyncio.gather(*video.in_flight.values()), timeout=5)
        assert proxy.unused_bytes == PAGE
        proxy.set_backpressure(True)
        await page(proxy.video_url, 3)
        assert len(requests) == 5
        await page(proxy.video_url, 4)
        await page(proxy.audio_url, 0)
        assert provider.repeat_bytes == PAGE
        assert provider.range_requests == len(requests)


@pytest.mark.skipif(not shutil.which("ffmpeg"), reason="requires FFmpeg")
@pytest.mark.parametrize("ext", ["ts", "mp4", "mkv"])
@pytest.mark.asyncio
async def test_local_range_refresh_sharing_shrink_and_hash(tmp_path, ext):
    path = tmp_path / f"generated.{ext}"
    await asyncio.to_thread(
        subprocess.run,
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=s=256x144:r=25",
            "-t",
            "12",
            "-c:v",
            "libx264",
            "-bf",
            "0",
            "-g",
            "50",
            "-sc_threshold",
            "0",
            "-preset",
            "ultrafast",
            str(path),
        ],
        check=True,
        timeout=20,
    )
    data = path.read_bytes()
    requests = []

    async def serve(request):
        start, end = map(int, request.headers["Range"].removeprefix("bytes=").split("-"))
        requests.append((start, end))
        if request.path == "/expired":
            return web.Response(status=403)
        return web.Response(
            status=206, body=data[start : end + 1], headers={"Content-Range": f"bytes {start}-{end}/{len(data)}"}
        )

    app = web.Application()
    app.router.add_get("/{link}", serve)
    async with TestServer(app, host="127.0.0.1") as server:
        refresh = AsyncMock(return_value=str(server.make_url("/fresh")))
        provider = PikPakStreamChunkProvider(
            "sample", path.name, len(data), refresh, initial_url=str(server.make_url("/expired"))
        )
        provider.tracked_ranges = []
        attempts = provider._fetch_range = AsyncMock(wraps=provider._fetch_range)
        proxy = LocalPagedRangeProxy(
            provider, page_size=PAGE, cache_budget_bytes=4 * PAGE, adaptive=True, page_prefetch_window=2
        )
        try:
            await proxy.start()
            await check_shared_pages(proxy, data, requests, refresh)
            await proxy.end_read()
            decoded = await copy_children(proxy, ext, len(data))
            assert len(decoded) == 300 and decoded == await frame_hashes(path)
            if ext == "mp4":
                assert await close_and_seek(proxy, len(data) // 2 + PAGE) == decoded
            assert all(0 < b - a + 1 <= PAGE for a, b in requests)
            # FFmpeg seeks and end_read can cancel speculative requests after
            # the provider starts them but before the loopback server sees them.
            assert provider.range_requests == attempts.await_count
            assert len(requests) <= provider.range_requests
            assert all(0 < call.args[2] <= PAGE for call in attempts.await_args_list)
            assert provider.range_bytes - provider.repeat_bytes == sum(b - a for a, b in provider.tracked_ranges)
            assert provider.range_bytes - provider.repeat_bytes <= len(data)
            assert proxy.peak_pages <= 4 and proxy.peak_fetches <= 3
        finally:
            await proxy.close()
            await provider.aclose()
