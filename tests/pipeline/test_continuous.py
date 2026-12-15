"""Offline production queue replay. Run with -s to compare like-for-like transfer counters."""

import asyncio
import json
import shutil
import struct
import subprocess
import time
from collections import defaultdict
from itertools import pairwise
from unittest.mock import AsyncMock

import psutil
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from telethon.tl import functions

from app.config import settings
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pipeline.engines.pikpak import fmp4
from app.core.pipeline.models import PublishItem
from pipeline import test_volume_recovery as recovery
from pipeline.test_volume_recovery import Telegram, eng, nodes, params, pipe, repair

queue_case = recovery.case
pytestmark = [pytest.mark.asyncio, pytest.mark.skipif(not shutil.which("ffmpeg"), reason="requires FFmpeg")]


def ffmpeg(*args):
    return subprocess.check_output(["ffmpeg", "-v", "error", "-xerror", *map(str, args)], timeout=30)


def sample(path, gop=50, bf=0):
    ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "testsrc2=s=384x216:r=25:d=12",
        "-c:v",
        "libx264",
        "-bf",
        bf,
        "-g",
        gop,
        "-sc_threshold",
        0,
        "-preset",
        "ultrafast",
        path,
    )
    return path.read_bytes()


def frames(path, *options):
    data = ffmpeg(*options, "-i", path, "-map", "0:v:0", "-f", "framehash", "-")
    return [line.split(b",")[-1] for line in data.splitlines() if not line.startswith(b"#")]


def packets(path):
    info = json.loads(
        subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,duration:packet=data_hash",
                "-show_data_hash",
                "sha256",
                "-of",
                "json",
                str(path),
            ],
            timeout=20,
        )
    )
    assert len(info["streams"]) == 1
    return float(info["streams"][0]["duration"]), [p["data_hash"] for p in info["packets"]]


def verify(path, files):
    reference = path.with_name("ref.mp4")
    ffmpeg("-i", path, "-c:v", "copy", reference)
    decoded, copied = [], []
    for i, data in enumerate(files):
        part = path.with_name(f"part{i}.mp4")
        part.write_bytes(data)
        assert struct.unpack_from(">I", data, data.index(b"mfhd") + 8)[0] == 1
        assert struct.unpack_from(">Q", data, data.index(b"tfdt") + 8)[0] == 0
        assert b"sidx" in data
        duration, hashes = packets(part)
        assert duration == pytest.approx(len(hashes) / 25)
        copied.extend(hashes)
        pictures = frames(part)
        assert frames(part, "-ss", "1") == pictures[25:]
        decoded.extend(pictures)
    assert decoded == frames(path)
    assert copied == packets(reference)[1]


async def peak_rss(samples):
    process = psutil.Process()
    while True:
        rss = process.memory_info().rss
        for child in process.children(recursive=True):
            try:
                rss += child.memory_info().rss
            except psutil.Error:
                continue
        samples.append(rss)
        await asyncio.sleep(0.01)


class Replay:
    def __init__(self, case, monkeypatch, ext, mode, experiment):
        self.chunks = defaultdict(dict)
        self.uploaders = []
        self.proxies = []
        self.scenario = experiment
        self.attempts = []
        self.case = case
        self.ext = ext
        self.stop = True
        monkeypatch.setattr(settings, "PIKPAK_FMP4_CONTINUOUS", mode)
        monkeypatch.setattr(settings, "PIKPAK_FMP4_SPLIT_FANOUT", 2)
        monkeypatch.setattr(settings, "PIKPAK_FMP4_EARLY_CLOSE", "apply" if experiment == "early" else "off")
        case.probe.return_value = (ext, True, 12.0, [0, 2, 4, 6, 8, 10])
        cuts = [0, 8, 12] if experiment == "early" else [0, 4, 8, 12]
        if experiment == "blind":
            cuts = [0, 4.2, 8.6, 12]
        plans = [
            Fmp4PartPlan(i + 1, len(cuts) - 1, a, b, b - a, "out.mp4", is_blind=experiment == "blind")
            for i, (a, b) in enumerate(pairwise(cuts))
        ]
        monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: plans)
        monkeypatch.setattr(fmp4, "_resolve_fmp4_proxy_cache_budget_bytes", AsyncMock(return_value=512 * 1024))
        original = Telegram.__call__
        init = eng.Fmp4SplitChannel.init_proxy

        async def proxy(channel):
            await init(channel)
            channel.inner_provider.tracked_ranges = []
            self.proxies.append(channel.proxy)

        async def send(client, req):
            if isinstance(req, (functions.upload.SaveFilePartRequest, functions.upload.SaveBigFilePartRequest)):
                if experiment == "slow":
                    await asyncio.sleep(0.01)
                assert req.file_part not in self.chunks[req.file_id]
                self.chunks[req.file_id][req.file_part] = req.bytes
                return True
            if isinstance(req, functions.messages.UploadMediaRequest) and self.uploaders[-1].continuous:
                assert self.proxies[-1].suppress_prefetch
            return await original(client, req)

        async def stream(uploader, **kw):
            self.attempts.append(kw["start_sec"])
            if self.stop and experiment == "sparse" and kw["start_sec"] in (0, 8):
                raise TimeoutError
            if self.stop and experiment == "cancel" and kw["start_sec"] == 4:
                raise asyncio.CancelledError
            if experiment == "exit" and kw["start_sec"] == 4 and self.stop:
                self.stop = False
                if uploader.continuous:
                    proc = uploader.continuous.proc
                    if proc.returncode is None:
                        proc.kill()
                raise OSError("simulated broken FFmpeg pipe")
            self.uploaders.append(uploader)
            assert uploader.transfer.first_part is None and uploader.transfer.confirmed == 0
            return await case.real_stream(uploader, **kw)

        monkeypatch.setattr(eng.Fmp4SplitChannel, "init_proxy", proxy)
        monkeypatch.setattr(Telegram, "__call__", send)
        monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)

    async def serve(self, request):
        start, end = map(int, request.headers["Range"][6:].split("-"))
        if request.path == "/expired":
            return web.Response(status=403)
        if self.scenario == "slow":
            await asyncio.sleep(0.01)
        return web.Response(
            status=206,
            body=self.data[start : end + 1],
            headers={"Content-Range": f"bytes {start}-{end}/{len(self.data)}"},
        )

    async def publish(self):
        ctx = self.case.ctx
        item = PublishItem("f", "movie.mp4", len(self.data), source_type="pikpak", video_codec="h264")
        cap = len(self.data) // 2 if self.scenario == "early" else len(self.data) * 2
        return await self.case.engine._publish_fmp4_split_item(self.case.client, item, cap, ctx)

    async def run(self, data):
        self.data = data
        app = web.Application()
        app.router.add_get("/{link}", self.serve)
        async with TestServer(app, host="127.0.0.1") as server:
            fresh = str(server.make_url("/fresh"))
            self.case.engine._probe_and_precheck_stream_url.return_value = (
                str(server.make_url("/expired")) if self.scenario == "refresh" else fresh
            )
            self.case.engine._link_provider.return_value = [fresh]
            if self.scenario == "cancel":
                with pytest.raises(asyncio.CancelledError):
                    await self.publish()
                self.stop = False
                assert nodes()["1"]["message"]
                self.attempts.clear()
                settings.PIKPAK_FMP4_CONTINUOUS = False
            if self.scenario == "sparse":
                assert (await self.publish()).missing_volumes == ["1", "3"]
                await repair()
                self.stop = False
                self.attempts.clear()

                self.case.ctx.volume_repair = params()["volume_repair"]
                self.case.ctx.repair_id = params()["volume_repair_id"]
            result = await self.publish()
            assert len(result.message_ids) == 3 and not result.missing_volumes
            if self.scenario == "cancel":
                assert self.attempts == [4, 8]
            if self.scenario == "sparse":
                assert self.attempts == [0, 8]
            count = len(self.proxies), len(self.case.client.requests)
            assert (await self.publish()).message_ids == result.message_ids
            assert count == (len(self.proxies), len(self.case.client.requests))

    def report(self, mode, seconds, rss):
        delivered = sorted(self.uploaders, key=lambda u: u.transfer.part)
        files = [
            b"".join(u[i] for i in sorted(u)) for uploader in delivered if (u := self.chunks.get(uploader.file_id))
        ]
        if self.scenario == "early" and mode:
            assert nodes()["1.1"]["boundary"]
        assert len(files) == len(self.chunks) == 3
        assert all(u._proc.returncode is not None and all(t.done() for t in u._workers) for u in delivered)
        starts = len({id(u._proc) for u in delivered})
        sent = sum(u.transfer.sent for u in delivered)
        ack = sum(u.transfer.confirmed for u in delivered)
        assert sent == ack == sum(map(len, files))
        metrics = dict(
            ext=self.ext,
            mode=mode,
            case=self.scenario,
            starts=starts,
            volumes=len(files),
            source=sum(p.provider.range_bytes for p in self.proxies),
            overlap=sum(p.provider.repeat_bytes for p in self.proxies),
            ranges=sum(p.provider.range_requests for p in self.proxies),
            unused=sum(p.wasted_bytes + p.unused_bytes for p in self.proxies),
            upload=sent,
            ack=ack,
            elapsed=round(seconds, 3),
            peak_rss=rss,
        )
        if rss:
            print(metrics)
        if self.scenario == "exit":
            assert self.attempts == [0, 4, 4, 8]
        if self.scenario == "refresh":
            assert sum(p.provider.expired_links for p in self.proxies) == 1
        expected = 1 if mode and self.ext == ".ts" and self.scenario not in ("cancel", "sparse", "exit") else 3
        assert starts == (4 if self.scenario == "early" and not mode else expected)
        return files


@pytest.mark.parametrize("mode", [False, True])
@pytest.mark.parametrize(
    ("ext", "experiment"),
    [
        (".mp4", "normal"),
        (".mkv", "normal"),
        *((".ts", s) for s in ("normal", "slow", "refresh", "long", "cancel", "sparse", "early", "exit")),
    ],
)
async def test_replay(queue_case, tmp_path, monkeypatch, mode, ext, experiment):
    path = tmp_path / ("source" + ext)
    data = sample(path, 100 if experiment == "long" else 50)
    replay = Replay(queue_case, monkeypatch, ext, mode, experiment)
    samples = []
    watcher = asyncio.create_task(peak_rss(samples))
    start = time.monotonic()
    try:
        await replay.run(data)
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
    files = replay.report(mode, time.monotonic() - start, max(samples))
    verify(path, files)


async def test_blind_joins_move_before_upload(queue_case, tmp_path, monkeypatch):
    from app.volume_plan import align_roots, check_alignment

    path = tmp_path / "unaligned.ts"
    data = sample(path, bf=3)
    replay = Replay(queue_case, monkeypatch, ".ts", True, "blind")
    await replay.run(data)
    roots = list(nodes().values())
    assert [v["spec"]["start_sec"] for v in roots] == [0, 4, 8]
    assert [v["ranges"]["v0"][:2] for v in roots] == [[0, 4], [4, 8], [8, 12]]
    with pytest.raises(ValueError, match="已有分卷"):
        align_roots(roots[0], dict(roots[1], spec=dict(roots[1]["spec"], is_blind=True)), 3.9)
    left, right = [dict(key=v["key"], spec=dict(v["spec"], is_blind=True), parent="") for v in roots[:2]]
    a, b = align_roots(left, right, 3.9)
    with pytest.raises(ValueError, match="禁止变更"):
        check_alignment(
            dict(identity=dict(continuous_version=1), fanout=2, volumes=[left, right]),
            dict(volumes=[a, dict(b, waiting=True)]),
            {"1": a, "2": b},
        )
    verify(path, replay.report(True, 0, 0))


async def test_multitrack_keeps_per_volume_audio(queue_case, tmp_path, monkeypatch):
    path = tmp_path / "multitrack.ts"
    ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "testsrc2=s=256x144:r=25:d=12",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=500:sample_rate=48000:duration=12",
        "-map",
        "0:v",
        "-map",
        "1:a",
        "-map",
        "1:a",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-bf",
        0,
        "-g",
        50,
        "-sc_threshold",
        0,
        "-c:a:0",
        "aac",
        "-c:a:1",
        "mp2",
        path,
    )
    replay = Replay(queue_case, monkeypatch, ".ts", True, "multi")

    async def probe(url, item, context, **kw):
        item.audio_codec = "aac"
        item.audio_codecs = ("aac", "mp2")
        return ".ts", False, 12.0, None

    monkeypatch.setattr(eng, "probe_fmp4_media", probe)
    await replay.run(path.read_bytes())
    assert all(not u.continuous for u in replay.uploaders)
    totals = [0, 0]
    for i, parts in enumerate(replay.chunks.values()):
        output = tmp_path / f"audio{i}.mp4"
        output.write_bytes(b"".join(parts[k] for k in sorted(parts)))
        streams = json.loads(
            await asyncio.to_thread(
                subprocess.check_output,
                ["ffprobe", "-v", "error", "-show_streams", "-of", "json", str(output)],
                timeout=10,
            )
        )["streams"]
        assert [s["codec_name"] for s in streams] == ["h264", "aac", "aac"]
        for j, track in enumerate(streams[1:]):
            # The existing seek includes audio preroll. Measure from the video origin.
            preroll = float(streams[0]["start_time"]) - float(track["start_time"])
            assert 0 <= preroll < (0.1 if j else 0.4)
            samples = len(ffmpeg("-i", output, "-map", f"0:a:{j}", "-ac", 1, "-f", "s16le", "-")) // 2
            covered = samples / 48000 - preroll
            assert covered == pytest.approx(4, abs=0.07)
            totals[j] += covered
    for seconds in totals:
        assert seconds == pytest.approx(12, abs=0.14)


async def local_sequence(path, cuts, fault=None):
    from app.core.fmp4_continuous import ContinuousRead
    from app.core.fmp4_early_close import ClosePolicy
    from app.core.fmp4_transfer import TransferBudget
    from app.core.stream_chunk_provider import PikPakStreamChunkProvider
    from app.core.stream_readahead_proxy import LocalPagedRangeProxy

    provider = PikPakStreamChunkProvider("f", path.name, path.stat().st_size, AsyncMock())
    proxy = LocalPagedRangeProxy(provider, adaptive=True)
    reader = ContinuousRead(0, cuts[-1], proxy, through_eof=True)
    outputs = []
    try:
        for i, (start, end) in enumerate(pairwise(cuts), 1):
            chunks = {}

            async def receive(index, total, data, chunks=chunks):
                chunks[index] = data

            plan = Fmp4PartPlan(i, len(cuts) - 1, start, end, end - start, "out.mp4")
            uploader = pipe.ZeroDiskFmp4StreamUploader(None)
            uploader.continuous = reader
            uploader.early = ClosePolicy(plan, required=True)
            uploader.transfer = TransferBudget(end - start, True, proxy, None)
            if i == 2 and fault:
                fault(reader)
            await uploader.stream_to_telegram(
                str(path),
                start,
                end,
                plan.part_name,
                force_single_input=True,
                inspect_sink=receive,
                audio_copy_tracks=(),
            )
            outputs.append(b"".join(chunks[i] for i in sorted(chunks)))
        return outputs
    finally:
        await reader.close()
        await proxy.close()
        await provider.aclose()
        assert reader.proc.returncode is not None and reader.stderr.done()


async def test_concurrent_short_tail_and_rejected_discontinuities(tmp_path):
    from app.volume_ranges import UnsafeCut

    path = tmp_path / "tiny.ts"
    sample(path)
    samples = []
    watcher = asyncio.create_task(peak_rss(samples))
    try:
        a, b = await asyncio.gather(*(local_sequence(path, [0, 4, 8, 12]) for _ in range(2)))
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
    assert a == b
    print("two concurrent sessions, sampled process tree peak RSS", max(samples))

    def jump(reader):
        reader.ticks += 1

    def scale(reader):
        reader.timing.tracks["v0"]["scale"] += 1

    def config(reader):
        moof, header, sample = reader.pending
        pos = sample.index(b"\x67")
        reader.pending = (moof, header, sample[: pos + 1] + bytes([sample[pos + 1] ^ 1]) + sample[pos + 2 :])

    for fault in (jump, scale, config):
        with pytest.raises(UnsafeCut):
            await local_sequence(path, [0, 4, 8, 12], fault)
    with pytest.raises(UnsafeCut):
        await local_sequence(path, [0, 4, 8])
    tiny = tmp_path / "one.ts"
    ffmpeg("-i", path, "-t", "8.04", "-c", "copy", tiny)
    pieces = await local_sequence(tiny, [0, 4, 8, 8.04])
    assert len(frames(tiny)) == 201
    assert len(pieces) == 3
    verify(tiny, pieces)
