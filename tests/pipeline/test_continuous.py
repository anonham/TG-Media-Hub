"""Offline production queue replay. Run with -s to compare like-for-like transfer counters."""

import asyncio
import json
import shutil
import struct
import subprocess
import tempfile
import time
from collections import defaultdict
from functools import cache, lru_cache
from itertools import pairwise
from pathlib import Path
from unittest.mock import AsyncMock

import psutil
import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer
from telethon.tl import functions, types

from app.config import settings
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.pipeline.engines.pikpak import fmp4
from app.core.pipeline.models import PublishItem
from pipeline import test_volume_recovery as recovery
from pipeline.test_volume_recovery import Telegram, eng, nodes, params, pipe, repair

queue_case = recovery.case
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="requires FFmpeg and ffprobe"),
]


def ffmpeg(*args):
    return subprocess.check_output(["ffmpeg", "-v", "error", "-xerror", *map(str, args)], timeout=30)


@pytest.fixture(scope="module")
def sample(tmp_path_factory):
    """Encode each distinct input once per worker. Each case gets a private copy."""

    @cache
    def encode(suffix, gop, bf):
        path = tmp_path_factory.mktemp("replay") / ("source" + suffix)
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

    def write(path, gop=50, bf=0):
        data = encode(path.suffix, gop, bf)
        path.write_bytes(data)
        return data

    return write


@lru_cache(maxsize=8)
def _reference_hashes(suffix, data):
    """Key expected hashes by the original bytes, never by the delivered volumes."""
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / ("source" + suffix)
        path.write_bytes(data)
        reference = path.with_name("ref.mp4")
        ffmpeg("-i", path, "-c:v", "copy", reference)
        return frames(path), packets(reference)[1]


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
    expected_frames, expected_packets = _reference_hashes(path.suffix, path.read_bytes())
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
    assert decoded == expected_frames
    assert copied == expected_packets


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
        self.documents = {}
        self.in_flight = asyncio.Event()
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
        self.configure_plans(monkeypatch)
        monkeypatch.setattr(fmp4, "_resolve_fmp4_proxy_cache_budget_bytes", AsyncMock(return_value=512 * 1024))
        original = Telegram.__call__
        init = eng.Fmp4SplitChannel.init_proxy

        async def proxy(channel):
            await init(channel)
            channel.inner_provider.tracked_ranges = []
            self.proxies.append(channel.proxy)

        async def send(client, req):
            if isinstance(req, (functions.upload.SaveFilePartRequest, functions.upload.SaveBigFilePartRequest)):
                if self.stop and experiment == "cancel" and self.attempts[-1] == 4:
                    self.in_flight.set()
                    await asyncio.Event().wait()  # cancelled with the active worker
                if experiment == "slow":
                    await asyncio.sleep(0.01)
                assert req.file_part not in self.chunks[req.file_id]
                self.chunks[req.file_id][req.file_part] = req.bytes
                return True
            document = isinstance(req, functions.messages.UploadMediaRequest) and isinstance(
                req.media, types.InputMediaUploadedDocument
            )
            if document and self.uploaders[-1].continuous:
                active = self.proxies[-1]
                assert active.suppress_prefetch
                if experiment == "demand" and len(self.uploaders) == 1:
                    await self.hold_demand(active, monkeypatch)
            result = await original(client, req)
            if document:
                self.documents[result.document.id] = req.media.file.id
            return result

        async def stream(uploader, **kw):
            return await self.stream(uploader, **kw)

        monkeypatch.setattr(eng.Fmp4SplitChannel, "init_proxy", proxy)
        monkeypatch.setattr(Telegram, "__call__", send)
        monkeypatch.setattr(pipe.ZeroDiskFmp4StreamUploader, "stream_to_telegram", stream)

    def configure_plans(self, monkeypatch):
        experiment = self.scenario
        self.case.probe.return_value = (self.ext, True, 12.0, [0, 2, 4, 6, 8, 10])
        cuts = [0, 8, 12] if experiment == "early" else [0, 4, 8, 12]
        if experiment in ("child", "saved"):
            cuts = [0, 4, 12]
        if experiment == "long_run":
            cuts = [0, 72, 76, 80]
            self.case.probe.return_value = (self.ext, True, 80.0, cuts[:-1])
        if experiment == "blind":
            cuts = [0, 4.2, 8.6, 12]
        plans = [
            Fmp4PartPlan(i + 1, len(cuts) - 1, a, b, b - a, "out.mp4", is_blind=experiment == "blind")
            for i, (a, b) in enumerate(pairwise(cuts))
        ]
        monkeypatch.setattr(eng.Fmp4SplitChannel, "plan_volumes", lambda *_: plans)

    async def stream(self, uploader, **kw):
        self.attempts.append(kw["start_sec"])
        if self.stop and self.scenario == "sparse" and kw["start_sec"] in (0, 8):
            raise TimeoutError
        if self.stop and self.scenario == "saved" and kw["start_sec"] == 4:
            raise TimeoutError
        if self.scenario == "exit" and kw["start_sec"] == 4 and self.stop:
            self.stop = False
            if uploader.continuous:
                proc = uploader.continuous.proc
                if proc.returncode is None:
                    proc.kill()
            raise OSError("simulated broken FFmpeg pipe")
        if self.scenario == "demand" and kw["start_sec"] == 4:
            proxy = self.proxies[-1]
            assert await asyncio.wait_for(self.demand, 5) == self.data[: proxy.page_size + 1]
        self.uploaders.append(uploader)
        assert uploader.transfer.first_part is None and uploader.transfer.confirmed == 0
        return await self.case.real_stream(uploader, **kw)

    async def hold_demand(self, proxy, monkeypatch):
        waiting = asyncio.Event()
        resumed = asyncio.Event()
        gate = proxy._consumer_ready
        wait = gate.wait

        async def observe():
            waiting.set()
            await wait()
            resumed.set()

        async def read():
            async with (
                ClientSession() as client,
                client.get(proxy.main_url, headers={"Range": f"bytes=0-{proxy.page_size}"}) as response,
            ):
                assert response.status == 206
                return await response.read()

        monkeypatch.setattr(gate, "wait", observe)
        self.demand = asyncio.create_task(read())
        await asyncio.wait_for(waiting.wait(), 5)
        assert not resumed.is_set() and not self.demand.done()

    async def cancel_in_flight(self):
        task = asyncio.create_task(self.publish())
        try:
            await asyncio.wait_for(self.in_flight.wait(), 10)
            current = self.uploaders[-1]
            assert current._workers and any(not t.done() for t in current._workers)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert all(t.done() for t in current._workers)
        assert current._proc.returncode is not None
        if reader := current.continuous:
            assert reader.closed and reader.stderr.done() and reader.pending is None
        assert nodes()["1"]["message"] and not nodes()["2"].get("message")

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

    async def run(self, data, *, expect_gap=False):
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
                await self.cancel_in_flight()
                self.stop = False
                self.attempts.clear()
                settings.PIKPAK_FMP4_CONTINUOUS = False
            if self.scenario in ("sparse", "saved"):
                expected = ["2.1"] if self.scenario == "saved" else ["1", "3"]
                assert (await self.publish()).missing_volumes == expected
                if self.scenario == "saved":
                    assert params()["volume_plans"]["f"]["identity"]["continuous_version"] == 1
                    settings.PIKPAK_FMP4_CONTINUOUS = False
                await repair()
                self.stop = False
                self.attempts.clear()

                self.case.ctx.volume_repair = params()["volume_repair"]
                self.case.ctx.repair_id = params()["volume_repair_id"]
            result = await self.publish()
            if expect_gap:
                return result
            assert len(result.message_ids) == 3 and not result.missing_volumes
            self.message_ids = result.message_ids
            if self.scenario == "cancel":
                assert self.attempts == [4, 8]
            if self.scenario == "sparse":
                assert self.attempts == [0, 8]
            count = len(self.proxies), len(self.case.client.requests)
            assert (await self.publish()).message_ids == result.message_ids
            assert count == (len(self.proxies), len(self.case.client.requests))
            return result

    def delivered_files(self):
        messages = self.case.client.messages
        ids = [self.documents[messages[mid].document.id] for mid in self.message_ids]
        assert len(set(ids)) == 3
        return [b"".join(parts[i] for i in range(len(parts))) for parts in (self.chunks[key] for key in ids)]

    def report(self, mode, seconds, rss):
        delivered = self.uploaders
        files = self.delivered_files()
        if self.scenario == "early":
            assert nodes()["1.1"]["boundary"]
            assert delivered[0].early.align is None and delivered[0].early.closed
        assert len(files) == len(self.chunks) == 3
        assert all(u._proc.returncode is not None and all(t.done() for t in u._workers) for u in delivered)
        starts = len({id(u._proc) for u in delivered})
        sent = sum(u.transfer.sent for u in delivered)
        ack = sum(u.transfer.confirmed for u in delivered)
        assert ack == sum(map(len, files))
        assert sent > ack if self.scenario == "cancel" else sent == ack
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
        assert starts == (4 if self.scenario == "cancel" and not mode else expected)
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
async def test_replay(queue_case, tmp_path, monkeypatch, mode, ext, experiment, sample):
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


async def test_cancel_then_reopen_with_b_frames(queue_case, tmp_path, monkeypatch, sample):
    path = tmp_path / "reordered.ts"
    replay = Replay(queue_case, monkeypatch, ".ts", True, "cancel")
    await replay.run(sample(path, bf=3))
    verify(path, replay.report(True, 0, 0))


def unsupported_sample(path, kind):
    # The first four seconds are eligible. Only a later GOP in child 2.1
    # requires independent processing, after volume 1 has a receipt.
    if kind in ("vfr", "jump"):
        video = "testsrc2=s=384x216:r=25:d=12"
        last = 165 if kind == "vfr" else 166
        options = ["-vf", rf"select=not(between(n\,165\,{last}))", "-fps_mode", "vfr"]
    else:
        video = "testsrc2=s=768x432:r=5:d=12"
        index = 30 if kind == "idr" else 31
        options = ["-vf", rf"noise=alls=85:allf=u:enable=eq(n\,{index})", "-qp", "6"]
    ffmpeg(
        "-f",
        "lavfi",
        "-i",
        video,
        *options,
        "-c:v",
        "libx264",
        "-bf",
        0,
        "-force_key_frames",
        "expr:gte(t,n_forced*2)",
        "-sc_threshold",
        0,
        "-preset",
        "ultrafast",
        path,
    )
    return path.read_bytes()


@pytest.mark.parametrize("kind", ["vfr", "idr", "non_idr"])
@pytest.mark.parametrize("scenario", ["child", "saved"])
async def test_strict_child_fallback(queue_case, tmp_path, monkeypatch, kind, scenario):
    from app.core import fmp4_continuous
    from app.core.iso_bmff import early_close as iso_early_close
    from app.core.pipeline.engines.pikpak.volume_publish import VolumePublisher

    if kind in ("idr", "non_idr"):
        monkeypatch.setattr(iso_early_close, "MAX_ACCESS_UNIT", 256 * 1024)
        monkeypatch.setattr(fmp4_continuous, "MAX_ACCESS_UNIT", 256 * 1024)

    async def split_second(publisher, root):
        if root["key"] == "2":
            return await publisher.split(root, predictive=True)
        return None

    monkeypatch.setattr(VolumePublisher, "try_precut", split_second)
    path = tmp_path / "unsupported.ts"
    replay = Replay(queue_case, monkeypatch, ".ts", True, scenario)
    await replay.run(unsupported_sample(path, kind))
    assert replay.attempts == ([0, 4, 4, 8] if scenario == "child" else [4])
    assert replay.uploaders[0].continuous.closed
    assert not replay.uploaders[-1].continuous
    assert all(u.verify_audio_tracks == 0 for u in replay.uploaders)
    assert len({u.file_id for u in replay.uploaders}) == len(replay.uploaders)
    verify_fallback(path, replay.delivered_files(), [4, 4, 4])


async def test_long_run_retries_same_volume(queue_case, tmp_path, monkeypatch):
    path = tmp_path / "long-run.ts"
    # 72 seconds at 60 fps puts 4320 samples in one otherwise valid GOP.
    ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "testsrc2=s=64x64:r=60:d=80",
        "-c:v",
        "libx264",
        "-bf",
        0,
        "-g",
        4500,
        "-force_key_frames",
        "0,72,76",
        "-sc_threshold",
        0,
        "-preset",
        "ultrafast",
        path,
    )
    replay = Replay(queue_case, monkeypatch, ".ts", True, "long_run")
    await replay.run(path.read_bytes())
    assert replay.attempts == [0, 0, 72, 76]
    first, *standalone = replay.uploaders
    assert first.continuous.closed and first.file_id != standalone[0].file_id
    assert all(not u.continuous and u.verify_audio_tracks == 0 for u in standalone)
    verify_fallback(path, replay.delivered_files(), [72, 4, 4])


def verify_fallback(path, files, durations):
    expected_frames, expected_packets = _reference_hashes(path.suffix, path.read_bytes())
    copied, decoded = [], []
    for i, (data, expected) in enumerate(zip(files, durations, strict=True)):
        part = path.with_name(f"out{i}.mp4")
        part.write_bytes(data)
        duration, hashes = packets(part)
        assert duration == pytest.approx(expected)
        copied.extend(hashes)
        decoded.extend(frames(part))
    assert copied == expected_packets
    assert decoded == expected_frames


@pytest.mark.parametrize("kind", ["jump", "idr"])
async def test_standalone_rejects_jump_or_unverifiable_proof(tmp_path, monkeypatch, kind):
    from app.core.fmp4_early_close import ClosePolicy
    from app.core.fmp4_transfer import TransferBudget
    from app.core.iso_bmff import early_close as iso_early_close
    from app.volume_ranges import UnsafeCut

    if kind == "idr":
        monkeypatch.setattr(iso_early_close, "MAX_ACCESS_UNIT", 256 * 1024)

    path = tmp_path / "unsafe.ts"
    unsupported_sample(path, kind)
    plan = Fmp4PartPlan(2, 3, 6, 8, 2, "out.mp4")
    uploader = pipe.ZeroDiskFmp4StreamUploader(None)
    uploader.transfer = TransferBudget(2, True, None, None)
    proof = {"idr": "saved"} if kind == "idr" else None
    uploader.early = ClosePolicy(plan, required=True, expected=proof)
    uploader.verify_audio_tracks = 0
    with pytest.raises(UnsafeCut, match="access_unit_limit" if proof else "时间戳"):
        await uploader.stream_to_telegram(
            str(path), 6, 8, plan.part_name, force_single_input=True, inspect_sink=AsyncMock(), audio_copy_tracks=()
        )


async def test_demand_waits_for_next_volume(queue_case, tmp_path, monkeypatch, sample):
    from app.core.stream_readahead_proxy import LocalPagedRangeProxy

    monkeypatch.setattr(LocalPagedRangeProxy, "DEFAULT_PAGE_SIZE", 256 * 1024)
    replay = Replay(queue_case, monkeypatch, ".ts", True, "demand")
    await replay.run(sample(tmp_path / "demand.ts"))
    assert replay.demand.done() and replay.attempts == [0, 4, 8]


async def test_blind_joins_move_before_upload(queue_case, tmp_path, monkeypatch, sample):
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


async def test_blind_join_probe_retries_once_on_cold_timeout(queue_case, tmp_path, monkeypatch, sample):
    from app.core import volume_timing
    from app.core.pipeline.engines.pikpak import volume_publish as vp_mod

    path = tmp_path / "cold_blind.ts"
    data = sample(path, bf=0)
    orig_probe = volume_timing.probe_keyframe_before
    calls = 0

    async def flaky_probe(url: str, low: float, high: float, **kw):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("cold CDN probe timeout")
        return await orig_probe(url, low, high, **kw)

    monkeypatch.setattr(vp_mod, "probe_keyframe_before", flaky_probe)
    replay = Replay(queue_case, monkeypatch, ".ts", False, "blind")
    await replay.run(data)
    assert calls >= 2
    roots = list(nodes().values())
    assert [v["spec"]["start_sec"] for v in roots] == [0, 4, 8]


async def test_blind_join_probe_fails_closed_on_persistent_timeout(queue_case, tmp_path, monkeypatch, sample):
    from app.core.pipeline.engines.pikpak import volume_publish as vp_mod
    from app.core.scheduler import RetryableTaskError

    path = tmp_path / "timeout_blind.ts"
    data = sample(path, bf=0)

    async def always_timeout(_url: str, _low: float, _high: float, **_kw):
        raise TimeoutError("persistent CDN probe timeout")

    monkeypatch.setattr(vp_mod, "probe_keyframe_before", always_timeout)
    fail_replay = Replay(queue_case, monkeypatch, ".ts", False, "blind")
    with pytest.raises(RetryableTaskError, match="盲切边界关键帧探测超时"):
        await fail_replay.run(data)
    assert not queue_case.client.messages


async def test_blind_join_probe_unsafe_cut_records_gap_cleanly(queue_case, tmp_path, monkeypatch, sample):
    from app.core.pipeline.engines.pikpak import volume_publish as vp_mod
    from app.volume_ranges import UnsafeCut

    path = tmp_path / "unsafe_blind.ts"
    data = sample(path, bf=0)

    async def always_unsafe(_url: str, _low: float, _high: float, **_kw):
        raise UnsafeCut("盲切边界前未找到可对齐的关键帧")

    monkeypatch.setattr(vp_mod, "probe_keyframe_before", always_unsafe)
    fail_replay = Replay(queue_case, monkeypatch, ".ts", False, "blind")
    result = await fail_replay.run(data, expect_gap=True)
    plan_nodes = nodes()
    assert "1" in result.missing_volumes
    assert set(result.missing_volumes) == {key for key, node in plan_nodes.items() if node.get("gap")}
    assert plan_nodes["1"].get("gap") and not plan_nodes["1"].get("message")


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
    for i, data in enumerate(replay.delivered_files()):
        output = tmp_path / f"audio{i}.mp4"
        output.write_bytes(data)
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
        if reader.proc is not None:
            assert reader.proc.returncode is not None
        if reader.stderr is not None:
            assert reader.stderr.done()


async def test_start_failure_preserves_original_error(tmp_path, monkeypatch, sample):
    path = tmp_path / "source.ts"
    sample(path)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(side_effect=OSError("failed to launch")))
    with pytest.raises(OSError, match="failed to launch"):
        await local_sequence(path, [0, 4, 8, 12])


async def test_concurrent_short_tail_and_rejected_discontinuities(tmp_path, sample):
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
        pos = 0
        while pos < len(sample):
            size = struct.unpack_from(">I", sample, pos)[0]
            pos += 4
            assert 0 < size <= len(sample) - pos
            if sample[pos] & 31 == 7:
                assert size > 1
                break
            pos += size
        else:
            pytest.fail("fixture must contain an SPS in the pending IDR")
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
