"""Real FFmpeg, simulated upload RPCs and a virtual transfer clock."""

import asyncio
import logging
import shutil
import struct
import subprocess
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
from telethon.tl import functions, types

from app.core import fmp4_pipe_uploader as pipe
from app.core.fmp4_early_close import BoundaryReader, ClosePolicy
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget
from app.core.iso_bmff.early_close import MAX_ACCESS_UNIT, Run, Video, idr_digest
from app.core.iso_bmff.fragmented import Fmp4PartPlan, _iter_iso_boxes
from app.core.volume_timing import OutputTiming, UnsafeCut, verify_join

requires_media = pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="requires FFmpeg")


def make_sample(path, *, bf=3, options=(), audio=(), large=False):
    pattern = "640x360" if large else "160x96"
    duration = 32 if large else 10
    cmd = ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", f"testsrc2=s={pattern}:r=25:d={duration}"]
    for i, _ in enumerate(audio):
        if i:
            cmd.extend(["-itsoffset", "0.087"])
        cmd.extend(["-f", "lavfi", "-i", f"sine=d={duration}:r=48000:f={440 + i * 100}"])
    cmd.extend(["-map", "0:v"])
    for i, codec in enumerate(audio):
        cmd.extend(["-map", f"{i + 1}:a", f"-c:a:{i}", codec])
    cmd.extend(
        [
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-b:v",
            "4400k" if large else "370k",
            "-g",
            "52",
            "-bf",
            str(bf),
            "-sc_threshold",
            "0",
            *options,
            str(path),
        ]
    )
    subprocess.run(cmd, check=True)
    return path


def spec(start=0, end=10):
    return Fmp4PartPlan(1, 1, start, end, end - start, "root.mp4")


def policy_for(plan):
    async def commit(end, first, following):
        return replace(plan, end_sec=end, duration_sec=end - plan.start_sec, part_name="left.mp4")

    return ClosePolicy(plan, commit=AsyncMock(side_effect=commit))


async def upload(path, policy, limit, *, audio=None, client=None, **extra):
    chunks = {}

    async def rpc(request):
        assert request.file_part not in chunks
        chunks[request.file_part] = request
        await asyncio.sleep(0)
        return True

    uploader = pipe.ZeroDiskFmp4StreamUploader(client or rpc, max_workers=2, queue_size=3)
    plan = policy.plan if policy else spec()
    uploader.transfer = TransferBudget(plan.duration_sec, True, None, None)
    uploader.early = policy
    if policy and policy.expected:
        uploader.verify_audio_tracks = 0
    handle, length = await uploader.stream_to_telegram(
        str(path),
        plan.start_sec,
        plan.end_sec,
        plan.part_name,
        copy_audio=True,
        max_part_bytes=limit,
        auto_small_file_mode=True,
        audio_copy_tracks=audio,
        is_mkv=path.suffix == ".mkv",
        **extra,
    )
    assert length == pytest.approx((policy.closed if policy and policy.closed else plan).duration_sec)
    assert len(chunks) == handle.parts
    assert all(r.file_id == handle.id == uploader.file_id for r in chunks.values())
    data = b"".join(chunks[i].bytes for i in range(handle.parts))
    assert uploader.transfer.confirmed == len(data) == uploader.total_emitted_bytes
    return data, handle, chunks, uploader.output_ranges


def frames(path, seek=None):
    flags = ["-ss", str(seek)] if seek else []
    raw = subprocess.check_output(
        ["ffmpeg", "-v", "error", "-xerror", *flags, "-i", str(path), "-map", "0:v:0", "-f", "framemd5", "-"]
    )
    return [x.split(b",")[5] for x in raw.splitlines() if not x.startswith(b"#")]


def boundary_size(data, n):
    return [p + s for kind, p, _, s in _iter_iso_boxes(data, 0, len(data)) if kind == b"mdat"][n - 1]


def check_header(data, n, seconds):
    assert struct.unpack_from(">H", data, data.index(b"sidx") + 26)[0] == n
    assert b"free" in data[: pipe.PART_SIZE]
    for name, offset in ((b"mvhd", 20), (b"tkhd", 24), (b"mdhd", 20), (b"mehd", 8)):
        pos = data.index(name)
        base = pos if name == b"mdhd" else data.index(b"mvhd")
        scale = struct.unpack_from(">I", data, base + 16)[0]
        assert struct.unpack_from(">I", data, pos + offset)[0] == int(seconds * scale)


@requires_media
@pytest.mark.parametrize(("bf", "large"), [(0, False), (3, True)])
async def test_close_and_reopen_preserve_video_and_protocol(tmp_path, bf, large):
    path = make_sample(tmp_path / "sample.mp4", bf=bf, large=large)
    plan = spec(end=32 if large else 10)
    baseline, *_ = await upload(path, ClosePolicy(plan), None)
    n = 11 if large else 2
    cap = boundary_size(baseline, n)
    policy = policy_for(plan)
    left, file, parts, ranges = await upload(path, policy, cap)
    assert len(left) == cap
    assert left[pipe.PART_SIZE :] == baseline[pipe.PART_SIZE : cap]
    assert file.name == "left.mp4"
    if large:
        assert file.parts > 20
        assert isinstance(file, types.InputFileBig)
        assert all(isinstance(x, functions.upload.SaveBigFilePartRequest) for x in parts.values())
        assert parts[file.parts - 1].file_total_parts == file.parts
        assert all(parts[i].file_total_parts == -1 for i in range(file.parts - 1))
    else:
        assert isinstance(file, types.InputFile)
        assert all(isinstance(x, functions.upload.SaveFilePartRequest) for x in parts.values())
    cut, first, following = policy.commit.await_args.args
    assert cut == pytest.approx(2.08 * n)
    check_header(left, n, cut)
    assert first["idr"] != following["idr"]
    reopen = ClosePolicy(spec(cut, plan.end_sec), expected=following)
    right, other, _, after = await upload(path, reopen, None)
    assert other.id != file.id
    verify_join(ranges, after)
    a, b = tmp_path / "left.mp4", tmp_path / "right.mp4"
    a.write_bytes(left)
    b.write_bytes(right)
    assert frames(a) + frames(b) == frames(path)
    assert frames(a, 1.35) and frames(b, 2.11)
    reopen.expected = dict(following, idr=first["idr"])
    with pytest.raises(UnsafeCut, match="changed_idr"):
        await upload(path, reopen, None)


@requires_media
@pytest.mark.parametrize(
    ("suffix", "audio", "copies", "options"),
    [
        ("ts", ("aac",), (0,), ()),
        ("mkv", ("aac", "aac"), (0, 1), ("-output_ts_offset", "0.1")),
        ("mp4", ("aac",), (), ()),
        ("mp4", (), None, ("-vf", "select=not(eq(mod(n\\,5)\\,2))", "-fps_mode", "vfr")),
        ("mp4", (), None, ("-g", "500")),
        ("mp4", (), None, ("-preset", "medium", "-x264-params", "open-gop=1")),
    ],
)
async def test_unproved_layout_keeps_hard_stop(tmp_path, suffix, audio, copies, options):
    path = make_sample(tmp_path / f"in.{suffix}", options=options, audio=audio)
    policy = policy_for(spec())
    with pytest.raises(pipe.PartOversizeError):
        await upload(path, policy, 300000, audio=copies)
    policy.commit.assert_not_awaited()


@requires_media
async def test_observe_keeps_bytes_and_logs_without_committing(tmp_path, caplog):
    path = make_sample(tmp_path / "video.mp4")
    base, *_ = await upload(path, None, None)
    observed, *_ = await upload(path, ClosePolicy(spec()), None)
    assert observed == base
    with caplog.at_level(logging.INFO), pytest.raises(pipe.PartOversizeError):
        await upload(path, ClosePolicy(spec()), boundary_size(base, 2))
    assert "candidate_s=4.160000" in caplog.text


def test_warning_window_and_drain_budget_leave_watchdog_intact():
    budget = TransferBudget(900, True, None, None)
    budget.started = budget.first_part = 0
    budget.early_mode = "apply"
    for t in range(0, 390, 5):
        budget.media_s = t / 5
        budget.emitted = t * 20000
        budget.confirmed = max(0, budget.emitted - 512000)
        budget.check(t)
        assert budget.close_reason(t, budget.emitted, 10000, 0) == ("slow" if t >= 345 else "continue")
    assert budget.close_reason(385, budget.emitted, 1, budget.emitted - 1) == "crossed"
    budget.in_flight = 100_000_000
    assert budget.close_reason(385, budget.emitted, 10000, budget.emitted) == "too_late"
    with pytest.raises(SlowVolumeError, match="persistent_slow_flow"):
        budget.check(390)


def test_capacity_and_invalid_nals_disable_early_close():
    policy = policy_for(spec())
    reader = BoundaryReader(policy, TransferBudget(10, True, None, None), OutputTiming())
    reader.video = Video(4, 1000, 1000, "config")
    sample = b"\x00\x00\x00\x02\x65\x80"
    with pytest.raises(ValueError, match="nal_length"):
        idr_digest(sample[:-1])
    with pytest.raises(ValueError, match="non_idr"):
        idr_digest(sample[:-2] + b"\x41\x80")
    run = Run(0, 0, 40, 2000, len(sample))
    assert not reader.consider(run, sample, 500, 1000, 1100, 40)
    assert not reader.consider(run, sample, 500, 1000, 1100, 40)
    assert reader.disabled and reader.reason == "index_capacity"
    reader.init(b"", False)
    assert reader.reason == "init_space"
    assert MAX_ACCESS_UNIT < pipe.PART_SIZE


@requires_media
async def test_exact_block_and_concurrent_peak(tmp_path, monkeypatch):
    path = make_sample(tmp_path / "sample.mp4", bf=0, options=("-b:v", "1250k"))
    data, *_ = await upload(path, None, None)
    n = boundary_size(data, 2)
    pad = (-n) % pipe.PART_SIZE
    assert pipe.RESERVED_SIDX_SPACE + pad < pipe.PART_SIZE - 4096
    monkeypatch.setattr(pipe, "RESERVED_SIDX_SPACE", pipe.RESERVED_SIDX_SPACE + pad)
    running = set()
    peak = 0
    memory = []
    original = BoundaryReader.finish

    def observe(reader):
        running.discard(reader)
        original(reader)
        memory.append(reader.budget.peak_rss)

    start = BoundaryReader.init

    def track(reader, *args):
        nonlocal peak
        running.add(reader)
        peak = max(peak, len(running))
        start(reader, *args)

    barrier = asyncio.Event()

    async def commit(*args):
        if peak == 2:
            barrier.set()
        await asyncio.wait_for(barrier.wait(), timeout=10)
        return spec(end=args[0])

    monkeypatch.setattr(BoundaryReader, "init", track)
    monkeypatch.setattr(BoundaryReader, "finish", observe)
    results = await asyncio.gather(*(upload(path, ClosePolicy(spec(), commit=commit), n + pad) for _ in range(3)))
    assert peak == 2 and len(memory) == 3 and min(memory) > 0
    assert len({handle.id for _, handle, _, _ in results}) == 3
    for output, handle, chunks, _ in results:
        assert len(output) == n + pad == handle.parts * pipe.PART_SIZE
        assert all(len(part.bytes) == pipe.PART_SIZE for part in chunks.values())


@requires_media
@pytest.mark.parametrize("where", ["partial_header", "partial_idr", "short_tail"])
async def test_short_read_never_becomes_early_eof(tmp_path, monkeypatch, where):
    path = make_sample(tmp_path / "sample.mp4", bf=0)
    cmd, _, _ = pipe._build_ffmpeg_command(
        video_url=str(path),
        audio_url="",
        is_dual=False,
        start_sec=0,
        end_sec=10,
        file_name=path.name,
        copy_audio=True,
        is_mkv=False,
    )
    data = await asyncio.to_thread(subprocess.check_output, cmd)
    fragments = [p for typ, p, _, _ in _iter_iso_boxes(data, 0, len(data)) if typ == b"mdat"]
    stop = {"partial_header": fragments[1] + 5, "partial_idr": fragments[1] + 20, "short_tail": len(data) - 100}[where]
    stream = asyncio.StreamReader()
    stream.feed_data(data[:stop])
    stream.feed_eof()
    stderr = asyncio.StreamReader()
    stderr.feed_eof()
    proc = AsyncMock(stdout=stream, stderr=stderr, returncode=0, pid=None)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc))
    policy = policy_for(spec())
    client = AsyncMock()
    with pytest.raises(asyncio.IncompleteReadError):
        await upload(path, policy, None, client=client, custom_cmd=cmd)
    policy.commit.assert_not_awaited()
    client.assert_not_awaited()


@requires_media
async def test_virtual_slow_flow_closes_nonzero_root_without_hitting_byte_cap(tmp_path, monkeypatch):
    import time

    path = make_sample(tmp_path / "sample.mp4")
    plan = spec(2.08, 10)
    policy = policy_for(plan)
    original = BoundaryReader.init

    def replay(reader, *args):
        original(reader, *args)
        budget = reader.budget
        baseline = time.monotonic() - 350
        budget.started = budget.first_part = baseline
        for t in range(0, 351, 5):
            budget.media_s = t / 500
            budget.emitted = int(t * 1000)
            budget.confirmed = max(0, budget.emitted - 500)
            budget.check(baseline + t)
        # The synthetic rate sample above is independent of the RPC counter.
        budget.confirmed = 0
        budget.media_s = 0

    monkeypatch.setattr(BoundaryReader, "init", replay)
    _, _, _, ranges = await upload(path, policy, 50 * 1024**2)
    assert ranges["v0"][:2] == pytest.approx([2.08, 4.16])
    policy.commit.assert_awaited_once()
