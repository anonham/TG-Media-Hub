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
from app.core.fmp4_early_close import BoundaryReader, ClosePolicy, UnsupportedContinuous
from app.core.fmp4_transfer import SlowVolumeError, TransferBudget
from app.core.iso_bmff.early_close import MAX_ACCESS_UNIT, MAX_SAMPLES, Run, Video, idr_digest
from app.core.iso_bmff.fragmented import Fmp4PartPlan, _iter_iso_boxes, parse_mdhd_timescale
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
    assert pipe.PART_SIZE <= MAX_ACCESS_UNIT <= 2 * 1024 * 1024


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


def _box(kind, data):
    return struct.pack(">I4s", len(data) + 8, kind) + data


def _run_box(flags, count, table, *, default_size=10, dts=80):
    mfhd = _box(b"mfhd", struct.pack(">II", 0, 1))
    tfhd = _box(b"tfhd", struct.pack(">5I", 0x20038, 1, 40, default_size, 0x1010000))
    tfdt = _box(b"tfdt", struct.pack(">IQ", 0x1000000, dts))

    def fragment(offset):
        trun = _box(b"trun", struct.pack(">4I", flags, count, offset, 0x2000000) + table)
        return _box(b"moof", mfhd + _box(b"traf", tfhd + tfdt + trun))

    return fragment(len(fragment(0)) + 8)


def _required_reader(*, saved=False):
    policy = ClosePolicy(spec(), required=True, expected={"idr": "saved"} if saved else None)
    reader = BoundaryReader(policy, TransferBudget(10, True, None, None), OutputTiming())
    reader.video = Video(1, 1000, 1000, "config")
    reader.ticks = 80
    return reader


@pytest.mark.parametrize(
    ("flags", "count", "table", "reason"),
    [
        (0x105, 2, struct.pack(">II", 40, 80), "explicit_durations"),
        (0x905, 2, struct.pack(">4I", 40, 0, 80, 0), "explicit_durations"),
        (0x205, MAX_SAMPLES + 1, struct.pack(">I", 10) * (MAX_SAMPLES + 1), "sample_limit"),
    ],
    ids=["default-size", "default-size-cts", "sample-limit"],
)
def test_valid_runs_fall_back_without_waiving_proofs(flags, count, table, reason):
    moof = _run_box(flags, count, table)
    payload = count * 10
    with pytest.raises(UnsupportedContinuous, match=reason):
        _required_reader().parse(moof, payload, 8, shared=True)
    solo = _required_reader()
    assert solo.parse(moof, payload, 8) is None
    assert solo.packet_validation_only and solo.disabled
    with pytest.raises(UnsafeCut, match=reason) as saved:
        _required_reader(saved=True).parse(moof, payload, 8, shared=True)
    assert not isinstance(saved.value, UnsupportedContinuous)
    for invalid, size, error in [
        (_run_box(flags, count, table, dts=81), payload, "clock"),
        (_run_box(flags, count, table[:-1]), payload, "samples"),
        (moof, payload + 1, "payload"),
    ]:
        with pytest.raises(UnsafeCut, match=error):
            _required_reader().parse(invalid, size, 8, shared=True)


def test_run_table_limits_and_zero_fields():
    table = struct.pack(">I", 10) * MAX_SAMPLES
    run = _required_reader().parse(_run_box(0x205, MAX_SAMPLES, table), MAX_SAMPLES * 10, 8, shared=True)
    assert len(run.sizes) == MAX_SAMPLES
    with pytest.raises(UnsafeCut, match="run_layout"):
        _required_reader().parse(_run_box(0x205, 0, b""), 0, 8, shared=True)
    with pytest.raises(UnsafeCut, match="samples"):
        _required_reader().parse(_run_box(0x105, 1, struct.pack(">I", 40), default_size=0), 10, 8, shared=True)
    with pytest.raises(UnsafeCut, match="samples"):
        _required_reader().parse(_run_box(0x905, 1, struct.pack(">II", 0, 40)), 10, 8, shared=True)


def _fragment_header(count=2):
    tfhd = _box(b"tfhd", struct.pack(">III", 8, 1, 40))
    samples = struct.pack(">IIII", 40, 1, 0x02000000, 0) * count
    trun = _box(b"trun", struct.pack(">II", 0xF00, count) + samples)
    return _box(b"moof", _box(b"traf", tfhd + trun))


def _box_session(data, mode):
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    reader.readexactly = AsyncMock(wraps=reader.readexactly)
    reader.read = AsyncMock(wraps=reader.read)
    uploader = pipe.ZeroDiskFmp4StreamUploader(None)
    uploader.transfer = TransferBudget(10, True, None, None)
    session = pipe._Fmp4StreamSession(
        uploader=uploader,
        proc=None,
        proc_stdout=reader,
        file_name="root.mp4",
        part_index=1,
        max_part_bytes=None,
        progress_callback=None,
        is_cancelled=None,
        is_paused=None,
        inspect_sink=AsyncMock(),
    )
    if mode != "off":
        policy = policy_for(spec()) if mode in ("apply", "disabled") else ClosePolicy(spec())
        if mode == "verify":
            policy.expected = {"idr": "saved"}
        session.boundary = BoundaryReader(policy, uploader.transfer, OutputTiming())
        if mode == "disabled":
            session.boundary.reject("prior_rejection")
    return session


async def _forwarded(session):
    await session.read_box_stream()
    assert session.incomplete_read is None
    await session.emit_part0_and_tail(await session.finalize_tail_chunk())
    chunks = sorted(call.args for call in session.inspect_sink.await_args_list)
    return b"".join(chunk for _, _, chunk in chunks)


def _assert_bounded_reads(session):
    reader = session.proc_stdout
    sizes = [call.args[0] for method in (reader.read, reader.readexactly) for call in method.await_args_list]
    assert sizes and all(0 <= size <= 65536 for size in sizes)


@pytest.mark.parametrize("mode", ["off", "observe", "disabled"])
async def test_oversize_moof_forwarded_in_windows(mode):
    count = pipe.PART_SIZE // 16 + 1
    data = _fragment_header(count) + _box(b"mdat", b"x" * count)
    session = _box_session(data, mode)
    assert await _forwarded(session) == data
    assert session.fragments_meta == [(len(data), count * 40, True)]
    _assert_bounded_reads(session)
    if session.boundary:
        assert session.boundary.disabled and session.boundary.next is None


@pytest.mark.parametrize("mode", ["apply", "verify"])
async def test_active_boundary_still_rejects_oversize_moof(mode):
    session = _box_session(_fragment_header(pipe.PART_SIZE // 16), mode)
    with pytest.raises(UnsafeCut):
        await session.read_box_stream()
    assert not session.out_buf


@pytest.mark.parametrize("mode", ["observe", "apply"])
@pytest.mark.parametrize("unbounded", [False, True])
async def test_fallback_replays_header_and_preserves_fragment_span(mode, unbounded):
    from app.core.iso_bmff.fragmented import build_sidx_and_free_box

    moof = _fragment_header()
    media = _box(b"mdat", b"xy")
    if unbounded:
        first = moof + struct.pack(">I4s", 0, b"mdat") + b"xy"
        data = first
    else:
        first = moof + _box(b"free", b"padding") + struct.pack(">I4sQ", 1, b"skip", 16) + media
        data = first + moof + media
    session = _box_session(data, mode)
    assert await _forwarded(session) == data
    assert session.boundary.disabled and session.boundary.next is None
    assert session.uploader.transfer.fragment_bytes == len(data)
    index = build_sidx_and_free_box(session.fragments_meta, session.video_timescale)
    assert struct.unpack_from(">III", index, 32) == (len(first), 80, 0x90000000)
    if not unbounded:
        assert struct.unpack_from(">I", index, 44)[0] == len(moof + media)
    if mode == "apply":
        session.boundary.policy.commit.assert_not_awaited()


@pytest.mark.parametrize("following", [_box(b"free", b"x"), struct.pack(">I4s", 0, b"mdat")])
async def test_saved_boundary_rejects_unproven_layout(following):
    session = _box_session(_fragment_header() + following, "verify")
    with pytest.raises(UnsafeCut, match="missing_adjacent_mdat"):
        await session.read_box_stream()
    assert not session.out_buf


@pytest.mark.parametrize("suffix", [b"", _box(b"free", b"x")[:-1], _box(b"free", b"x"), _box(b"mdat", b"x")[:-1]])
async def test_fallback_does_not_complete_truncated_fragment(suffix):
    session = _box_session(_fragment_header() + suffix, "observe")
    if suffix:
        await session.read_box_stream()
        assert session.incomplete_read
    else:
        with pytest.raises(asyncio.IncompleteReadError):
            await session.read_box_stream()
    assert not session.fragments_meta


async def test_large_moof_tracks_and_runs_match_regular_parser():
    from app.core.iso_bmff.fragmented import parse_moof_video_fragment_info

    audio = _box(b"traf", _box(b"tfhd", struct.pack(">III", 8, 2, 1024)) + _box(b"trun", struct.pack(">II", 0, 5)))
    video = _box(
        b"traf",
        _box(b"tfhd", struct.pack(">III", 8, 1, 40))
        + _box(b"trun", struct.pack(">IIII", 5, 2, 0, 0x02000000))
        + _box(b"trun", struct.pack(">IIII", 0x500, 1, 25, 0x01010000)),
    )
    moof = _box(b"moof", audio + _box(b"free", bytes(pipe.PART_SIZE)) + video + _box(b"free", b"end"))
    data = moof + _box(b"mdat", b"sample")
    session = _box_session(data, "observe")
    assert await _forwarded(session) == data
    assert parse_moof_video_fragment_info(moof) == (105, True)
    assert session.fragments_meta == [(len(data), 105, True)]


@pytest.mark.parametrize(
    "data",
    [
        _fragment_header() * 2,
        _fragment_header() + _box(b"free", b"x") + _fragment_header(),
        struct.pack(">I4s", 0, b"moof"),
    ],
)
async def test_fallback_rejects_missing_media(data):
    session = _box_session(data, "observe")
    with pytest.raises(UnsafeCut, match="mdat"):
        await session.read_box_stream()
    assert not session.fragments_meta


def _extended(kind, body):
    return struct.pack(">I4sQ", 1, kind, 16 + len(body)) + body


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("extended", [b"free", b"traf", b"tfhd", b"trun", b"all"])
async def test_extended_fragment_children_preserve_index_and_clock(extended, large):
    def wrap(kind, body):
        return (_extended if extended in (kind, b"all") else _box)(kind, body)

    padding = wrap(b"free", bytes(pipe.PART_SIZE if large else 0))
    tfhd = wrap(b"tfhd", struct.pack(">III", 8, 1, 40))
    trun = wrap(b"trun", struct.pack(">IIII", 5, 2, 0, 0x02000000))
    timed = wrap(b"trun", struct.pack(">IIII", 0x500, 1, 15, 0x01010000))
    moof = _extended(b"moof", padding + wrap(b"traf", tfhd + trun + timed))
    data = moof + _box(b"mdat", b"abc")
    session = _box_session(data, "observe")
    assert await _forwarded(session) == data
    assert session.fragments_meta == [(len(data), 95, True)]
    assert session.uploader.transfer.media_s == pytest.approx(95 / session.video_timescale)
    index = pipe.build_sidx_and_free_box(session.fragments_meta, session.video_timescale)
    assert struct.unpack_from(">III", index, 32) == (len(data), 95, 0x90000000)


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("invalid", [b"", struct.pack(">Q", 15), struct.pack(">Q", 80)])
async def test_extended_child_cannot_cross_traf(large, invalid):
    # Invalid size or a truncated extended header inside the first traf.
    # The following video traf must remain independently readable.
    padding = _box(b"free", bytes(pipe.PART_SIZE if large else 0))
    malformed = _box(b"traf", struct.pack(">I4s", 1, b"free") + invalid)
    moof = _box(b"moof", padding + malformed + _fragment_header()[8:])
    data = moof + _box(b"mdat", b"xy")
    session = _box_session(data, "observe")
    assert await _forwarded(session) == data
    assert session.fragments_meta == [(len(data), 80, True)]


def _large_movie(*, extended, existing, late):
    box = _extended if extended else _box
    tkhd = bytearray(96)
    tkhd[0] = 1
    struct.pack_into(">I", tkhd, 20, 7)
    struct.pack_into(">II", tkhd, 88, 1280 << 16, 720 << 16)
    mdhd = bytes([1]) + bytes(19) + struct.pack(">I", 25000)
    hdlr = box(b"hdlr", bytes(8) + b"vide")
    pad = box(b"free", bytes(2 * pipe.PART_SIZE))
    mdia = box(b"mdia", pad + box(b"mdhd", mdhd) + hdlr)
    track = box(b"trak", box(b"tkhd", tkhd) + mdia)
    mvex = box(b"mvex", (box(b"mehd", bytes(8)) if existing else b"") + box(b"trex", bytes(24)))
    return box(b"moov", track + mvex if late else mvex + track)


@pytest.mark.parametrize("mode", ["off", "observe", "disabled"])
@pytest.mark.parametrize(
    ("extended", "existing", "late"), [(True, False, True), (False, False, False), (True, True, True)]
)
async def test_large_movie_bounded_reads_keep_track_and_mehd(mode, extended, existing, late):
    movie = _large_movie(extended=extended, existing=existing, late=late)
    ftyp = _box(b"ftyp", b"isom")
    session = _box_session(ftyp + movie, mode)
    output = await _forwarded(session)
    assert output == ftyp + pipe.ensure_mvex_mehd_box(movie)
    assert output.count(b"mehd") == 1
    assert not session.has_reserved_sidx
    assert (session.video_track_id, session.video_timescale) == (7, 25000)
    assert (session.uploader.video_width, session.uploader.video_height) == (1280, 720)
    _assert_bounded_reads(session)
    if session.boundary:
        assert session.boundary.disabled and session.boundary.next is None


@pytest.mark.parametrize("mode", ["apply", "verify"])
async def test_active_boundary_rejects_large_movie_before_body(mode):
    header = struct.pack(">I4sQ", 1, b"moov", 2**32)
    session = _box_session(header, mode)
    with pytest.raises(UnsafeCut):
        await session.read_box_stream()
    assert not session.out_buf


@pytest.mark.parametrize("kind", [b"moov", b"moof"])
async def test_large_box_truncation_does_not_complete(kind):
    session = _box_session(_extended(kind, _box(b"free", bytes(pipe.PART_SIZE)))[:-1], "observe")
    with pytest.raises(asyncio.IncompleteReadError):
        await session.read_box_stream()
    assert not session.fragments_meta


@pytest.mark.parametrize("late_header", [False, True])
async def test_large_movie_preserves_mvex_when_growth_is_unsafe(late_header):
    # An oversized mvex would need unbounded lookahead to rule out a later mehd.
    # A moov header outside the retained block may already have been dispatched.
    ftyp = _box(b"ftyp", bytes(pipe.PART_SIZE if late_header else 4))
    mvex = _box(b"mvex", _box(b"free", bytes(16 if late_header else 65536)))
    movie = _box(b"moov", mvex + _box(b"free", bytes(pipe.PART_SIZE)))
    session = _box_session(ftyp + movie, "observe")
    assert await _forwarded(session) == ftyp + movie
    _assert_bounded_reads(session)
    if late_header:
        session.proc_stdout.read.assert_awaited()


@pytest.mark.parametrize("length", range(24))
def test_mdhd_v1_requires_complete_timescale(length):
    payload = bytearray(24)
    payload[0] = 1
    struct.pack_into(">I", payload, 12, 1234)
    struct.pack_into(">I", payload, 20, 25000)
    assert parse_mdhd_timescale(payload[:length]) == 0
    assert parse_mdhd_timescale(payload) == 25000


def test_mdhd_v0_timescale():
    payload = bytes(12) + struct.pack(">I", 48000)
    assert parse_mdhd_timescale(payload) == 48000
    assert parse_mdhd_timescale(payload[:-1]) == 0


@pytest.mark.parametrize("large", [False, True])
async def test_truncated_mdhd_does_not_supply_video_timescale(large):
    tkhd = bytearray(84)
    struct.pack_into(">I", tkhd, 12, 7)
    mdhd = bytes([1]) + bytes(11) + struct.pack(">I", 1234)
    mdia = _box(b"mdhd", mdhd) + _box(b"hdlr", bytes(8) + b"vide")
    if large:
        mdia += _box(b"free", bytes(pipe.PART_SIZE))
    movie = _box(b"moov", _box(b"trak", _box(b"tkhd", tkhd) + _box(b"mdia", mdia)))
    session = _box_session(movie, "observe")
    await _forwarded(session)
    assert session.video_timescale == pipe.parse_moov_video_properties(movie)[1] == 90000
