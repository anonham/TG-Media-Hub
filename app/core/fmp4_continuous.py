"""A single, backpressured TS demuxer. Only immutable init and one IDR cross uploads."""

import asyncio
import collections
import contextlib
import struct

from app.core import fmp4_pipe_uploader as pipe
from app.core.fmp4_early_close import BoundaryReader, UnsupportedContinuous
from app.core.iso_bmff.early_close import MAX_ACCESS_UNIT, MAX_MOOF, Run, idr_digest
from app.core.iso_bmff.fragmented import _iter_iso_boxes, ensure_mvex_mehd_box
from app.core.stream_readahead_proxy import LocalPagedRangeProxy
from app.core.volume_timing import OutputTiming, UnsafeCut


def rebase(moof: bytes, sequence: int, ticks: int) -> bytes:
    """Subtract the previous volumes' totals. Run.parse checks both local values."""
    data = bytearray(moof)
    for kind, pos, head, size in _iter_iso_boxes(data, 8, len(data)):
        if kind == b"mfhd":
            at = pos + head + 4
            struct.pack_into(">I", data, at, struct.unpack_from(">I", data, at)[0] - sequence)
        if kind == b"traf":
            for name, offset, n, _ in _iter_iso_boxes(data, pos + head, pos + size):
                if name == b"tfdt":
                    at = offset + n + 4
                    struct.pack_into(">Q", data, at, struct.unpack_from(">Q", data, at)[0] - ticks)
    return bytes(data)


async def exact(s: pipe._Fmp4StreamSession, size: int) -> bytes:
    data = await s._read_exact_or_eof(size)
    if data is None:
        raise s.incomplete_read or asyncio.IncompleteReadError(b"", size)
    return data


async def metadata(s: pipe._Fmp4StreamSession, kind: bytes) -> bytes:
    box = await s._read_next_box_header()
    if not box:
        raise s.incomplete_read or asyncio.IncompleteReadError(b"", 8)
    header, size, name = box
    if name != kind or len(header) != 8 or not 8 < size <= MAX_MOOF:
        raise UnsafeCut("顺读分片头异常")
    return header + await exact(s, size - 8)


def check_picture(data: bytes) -> None:
    """Reject mid-GOP parameter changes, additional IDRs and broken NAL lengths."""
    pos = 0
    picture = False
    while pos < len(data):
        size = struct.unpack_from(">I", data, pos)[0]
        pos += 4
        if not size or pos + size > len(data) or data[pos] & 0x80 or data[pos] & 31 not in (1, 6, 9, 12):
            raise UnsafeCut("顺读 GOP 内配置或帧结构变化")
        picture |= data[pos] & 31 == 1
        pos += size
    if not picture:
        raise UnsafeCut("缺少视频采样")


class ContinuousRead:
    def __init__(self, start: float, end: float, proxy: LocalPagedRangeProxy, *, through_eof: bool = False) -> None:
        self.start = self.cursor = start
        self.end = end
        self.through_eof = through_eof
        self.proxy = proxy
        self.proxy.read_error = None
        self.proc: asyncio.subprocess.Process | None = None
        self.stderr: asyncio.Task[None] | None = None
        self.lines: collections.deque[str] = collections.deque(maxlen=200)
        self.timing = OutputTiming()
        self.slot: asyncio.Semaphore | None = None
        self.ftyp = self.moov = b""
        self.sequence = self.ticks = 0
        self.clock: tuple[int, int] | None = None
        self.pending: tuple[bytes, bytes, bytes] | None = None
        self.closed = False

    async def acquire(self, sem: asyncio.Semaphore) -> None:
        if self.closed:
            raise UnsafeCut("顺读已结束")
        if not self.slot:
            await sem.acquire()
            self.slot = sem

    async def open(self, cmd: list[str]) -> asyncio.subprocess.Process:
        if self.proc:
            return self.proc
        if self.through_eof:
            # Never let a short duration estimate silently truncate the final GOP.
            pos = cmd.index("-t")
            del cmd[pos : pos + 2]
            cmd[cmd.index("-loglevel") + 1] = "info"
            cmd[1:1] = ["-debug_ts", "-nostats", "-xerror"]
            cmd[cmd.index("-ss") + 1] = f"{self.start:.6f}"
        else:
            pipe._enable_packet_timing(cmd, self.start, self.end)
        # Keep discontinuities visible and expose every keyframe to the validator.
        cmd[1:1] = ["-dts_delta_threshold", "100000000"]
        cmd[cmd.index("-min_frag_duration") + 1] = "0"
        pos = cmd.index("-i")
        if not self.start and cmd[pos + 1].startswith("http://"):
            cmd[pos:pos] = ["-seekable", "0"]
            if "-ss" in cmd:
                ss_pos = cmd.index("-ss")
                del cmd[ss_pos : ss_pos + 2]
            if "-noaccurate_seek" in cmd:
                cmd.remove("-noaccurate_seek")
        self.proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        assert self.proc.stderr
        self.stderr = asyncio.create_task(pipe._drain_stderr_lines(self.proc.stderr, self.lines, self.timing))
        return self.proc

    async def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.proc:
                if self.proc.returncode is None:
                    with contextlib.suppress(ProcessLookupError):
                        self.proc.kill()
                assert self.proc.stdout
                while await self.proc.stdout.read(65536):
                    pass
                await self.proc.wait()
            if self.stderr:
                await self.stderr
            await self.proxy.end_read()
        finally:
            if self.slot:
                self.slot.release()
            self.pending = None

    async def fragment(self, s: pipe._Fmp4StreamSession, b: BoundaryReader) -> tuple[bytes, bytes, bytes, Run]:
        if self.pending:
            moof, header, sample = self.pending
            self.pending = None
        else:
            moof = await metadata(s, b"moof")
            header = await exact(s, 8)
            sample = b""
        size, kind = struct.unpack(">I4s", header)
        if kind != b"mdat" or not 8 < size < 2**31 - len(moof):
            raise UnsafeCut("顺读 mdat 异常")
        local = rebase(moof, self.sequence, self.ticks)
        run = b.parse(local, size - 8, 8, shared=True)
        assert run and b.video
        if self.clock is None:
            self.clock = (run.tick, run.delay)
        if self.clock != (run.tick, run.delay):
            raise UnsafeCut("顺读视频时钟变化")
        sample = sample or await exact(s, run.first_size)
        idr_digest(sample, b.video.parameter_sets)
        self.pending = (moof, header, sample)
        return local, header, sample, run

    async def read(self, s: pipe._Fmp4StreamSession, b: BoundaryReader) -> None:
        try:
            await self._read(s, b)
        except UnsafeCut:
            raise
        except (IndexError, struct.error, ValueError) as exc:
            raise UnsafeCut("顺读边界无法验证") from exc

    async def _read(self, s: pipe._Fmp4StreamSession, b: BoundaryReader) -> None:
        plan = b.policy.plan
        if self.cursor != plan.start_sec or plan.end_sec > self.end:
            raise UnsafeCut("顺读范围不连续")
        if not self.ftyp:
            self.ftyp = await metadata(s, b"ftyp")
            self.moov = ensure_mvex_mehd_box(await metadata(s, b"moov"))
        s.out_buf.extend(self.ftyp)
        s._handle_moov_box(self.moov)
        assert b.video
        scale = b.video.scale
        b.origin_ticks = self.ticks
        target = round((plan.end_sec - self.start) * scale) - self.ticks
        while True:
            s._check_control_signals()
            if b.ticks == target and plan.end_sec == self.end:
                await self.finish(s)
                break
            moof, header, sample, run = await self.fragment(s, b)
            if b.ticks == target or (b.policy.align and b.ticks < target < b.ticks + run.duration):
                if not b.aligned(run):
                    raise UnsafeCut("顺读下一卷时钟未确认")
                break
            size = s.total_emitted_bytes + len(s.out_buf)
            payload = sum(run.sizes)
            if b.consider(run, sample, size, len(moof) + 8 + payload, s.max_part_bytes or 0, s.sidx_reserve_size):
                break
            if b.ticks > target or 40 + 12 * b.count > s.sidx_reserve_size:
                raise UnsafeCut("顺读无法对齐计划切点或索引已满")
            self.pending = None
            s.out_buf.extend(moof + header + sample)
            await s.flush_available_chunks()
            for length in run.sizes[1:]:
                if length > MAX_ACCESS_UNIT:
                    raise UnsupportedContinuous("access_unit_limit")
                data = await exact(s, length)
                check_picture(data)
                s.out_buf.extend(data)
                await s.flush_available_chunks()
            s.cur_moof_size, s.cur_moof_dur, s.cur_moof_sap = len(moof), run.duration, True
            s._complete_fragment(8 + payload)
        await self.commit(s, b, target, scale)

    async def commit(self, s: pipe._Fmp4StreamSession, b: BoundaryReader, target: int, scale: int) -> None:
        plan = b.policy.plan
        if self.proxy.read_error:
            raise self.proxy.read_error
        await s.verify_boundary()
        self.sequence += b.count
        self.ticks += b.ticks
        if not b.policy.closed and b.ticks != target:
            assert b.policy.align
            b.policy.committing = True
            b.policy.aligned = await b.policy.align(self.start + self.ticks / scale)
            b.budget.duration = b.policy.aligned.duration_sec
        self.cursor = (b.policy.closed or b.policy.aligned or plan).end_sec
        if abs((self.cursor - self.start) * scale - self.ticks) > 0.5:
            raise UnsafeCut("顺读累计时钟偏移")
        assert b.first
        s.uploader.output_ranges = {"v0": [plan.start_sec, self.cursor, scale, b.first["tick"]]}

    async def finish(self, s: pipe._Fmp4StreamSession) -> None:
        if await s._await_stdout_read(s.proc_stdout.read, 1):
            raise UnsafeCut("顺读范围尾部仍有未计入的分片")
        await s.proc.wait()
        assert self.stderr
        await self.stderr
        if s.proc.returncode:
            pipe._raise_from_ffmpeg_stderr(
                self.lines,
                pikpak_url=self.proxy.main_url,
                returncode=s.proc.returncode,
                part_index=s.part_index,
                prefix="FFmpeg sequential read failed",
            )
        self.timing.verify_packets(self.start, self.end)
