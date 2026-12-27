"""Fail closed on uncertain stream-copy boundaries. Never buffer the media itself."""

import asyncio
import heapq
import json
import math
import re
from typing import Any

from app.volume_ranges import UnsafeCut, verify_join, verify_offset, verify_range

__all__ = ["OutputTiming", "UnsafeCut", "nearby_keyframe", "probe_keyframe_before", "verify_join"]


async def nearby_keyframe(url: str, start: float, end: float, cached: list[float]) -> float:
    midpoint = (start + end) / 2
    points = cut_candidates(start, end, cached)
    if not points:
        points = await probe_cut_candidates(url, start, end)
    return min(points, key=lambda x: abs(x - midpoint))


def cut_candidates(start: float, end: float, points: list[float]) -> list[float]:
    """Keep bounded alternatives on both sides of a window's target."""
    midpoint = (start + end) / 2
    margin = max(1.0, (end - start) / 4)
    eligible = sorted({p for p in points if start + margin <= p <= end - margin})
    before = [p for p in eligible if p < midpoint]
    after = [p for p in eligible if p >= midpoint]
    # Preserve the feasible extremes even when dense keyframes fill the nearest slots.
    return sorted(set(before[:1] + before[-8:] + after[:8] + after[-1:]))


async def probe_cut_candidates(url: str, start: float, end: float) -> list[float]:
    midpoint = (start + end) / 2
    # ffprobe can seek back to a much earlier keyframe. A relative duration
    # would then stop before the midpoint. Both endpoints use source PTS,
    # including the non-zero transport-stream origin.
    low = max(start, midpoint - 8)
    high = min(end, low + 18)
    try:
        async with asyncio.timeout(20):
            header = await _probe(url, "-show_entries", "format=start_time")
            offset = float(header["format"]["start_time"])
            if not math.isfinite(offset):
                raise UnsafeCut("无法验证视频起始时间")
            parsed = await _probe(
                url,
                "-read_intervals",
                f"{offset + low:.6f}%{offset + high:.6f}",
                "-select_streams",
                "v:0",
                "-show_entries",
                "packet=pts_time,flags",
            )
        pts = [
            float(packet["pts_time"]) - offset
            for packet in parsed["packets"]
            if "K" in packet["flags"] and "pts_time" in packet
        ]
        if points := cut_candidates(start, end, pts):
            return points
    except UnsafeCut:
        raise
    except (OSError, TimeoutError, ValueError, KeyError, TypeError) as exc:
        raise UnsafeCut("无法验证局部关键帧") from exc
    raise UnsafeCut("父卷内没有可靠的关键帧切点")


async def probe_keyframe_before(url: str, low: float, high: float, *, timeout_s: float = 45.0) -> float | None:
    """Find the latest video keyframe in ``[low, high)``, or ``None`` if ``high`` is already aligned.

    Never conflates probe timeouts/IO errors or empty keyframe scans with an aligned cut:
    raises ``TimeoutError`` / ``OSError`` on transient transport errors and ``UnsafeCut``
    when the window contains no verifiable keyframe.
    """
    if high < low:
        raise UnsafeCut("盲切边界关键帧探测区间无效")
    try:
        async with asyncio.timeout(timeout_s):
            header = await _probe(url, "-show_entries", "format=start_time")
            offset = float(header["format"]["start_time"])
            if not math.isfinite(offset):
                raise UnsafeCut("无法验证盲切边界视频起始时间")
            parsed = await _probe(
                url,
                "-read_intervals",
                f"{offset + low:.6f}%{offset + high + 0.25:.6f}",
                "-select_streams",
                "v:0",
                "-show_entries",
                "packet=pts_time,flags",
            )
        pts = [
            float(packet["pts_time"]) - offset
            for packet in parsed["packets"]
            if "K" in packet["flags"] and "pts_time" in packet
        ]
    except (TimeoutError, OSError, UnsafeCut):
        raise
    except (ValueError, KeyError, TypeError) as exc:
        raise UnsafeCut("无法解析盲切边界关键帧探测结果") from exc
    if any(abs(p - high) <= 0.0005 for p in pts):
        return None
    eligible = [p for p in pts if low <= p < high - 0.0005]
    if not eligible:
        raise UnsafeCut("盲切边界前未找到可对齐的关键帧")
    return max(eligible)


async def _probe(url: str, *options: str) -> dict[str, Any]:
    proc = await asyncio.create_subprocess_exec(
        "ffprobe",
        "-v",
        "error",
        "-probesize",
        "2097152",
        "-analyzeduration",
        "2000000",
        *options,
        "-of",
        "json",
        url,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        data, _ = await proc.communicate()
        if proc.returncode:
            raise UnsafeCut("局部关键帧探测失败")
        parsed: dict[str, Any] = json.loads(data)
        return parsed
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


# debug_ts reports packets actually submitted to the muxer before make_zero
# rebases the timestamps. moof alone loses the source seek offset.
_PACKET = re.compile(
    r"\[([va])ost#0:(\d+)/.*?muxer <- .*?pts:(-?\d+) .*?dts:(-?\d+) .*?duration:(\d+) duration_time:([\d.e+-]+)"
)


def _advance(track: dict[str, Any]) -> bool:
    pts, ticks = heapq.heappop(track["reorder"])
    contiguous = track["expected"] is None or pts == track["expected"]
    track["expected"] = pts + ticks
    return bool(contiguous)


class OutputTiming:
    def __init__(self) -> None:
        self.tracks: dict[str, dict[str, Any]] = {}
        self.invalid = False

    def consume(self, line: str) -> None:
        if "muxer <-" not in line:
            return
        match = _PACKET.search(line)
        if not match:
            self.invalid = True
            return
        kind, index, p, d, n, seconds = match.groups()
        pts, dts, ticks = int(p), int(d), int(n)
        if not ticks or not math.isfinite(float(seconds)) or float(seconds) <= 0:
            self.invalid = True
            return
        scale = round(ticks / float(seconds))
        track = self.tracks.setdefault(
            kind + index,
            dict(origin=(pts, dts), first=pts, end=pts, next=dts, scale=scale, packet=ticks, reorder=[], expected=None),
        )
        # Decode order alone cannot detect a duplicated presentation sample
        # paired with a missing one. Allow bounded reordering for B frames.
        heapq.heappush(track["reorder"], (pts, ticks))
        if len(track["reorder"]) > 32 and not _advance(track):
            self.invalid = True
        if not scale or track["next"] != dts or scale != track["scale"]:
            self.invalid = True
        track.update(first=min(track["first"], pts), end=max(track["end"], pts + ticks), next=dts + ticks)

    def _origin_video_lead(self, start: float) -> float:
        if start != 0.0 or "v0" not in self.tracks:
            return 0.0
        v0 = self.tracks["v0"]
        lead = v0["first"] / v0["scale"]
        if 0.0 < lead <= 0.1 and any(k != "v0" and tr["first"] / tr["scale"] < lead for k, tr in self.tracks.items()):
            return float(lead)
        return 0.0

    def verify(
        self, start: float, end: float, fragments: list[tuple[int, int, bool | None]], timescale: int, audio_count: int
    ) -> dict[str, list[float]]:
        v_lead = self._origin_video_lead(start)
        if (
            self.invalid
            or "v0" not in self.tracks
            or not fragments
            or fragments[0][2] is not True
            or timescale <= 0
            or abs(sum(f[1] for f in fragments) / timescale - (end - start - v_lead)) > 0.001
            or not {"v0", *(f"a{i + 1}" for i in range(audio_count))}.issubset(self.tracks)
        ):
            raise UnsafeCut("输出分卷关键帧、轨道或时间戳无法验证")
        return self.verify_packets(start, end)

    def verify_packets(self, start: float, end: float) -> dict[str, list[float]]:
        if self.invalid or "v0" not in self.tracks:
            raise UnsafeCut("输出视频时间戳无法验证")
        v_lead = self._origin_video_lead(start)
        result = {}
        for key, t in self.tracks.items():
            while t["reorder"]:
                if not _advance(t):
                    raise UnsafeCut("输出分卷存在重复或缺失的音视频采样")
            first = t["first"] / t["scale"]
            last = t["end"] / t["scale"]
            allow_lead = key == "v0" and v_lead > 0.0
            tolerance = 0.001 if key == "v0" else min(0.05, t["packet"] / t["scale"] + 0.001)
            first_ok = (0.0 < first <= 0.1) if allow_lead else (-0.001 <= first <= tolerance)
            if not first_ok or not -0.001 <= last - (end - start) <= tolerance:
                raise UnsafeCut("输出分卷的音视频范围偏离父卷")
            # The original packet ticks are still exact here. Adding a large
            # source offset first can make a missing AAC packet appear in range.
            if not allow_lead:
                verify_offset(key, t["first"], t["packet"], t["scale"], 0.0)
            verify_offset(key, t["end"] - (end - start) * t["scale"], t["packet"], t["scale"], end)
            # Store the clock alongside the absolute endpoints. A rounded
            # duration in seconds alone cannot distinguish one audio tick.
            result[key] = [start + first, start + last, t["scale"], t["packet"]]
        verify_range(result, start, end, legacy=False)
        return result
