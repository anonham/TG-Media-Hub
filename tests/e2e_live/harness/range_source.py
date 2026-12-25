"""Local byte-range fixtures (normal & network-impaired). No remote URLs or PikPak client required."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from aiohttp import web

_MIME = {".ts": "video/mp2t", ".m2ts": "video/mp2t", ".mkv": "video/x-matroska", ".mp4": "video/mp4"}


def _record_span(covered: list[tuple[int, int]], stats: dict[str, Any], start: int, end: int) -> None:
    stats["bytes_served"] += end - start
    keep = []
    for lo, hi in covered:
        if lo >= end or hi <= start:
            keep.append((lo, hi))
            continue
        stats["repeated_bytes"] += min(hi, end) - max(lo, start)
        start, end = min(start, lo), max(end, hi)
    covered[:] = [*keep, (start, end)]


@asynccontextmanager
async def loopback_range_server(file_path: Path):
    """Serve a local synthetic file over loopback HTTP with Range support and byte counters."""
    data = await asyncio.to_thread(file_path.read_bytes)
    total = len(data)
    stats: dict[str, Any] = {"requests": 0, "bytes_served": 0, "repeated_bytes": 0}
    covered: list[tuple[int, int]] = []
    suffix = file_path.suffix.lower()
    route = "/media" + (suffix if suffix in _MIME else ".bin")
    headers = {"Accept-Ranges": "bytes", "Content-Type": _MIME.get(suffix, "application/octet-stream")}

    async def handle(request: web.Request) -> web.StreamResponse:
        stats["requests"] += 1
        if request.method == "HEAD":
            return web.Response(headers={**headers, "Content-Length": str(total)})
        if "Range" not in request.headers:
            _record_span(covered, stats, 0, total)
            return web.Response(body=data, headers=headers)
        try:
            span = request.http_range
            start, end, _ = span.indices(total)
        except ValueError:
            start = end = 0
        if start >= end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{total}"})
        _record_span(covered, stats, start, end)
        return web.Response(
            status=206, body=data[start:end], headers={**headers, "Content-Range": f"bytes {start}-{end - 1}/{total}"}
        )

    app = web.Application()
    app.router.add_route("GET", route, handle)
    app.router.add_route("HEAD", route, handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    try:
        yield f"http://127.0.0.1:{port}{route}", stats
    finally:
        await runner.cleanup()


def _effective_rate_bps(
    elapsed: float, rate_limit_bps: float | None, jitter_schedule: Sequence[tuple[float, float, float | None]]
) -> float | None:
    for lo, hi, bps in jitter_schedule:
        if lo <= elapsed < hi:
            return bps
    return rate_limit_bps


def _resolve_range_window(request: web.Request, total: int) -> tuple[int, int, int] | None:
    if "Range" not in request.headers:
        return 0, total, 200
    try:
        start, end, _ = request.http_range.indices(total)
    except ValueError:
        return None
    return (start, end, 206) if start < end else None


async def _write_throttled_response(
    request: web.Request,
    data: bytes,
    start: int,
    end: int,
    status: int,
    resp_headers: dict[str, str],
    started: float,
    rate_limit_bps: float | None,
    jitter_schedule: Sequence[tuple[float, float, float | None]],
    chunk_bytes: int,
    covered: list[tuple[int, int]],
    stats: dict[str, Any],
) -> web.StreamResponse:
    resp = web.StreamResponse(status=status, headers=resp_headers)
    await resp.prepare(request)
    pos, step = start, max(4096, int(chunk_bytes))
    while pos < end:
        elapsed = time.monotonic() - started
        cur_bps = _effective_rate_bps(elapsed, rate_limit_bps, jitter_schedule)
        take = min(step, end - pos)
        if cur_bps and cur_bps > 0:
            # Never pre-book a whole chunk across the next rate change.
            remaining = min(
                (t - elapsed for lo, hi, _ in jitter_schedule for t in (lo, hi) if t > elapsed), default=float("inf")
            )
            delay = min(take / cur_bps, remaining)
            await asyncio.sleep(delay)
            if delay == remaining:
                take = min(take, int(delay * cur_bps))
                if not take:
                    continue
        await resp.write(data[pos : pos + take])
        _record_span(covered, stats, pos, pos + take)
        pos += take
    await resp.write_eof()
    return resp


@asynccontextmanager
async def impaired_loopback_range_server(
    file_path: Path,
    *,
    rate_limit_bps: float | None = None,
    jitter_schedule: Sequence[tuple[float, float, float | None]] = (),
    expire_on_request: int | None = None,
    throttle_on_requests: frozenset[int] = frozenset(),
    chunk_bytes: int = 65536,
):
    """Loopback HTTP Range source with deterministic throttling, jitter, 403 link expiry, and 503 injection.

    Exposes ``base_url`` with ``/{link}/media.<ext>`` routes so link refresh tests can transition
    from ``/initial/...`` (which expires with 403 once ``expire_on_request`` is reached) to ``/fresh/...``.
    """
    data = await asyncio.to_thread(file_path.read_bytes)
    total = len(data)
    suffix = file_path.suffix.lower()
    tail = "/media" + (suffix if suffix in _MIME else ".bin")
    headers = {"Accept-Ranges": "bytes", "Content-Type": _MIME.get(suffix, "application/octet-stream")}
    covered: list[tuple[int, int]] = []
    started = time.monotonic()
    stats: dict[str, Any] = {
        "requests": 0,
        "bytes_served": 0,
        "repeated_bytes": 0,
        "expired_403_count": 0,
        "throttle_503_count": 0,
        "initial_requests": 0,
        "fresh_requests": 0,
    }

    async def handle(request: web.Request) -> web.StreamResponse:
        link = request.match_info.get("link", "initial")
        stats["requests"] += 1
        if link == "initial":
            stats["initial_requests"] += 1
            if expire_on_request is not None and stats["initial_requests"] >= expire_on_request:
                stats["expired_403_count"] += 1
                return web.Response(status=403, text="Injected expired link")
        else:
            stats["fresh_requests"] += 1
        if stats["requests"] in throttle_on_requests:
            stats["throttle_503_count"] += 1
            return web.Response(status=503, headers={"Retry-After": "1"}, text="Injected throttle")
        if request.method == "HEAD":
            return web.Response(headers={**headers, "Content-Length": str(total)})
        window = _resolve_range_window(request, total)
        if window is None:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{total}"})
        start, end, status = window
        resp_headers = dict(headers, **{"Content-Length": str(end - start)})
        if status == 206:
            resp_headers["Content-Range"] = f"bytes {start}-{end - 1}/{total}"
        try:
            return await _write_throttled_response(
                request,
                data,
                start,
                end,
                status,
                resp_headers,
                started,
                rate_limit_bps,
                jitter_schedule,
                chunk_bytes,
                covered,
                stats,
            )
        except ConnectionError:
            # FFmpeg closes outstanding range reads on seek. The completed
            # writes have already been accounted for by the streaming loop.
            if request.transport is not None and not request.transport.is_closing():
                raise
            return web.Response(status=499)

    app = web.Application()
    app.router.add_route("GET", "/{link}" + tail, handle)
    app.router.add_route("HEAD", "/{link}" + tail, handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    base = f"http://127.0.0.1:{runner.addresses[0][1]}"
    try:
        yield f"{base}/initial{tail}", f"{base}/fresh{tail}", stats
    finally:
        await runner.cleanup()
