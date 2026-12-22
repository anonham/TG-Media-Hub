"""Local byte-range fixture. No remote URLs or PikPak client required."""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from aiohttp import web


@asynccontextmanager
async def loopback_range_server(file_path: Path):
    """Serve a local synthetic file over loopback HTTP with Range support and byte counters."""
    data = await asyncio.to_thread(file_path.read_bytes)
    total = len(data)
    stats = {"requests": 0, "bytes_served": 0, "repeated_bytes": 0}
    # Disjoint half-open intervals make multiple overlapping reads count once per retry.
    covered: list[tuple[int, int]] = []
    suffix = file_path.suffix.lower()
    mime = {".ts": "video/mp2t", ".m2ts": "video/mp2t", ".mkv": "video/x-matroska", ".mp4": "video/mp4"}
    route = "/media" + (suffix if suffix in mime else ".bin")
    headers = {"Accept-Ranges": "bytes", "Content-Type": mime.get(suffix, "application/octet-stream")}

    def account(start, end):
        stats["bytes_served"] += end - start
        keep = []
        for lo, hi in covered:
            if lo >= end or hi <= start:
                keep.append((lo, hi))
                continue
            stats["repeated_bytes"] += min(hi, end) - max(lo, start)
            start, end = min(start, lo), max(end, hi)
        covered[:] = [*keep, (start, end)]

    async def handle(request: web.Request) -> web.StreamResponse:
        stats["requests"] += 1
        if request.method == "HEAD":
            return web.Response(headers={**headers, "Content-Length": str(total)})
        if "Range" not in request.headers:
            account(0, total)
            return web.Response(body=data, headers=headers)
        try:
            span = request.http_range
            start, end, _ = span.indices(total)
        except ValueError:
            start = end = 0
        if start >= end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{total}"})
        account(start, end)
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
    port = (site._server.sockets if site._server else [])[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}{route}", stats
    finally:
        await runner.cleanup()
