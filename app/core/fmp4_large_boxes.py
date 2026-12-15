"""Forward oversized movie and fragment metadata in bounded windows."""

import struct
from collections.abc import AsyncIterator, Awaitable, Callable

from app.core.iso_bmff.fragmented import (
    ensure_mehd_in_mvex,
    parse_mdhd_timescale,
    parse_tfhd_info,
    parse_tkhd_track_and_dims,
    parse_trun_layout,
)

_WINDOW = 64 * 1024


class LargeBoxReader:
    """Track source positions separately from output growth due to mehd."""

    def __init__(self, read_exact: Callable[[int], Awaitable[bytes]], emit: Callable[[bytes], Awaitable[None]]) -> None:
        self.read_exact = read_exact
        self.emit = emit
        self.pos = 0

    async def take(self, n: int) -> bytes:
        data = await self.read_exact(n)
        self.pos += n
        return data

    async def forward(self, n: int) -> bytes:
        data = await self.take(n)
        await self.emit(data)
        return data

    async def skip_to(self, end: int) -> None:
        while self.pos < end:
            await self.forward(min(end - self.pos, _WINDOW))

    async def children(
        self, end: int, grow_movie: Callable[[int], bool] | None = None
    ) -> AsyncIterator[tuple[bytes, int]]:
        while self.pos + 8 <= end:
            start = self.pos
            header = await self.take(8)
            size, kind = struct.unpack(">I4s", header)
            if size == 1 and self.pos + 8 <= end:
                header += await self.take(8)
                size = struct.unpack_from(">Q", header, 8)[0]
            if size < len(header) or start + size > end:
                # Match the buffered parser: forward opaque padding without
                # interpreting any more children or crossing the parent.
                await self.emit(header)
                break
            if kind == b"mvex" and grow_movie is not None and size <= _WINDOW:
                raw = header + await self.take(size - len(header))
                patched = ensure_mehd_in_mvex(raw, len(header))
                growth = len(patched) - size
                await self.emit(patched if growth and grow_movie(growth) else raw)
                grow_movie = None
                continue
            await self.emit(header)
            yield kind, start + size
            await self.skip_to(start + size)
        await self.skip_to(end)

    async def run(self, end: int, default: int, sap: bool | None) -> tuple[int, bool]:
        # The optional offset, flags and first record fit in a 32-byte prefix.
        prefix = await self.forward(min(end - self.pos, 32))
        count, offset, stride, timed, first = parse_trun_layout(prefix, sap)
        if not timed:
            return default * count, first
        records = prefix[offset:]
        remaining = count * stride
        if remaining > len(records) + end - self.pos:
            raise ValueError("incomplete trun sample table")
        ticks = 0
        while remaining:
            need = min(remaining, (_WINDOW // stride) * stride)
            if need > len(records):
                records += await self.forward(need - len(records))
            ticks += sum(struct.unpack_from(">I", records, i)[0] for i in range(0, need, stride))
            remaining -= need
            records = b""
        return ticks, first

    async def video_info(self, length: int, track: int) -> tuple[int, bool | None]:
        async for box, end in self.children(length):
            if box != b"traf":
                continue
            target = False
            ticks = default = 0
            sap = None
            async for kind, sub_end in self.children(end):
                if kind == b"tfhd":
                    prefix = await self.forward(min(32, sub_end - self.pos))
                    target, default = parse_tfhd_info(prefix, track)
                elif kind == b"trun" and target:
                    duration, sap = await self.run(sub_end, default, sap)
                    ticks += duration
            if target:
                await self.skip_to(length)
                return ticks, sap
        return 0, None

    async def _media(self, end: int) -> tuple[bool, int]:
        video, scale = False, 0
        async for kind, limit in self.children(end):
            if kind == b"hdlr":
                video = (await self.forward(min(12, limit - self.pos)))[8:12] == b"vide"
            elif kind == b"mdhd":
                scale = parse_mdhd_timescale(await self.forward(min(24, limit - self.pos)))
        return video, scale

    async def movie_info(self, length: int, grow_movie: Callable[[int], bool]) -> tuple[int, int, int, int]:
        result = (1, 90000, 0, 0)
        found = False
        async for kind, end in self.children(length, grow_movie):
            if kind != b"trak" or found:
                continue
            track = width = height = scale = 0
            video = False
            async for name, limit in self.children(end):
                if name == b"tkhd":
                    # Version 0 and 1 have different fixed lengths. Dimensions
                    # occupy the final eight bytes of both layouts.
                    size = limit - self.pos
                    if size > 96:
                        fields = await self.forward(88)
                        await self.skip_to(limit - 8)
                        fields += await self.forward(8)
                    else:
                        fields = await self.forward(size)
                    track, width, height = parse_tkhd_track_and_dims(fields)
                elif name == b"mdia":
                    video, scale = await self._media(limit)
            if video and (track or scale):
                result = (track or 1, scale or 90000, width, height)
                found = bool(scale)
        return result
