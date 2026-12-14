"""Forward oversized moofs without retaining an entire sample table in memory."""

import struct
from collections.abc import AsyncIterator, Awaitable, Callable

from app.core.iso_bmff.fragmented import parse_tfhd_info, parse_trun_layout

_WINDOW = 64 * 1024


class LargeMoofReader:
    """The callback consumes and forwards exactly n bytes from the current moof body."""

    def __init__(self, forward: Callable[[int], Awaitable[bytes]]) -> None:
        self.forward = forward
        self.pos = 0

    async def read(self, n: int) -> bytes:
        data = await self.forward(n)
        self.pos += n
        return data

    async def skip_to(self, end: int) -> None:
        while self.pos < end:
            await self.read(min(end - self.pos, _WINDOW))

    async def children(self, end: int) -> AsyncIterator[tuple[bytes, int]]:
        # Match the ordinary parser's handling of opaque padding and
        # unsupported child headers, without reading past the parent.
        while self.pos + 8 <= end:
            start = self.pos
            header = await self.read(8)
            size = int.from_bytes(header[:4], "big")
            if size < 8 or start + size > end:
                break
            yield header, start + size
            await self.skip_to(start + size)
        await self.skip_to(end)

    async def run(self, header: bytes, end: int, default: int, sap: bool | None) -> tuple[int, bool]:
        # The full-box fields, optional offset and first flags fit in 16
        # bytes after the box header. Read one sample too for per-sample flags.
        prefix = header + await self.read(min(end - self.pos, 32))
        count, offset, stride, timed, first = parse_trun_layout(prefix, 0, len(prefix), sap)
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
                records += await self.read(need - len(records))
            ticks += sum(struct.unpack_from(">I", records, i)[0] for i in range(0, need, stride))
            remaining -= need
            records = b""
        return ticks, first

    async def video_info(self, length: int, track: int) -> tuple[int, bool | None]:
        async for box, end in self.children(length):
            if box[4:] != b"traf":
                continue
            target = False
            ticks = default = 0
            sap = None
            async for header, sub_end in self.children(end):
                if header[4:] == b"tfhd":
                    prefix = header + await self.read(min(32, sub_end - self.pos))
                    target, default = parse_tfhd_info(prefix, 0, track)
                elif header[4:] == b"trun" and target:
                    duration, sap = await self.run(header, sub_end, default, sap)
                    ticks += duration
            if target:
                await self.skip_to(length)
                return ticks, sap
        return 0, None
