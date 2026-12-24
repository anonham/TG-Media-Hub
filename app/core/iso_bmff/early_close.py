"""Strict subset of FFmpeg's fragmented AVC output eligible for early close.

Every check is local to the current header or first access unit. Unsupported
layouts can still use the normal upload and split paths.
"""

import hashlib
import struct
from dataclasses import dataclass

from app.core.iso_bmff.fragmented import _iter_iso_boxes, parse_trun_layout

MAX_MOOF = 64 * 1024
MAX_ACCESS_UNIT = 2 * 1024 * 1024
MAX_SAMPLES = 4096


class UnsupportedRun(ValueError):
    """A layout outside the bounded fixed-rate reader's capabilities."""

    def __init__(self, reason: str, dts: int) -> None:
        super().__init__(reason)
        self.dts = dts


def _one(data: bytes, kind: bytes) -> bytes:
    matches = []
    end = 0
    for typ, offset, head, size in _iter_iso_boxes(data, 0, len(data)):
        end = offset + size
        if typ == kind:
            matches.append(data[offset + head : end])
    if end != len(data) or len(matches) != 1:
        raise ValueError("layout")
    return matches[0]


def _u32(data: bytes, offset: int) -> int:
    return int(struct.unpack_from(">I", data, offset)[0])


@dataclass(frozen=True)
class Video:
    track: int
    scale: int
    movie_scale: int
    config: str
    parameter_sets: tuple[bytes, ...] = ()

    @classmethod
    def parse(cls, box: bytes) -> "Video":
        moov = _one(box, b"moov")
        # A second track (including AAC) needs independent overlap/preroll proof.
        trak = _one(moov, b"trak")
        mdia = _one(trak, b"mdia")
        if _one(mdia, b"hdlr")[8:12] != b"vide":
            raise ValueError("not_video")
        mvhd, tkhd, mdhd = _one(moov, b"mvhd"), _one(trak, b"tkhd"), _one(mdia, b"mdhd")
        mehd = _one(_one(moov, b"mvex"), b"mehd")
        if (
            any(not x or x[0] for x in (mvhd, tkhd, mdhd, mehd))
            or min(len(mvhd) - 20, len(tkhd) - 84, len(mdhd) - 20, len(mehd) - 8) < 0
        ):
            raise ValueError("duration_fields")
        track, scale, movie = _u32(tkhd, 12), _u32(mdhd, 12), _u32(mvhd, 12)
        if not all((track, scale, movie, _u32(tkhd, 76), _u32(tkhd, 80))):
            raise ValueError("track")
        table = _one(_one(mdia, b"minf"), b"stbl")
        stsd = _one(table, b"stsd")
        avc = _one(stsd[8:], b"avc1")
        config = _one(avc[78:], b"avcC")
        if _u32(stsd, 4) != 1 or len(config) < 7 or config[0] != 1 or config[4] & 3 != 3:
            raise ValueError("avcc")
        # Require out-of-band SPS and PPS, four-byte NAL lengths.
        sets = []
        pos = 6
        for kind in (7, 8):
            count = config[5] & 31 if kind == 7 else config[pos]
            if kind == 8:
                pos += 1
            if not count:
                raise ValueError("parameter_sets")
            for _ in range(count):
                size = struct.unpack_from(">H", config, pos)[0]
                pos += 2
                if not size or pos + size > len(config) or config[pos] & 31 != kind:
                    raise ValueError("parameter_sets")
                sets.append(config[pos : pos + size])
                pos += size
        return cls(track, scale, movie, hashlib.sha256(config).hexdigest(), tuple(sets))


def _validate_fallback_table(trun: bytes, tfhd: bytes, payload: int) -> None:
    """Check the on-wire table before falling back, without expanding it."""
    count, start, stride, timed, _ = parse_trun_layout(trun, None)
    if len(trun) != start + count * stride:
        raise ValueError("samples")
    if timed and any(not _u32(trun, i) for i in range(start, len(trun), stride)):
        raise ValueError("samples")
    if _u32(trun, 0) & 0x200:
        total = 0
        for pos in range(start + (4 if timed else 0), len(trun), stride):
            size = _u32(trun, pos)
            if not size:
                raise ValueError("samples")
            total += size
    else:
        default_size = _u32(tfhd, 12)
        if not default_size:
            raise ValueError("samples")
        total = count * default_size
    if total != payload:
        raise ValueError("payload")


@dataclass(frozen=True)
class Run:
    dts: int
    delay: int
    tick: int
    duration: int
    first_size: int
    sizes: tuple[int, ...] = ()

    @classmethod
    def parse(cls, moof: bytes, video: Video, seq: int, payload: int, header: int) -> "Run":
        body = _one(moof, b"moof")
        traf = _one(body, b"traf")
        tfhd, tfdt, trun = _one(traf, b"tfhd"), _one(traf, b"tfdt"), _one(traf, b"trun")
        # movenc default-base-is-moof, default duration/size/flags, one run
        # with explicit offset, first-sample or per-sample flags, sizes and optional CTS.
        flags, count, offset = struct.unpack_from(">3I", trun)
        has_first_flags = bool(flags & 0x004)
        has_sample_flags = bool(flags & 0x400)
        allowed_first = flags in (0x105, 0x205, 0x305, 0x905, 0xA05, 0xB05) or (count == 1 and flags in (5, 0x805))
        allowed_sample = flags in (0x501, 0x601, 0x701, 0xD01, 0xE01, 0xF01) or (count == 1 and flags in (0x401, 0xC01))
        if (
            _u32(_one(body, b"mfhd"), 4) != seq
            or len(tfhd) != 20
            or _u32(tfhd, 0) != 0x20038
            or _u32(tfhd, 4) != video.track
            or len(tfdt) != 12
            or _u32(tfdt, 0) != 0x1000000
            or not (allowed_first or allowed_sample)
            or not count
            or offset != len(moof) + header
        ):
            raise ValueError("run_layout")
        table_start = 16 if has_first_flags else 12
        first_flag_pos = (
            12 if has_first_flags else table_start + (4 if flags & 0x100 else 0) + (4 if flags & 0x200 else 0)
        )
        if first_flag_pos + 4 > len(trun) or _u32(trun, first_flag_pos) != 0x2000000:
            raise ValueError("run_layout")
        tick = _u32(tfhd, 8)
        dts = int(struct.unpack_from(">Q", tfdt, 4)[0])
        if not tick:
            raise ValueError("samples")
        if flags & 0x100 or count > MAX_SAMPLES:
            _validate_fallback_table(trun, tfhd, payload)
            raise UnsupportedRun("sample_limit" if count > MAX_SAMPLES else "explicit_durations", dts)
        has_size = bool(flags & 0x200)
        has_cts = bool(flags & 0x800)
        stride = (4 if has_size else 0) + (4 if has_sample_flags else 0) + (4 if has_cts else 0)
        if len(trun) != table_start + count * stride:
            raise ValueError("samples")
        default_size = _u32(tfhd, 12)
        cts_off = (4 if has_size else 0) + (4 if has_sample_flags else 0)
        delay = _u32(trun, table_start + cts_off) if has_cts else 0
        total = 0
        # The presentation order must be a permutation of exactly this
        # fragment's decode slots. Reject leading pictures and cross-GOP CTS.
        sizes = []
        seen = bytearray(count)
        for i in range(count):
            at = table_start + i * stride
            size = _u32(trun, at) if has_size else default_size
            sizes.append(size)
            total += size
            cts = _u32(trun, at + cts_off) if has_cts else 0
            slot, rem = divmod(i * tick + cts - delay, tick)
            if not size or rem or not 0 <= slot < count or seen[slot]:
                raise ValueError("presentation")
            seen[slot] = 1
        first_size = sizes[0]
        if total != payload or count * tick > 0xFFFFFFFF:
            raise ValueError("payload")
        if first_size > MAX_ACCESS_UNIT:
            raise UnsupportedRun("access_unit_limit", dts)
        return cls(dts, delay, tick, count * tick, first_size, tuple(sizes))


def idr_digest(sample: bytes, parameter_sets: tuple[bytes, ...] = ()) -> str:
    pos = 0
    idr = False
    while pos < len(sample):
        size = _u32(sample, pos)
        pos += 4
        if not size or pos + size > len(sample) or sample[pos] & 0x80:
            raise ValueError("nal_length")
        kind = sample[pos] & 31
        if kind == 5 and sample[pos] & 0x60 and size > 1:
            idr = True
        elif kind in (7, 8) and not idr and sample[pos : pos + size] in parameter_sets:
            # Annex B sources often repeat the exact avcC parameter sets.
            pass
        elif kind not in (6, 9, 12):
            raise ValueError("non_idr_or_inband_config")
        pos += size
    if not idr:
        raise ValueError("no_idr")
    return hashlib.sha256(sample).hexdigest()
