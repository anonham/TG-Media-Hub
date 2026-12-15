"""Reproduce #82 in memory. This deliberately uses whole synthetic samples, never production data."""

import json
import math
import shutil
import struct
import subprocess
from fractions import Fraction

import pytest

from app.core import fmp4_pipe_uploader as pipe
from app.core.iso_bmff.fragmented import _iter_iso_boxes

pytestmark = pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="requires FFmpeg")


def remux(bf):
    # Isolate AAC overlap-add. With perceptual noise substitution enabled,
    # restarting the decoder can also change the noise in the final frame.
    # Keep exact PCM checks through EOF, including after preroll.
    ts = subprocess.check_output(
        f"ffmpeg -v error -f lavfi -i testsrc2=s=640x360:r=25:d=48 -f lavfi -i sine=d=48:r=48000 "
        f"-c:v libx264 -preset ultrafast -b:v 3700k -g 50 -bf {bf} -sc_threshold 0 -c:a aac -aac_pns 0 -f mpegts pipe:1".split()
    )
    cmd, _, _ = pipe._build_ffmpeg_command(
        video_url="pipe:0",
        audio_url="",
        is_dual=False,
        start_sec=0,
        end_sec=48,
        file_name="test.ts",
        copy_audio=True,
        is_mkv=False,
        full_stream=True,
        audio_copy_tracks=(0,),
    )
    return subprocess.check_output(cmd, input=ts)


def offsets(moof):
    for kind, pos, head, size in _iter_iso_boxes(moof, 8, len(moof)):
        if kind == b"mfhd":
            yield None, pos + head + 4
        if kind == b"traf":
            for name, start, header, _ in _iter_iso_boxes(moof, pos + head, pos + size):
                if name == b"tfhd":
                    track = struct.unpack_from(">I", moof, start + header + 4)[0]
                if name == b"tfdt":
                    assert moof[start + header] == 1
                    yield track, start + header + 4


def render(init, pairs, scales):
    starts = [
        Fraction(struct.unpack_from(">Q", pairs[0][0], pos)[0], scales[key]) for key, pos in offsets(pairs[0][0]) if key
    ]
    clock = math.gcd(*scales.values())
    origin = Fraction(int(min(starts) * clock), clock)
    track, scale, _, _ = pipe.parse_moov_video_properties(init[1])
    moov = pipe.ensure_mvex_mehd_box(init[1])
    pos = len(init[0]) + len(moov)
    reserve = pipe.RESERVED_SIDX_SPACE - (len(moov) - len(init[1]))
    data = bytearray(init[0] + moov + bytes(reserve))
    meta = []
    for i, (moof, mdat) in enumerate(pairs, 1):
        buf = bytearray(moof)
        for key, at in offsets(moof):
            if key:
                dts = struct.unpack_from(">Q", moof, at)[0]
                struct.pack_into(">Q", buf, at, dts - int(origin * scales[key]))
            else:
                struct.pack_into(">I", buf, at, i)
        data.extend(buf)
        data.extend(mdat)
        meta.append((len(moof) + len(mdat), *pipe.parse_moof_video_fragment_info(moof, track)))
    pipe._inject_sidx_and_patch_durations(
        data,
        fragments_meta=meta,
        video_timescale=scale,
        video_track_id=track,
        sidx_insert_offset=pos,
        sidx_reserve_size=reserve,
        has_reserved_sidx=True,
        real_duration=sum(x[1] for x in meta) / scale,
        strict=True,
    )
    return bytes(data), origin


def packets(media, origin):
    result = json.loads(
        subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_packets",
                "-show_data_hash",
                "sha256",
                "-show_entries",
                "packet=stream_index,pts,dts,data_hash:stream=time_base",
                "-of",
                "json",
                "pipe:0",
            ],
            input=media,
        )
    )
    clocks = [Fraction(s["time_base"]) for s in result["streams"]]
    tracks = [[] for _ in clocks]
    for p in result["packets"]:
        i = p["stream_index"]
        tracks[i].append((p["data_hash"], p["pts"] * clocks[i] + origin, p["dts"] * clocks[i] + origin))
    return tracks


def frames(media):
    raw = subprocess.check_output(
        ["ffmpeg", "-v", "error", "-xerror", "-i", "pipe:0", "-map", "0:v", "-map", "0:a", "-f", "framemd5", "-"],
        input=media,
    )
    tracks = [[], []]
    for line in raw.splitlines():
        if not line.startswith(b"#"):
            fields = line.split(b",")
            tracks[int(fields[0])].append((int(fields[3]), fields[5].strip()))
    return tracks


@pytest.mark.parametrize("bf", [0, 3])
def test_aac_overlap_requires_preroll(bf):
    raw = remux(bf)
    streams = json.loads(
        subprocess.check_output(
            ["ffprobe", "-v", "error", "-show_entries", "stream=id,time_base", "-of", "json", "pipe:0"],
            input=raw,
        )
    )["streams"]
    scales = {int(s["id"], 0): Fraction(s["time_base"]).denominator for s in streams}
    boxes = [raw[p : p + n] for _, p, _, n in _iter_iso_boxes(raw, 0, len(raw))]
    init, pairs = boxes[:2], list(zip(boxes[2::2], boxes[3::2], strict=True))
    assert len(pairs) == 24
    full, _ = render(init, pairs, scales)
    left, _ = render(init, pairs[:12], scales)
    right, origin = render(init, pairs[12:], scales)
    if bf:
        assert origin < 24
    assert left[pipe.PART_SIZE :] == full[pipe.PART_SIZE : len(left)]
    assert (len(left) - 1) // pipe.PART_SIZE - 1 >= 19
    for whole, a, b in zip(packets(full, 0), packets(left, 0), packets(right, origin), strict=True):
        assert whole == a + b
    video, audio = frames(full)
    av, aa = frames(left)
    bv, ba = frames(right)
    assert video == av + bv
    assert [x[0] for x in audio] == [x[0] for x in aa + ba]
    assert audio[: len(aa)] == aa
    assert audio[len(aa)] != ba[0]
    assert audio[len(aa) + 1 :] == ba[1:]
    # Diagnostic only. Restart one fragment earlier and discard the overlap
    # after decoding. Sending this raw overlap would duplicate audible samples.
    warm, _ = render(init, pairs[11:], scales)
    assert frames(warm)[1][-len(ba) :] == audio[len(aa) :]
