"""Multi-volume fMP4 container, decode, seek, frame-continuity, and audio-quality verifier for #104.

Strictly under ``tests/e2e_live/harness/`` and never imported by ``app/``.
Uses local ``ffmpeg`` / ``ffprobe`` on downloaded or captured volume bytes to verify
independent playback readiness, random seeking, cross-volume video frame/packet continuity,
and audio track coverage/preroll/sync.
"""

from __future__ import annotations

import hashlib
import json
import math
import struct
import subprocess
import tempfile
from dataclasses import asdict, dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

from app.core.iso_bmff.fragmented import _iter_iso_boxes

from .env_gate import isolated_env


@dataclass
class VolumeQuality:
    """Container, decode, seek, and per-track audio quality measurements for one delivered volume."""

    volume: str
    size_bytes: int
    sha256: str
    has_sidx: bool
    mfhd_seq: int | None
    tfdt_start: int | None
    duration_s: float
    video_codec: str
    audio_codecs: list[str]
    video_frames: int
    decodable: bool
    seek_points_ok: bool
    av_start_offset_s: list[float] = field(default_factory=list)
    av_end_offset_s: list[float] = field(default_factory=list)
    av_preroll_s: list[float] = field(default_factory=list)
    audio_covered_s: list[float] = field(default_factory=list)
    audio_rms_nonzero: list[bool] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            not self.errors
            and self.decodable
            and self.seek_points_ok
            and self.has_sidx
            and self.mfhd_seq == 1
            and self.tfdt_start == 0
            and self.video_frames > 0
            and self.size_bytes > 0
        )

    def to_public_dict(self) -> dict[str, Any]:
        return {**asdict(self), "ok": self.ok}


@dataclass
class SequenceQualityReport:
    """Cross-volume continuity and playback-readiness report across an entire delivered file."""

    volumes: list[VolumeQuality]
    total_bytes: int
    total_duration_s: float
    source_duration_s: float
    source_video_frames: int
    concat_video_frames: int
    video_frames_exact_match: bool | None
    video_packets_exact_match: bool | None
    audio_tracks_expected: int
    audio_transcoded: bool
    source_audio_covered_s: list[float]
    audio_total_covered_s: list[float]
    audio_coverage_ok: bool
    audio_max_preroll_s: float
    all_decodable: bool
    all_seekable: bool
    all_sidx_present: bool
    all_mfhd_one: bool
    all_tfdt_zero: bool
    delivery_sha256: str
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            not self.errors
            and bool(self.volumes)
            and all(v.ok for v in self.volumes)
            and self.all_decodable
            and self.all_seekable
            and self.all_sidx_present
            and self.all_mfhd_one
            and self.all_tfdt_zero
            and (self.video_frames_exact_match is not False)
            and (self.video_packets_exact_match is not False)
            and self.audio_coverage_ok
        )

    def to_public_dict(self) -> dict[str, Any]:
        return {
            **{k: v for k, v in asdict(self).items() if k != "volumes"},
            "volumes": [v.to_public_dict() for v in self.volumes],
            "ok": self.ok,
        }


def _inspect_box_headers(data: bytes) -> tuple[bool, int | None, int | None]:
    has_sidx = False
    for kind, pos, header, size in _iter_iso_boxes(data, 0, len(data)):
        if kind == b"sidx" and size >= header + 24:
            has_sidx = True
        if kind != b"moof":
            continue
        seq = None
        origins: list[int | None] = []
        for child, p, h, n in _iter_iso_boxes(data, pos + header, pos + size):
            if child == b"mfhd" and n >= h + 8:
                seq = int.from_bytes(data[p + h + 4 : p + h + 8], "big")
            if child != b"traf":
                continue
            origin = None
            for tag, off, hdr, length in _iter_iso_boxes(data, p + h, p + n):
                if tag != b"tfdt" or length < hdr + 8:
                    continue
                version = data[off + hdr]
                width = 8 if version == 1 else 4
                if version in (0, 1) and length >= hdr + 4 + width:
                    start = off + hdr + 4
                    origin = int.from_bytes(data[start : start + width], "big")
                break
            origins.append(origin)
        if not origins or None in origins:
            return has_sidx, seq, None
        return has_sidx, seq, max(x for x in origins if x is not None)
    return has_sidx, None, None


def _audio_offsets(info: dict[str, Any]) -> tuple[list[float], list[float]]:
    """Signed audio minus video presentation offsets, independent of decode order."""
    spans: dict[int, tuple[float, float]] = {}
    for packet in info.get("packets", []):
        if "pts_time" not in packet:
            continue
        key = packet["stream_index"]
        start = float(packet["pts_time"])
        end = start + float(packet.get("duration_time") or 0)
        lo, hi = spans.get(key, (start, end))
        spans[key] = min(start, lo), max(end, hi)
    streams = info.get("streams", [])
    video = next((s["index"] for s in streams if s["codec_type"] == "video"), None)
    audio = [s["index"] for s in streams if s["codec_type"] == "audio"]
    if video not in spans or any(i not in spans for i in audio):
        return [], []
    return (
        [round(spans[i][0] - spans[video][0], 6) for i in audio],
        [round(spans[i][1] - spans[video][1], 6) for i in audio],
    )


def _ffprobe_streams_and_packets(path: Path, *, include_packets: bool, audio_timing: bool = False) -> dict[str, Any]:
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration,start_time:stream=index,codec_type,codec_name,duration,start_time,sample_rate"
        + (":packet=stream_index,pts_time,duration_time" if audio_timing else ""),
        "-of",
        "json",
        str(path),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, check=True, env=isolated_env())
    data = dict(json.loads(res.stdout or "{}"))
    data["offsets"] = _audio_offsets(data)
    data.pop("packets", None)
    if include_packets:
        pkt_res = subprocess.run(
            [
                "ffprobe",
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_packets",
                "-show_data_hash",
                "sha256",
                "-of",
                "json",
                str(path),
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
            env=isolated_env(),
        )
        data["packets"] = list(json.loads(pkt_res.stdout or "{}").get("packets") or [])
    return data


def _decode_video_frame_hashes(path: Path) -> list[str]:
    res = subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-xerror",
            "-i",
            str(path),
            "-map",
            "0:v:0",
            "-f",
            "framehash",
            "-hash",
            "sha256",
            "-",
        ],
        capture_output=True,
        timeout=120,
        check=True,
        env=isolated_env(),
    )
    return [
        line.split(b",")[-1].strip().decode("ascii")
        for line in res.stdout.splitlines()
        if line and not line.startswith(b"#")
    ]


def _check_seeks(path: Path, duration_s: float, errors: list[str]) -> bool:
    if duration_s >= 2.0:
        points = [0.0, round(duration_s * 0.5, 3), round(duration_s * 0.85, 3), round(max(0.0, duration_s - 0.8), 3)]
    else:
        points = [0.0]
    for point in points:
        res = subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-xerror",
                "-ss",
                f"{point:.3f}",
                "-i",
                str(path),
                "-map",
                "0:v:0",
                "-frames:v",
                "1",
                "-f",
                "framemd5",
                "-",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
            env=isolated_env(),
        )
        if res.returncode != 0 or not any(line.startswith("0,") for line in res.stdout.splitlines()):
            errors.append(f"seek({point:.3f}s) failed: {res.stderr.strip()[:120]}")
            return False
    return True


def _measure_audio_tracks(
    path: Path,
    video_start: float,
    audio_streams: list[dict[str, Any]],
    errors: list[str],
) -> tuple[list[float], list[float], list[bool]]:
    prerolls: list[float] = []
    covered: list[float] = []
    rms_ok: list[bool] = []
    for idx, stream in enumerate(audio_streams):
        a_start = float(stream.get("start_time") or 0.0)
        sample_rate = int(stream.get("sample_rate") or 0)
        if sample_rate <= 0 or not math.isfinite(a_start) or not math.isfinite(video_start):
            errors.append(f"audio track {idx} has invalid timing or sample rate")
            prerolls.append(0.0)
            covered.append(0.0)
            rms_ok.append(False)
            continue
        preroll = max(0.0, video_start - a_start)
        prerolls.append(round(preroll, 6))
        res = subprocess.run(
            ["ffmpeg", "-v", "error", "-xerror", "-i", str(path), "-map", f"0:a:{idx}", "-ac", "1", "-f", "s16le", "-"],
            capture_output=True,
            timeout=60,
            check=False,
            env=isolated_env(),
        )
        if res.returncode != 0:
            errors.append(f"audio track {idx} decode failed: {res.stderr.decode(errors='replace').strip()[:120]}")
            covered.append(0.0)
            rms_ok.append(False)
            continue
        raw = res.stdout
        sample_count = len(raw) // 2
        covered.append(round(sample_count / sample_rate - preroll, 6))
        if sample_count > 0:
            step = max(1, sample_count // 2000)
            energy = sum(abs(struct.unpack_from("<h", raw, i * 2)[0]) for i in range(0, sample_count, step))
            rms_ok.append(energy > 0)
        else:
            rms_ok.append(False)
    return prerolls, covered, rms_ok


def source_audio_coverage(path: Path, info: dict[str, Any]) -> tuple[float, ...]:
    """Measure each original track using the same decoded samples and preroll rule as each volume."""
    streams = info["streams"]
    audio = [s for s in streams if s.get("codec_type") == "audio"]
    video = next((s for s in streams if s.get("codec_type") == "video"), None)
    if video is None:
        raise ValueError("Missing source video stream")
    errors: list[str] = []
    _, covered, _ = _measure_audio_tracks(path, float(video.get("start_time") or 0.0), audio, errors)
    if errors or len(covered) != len(audio) or any(not math.isfinite(t) or t <= 0 for t in covered):
        raise ValueError("Incomplete source audio coverage")
    return tuple(covered)


def compare_audio_coverage(
    source: tuple[float, ...], volumes: list[VolumeQuality], expect_audio_tracks: int
) -> tuple[list[float], list[str]]:
    """Compare corresponding tracks, including when the original ends early or starts late."""
    totals = [0.0] * expect_audio_tracks
    errors = []
    if len(source) != expect_audio_tracks:
        errors.append(f"expected {expect_audio_tracks} source audio tracks, got {len(source)}")
    for volume in volumes:
        if len(volume.audio_covered_s) != expect_audio_tracks:
            errors.append(f"volume {volume.volume} audio track count mismatch")
            continue
        for idx, seconds in enumerate(volume.audio_covered_s):
            totals[idx] += seconds
    tolerance = max(0.25, 0.08 * len(volumes))
    for idx, (actual, expected) in enumerate(zip(totals, source, strict=False)):
        if not math.isfinite(actual) or abs(actual - expected) > tolerance:
            errors.append(f"audio track {idx} coverage mismatch ({actual:.3f}s vs {expected:.3f}s)")
    return [round(t, 6) for t in totals], errors


def _probe_single_volume(
    tmp: Path,
    idx: int,
    vol_key: str,
    data: bytes,
    *,
    expect_audio_tracks: int,
    include_packets: bool,
) -> tuple[VolumeQuality, list[str], list[str]]:
    errors: list[str] = []
    has_sidx, mfhd_seq, tfdt_start = _inspect_box_headers(data)
    part_path = tmp / f"vol_{idx:03d}.mp4"
    part_path.write_bytes(data)
    info = _ffprobe_streams_and_packets(
        part_path, include_packets=include_packets, audio_timing=expect_audio_tracks > 0
    )
    streams = info.get("streams") or []
    v_streams = [s for s in streams if s.get("codec_type") == "video"]
    a_streams = [s for s in streams if s.get("codec_type") == "audio"]
    video_codec = str(v_streams[0].get("codec_name") or "") if v_streams else ""
    audio_codecs = [str(s.get("codec_name") or "") for s in a_streams]
    duration_s = float((info.get("format") or {}).get("duration") or 0.0)
    v_start = float(v_streams[0].get("start_time") or 0.0) if v_streams else 0.0
    if not v_streams:
        errors.append("missing video stream")
    if len(a_streams) != expect_audio_tracks:
        errors.append(f"expected {expect_audio_tracks} audio tracks, got {len(a_streams)}")
    if not has_sidx:
        errors.append("missing sidx box")
    if mfhd_seq != 1:
        errors.append(f"unexpected mfhd sequence {mfhd_seq}")
    if tfdt_start != 0:
        errors.append(f"unexpected tfdt origin {tfdt_start}")

    frame_hashes: list[str] = []
    decodable = True
    try:
        frame_hashes = _decode_video_frame_hashes(part_path)
    except subprocess.CalledProcessError as exc:
        decodable = False
        errors.append(f"video decode failed: {(exc.stderr or b'').decode(errors='replace').strip()[:120]}")

    seek_ok = _check_seeks(part_path, duration_s, errors) if decodable else False
    prerolls, covered, rms_ok = _measure_audio_tracks(part_path, v_start, a_streams, errors)
    pkt_hashes = [str(p.get("data_hash") or "") for p in info.get("packets") or []]
    vq = VolumeQuality(
        volume=vol_key,
        size_bytes=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        has_sidx=has_sidx,
        mfhd_seq=mfhd_seq,
        tfdt_start=tfdt_start,
        duration_s=round(duration_s, 6),
        video_codec=video_codec,
        audio_codecs=audio_codecs,
        video_frames=len(frame_hashes),
        decodable=decodable,
        seek_points_ok=seek_ok,
        av_start_offset_s=info["offsets"][0],
        av_end_offset_s=info["offsets"][1],
        av_preroll_s=prerolls,
        audio_covered_s=covered,
        audio_rms_nonzero=rms_ok,
        errors=errors,
    )
    return vq, frame_hashes, pkt_hashes


def _reference_video_packets(tmp: Path, source_path: Path) -> list[str]:
    ref_mp4 = tmp / "reference_video.mp4"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-v",
            "error",
            "-xerror",
            "-i",
            str(source_path),
            "-map",
            "0:v:0",
            "-c:v",
            "copy",
            str(ref_mp4),
        ],
        capture_output=True,
        timeout=60,
        check=True,
        env=isolated_env(),
    )
    info = _ffprobe_streams_and_packets(ref_mp4, include_packets=True)
    return [str(p.get("data_hash") or "") for p in info.get("packets") or []]


def _check_audio_offsets(
    src_info: dict[str, Any], vol_reports: list[VolumeQuality], expect_audio_tracks: int
) -> list[str]:
    errors: list[str] = []
    src_start, src_end = src_info["offsets"]
    for idx, report in enumerate(vol_reports):
        if any(
            len(offsets) != expect_audio_tracks
            for offsets in (src_start, src_end, report.av_start_offset_s, report.av_end_offset_s)
        ):
            errors.append(f"volume {report.volume} missing audio or video presentation timestamps")
            continue
        for track in range(expect_audio_tracks):
            start_delta = report.av_start_offset_s[track] - (src_start[track] if idx == 0 else 0.0)
            end_delta = report.av_end_offset_s[track] - (src_end[track] if idx == len(vol_reports) - 1 else 0.0)
            if not all(math.isfinite(x) and abs(x) <= 0.25 for x in (start_delta, end_delta)):
                errors.append(
                    f"volume {report.volume} track {track} A/V offsets differ by {start_delta:.3f}s / {end_delta:.3f}s"
                )
    return errors


@dataclass(frozen=True)
class _SourceReference:
    info: dict[str, Any]
    audio: tuple[float, ...]
    frames: tuple[str, ...]
    packets: tuple[str, ...]


def _read_source(path: Path, audio_timing: bool, frames: bool, packets: bool) -> _SourceReference:
    info = _ffprobe_streams_and_packets(path, include_packets=False, audio_timing=audio_timing)
    audio = source_audio_coverage(path, info)
    video_frames = tuple(_decode_video_frame_hashes(path)) if frames else ()
    video_packets = ()
    if packets:
        with tempfile.TemporaryDirectory(prefix="tg_vol_source_") as td:
            video_packets = tuple(_reference_video_packets(Path(td), path))
    return _SourceReference(info, audio, video_frames, video_packets)


@lru_cache(maxsize=16)
def _offline_source(path: Path, digest: bytes, audio_timing: bool, frames: bool, packets: bool) -> _SourceReference:
    # The digest invalidates a regenerated sample even if its path and size are unchanged.
    return _read_source(path, audio_timing, frames, packets)


def verify_volume_sequence_quality(
    volume_blobs: list[tuple[str, bytes]],
    source_path: Path,
    *,
    expect_audio_tracks: int = 0,
    audio_transcoded: bool = False,
    check_exact_video_frames: bool = True,
    check_exact_video_packets: bool = True,
    reuse_offline_source: bool = False,
) -> SequenceQualityReport:
    """Verify independent playback, random seeks, frame/packet continuity, and audio coverage."""
    errors: list[str] = []
    if not volume_blobs:
        raise ValueError("At least one volume payload is required")
    checks = (expect_audio_tracks > 0, check_exact_video_frames, check_exact_video_packets)
    if reuse_offline_source:
        with source_path.open("rb") as fh:
            digest = hashlib.file_digest(fh, "sha256").digest()
        source = _offline_source(source_path, digest, *checks)
    else:
        source = _read_source(source_path, *checks)
    src_dur = float((source.info.get("format") or {}).get("duration") or 0.0)

    # Always decode and probe each delivered volume, including repeated deliveries.
    with tempfile.TemporaryDirectory(prefix="tg_vol_quality_") as td:
        tmp = Path(td)
        vol_reports: list[VolumeQuality] = []
        concat_frames: list[str] = []
        concat_pkts: list[str] = []
        max_preroll = 0.0

        for idx, (vol_key, data) in enumerate(volume_blobs):
            vq, frames, pkts = _probe_single_volume(
                tmp,
                idx,
                vol_key,
                data,
                expect_audio_tracks=expect_audio_tracks,
                include_packets=check_exact_video_packets,
            )
            vol_reports.append(vq)
            concat_frames.extend(frames)
            concat_pkts.extend(pkts)
            if vq.av_preroll_s:
                max_preroll = max(max_preroll, *vq.av_preroll_s)

    frames_match = (tuple(concat_frames) == source.frames) if check_exact_video_frames else None
    pkts_match = (tuple(concat_pkts) == source.packets) if check_exact_video_packets else None
    if frames_match is False:
        errors.append(f"decoded video frames differ from source ({len(concat_frames)} vs {len(source.frames)})")
    if pkts_match is False:
        errors.append(f"video packet hashes differ from source ({len(concat_pkts)} vs {len(source.packets)})")

    total_dur = round(sum(v.duration_s for v in vol_reports), 6)
    audio_totals, audio_errors = compare_audio_coverage(source.audio, vol_reports, expect_audio_tracks)
    if expect_audio_tracks > 0:
        audio_errors.extend(_check_audio_offsets(source.info, vol_reports, expect_audio_tracks))
        if any(not ok for v in vol_reports for ok in v.audio_rms_nonzero):
            audio_errors.append("silent/empty audio track observed")
    errors.extend(audio_errors)

    fingerprint_src = "|".join(concat_frames) + f"|a={expect_audio_tracks}|transcoded={int(audio_transcoded)}"
    delivery_sha256 = hashlib.sha256(fingerprint_src.encode("ascii")).hexdigest()
    return SequenceQualityReport(
        volumes=vol_reports,
        total_bytes=sum(v.size_bytes for v in vol_reports),
        total_duration_s=total_dur,
        source_duration_s=round(src_dur, 6),
        source_video_frames=len(source.frames),
        concat_video_frames=len(concat_frames),
        video_frames_exact_match=frames_match,
        video_packets_exact_match=pkts_match,
        audio_tracks_expected=expect_audio_tracks,
        audio_transcoded=audio_transcoded,
        source_audio_covered_s=list(source.audio),
        audio_total_covered_s=audio_totals,
        audio_coverage_ok=not audio_errors,
        audio_max_preroll_s=round(max_preroll, 6),
        all_decodable=all(v.decodable for v in vol_reports),
        all_seekable=all(v.seek_points_ok for v in vol_reports),
        all_sidx_present=all(v.has_sidx for v in vol_reports),
        all_mfhd_one=all(v.mfhd_seq == 1 for v in vol_reports),
        all_tfdt_zero=all(v.tfdt_start == 0 for v in vol_reports),
        delivery_sha256=delivery_sha256,
        errors=errors,
    )
