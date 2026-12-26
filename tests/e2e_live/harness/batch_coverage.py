"""Independent Track 1 references for the approved local synthetic originals."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import media_quality
from .target_verify import ExpectedFile, _extract_marker

ARM_NAMES = frozenset({"baseline_all_off", "candidate_recommended"})


@dataclass(frozen=True)
class BatchReference:
    sha256: str
    size: int
    layouts: dict[str, frozenset[str]]
    duration_s: float
    frames: tuple[str, ...]
    audio_tracks: int
    offsets: tuple[list[float], list[float]]


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate batch manifest field")
    return fields


def _expected_layouts(spec: dict[str, Any], downloads: set[str]) -> dict[str, frozenset[str]]:
    if spec.keys() - ARM_NAMES - {"sha256"}:
        raise ValueError("Unknown batch manifest field")
    layouts = {}
    for arm in ARM_NAMES:
        if arm in downloads and arm not in spec:
            continue  # Adaptive cuts are checked against the full decoded sequence below.
        keys = spec.get(arm)
        if (
            not isinstance(keys, list)
            or not keys
            or any(not isinstance(k, str) or not re.fullmatch(r"[1-9]\d*(?:\.[1-9]\d*)*", k) for k in keys)
            or len(set(keys)) != len(keys)
        ):
            raise ValueError(f"Invalid or missing independent volume keys for {arm}")
        layouts[arm] = frozenset(keys)
    return layouts


def _load_reference(root: Path, name: str, spec: Any, downloads: set[str]) -> BatchReference:
    if not isinstance(spec, dict) or not re.fullmatch(r"[^/\\:\x00-\x1f]+\.(?:mp4|mkv|ts)", name, re.IGNORECASE):
        raise ValueError("Expected a local synthetic media basename and reference")
    layouts = _expected_layouts(spec, downloads)
    path = root / name
    if path.is_symlink() or path.resolve() != path or not path.is_file():
        raise ValueError("Missing or unsafe local batch original")
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != spec.get("sha256"):
        raise ValueError("Local batch original SHA-256 mismatch")
    info = media_quality._ffprobe_streams_and_packets(path, include_packets=False, audio_timing=True)
    duration = float(info["format"]["duration"])
    tracks = sum(s["codec_type"] == "audio" for s in info["streams"])
    frames = tuple(media_quality._decode_video_frame_hashes(path))
    if not frames or not math.isfinite(duration) or duration <= 0 or any(len(v) != tracks for v in info["offsets"]):
        raise ValueError("Incomplete local batch original")
    return BatchReference(digest, path.stat().st_size, layouts, duration, frames, tracks, info["offsets"])


def load_batch_manifest(
    path: Path, sample_names: list[str] | None, *, downloads: set[str]
) -> dict[str, BatchReference]:
    """Read only the selected local originals before either service arm starts."""
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError("E2E_BATCH_MANIFEST must point to an absolute local JSON file")
    raw = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_fields)
    if not isinstance(raw, dict) or not raw:
        raise ValueError("Expected a non-empty batch manifest")
    names = list(raw) if sample_names is None else sample_names
    if not names or len({n.casefold() for n in names}) != len(names) or set(names) - raw.keys():
        raise ValueError("Missing or ambiguous batch sample selection")
    root = path.parent.resolve()
    return {name: _load_reference(root, name, raw[name], downloads) for name in names}


def check_remote_batch(
    samples: list[dict[str, Any]], manifest: dict[str, BatchReference], arm: str, verify_downloads: bool
) -> None:
    """Pin names and byte sizes before submission. The listing API exposes no source digest."""
    if (
        not manifest
        or [s["name"] for s in samples] != list(manifest)
        or len({s["file_id"] for s in samples}) != len(samples)
        or any(s.get("size_bytes") != manifest[s["name"]].size for s in samples)
    ):
        raise ValueError("Remote batch differs from the selected local manifest")
    if not verify_downloads and any(arm not in ref.layouts for ref in manifest.values()):
        raise ValueError("Independent volume layout required without downloads")


def expected_batch_files(
    samples: list[dict[str, Any]], manifest: dict[str, BatchReference], arm: str, msgs: list[Any]
) -> dict[str, ExpectedFile]:
    """For adaptive layouts use captions only for ownership checks. Content proof remains mandatory."""
    expected = {}
    for sample in samples:
        name = sample["name"]
        keys = manifest[name].layouts.get(arm)
        if keys is None:
            observed = set()
            for msg in msgs:
                text = getattr(msg, "message", "") or ""
                marker = _extract_marker(text)
                if marker and text.endswith(f"] {name[:380]}\n#{marker[0]}_{marker[1]}"):
                    observed.add(marker[1].replace("_", "."))
            keys = frozenset(observed)
        expected[sample["file_id"]] = ExpectedFile(name=name, keys=keys)
    return expected


def summarize_coverage(
    ref: BatchReference, volumes: list[media_quality.VolumeQuality], frames: list[str], integrity_ok: bool
) -> dict[str, Any]:
    """Compare ordered decoded frames and every audio track, independently of split layout."""
    duration = sum(v.duration_s for v in volumes)
    tolerance = max(0.25, 0.08 * len(volumes))
    tracks = ref.audio_tracks
    audio_totals = [sum(v.audio_covered_s[t] for v in volumes if t < len(v.audio_covered_s)) for t in range(tracks)]
    rms_ok = all(len(v.audio_rms_nonzero) == tracks and all(v.audio_rms_nonzero) for v in volumes)
    offsets_ok = not media_quality._check_audio_offsets({"offsets": ref.offsets}, volumes, tracks)
    audio_ok = (
        rms_ok
        and offsets_ok
        and all(len(v.audio_covered_s) == tracks for v in volumes)
        and all(abs(seconds - ref.duration_s) <= tolerance for seconds in audio_totals)
    )
    frames_ok = tuple(frames) == ref.frames
    duration_ok = abs(duration - ref.duration_s) <= tolerance
    return {
        "volumes": [v.volume for v in volumes],
        "source_sha256": ref.sha256,
        "source_duration_s": ref.duration_s,
        "total_duration_s": round(duration, 6),
        "duration_ok": duration_ok,
        "source_video_frames": len(ref.frames),
        "total_video_frames": len(frames),
        "video_frames_exact_match": frames_ok,
        "audio_tracks_expected": tracks,
        "audio_covered_s": round(audio_totals[0], 6) if tracks else 0.0,
        "audio_total_covered_s": [round(value, 6) for value in audio_totals],
        "audio_rms_all_nonzero": rms_ok,
        "audio_offsets_ok": offsets_ok,
        "audio_coverage_ok": audio_ok,
        "all_ok": bool(volumes)
        and integrity_ok
        and all(v.ok for v in volumes)
        and frames_ok
        and duration_ok
        and audio_ok,
    }
