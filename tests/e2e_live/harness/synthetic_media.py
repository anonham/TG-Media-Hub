"""Synthetic samples shared by offline recovery tests and the explicit prep command."""

import hashlib
import json
import os
import runpy
import subprocess
import tempfile
from pathlib import Path

from . import env_gate
from .env_gate import isolated_env
from .evidence import open_private_input, private_dir, read_private_input, replace_record
from .prep_local import PrepError, safe_path


def generate_synthetic_video(
    dest: Path,
    *,
    duration_s: int = 16,
    video_bitrate: str = "6500k",
    width: int = 1280,
    height: int = 720,
    fps: int = 30,
    include_audio: bool = True,
    b_frames: int = 0,
) -> tuple[Path, int, str]:
    """Generate a deterministic synthetic H.264 (+ optional AAC) video using FFmpeg."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "ffmpeg",
        "-y",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        f"testsrc2=size={width}x{height}:rate={fps}:duration={duration_s}",
    ]
    if include_audio:
        cmd.extend(["-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=48000:duration={duration_s}"])
    cmd.extend(
        [
            "-vf",
            "noise=alls=35:allf=t",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            str(fps),
            "-sc_threshold",
            "0",
            "-b:v",
            video_bitrate,
            "-minrate",
            video_bitrate,
            "-maxrate",
            video_bitrate,
            "-bufsize",
            video_bitrate,
            "-pix_fmt",
            "yuv420p",
        ]
    )
    if include_audio:
        cmd.extend(["-c:a", "aac", "-b:a", "128k", "-shortest"])
    cmd.extend(["-bf", str(b_frames), "-flags", "+cgop", "-threads", "2"])
    if dest.suffix == ".mp4":
        cmd.extend(["-movflags", "+faststart"])
    cmd.append(str(dest))
    subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=180, env=isolated_env())
    with dest.open("rb") as source:
        return dest, dest.stat().st_size, hashlib.file_digest(source, "sha256").hexdigest()


# Low test limits only. "volumes" is the single-track positive case.
PROFILES = {
    "recovery": (16, ".mp4", True, 0),
    "staging": (28, ".mp4", True, 0),
    "volumes": (32, ".ts", False, 0),
    "volumes-audio": (32, ".ts", True, 2),
    "batch": (36, ".mp4", True, 2),
}


def _preview(path, size, limit_mib):
    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-protocol_whitelist",
            "file",
            "-f",
            "mpegts" if path.suffix == ".ts" else "mov",
            "-select_streams",
            "v:0",
            "-show_entries",
            "format=duration,start_time:packet=pts_time,flags",
            "-of",
            "json",
            str(path),
        ],
        capture_output=True,
        timeout=60,
        check=True,
        env=isolated_env(),
    )
    info = json.loads(probe.stdout)
    duration = float(info["format"]["duration"])
    origin = float(info["format"].get("start_time", 0))
    keys = sorted(float(p["pts_time"]) - origin for p in info["packets"] if "K" in p["flags"])
    if not keys or duration <= 0:
        raise PrepError("No usable keyframes")
    threshold = limit_mib * 1024**2 * 975 // 1000
    if size <= threshold:
        return [size]
    # Importing app.core initializes deployment settings. Load only this pure planner.
    planner = runpy.run_path(str(Path(__file__).resolve().parents[3] / "app/core/iso_bmff/fragmented.py"))
    parts = planner["plan_video_fmp4_parts"](size, threshold, duration, keys, path.name)
    return [round(p.duration_sec * size / duration) for p in parts]


def make_sample(output: Path, profile: str, limit_mib: int, *, apply: bool):
    base = env_gate.REPO_ROOT / "tests/tmp"
    output = safe_path(output, directory=True)
    if not output.is_relative_to(base) or not 1 <= limit_mib <= 4000:
        raise PrepError("Choose a directory under tests/tmp and a valid test threshold")
    duration, suffix, audio, b_frames = PROFILES[profile]
    name = profile + suffix
    path = safe_path(output / name)
    record = safe_path(output / (name + ".json"))
    report = dict(
        profile=profile,
        name=name,
        limit_mib=limit_mib,
        applied=apply,
        upload_template=f'pikpak upload "{name}" -p "<isolated-folder-id>" -w',
    )
    if not apply:
        return report
    private_dir(output)
    if path.exists() or record.exists():
        stamp = json.loads(read_private_input(record))
        with open_private_input(path) as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        size = path.stat().st_size
        if stamp != {"profile": profile, "sha256": digest, "size": size}:
            raise PrepError("Existing synthetic sample does not match its manifest")
    else:
        with tempfile.TemporaryDirectory(dir=output) as tmp:
            stage, size, digest = generate_synthetic_video(
                Path(tmp) / name, duration_s=duration, include_audio=audio, b_frames=b_frames
            )
            stage.chmod(0o600)
            os.link(stage, path)
        replace_record(record, dict(profile=profile, sha256=digest, size=size))
    if size <= 10 * 1024**2:
        raise PrepError("Sample too small for a streaming upload")
    estimates = _preview(path, size, limit_mib)
    return dict(report, sha256=digest, size_bytes=size, volume_count=len(estimates), estimated_volume_bytes=estimates)
