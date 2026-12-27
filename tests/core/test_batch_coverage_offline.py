"""Track 1 comparison without a service, remote file or Telegram connection."""

import hashlib
import json
import subprocess
from dataclasses import replace
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import pytest
from e2e_live.harness import batch_coverage, env_gate, media_quality, service_arm
from e2e_live.harness.batch_expectations import check_batch_service_arm, check_batch_service_comparison
from e2e_live.harness.media_quality import VolumeQuality
from e2e_live.harness.synthetic_media import generate_synthetic_video

BASE = "baseline_all_off"
CANDIDATE = "candidate_recommended"
NAME = "sample.mp4"


@pytest.fixture(scope="module")
def original(tmp_path_factory):
    root = tmp_path_factory.mktemp("batch_original")
    path, size, digest = generate_synthetic_video(
        root / NAME, duration_s=1, width=160, height=96, fps=8, video_bitrate="200k"
    )
    manifest_path = root / "batch.json"
    manifest_path.write_text(
        json.dumps({NAME: {"sha256": digest, BASE: ["1", "2"]}, "unselected.mp4": {}}), encoding="utf-8"
    )
    manifest = batch_coverage.load_batch_manifest(manifest_path, [NAME], downloads={CANDIDATE})
    return path, manifest, [{"file_id": "file", "name": NAME, "size_bytes": size}]


def test_selected_manifest_drives_expected_keys_and_remote_binding(original, monkeypatch):
    path, manifest, samples = original
    assert list(manifest) == [NAME]
    batch_coverage.check_remote_batch(samples, manifest, BASE, False)
    batch_coverage.check_remote_batch(samples, manifest, CANDIDATE, True)
    with pytest.raises(ValueError, match="without downloads"):
        batch_coverage.check_remote_batch(samples, manifest, CANDIDATE, False)
    with pytest.raises(ValueError, match="local manifest"):
        batch_coverage.check_remote_batch([{**samples[0], "size_bytes": 1}], manifest, BASE, False)
    with pytest.raises(ValueError, match="independent volume"):
        batch_coverage.load_batch_manifest(path.parent / "batch.json", [NAME], downloads=set())
    # Even a fully self-consistent shortened readback cannot define a non-download arm's expectations.
    msgs = [NS(message=f"[01/01] {NAME}\n#123456abcdef_1")]
    assert batch_coverage.expected_batch_files(samples, manifest, BASE, msgs)["file"].keys == {"1", "2"}
    assert batch_coverage.expected_batch_files(samples, manifest, CANDIDATE, msgs)["file"].keys == {"1"}
    monkeypatch.setattr(service_arm.pikpak_probe, "auth_state", lambda _: "logged_in")
    monkeypatch.setattr(service_arm.pikpak_probe, "resolve_remote_folder", lambda *_: "authorized")
    monkeypatch.setattr(service_arm.pikpak_probe, "list_remote_page", lambda *_: samples * 2)
    with pytest.raises(RuntimeError, match="ambiguous"):
        service_arm._authorized_batch_samples(None, "samples", [NAME])
    monkeypatch.setattr(
        service_arm.pikpak_probe, "list_remote_page", lambda *_: [{**samples[0], "parent_id": "elsewhere"}]
    )
    with pytest.raises(RuntimeError, match="misplaced"):
        service_arm._authorized_batch_samples(None, "samples", [NAME])


@pytest.mark.parametrize("name", ["../other.mp4", "C:\\other.mp4", "sub/file.ts", "other.mp4:stream.mp4"])
def test_reference_must_be_a_basename(tmp_path, name):
    path = tmp_path / "batch.json"
    path.write_text(json.dumps({name: {}}), encoding="utf-8")
    with pytest.raises(ValueError, match="basename"):
        batch_coverage.load_batch_manifest(path, None, downloads={BASE, CANDIDATE})


def test_bad_digest_and_duplicate_manifest_entries_are_rejected(tmp_path):
    manifest = tmp_path / "batch.json"
    (tmp_path / NAME).write_bytes(b"wrong file")
    manifest.write_text(json.dumps({NAME: {"sha256": "e" * 64}}), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256"):
        batch_coverage.load_batch_manifest(manifest, None, downloads={BASE, CANDIDATE})
    manifest.write_text('{"sample.mp4": {}, "sample.mp4": {}}', encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate"):
        batch_coverage.load_batch_manifest(manifest, None, downloads={BASE, CANDIDATE})


def _document_bytes(source, variant, tmp_path):
    blob = source.read_bytes()
    if variant != "missing_sidx":
        out = tmp_path / "volume.mp4"
        subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-i",
                str(source),
                "-c",
                "copy",
                *(["-an"] if variant == "lost_audio" else []),
                "-movflags",
                "+dash+empty_moov+frag_keyframe",
                str(out),
            ],
            check=True,
            capture_output=True,
            timeout=30,
            env=env_gate.isolated_env(),
        )
        blob = out.read_bytes()
    return blob


@pytest.mark.parametrize("variant", ["valid", "missing_sidx", "lost_audio"])
async def test_downloaded_documents_checked_against_local_original(original, variant, tmp_path, monkeypatch):
    source, manifest, samples = original
    blob = _document_bytes(source, variant, tmp_path)
    download = AsyncMock(return_value=blob)
    monkeypatch.setattr(service_arm, "download_original_document", download)
    reader = NS(_client=object())
    msg = NS(id=11, document=object())
    inv = NS(rows=[NS(kind="message", peer="target", file_id="file", volume="1", mid=11)])
    checks, quality, size = await service_arm._verify_batch_downloaded_volumes(
        reader, [msg], inv, "target", samples, manifest
    )
    download.assert_awaited_once_with(reader._client, msg)
    assert size == len(blob)
    assert checks[0]["decodable"] and checks[0]["seekable"]
    assert checks[0]["ok"] == (variant == "valid"), checks
    assert quality[NAME]["all_ok"] == (variant == "valid"), quality
    assert quality[NAME]["audio_tracks_expected"] == 1
    if variant == "lost_audio":
        assert "expected 1 audio tracks, got 0" in checks[0]["errors"]
    if variant == "missing_sidx":
        assert "missing sidx box" in checks[0]["errors"]


def _arm(name, keys):
    ref = batch_coverage.BatchReference("a" * 64, 100, {}, 6.0, tuple("abcdef"), (6.0,), ([0.0], [0.0]))
    duration = 6.0 / len(keys)
    volumes = [
        VolumeQuality(
            volume=key,
            size_bytes=20,
            sha256="d" * 64,
            has_sidx=True,
            mfhd_seq=1,
            tfdt_start=0,
            duration_s=duration,
            video_codec="h264",
            audio_codecs=["aac"],
            video_frames=int(duration),
            decodable=True,
            seek_points_ok=True,
            av_start_offset_s=[0.0],
            av_end_offset_s=[0.0],
            audio_covered_s=[duration],
            audio_rms_nonzero=[True],
        )
        for key in keys
    ]
    return (
        {
            "arm": name,
            "task_status": "completed",
            "batch_identity_sha256": "a" * 64,
            "duplicate_count": 0,
            "batch_audit_ok": True,
            "delivered_map": {NAME: keys},
            "source_manifest": {NAME: ref.sha256},
            "verify_downloads": True,
            "coverage_verified": True,
            "media_checks": [{**v.to_public_dict(), "file_name": NAME} for v in volumes],
            "per_file_media_quality": {NAME: batch_coverage.summarize_coverage(ref, volumes, list(ref.frames), True)},
        },
        ref,
        volumes,
    )


def test_different_layouts_need_equal_content_and_full_downloads_for_comparison():
    baseline, _, _ = _arm(BASE, ["1.1", "1.2"])
    candidate, ref, volumes = _arm(CANDIDATE, ["1.1", "1.2", "1.3"])
    assert check_batch_service_comparison([baseline, candidate]) is True
    no_downloads = {
        **baseline,
        "manifest_layouts": baseline["delivered_map"],
        "verify_downloads": False,
        "coverage_verified": False,
        "media_checks": [],
        "per_file_media_quality": {},
    }
    assert check_batch_service_comparison([no_downloads, candidate]) is False
    with pytest.raises(AssertionError, match="mismatched volume keys"):
        check_batch_service_arm({**no_downloads, "delivered_map": {NAME: ["1.1"]}})
    with pytest.raises(AssertionError, match="without download"):
        check_batch_service_arm({**no_downloads, "coverage_verified": True})
    with pytest.raises(AssertionError, match="downloaded media"):
        check_batch_service_arm({**candidate, "media_checks": candidate["media_checks"][:-1]})
    for damaged, frames in [
        (volumes, list("abcdee")),  # same count, repeated content
        (volumes[:2], list("abcd")),  # missing tail
        ([replace(volumes[0], audio_covered_s=[1.0]), *volumes[1:]], list(ref.frames)),
        ([replace(volumes[0], audio_rms_nonzero=[False]), *volumes[1:]], list(ref.frames)),
        ([replace(volumes[0], av_end_offset_s=[1.5]), *volumes[1:]], list(ref.frames)),
        ([replace(volumes[0], duration_s=4.0), *volumes[1:]], list(ref.frames)),
    ]:
        report = batch_coverage.summarize_coverage(ref, damaged, frames, True)
        assert report["all_ok"] is False
        with pytest.raises(AssertionError, match="source coverage"):
            check_batch_service_arm({**candidate, "per_file_media_quality": {NAME: report}})


def test_unequal_source_track_lengths_in_both_acceptance_suites(tmp_path):
    path = tmp_path / NAME
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x96:rate=8:duration=2",
            "-f",
            "lavfi",
            "-i",
            "sine=sample_rate=48000:duration=2",
            "-f",
            "lavfi",
            "-i",
            "sine=sample_rate=44100:duration=1.4",
            "-map",
            "0:v",
            "-map",
            "1:a",
            "-map",
            "2:a",
            "-c:v",
            "libx264",
            "-bf",
            "0",
            "-c:a",
            "aac",
            "-movflags",
            "+frag_keyframe+empty_moov+delay_moov+global_sidx+default_base_moof",
            str(path),
        ],
        env=env_gate.isolated_env(),
        capture_output=True,
        timeout=30,
        check=True,
    )
    data = path.read_bytes()
    manifest = tmp_path / "batch.json"
    manifest.write_text(json.dumps({NAME: {"sha256": hashlib.sha256(data).hexdigest()}}), encoding="utf-8")
    ref = batch_coverage.load_batch_manifest(manifest, None, downloads={BASE, CANDIDATE})[NAME]
    assert ref.audio_covered_s == pytest.approx((2.0, 1.4), abs=0.05)
    sequence = media_quality.verify_volume_sequence_quality([("1", data)], path, expect_audio_tracks=2)
    assert sequence.ok, sequence.to_public_dict()
    assert sequence.source_audio_covered_s == sequence.audio_total_covered_s == list(ref.audio_covered_s)
    result = batch_coverage.summarize_coverage(ref, sequence.volumes, list(ref.frames), True)
    assert result["all_ok"] and result["source_audio_covered_s"] == sequence.source_audio_covered_s


@pytest.mark.parametrize("last_coverage", [1.5, 2.5, 3.0])
def test_multivolume_audio_uses_each_source_track_as_its_baseline(last_coverage):
    _, ref, volumes = _arm(BASE, ["1", "2"])
    ref = replace(ref, audio_covered_s=(6.0, 5.5), offsets=([0.0, 0.0], [0.0, -0.5]))
    for i, volume in enumerate(volumes):
        volume.audio_codecs = ["aac", "aac"]
        volume.audio_covered_s = [3.0, 3.0 if i == 0 else last_coverage]
        volume.audio_rms_nonzero = [True, True]
        volume.av_start_offset_s = [0.0, 0.0]
        volume.av_end_offset_s = [0.0, 0.0 if i == 0 else -0.5]
    report = batch_coverage.summarize_coverage(ref, volumes, list(ref.frames), True)
    assert report["duration_ok"] and report["audio_offsets_ok"] and report["audio_rms_all_nonzero"]
    assert report["audio_total_covered_s"] == [6.0, 3.0 + last_coverage]
    assert report["all_ok"] == report["audio_coverage_ok"] == (last_coverage == 2.5)


@pytest.mark.parametrize("measured", [[], [0.0], [float("nan")]])
def test_missing_source_audio_measurement_refuses_fallback_to_container_duration(original, monkeypatch, measured):
    path, _, _ = original
    monkeypatch.setattr(media_quality, "_measure_audio_tracks", lambda *_: ([], measured, []))
    with pytest.raises(ValueError, match="Incomplete source audio"):
        batch_coverage.load_batch_manifest(path.parent / "batch.json", [NAME], downloads={CANDIDATE})


def test_original_audio_coverage_deducts_only_preroll(tmp_path, monkeypatch):
    streams = [
        {"codec_type": "video", "start_time": "1.0"},
        {"codec_type": "audio", "start_time": "0.875", "sample_rate": "8000"},
        {"codec_type": "audio", "start_time": "1.250", "sample_rate": "8000"},
    ]
    pcm = NS(returncode=0, stdout=b"\x01\x00" * 8000)
    monkeypatch.setattr(subprocess, "run", lambda *_args, **_kwargs: pcm)
    assert media_quality.source_audio_coverage(tmp_path / NAME, {"streams": streams}) == (0.875, 1.0)
