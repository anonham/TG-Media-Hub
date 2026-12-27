"""Negative controls for #104. No live clients, accounts, or remote samples."""

from __future__ import annotations

import asyncio
import shutil
import struct
import subprocess
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from e2e_live.harness import media_quality, range_source
from e2e_live.harness.env_gate import isolated_env
from e2e_live.harness.rpc_faults import RpcEvent
from e2e_live.harness.service_arm import _sample_identity
from e2e_live.harness.volume_acceptance import _collect_plan_stats_from_plan, _parts_match_boundary
from e2e_live.harness.volumes_expectations import select_volume_arms

from app.core.fmp4_pipe_uploader import PART_SIZE


def test_throttling_rechecks_clock_and_counts_only_completed_writes(monkeypatch):
    clock = [0.0]
    delays = []

    async def sleep(delay):
        clock[0] += delay
        delays.append(delay)

    response = AsyncMock()
    response.write.side_effect = [None, ConnectionResetError()]
    monkeypatch.setattr(range_source, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setattr(range_source, "asyncio", SimpleNamespace(sleep=sleep))
    monkeypatch.setattr(range_source.web, "StreamResponse", lambda **kw: response)
    stats = {"bytes_served": 0, "repeated_bytes": 0}
    with pytest.raises(ConnectionResetError):
        asyncio.run(
            range_source._write_throttled_response(
                None, bytes(65536), 0, 65536, 200, {}, 0, None, [(0, 1, 1024)], 65536, [(0, 128)], stats
            )
        )
    assert delays == [1]
    assert stats == {"bytes_served": 1024, "repeated_bytes": 128}


def test_boundary_needs_all_acks_and_rejects_even_one_extra_byte():
    first = RpcEvent(
        1, 0.0, "raw_part", "SaveBigFilePartRequest", 1, 1, 0, -1, PART_SIZE, server_outcome="succeeded_on_server"
    )
    tail = replace(first, part_index=1, total_parts=2, payload_bytes=10)
    keep = PART_SIZE + 10
    assert _parts_match_boundary([tail, first], keep)
    for bad in (
        replace(tail, payload_bytes=11),
        replace(tail, part_index=2),
        replace(tail, total_parts=3),
        replace(tail, total_parts=-1),
        replace(tail, server_outcome="unknown"),
    ):
        assert not _parts_match_boundary([first, bad], keep)
    assert not _parts_match_boundary([first, tail, replace(tail, payload_bytes=11)], keep)
    assert not _parts_match_boundary([], keep)


def test_split_events_count_parents_and_missing_duration():
    def entry(key, parent="", sent=True):
        return {"key": key, "parent": parent, "message": sent, "spec": {"duration_sec": 2.0}}

    plan = {"volumes": [entry("1")]}
    assert _collect_plan_stats_from_plan(plan) == (1, 0, 0, 0, 0)
    plan["volumes"].extend([entry("1.1", "1"), entry("1.2", "1")])
    assert _collect_plan_stats_from_plan(plan) == (2, 0, 0, 1, 0)
    plan["volumes"].extend([entry("1.2.1", "1.2"), entry("1.2.2", "1.2", False)])
    assert _collect_plan_stats_from_plan(plan) == (3, 0, 2.0, 2, 1)


def test_arm_selection_and_remote_identity():
    arms = (("a", {}), ("b", {}))
    assert select_volume_arms(arms, None) == arms
    assert select_volume_arms(arms, "b") == arms[1:]
    for invalid in ("", "a,", "a,a", "a,no-such-arm"):
        with pytest.raises(ValueError, match="E2E_VOLUMES_ARMS"):
            select_volume_arms(arms, invalid)
    chosen = {"file_id": "one", "size_bytes": 42, "name": "sample.ts", "parent_id": "dir"}
    assert _sample_identity(chosen) != _sample_identity({**chosen, "file_id": "two"})
    assert _sample_identity(chosen) != _sample_identity({**chosen, "hash": "other"})


def test_header_parser_uses_box_hierarchy_and_bounds():
    def box(kind, data):
        return struct.pack(">I4s", len(data) + 8, kind) + data

    def fragment(tfdt):
        return box(b"moof", box(b"mfhd", struct.pack(">II", 0, 1)) + box(b"traf", box(b"tfdt", tfdt)))

    sidx = box(b"sidx", bytes(24))
    good = fragment(bytes(8))
    assert media_quality._inspect_box_headers(sidx + good) == (True, 1, 0)
    assert media_quality._inspect_box_headers(box(b"mdat", sidx + good)) == (False, None, None)
    assert media_quality._inspect_box_headers(good + sidx) == (False, 1, 0)
    assert media_quality._inspect_box_headers(sidx + fragment(struct.pack(">IQ", 1 << 24, 1 << 33))) == (
        True,
        1,
        1 << 33,
    )
    assert media_quality._inspect_box_headers(sidx + fragment(struct.pack(">II", 1 << 24, 0))) == (True, 1, None)


def test_only_unchanged_offline_sources_are_reused(tmp_path, monkeypatch):
    source = tmp_path / "source.ts"
    source.write_bytes(b"abc")
    read = Mock(return_value=media_quality._SourceReference({}, (), ("frame",), ("packet",)))
    volume = media_quality.VolumeQuality("1", 1, "digest", True, 1, 0, 1.0, "h264", [], 1, True, True)
    probe = Mock(return_value=(volume, ["frame"], ["packet"]))
    monkeypatch.setattr(media_quality, "_read_source", read)
    monkeypatch.setattr(media_quality, "_probe_single_volume", probe)

    def verify(data, **options):
        return media_quality.verify_volume_sequence_quality([("1", data)], source, reuse_offline_source=True, **options)

    assert verify(b"ok").ok
    probe.return_value = (volume, ["bad"], ["bad"])
    changed = verify(b"corrupt")
    assert not changed.ok and not changed.video_frames_exact_match and not changed.video_packets_exact_match
    assert read.call_count == 1 and probe.call_count == 2

    source.write_bytes(b"def")
    verify(b"other")
    assert read.call_count == 2
    verify(b"other", check_exact_video_packets=False)
    assert read.call_count == 3
    media_quality.verify_volume_sequence_quality([("1", b"other")], source)
    assert read.call_count == 4


@pytest.mark.skipif(not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="requires FFmpeg and ffprobe")
def test_audio_delayed_one_second_rejected_despite_equal_sample_count(tmp_path):
    def make(delay):
        path = tmp_path / f"offset{delay}.mp4"
        subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=s=320x180:r=25:d=4",
                "-itsoffset",
                str(delay),
                "-f",
                "lavfi",
                "-i",
                "sine=d=4:r=48000",
                "-map",
                "0:v",
                "-map",
                "1:a",
                "-c:v",
                "libx264",
                "-g",
                "25",
                "-bf",
                "0",
                "-c:a",
                "aac",
                "-movflags",
                "+frag_keyframe+empty_moov+delay_moov+global_sidx+default_base_moof",
                str(path),
            ],
            check=True,
            timeout=60,
            env=isolated_env(),
        )
        return path

    ref = make(0)
    delayed = make(1)
    report = media_quality.verify_volume_sequence_quality([("1", delayed.read_bytes())], ref, expect_audio_tracks=1)
    assert report.volumes[0].av_start_offset_s[0] > 0.9
    assert report.volumes[0].av_end_offset_s[0] > 0.9
    assert abs(report.audio_total_covered_s[0] - 4.0) < 0.1
    assert not report.ok and not report.audio_coverage_ok
    assert any("A/V offsets" in err for err in report.errors)
