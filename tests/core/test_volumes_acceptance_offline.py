"""Offline full-stack regression & controlled matrix suite for #104 (PR D).

Runs entirely offline with real FFmpeg, ImpairedLoopbackRangeServer, FakeMtprotoServer,
and isolated SQLite DB (no real Telegram/PikPak credentials, sessions, or network).
"""

from __future__ import annotations

import asyncio
import json
import shutil
import struct
import time
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from e2e_live.harness import env_gate, round_context, service_arm
from e2e_live.harness.fake_telegram import PEER_ID, SENDER_ID, FakeMtprotoSender, FakeMtprotoServer, FakeTelethonClient
from e2e_live.harness.range_source import loopback_range_server
from e2e_live.harness.reporting import (
    assert_report_sanitized,
    compare_payloads,
    parse_fmp4_continuous_logs,
    parse_fmp4_early_close_logs,
    parse_fmp4_proxy_logs,
    parse_fmp4_sizing_logs,
)
from e2e_live.harness.rpc_faults import FaultRule
from e2e_live.harness.volume_acceptance import (
    build_volumes_summary,
    generate_matrix_samples,
    make_virtual_slow_sizing_hook,
    patch_virtual_early_close_time_pressure,
    run_volume_scenario,
    verify_aac_overlap_counterexample,
)
from e2e_live.harness.volumes_expectations import (
    check_aac_counterexample,
    check_volumes_scenario,
    check_volumes_service_arm,
    check_volumes_service_comparison,
)
from telethon import errors as tg_errors

from app.config import settings
from app.core import fmp4_pipe_uploader as pipe_mod
from app.core import media_metadata
from app.core.fmp4_transfer import TransferBudget
from app.core.iso_bmff.early_close import Run, Video
from app.core.media_metadata import estimate_mpeg_ts_duration_from_head_tail, probe_remote_ts_duration
from app.core.pipeline.engines.pikpak import fmp4 as fmp4_mod
from app.core.pipeline.models import PublishContext, PublishItem
from app.db.database import close_all_thread_connections, init_db

pytestmark = [
    pytest.mark.skipif(not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="requires FFmpeg and ffprobe"),
]


@pytest.fixture(scope="module")
def offline_samples(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("volumes_offline_samples")

    class Samples(dict[str, Path]):
        def __missing__(self, key: str) -> Path:
            self[key] = generate_matrix_samples(root, only=key)[key]
            return self[key]

    return Samples()


@pytest.fixture
def isolated_env_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    db_path = tmp_path / "volumes_offline.db"
    monkeypatch.setattr(settings, "DATA_DIR", str(tmp_path))
    monkeypatch.setattr(settings, "DB_PATH", str(db_path))
    init_db(str(db_path))
    yield db_path
    close_all_thread_connections()


def _fake_client() -> tuple[FakeMtprotoServer, FakeTelethonClient]:
    server = FakeMtprotoServer()
    client = FakeTelethonClient(server, sender_id=SENDER_ID)
    return server, client


# ---------------------------------------------------------------------------
# Unit & targeted regressions for the 4 production fixes (Opt-1 .. Opt-4)
# ---------------------------------------------------------------------------


def test_trun_per_sample_flags_0x601_and_0xe01_validated_by_run_parse() -> None:
    """Opt-2: Run.parse accepts movenc per-sample flags (0x601 / 0xE01 for GOP < 2s) and rejects non-IDR sample 0."""

    def box(kind: bytes, data: bytes) -> bytes:
        return struct.pack(">I4s", len(data) + 8, kind) + data

    video = Video(1, 90000, 90000, "a" * 64)
    mfhd = box(b"mfhd", struct.pack(">II", 0, 1))
    tfhd = box(b"tfhd", struct.pack(">5I", 0x20038, 1, 3000, 100, 0x1010000))
    tfdt = box(b"tfdt", struct.pack(">IQ", 0x1000000, 0))

    # Two 1-frame GOPs inside one fragment (flags=0x601: size + sample_flags, both keyframes)
    table_601 = struct.pack(">4I", 120, 0x02000000, 130, 0x02000000)
    trun_stub = box(b"trun", struct.pack(">3I", 0x601, 2, 0) + table_601)
    moof_len = len(box(b"moof", mfhd + box(b"traf", tfhd + tfdt + trun_stub)))
    trun_601 = box(b"trun", struct.pack(">3I", 0x601, 2, moof_len + 8) + table_601)
    moof_601 = box(b"moof", mfhd + box(b"traf", tfhd + tfdt + trun_601))
    run = Run.parse(moof_601, video, 1, 250, 8)
    assert run.sizes == (120, 130) and run.duration == 6000 and run.delay == 0

    # With closed B-frame CTS reordering (I, P, B -> pts slots 0, 2, 1; flags=0xE01: size + sample_flags + cts)
    table_e01 = struct.pack(">9I", 100, 0x02000000, 3000, 80, 0x01010000, 6000, 90, 0x01010000, 0)
    trun_e_stub = box(b"trun", struct.pack(">3I", 0xE01, 3, 0) + table_e01)
    moof_e_len = len(box(b"moof", mfhd + box(b"traf", tfhd + tfdt + trun_e_stub)))
    trun_e01 = box(b"trun", struct.pack(">3I", 0xE01, 3, moof_e_len + 8) + table_e01)
    moof_e01 = box(b"moof", mfhd + box(b"traf", tfhd + tfdt + trun_e01))
    run_e = Run.parse(moof_e01, video, 1, 270, 8)
    assert run_e.sizes == (100, 80, 90) and run_e.delay == 3000

    # Sample 0 non-IDR flag (0x01010000) must still be rejected with run_layout!
    bad_table = struct.pack(">4I", 120, 0x01010000, 130, 0x02000000)
    trun_bad = box(b"trun", struct.pack(">3I", 0x601, 2, moof_len + 8) + bad_table)
    moof_bad = box(b"moof", mfhd + box(b"traf", tfhd + tfdt + trun_bad))
    with pytest.raises(ValueError, match="run_layout"):
        Run.parse(moof_bad, video, 1, 250, 8)


@pytest.mark.asyncio
async def test_probe_remote_ts_duration_and_fmp4_wiring(offline_samples: dict[str, Path]) -> None:
    """Opt-4: Bounded head+tail PES PTS scan computes exact MPEG-TS duration (<=384 KiB) when PikPak omits it."""
    ts = offline_samples["ts_no_audio_1s"]
    raw = ts.read_bytes()
    assert estimate_mpeg_ts_duration_from_head_tail(raw[:131072], raw[-262144:]) == pytest.approx(12.0, abs=0.05)
    assert estimate_mpeg_ts_duration_from_head_tail(b"not-ts", b"not-ts") == 0.0

    async with loopback_range_server(ts) as (url, stats):
        dur = await probe_remote_ts_duration(url, file_size=len(raw))
        assert dur == pytest.approx(12.0, abs=0.05)
        assert stats["bytes_served"] <= 393216

        # Verify probe_fmp4_media populates exact TS duration instead of size_bytes / 2 MiB/s guess
        item = PublishItem(item_id="ts1", name=ts.name, size_bytes=len(raw), source_type="pikpak")
        ctx = PublishContext(task_id="t", target_chat_id=PEER_ID, account_id=1)
        ext, _, total_dur, _ = await fmp4_mod.probe_fmp4_media(url, item, ctx)
        assert ext == ".ts" and total_dur == pytest.approx(12.0, abs=0.05)

    # Opt-5 unit checks: audio-lead at start=0.0 accepted only with earlier audio; non-origin still strictly rejected!
    from app.volume_ranges import UnsafeCut, verify_range

    verify_range(
        {"v0": [0.021333, 3.021333, 90000, 3000], "a1": [0.0, 3.029333, 48000, 1024]},
        0.0,
        3.021333,
        legacy=False,
    )
    with pytest.raises(UnsafeCut):
        verify_range({"v0": [0.021333, 3.021333, 90000, 3000]}, 0.0, 3.021333, legacy=False)
    with pytest.raises(UnsafeCut):
        verify_range(
            {"v0": [3.021333, 6.021333, 90000, 3000], "a1": [3.0, 6.029333, 48000, 1024]},
            3.0,
            6.021333,
            legacy=False,
        )

    # Verify probe_remote_ts_duration captures exact audio-lead format duration on audio-bearing TS too,
    # and still preserves head+tail duration even when byte budget only fits 384 KiB (Opt-8).
    ts_audio = offline_samples["ts_audio_bf"]
    raw_audio = ts_audio.read_bytes()
    async with loopback_range_server(ts_audio) as (url_a, stats_a):
        dur_a = await probe_remote_ts_duration(url_a, file_size=len(raw_audio))
        assert dur_a == pytest.approx(12.021333, abs=0.002)
        assert stats_a["bytes_served"] <= 1310720
        dur_a_tight = await probe_remote_ts_duration(url_a, file_size=len(raw_audio), max_bytes=393216)
        assert dur_a_tight == pytest.approx(12.0, abs=0.05)

    # An unproven forward seek must not hide a missing tail.
    for duration, observed in ((20, 15), (60, 50), (3600, 3528), (10.666667, 10.0)):
        with pytest.raises(pipe_mod.PartTruncatedError):
            pipe_mod._validate_part_duration(3, observed, 0, duration, is_blind=True)
    with pytest.raises(pipe_mod.PartTruncatedError):
        pipe_mod._validate_part_duration(3, 7.0, 21.333333, 32.0, is_blind=True)
    with pytest.raises(pipe_mod.PartTruncatedError):
        pipe_mod._validate_part_duration(3, 10.0, 21.333333, 32.0, is_blind=False)


def test_m2ts_packets_and_window_wrap(offline_samples: dict[str, Path]) -> None:
    raw = offline_samples["ts_audio_bf"].read_bytes()
    m2ts = b"".join(bytes(4) + raw[i : i + 188] for i in range(0, len(raw), 188))
    assert media_metadata._ts_pmt_declares_audio(m2ts[:131072])
    assert estimate_mpeg_ts_duration_from_head_tail(m2ts[:1048576], m2ts[-262144:]) == pytest.approx(
        12.021333, abs=0.002
    )

    def pes(t: int, stream: int = 0xE0) -> bytes:
        pts = t % (1 << 33)
        stamp = bytes(
            [
                0x21 | ((pts >> 29) & 14),
                (pts >> 22) & 255,
                1 | ((pts >> 14) & 254),
                (pts >> 7) & 255,
                1 | ((pts << 1) & 254),
            ]
        )
        return (bytes([0x47, 0x41, 0, 0x10, 0, 0, 1, stream, 0, 0, 0x80, 0x80, 5]) + stamp).ljust(188, b"\xff")

    for base in (-900000, -3000, 0):
        head = b"".join(pes(base + i * 3000) for i in (0, 3, 1, 2, 4))
        head += pes(base - 1920, 0xC0) + pes(base + 3000, 0xC0)
        tail = b"".join(pes(base + 900000 + i * 3000) for i in (-2, -1, 2, 0, 1, 3))
        assert estimate_mpeg_ts_duration_from_head_tail(head, tail) == pytest.approx((912000 + 1920) / 90000)


@pytest.mark.asyncio
async def test_ts_refinement_deadline_and_control(offline_samples, monkeypatch):
    from app.core.scheduler import UploadCancelledError, UploadPausedError

    data = offline_samples["ts_audio_bf"].read_bytes()
    extension = AsyncMock()

    async def fetch(_reader, start, end):
        if start == 131072:
            return await extension()
        return data[start : end + 1]

    async def stall():
        await asyncio.Event().wait()

    monkeypatch.setattr(media_metadata.BudgetedRangeReader, "fetch_range", fetch)
    extension.side_effect = stall
    url = "https://example.invalid/sample.ts"
    assert await probe_remote_ts_duration(url, file_size=len(data), deadline_s=0.2) == pytest.approx(12.0, abs=0.05)
    extension.assert_awaited_once()
    for error in (UploadCancelledError, UploadPausedError, asyncio.CancelledError):
        extension.side_effect = error("stop")
        with pytest.raises(error):
            await probe_remote_ts_duration(url, file_size=len(data))


@pytest.mark.asyncio
async def test_unknown_ts_duration_does_not_use_bitrate_guess(monkeypatch):
    monkeypatch.setattr(fmp4_mod, "probe_remote_ts_duration", AsyncMock(return_value=0.0))
    item = PublishItem(item_id="ts", name="unknown.ts", size_bytes=27000000, audio_codecs=("aac",))
    with pytest.raises(fmp4_mod.PikPakPublishRetryableError):
        await fmp4_mod.probe_fmp4_media(
            "https://example.invalid/test", item, PublishContext(task_id="t", target_chat_id=PEER_ID)
        )


@pytest.mark.asyncio
async def test_flood_premium_wait_does_not_taint_transfer_budget_cooldown(monkeypatch: pytest.MonkeyPatch) -> None:
    """Opt-3: Non-Premium FloodPremiumWaitError leaves _ordinary_flood_wait_until unset so _cooldown stays False."""
    uploader = pipe_mod.ZeroDiskFmp4StreamUploader(client=None, max_workers=2)
    sleep_mock = AsyncMock()
    monkeypatch.setattr("app.core.fmp4_pipe_uploader.asyncio.sleep", sleep_mock)
    req = object()
    await uploader._handle_worker_flood_wait(
        tg_errors.FloodPremiumWaitError(req, capture=2),
        1,
        10,
        premium_flood_cls=tg_errors.FloodPremiumWaitError,
        premium_attempts=0,
    )
    assert uploader._flood_wait_until > time.time()
    assert uploader._ordinary_flood_wait_until == 0.0

    budget = TransferBudget(900, True, None, None)
    budget.started = budget.first_part = time.monotonic() - 10
    budget.check(time.monotonic(), cooling=uploader._ordinary_flood_wait_until > time.time())
    assert budget.close_reason(time.monotonic(), 1000, 500, 1200) == "size"

    # Real ordinary FloodWaitError MUST set _ordinary_flood_wait_until and taint cooldown!
    await uploader._handle_worker_flood_wait(
        tg_errors.FloodWaitError(req, capture=10),
        1,
        10,
        premium_flood_cls=tg_errors.FloodPremiumWaitError,
        premium_attempts=0,
    )
    assert uploader._ordinary_flood_wait_until > time.time()
    budget.check(time.monotonic(), cooling=uploader._ordinary_flood_wait_until > time.time())
    assert budget.close_reason(time.monotonic(), 1000, 500, 1200) == "tainted"


@pytest.fixture(scope="module")
def large_idr_ts(tmp_path_factory):
    import subprocess

    large_idr_ts = tmp_path_factory.mktemp("idr") / "large_idr.ts"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=s=1280x720:r=10:d=12",
            "-vf",
            r"noise=alls=85:allf=u:enable=eq(n\,0)",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-qp",
            "8",
            "-bf",
            "0",
            "-g",
            "10",
            "-keyint_min",
            "10",
            "-sc_threshold",
            "0",
            str(large_idr_ts),
        ],
        check=True,
    )
    packet_info = json.loads(
        subprocess.check_output(
            [
                "ffprobe",
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-read_intervals",
                "%+#1",
                "-show_entries",
                "packet=size",
                "-of",
                "json",
                str(large_idr_ts),
            ],
            text=True,
        )
    )
    first_pkt_size = int(packet_info["packets"][0]["size"])
    assert first_pkt_size > pipe_mod.PART_SIZE  # strictly > 512 KiB PART_SIZE (and > old 256 KiB cap)
    return large_idr_ts


@pytest.mark.asyncio
async def test_opt7_large_idr_continuous_blind(large_idr_ts, isolated_env_db):
    _, c_cont = _fake_client()
    rec_cont = (
        await run_volume_scenario(
            scenario_id="Opt7a_large_idr_continuous_blind",
            group="continuous",
            focus="continuous",
            client=c_cont,
            target_peer_id=PEER_ID,
            sample_path=large_idr_ts,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_large_idr",
            network_profile="fast",
            fanout=3,
            continuous=True,
            forced_cuts=[0.0, 4.3, 8.5, 12.0],
            forced_blind=True,
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    assert rec_cont["hit_status"] == "hit"
    assert rec_cont["ffmpeg_starts"] == 1
    assert rec_cont["delivered_parts"] == 3 and rec_cont["gaps"] == 0
    assert rec_cont["quality_report"]["ok"] is True


@pytest.mark.asyncio
async def test_opt7_large_idr_early_close(large_idr_ts, isolated_env_db):
    _, c_ec = _fake_client()
    rec_ec = (
        await run_volume_scenario(
            scenario_id="Opt7a_large_idr_early_close",
            group="early_close",
            focus="early_close",
            client=c_ec,
            target_peer_id=PEER_ID,
            sample_path=large_idr_ts,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_large_idr",
            network_profile="size_pressure",
            fanout=2,
            early_close="apply",
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=int(large_idr_ts.stat().st_size * 0.65),
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    assert rec_ec["hit_status"] == "hit"
    assert rec_ec["early_close_committed"] is True
    assert rec_ec["gaps"] == 0 and rec_ec["quality_report"]["ok"] is True


@pytest.mark.asyncio
async def test_opt7_large_idr_and_blind_continuous_fallback_offline(large_idr_ts, isolated_env_db, monkeypatch):
    from app.core import fmp4_continuous
    from app.core.iso_bmff import early_close as iso_early_close

    # 7B: realign untouched joins and require full coverage after standalone fallback.
    monkeypatch.setattr(iso_early_close, "MAX_ACCESS_UNIT", 256 * 1024)
    monkeypatch.setattr(fmp4_continuous, "MAX_ACCESS_UNIT", 256 * 1024)
    _, c_fb = _fake_client()
    rec_fb = (
        await run_volume_scenario(
            scenario_id="Opt7b_blind_ts_continuous_fallback_no_gap",
            group="continuous",
            focus="continuous",
            client=c_fb,
            target_peer_id=PEER_ID,
            sample_path=large_idr_ts,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_large_idr",
            network_profile="fast",
            fanout=3,
            continuous=True,
            forced_cuts=[0.0, 4.3, 8.5, 12.0],
            forced_blind=True,
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    assert rec_fb["quality_report"]["video_packets_exact_match"] is True
    assert rec_fb["quality_report"]["video_frames_exact_match"] is True
    assert rec_fb["delivered_parts"] == 3
    assert rec_fb["gaps"] == 0
    assert rec_fb["applied_parts"] == []
    assert rec_fb["fallback_reason"] == "access_unit_limit"


# ---------------------------------------------------------------------------
# Controlled #104 Matrix: D1..D12 Offline Full-Stack Execution
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_d1_ts_audio_sizing_modes(offline_samples, isolated_env_db):
    """Compare fanout 0/off vs 3/observe vs 3/apply on slow TS-audio (#67)."""
    ts_audio = offline_samples["ts_audio_bf"]

    # D1: Slow audio-bearing TS (#67 flagship comparison!)
    d1_results: dict[str, dict] = {}
    for sid, fanout, sizing in (
        ("D1a_ts_audio_fanout0_off_slow", 0, "off"),
        ("D1b_ts_audio_fanout3_observe_slow", 3, "observe"),
        ("D1c_ts_audio_fanout3_apply_slow", 3, "apply"),
    ):
        _, client = _fake_client()
        rec = await run_volume_scenario(
            scenario_id=sid,
            group="layout_and_sizing",
            focus="sizing",
            client=client,
            target_peer_id=PEER_ID,
            sample_path=ts_audio,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264+aac+bf2",
            network_profile="virtual_slow_4078s",
            fanout=fanout,
            sizing=sizing,
            threshold_bytes=int(ts_audio.stat().st_size * 0.80),
            forced_cuts=[0.0, 6.0, 12.0],
            forced_blind=True,
            on_before_stream=make_virtual_slow_sizing_hook(4078.0),
            verify_quality=True,
            expect_audio_tracks=1,
            check_exact_video_frames=(sizing != "apply"),
            check_exact_video_packets=(sizing != "apply"),
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
        pub = rec.to_public_dict()
        assert_report_sanitized(pub, [str(PEER_ID), str(SENDER_ID)])
        check_volumes_scenario(pub)
        d1_results[sid] = pub
        assert pub["artificial_fault"] and "forced_cuts" in pub["interventions"]
        assert pub["upload_sent_bytes"] == pub["upload_confirmed_bytes"] > 0
        # A second at-risk root may also be split. Match independent application logs.
        assert pub["secondary_splits"] == len(pub["applied_parts"])
        assert pub["delivered_parts"] == 2 + sum(n - 1 for n in pub["applied_parts"])

    # Verify the key #104 container-specific finding on unindexed slow TS:
    # - fanout=0/off splits Root 1 into 2 (bisection) + precut Root 2 into 2 -> 4 delivered parts
    # - fanout=3/observe aborts Root 1 at 390s via legacy_risk and splits into 3 -> 4..6 delivered parts!
    # - fanout=3/apply on unindexed TS has empty cues -> Root 1 continues without abort (no_safe_cut)!
    assert d1_results["D1a_ts_audio_fanout0_off_slow"]["applied_parts"][0] == 2
    assert d1_results["D1a_ts_audio_fanout0_off_slow"]["delivered_parts"] in (3, 4)
    assert d1_results["D1b_ts_audio_fanout3_observe_slow"]["delivered_parts"] >= 4
    assert d1_results["D1b_ts_audio_fanout3_observe_slow"]["applied_parts"][0] == 3
    assert d1_results["D1c_ts_audio_fanout3_apply_slow"]["delivered_parts"] == 2
    assert d1_results["D1c_ts_audio_fanout3_apply_slow"]["fallback_reason"] == "no_safe_cut"


@pytest.mark.asyncio
async def test_d2_indexed_mp4_apply_slow(offline_samples, isolated_env_db):
    mp4_audio = offline_samples["mp4_audio_bf"]
    _, mp4_client = _fake_client()
    d2_apply = (
        await run_volume_scenario(
            scenario_id="D2a_mp4_audio_fanout3_apply_slow",
            group="layout_and_sizing",
            focus="sizing",
            client=mp4_client,
            target_peer_id=PEER_ID,
            sample_path=mp4_audio,
            evidence_tier="offline_simulated",
            container="mp4",
            tracks="h264+aac+bf2",
            network_profile="virtual_slow_4078s",
            fanout=3,
            sizing="apply",
            threshold_bytes=int(mp4_audio.stat().st_size * 0.80),
            forced_cuts=[0.0, 6.0, 12.0],
            on_before_stream=make_virtual_slow_sizing_hook(4078.0),
            verify_quality=True,
            expect_audio_tracks=1,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d2_apply)
    with pytest.raises(AssertionError, match="sizing attribution"):
        check_volumes_scenario({**d2_apply, "hit_status": "control"})
    assert d2_apply["hit_status"] == "hit" and d2_apply["applied_parts"][0] == 3


@pytest.mark.asyncio
async def test_d2_short_jitter_does_not_abort(offline_samples, isolated_env_db):
    mp4_audio = offline_samples["mp4_audio_bf"]
    _, jitter_client = _fake_client()
    d2_jitter = (
        await run_volume_scenario(
            scenario_id="D2b_mp4_audio_apply_jitter_no_abort",
            group="layout_and_sizing",
            focus="sizing",
            client=jitter_client,
            target_peer_id=PEER_ID,
            sample_path=mp4_audio,
            evidence_tier="offline_simulated",
            container="mp4",
            tracks="h264+aac+bf2",
            network_profile="short_jitter_recover",
            fanout=3,
            sizing="apply",
            threshold_bytes=int(mp4_audio.stat().st_size * 0.80),
            forced_cuts=[0.0, 6.0, 12.0],
            on_before_stream=make_virtual_slow_sizing_hook(4078.0, jitter_recover=True),
            verify_quality=False,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d2_jitter)
    with pytest.raises(AssertionError, match="short jitter"):
        check_volumes_scenario({**d2_jitter, "false_aborts": 1})
    assert d2_jitter["delivered_parts"] == 2 and not d2_jitter["applied_parts"]


@pytest.mark.asyncio
async def test_d2_mkv_ac3_link_refresh(offline_samples, isolated_env_db):
    mkv_ac3 = offline_samples["mkv_ac3"]
    _, mkv_client = _fake_client()
    d2_mkv = (
        await run_volume_scenario(
            scenario_id="D2c_mkv_ac3_apply_link_refresh",
            group="layout_and_sizing",
            focus="sizing",
            client=mkv_client,
            target_peer_id=PEER_ID,
            sample_path=mkv_ac3,
            evidence_tier="offline_simulated",
            container="mkv",
            tracks="h264+ac3+bf2",
            network_profile="link_refresh_403",
            fanout=3,
            sizing="apply",
            threshold_bytes=int(mkv_ac3.stat().st_size * 0.80),
            forced_cuts=[0.0, 6.0, 12.0],
            expire_on_request=6,
            verify_quality=True,
            expect_audio_tracks=1,
            audio_transcoded=True,
            check_exact_video_frames=False,
            check_exact_video_packets=False,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d2_mkv)
    with pytest.raises(AssertionError, match="refresh"):
        check_volumes_scenario({**d2_mkv, "expired_403_count": 0})


@pytest.mark.asyncio
async def test_d3_fanout_zero_downgrades_to_observe(offline_samples, isolated_env_db):
    mp4_audio = offline_samples["mp4_audio_bf"]
    _, guard_client = _fake_client()
    d3_guard = (
        await run_volume_scenario(
            scenario_id="D3_fanout0_sizing_apply_downgrades_to_observe",
            group="layout_and_sizing",
            focus="sizing",
            client=guard_client,
            target_peer_id=PEER_ID,
            sample_path=mp4_audio,
            evidence_tier="offline_simulated",
            container="mp4",
            tracks="h264+aac+bf2",
            network_profile="virtual_slow_4078s",
            fanout=0,
            sizing="apply",
            threshold_bytes=int(mp4_audio.stat().st_size * 0.80),
            forced_cuts=[0.0, 6.0, 12.0],
            on_before_stream=make_virtual_slow_sizing_hook(4078.0),
            verify_quality=False,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d3_guard)
    with pytest.raises(AssertionError, match="downgrade"):
        check_volumes_scenario({**d3_guard, "sizing_modes": ["apply"]})
    assert d3_guard["delivered_parts"] in (3, 4) and d3_guard["applied_parts"][0] == 2


@pytest.mark.asyncio
async def test_d4_early_close_modes(offline_samples, isolated_env_db):
    ts_1s = offline_samples["ts_no_audio_1s"]
    cap_1s = int(ts_1s.stat().st_size * 0.55)

    # D4: off vs observe vs apply on 1s-GOP TS (validating Opt-1 + Opt-2 end-to-end!)
    d4_recs: dict[str, dict] = {}
    for sid, mode in (
        ("D4a_ts_1s_early_off", "off"),
        ("D4b_ts_1s_early_observe", "observe"),
        ("D4c_ts_1s_early_apply_size", "apply"),
    ):
        _, client = _fake_client()
        rec = await run_volume_scenario(
            scenario_id=sid,
            group="early_close",
            focus="early_close",
            client=client,
            target_peer_id=PEER_ID,
            sample_path=ts_1s,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="size_pressure",
            fanout=2,
            early_close=mode,
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=cap_1s,
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
        pub = rec.to_public_dict()
        check_volumes_scenario(pub)
        d4_recs[mode] = pub

    # Identical decoded video delivery across off / observe / apply, with early-close apply saving wasted upload & FFmpeg start!
    assert (
        d4_recs["off"]["delivery_sha256"]
        == d4_recs["observe"]["delivery_sha256"]
        == d4_recs["apply"]["delivery_sha256"]
    )
    assert d4_recs["apply"]["ffmpeg_starts"] < d4_recs["off"]["ffmpeg_starts"]
    assert d4_recs["apply"]["upload_sent_bytes"] < d4_recs["off"]["upload_sent_bytes"]


@pytest.mark.asyncio
async def test_d4_early_close_two_second_gop(offline_samples, isolated_env_db):
    ts_2s = offline_samples["ts_no_audio_2s"]
    _, c_2s = _fake_client()
    d4_2s = (
        await run_volume_scenario(
            scenario_id="D4d_ts_2s_early_apply_size",
            group="early_close",
            focus="early_close",
            client=c_2s,
            target_peer_id=PEER_ID,
            sample_path=ts_2s,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_cgop_2s",
            network_profile="size_pressure",
            fanout=2,
            early_close="apply",
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=int(ts_2s.stat().st_size * 0.55),
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d4_2s)
    assert "part_cap" in d4_2s["interventions"] and d4_2s["artificial_fault"]
    with pytest.raises(AssertionError, match="failed to commit"):
        check_volumes_scenario({**d4_2s, "early_close_committed": False})


@pytest.mark.asyncio
async def test_d5_early_close_time_pressure(offline_samples, isolated_env_db):
    ts_1s = offline_samples["ts_no_audio_1s"]
    _, c_time = _fake_client()
    with patch_virtual_early_close_time_pressure():
        d5 = (
            await run_volume_scenario(
                scenario_id="D5_ts_1s_early_apply_time",
                group="early_close",
                focus="early_close",
                client=c_time,
                target_peer_id=PEER_ID,
                sample_path=ts_1s,
                evidence_tier="offline_simulated",
                container="ts",
                tracks="h264_only_cgop_1s",
                network_profile="time_pressure_virtual",
                fanout=2,
                early_close="apply",
                forced_cuts=[0.0, 12.0],
                max_part_bytes_override=ts_1s.stat().st_size * 4,
                verify_quality=True,
                expect_audio_tracks=0,
                sender_cls=FakeMtprotoSender,
                client_cls=FakeTelethonClient,
                hook_client_call=False,
            )
        ).to_public_dict()
    check_volumes_scenario(d5)


@pytest.mark.asyncio
async def test_d6_flood_premium_does_not_taint_early_close(offline_samples, isolated_env_db):
    _, c_fp = _fake_client()
    fp_rule = FaultRule(
        category="raw_part",
        action="fail_before_send",
        match_calls=(1,),
        error_factory=lambda req: tg_errors.FloodPremiumWaitError(req, capture=1),
        label="inject_flood_premium_wait_1s",
    )
    d6 = (
        await run_volume_scenario(
            scenario_id="D6_ts_1s_early_apply_flood_premium",
            group="early_close",
            focus="early_close",
            client=c_fp,
            target_peer_id=PEER_ID,
            sample_path=offline_samples["ts_premium"],
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="flood_premium_wait",
            fanout=2,
            early_close="apply",
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=int(offline_samples["ts_premium"].stat().st_size * 0.65),
            rpc_rules=[fp_rule],
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()
    check_volumes_scenario(d6)
    assert d6["premium_wait_before_commit"] and d6["early_close_confirmed_bytes"] > 0
    for key, value in (
        ("interception_points", []),
        ("premium_wait_before_commit", False),
        ("early_close_no_oob_bytes", False),
        ("quality_report", None),
        ("planned_parts", 0),
    ):
        with pytest.raises(AssertionError):
            check_volumes_scenario({**d6, key: value})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sid", "key", "cont", "tracks_lbl", "audio_n", "use_time"),
    [
        ("D7a_ts_audio_bf_early_fallback", "ts_audio_bf", "ts", "h264+aac+bf2", 1, False),
        ("D7b_ts_hevc_early_fallback", "ts_hevc", "ts", "hevc_only", 0, False),
        ("D7c_ts_vfr_early_fallback", "ts_vfr", "ts", "h264_vfr", 0, True),
        ("D7d_mp4_open_gop_early_fallback", "mp4_open_gop", "mp4", "h264_open_gop", 0, True),
    ],
)
async def test_d7_unsupported_layout_falls_back(
    offline_samples, isolated_env_db, sid, key, cont, tracks_lbl, audio_n, use_time
):
    sample = offline_samples[key]
    _, c_fb = _fake_client()
    if use_time:
        with patch_virtual_early_close_time_pressure():
            rec = (
                await run_volume_scenario(
                    scenario_id=sid,
                    group="early_close",
                    focus="early_close",
                    client=c_fb,
                    target_peer_id=PEER_ID,
                    sample_path=sample,
                    evidence_tier="offline_simulated",
                    container=cont,
                    tracks=tracks_lbl,
                    network_profile="time_pressure_virtual",
                    fanout=2,
                    early_close="apply",
                    forced_cuts=[0.0, 6.0, 12.0],
                    max_part_bytes_override=sample.stat().st_size * 4,
                    verify_quality=False,
                    expect_audio_tracks=audio_n,
                    sender_cls=FakeMtprotoSender,
                    client_cls=FakeTelethonClient,
                    hook_client_call=False,
                )
            ).to_public_dict()
    else:
        rec = (
            await run_volume_scenario(
                scenario_id=sid,
                group="early_close",
                focus="early_close",
                client=c_fb,
                target_peer_id=PEER_ID,
                sample_path=sample,
                evidence_tier="offline_simulated",
                container=cont,
                tracks=tracks_lbl,
                network_profile="size_pressure",
                fanout=2,
                early_close="apply",
                forced_cuts=[0.0, 12.0],
                max_part_bytes_override=int(sample.stat().st_size * 0.60),
                verify_quality=False,
                expect_audio_tracks=audio_n,
                sender_cls=FakeMtprotoSender,
                client_cls=FakeTelethonClient,
                hook_client_call=False,
            )
        ).to_public_dict()
    check_volumes_scenario(rec)


@pytest.mark.asyncio
async def test_d8_continuous_read_comparison(offline_samples: dict[str, Path], isolated_env_db: Path) -> None:
    """Compare the same delivery with continuous read disabled, aligned, and blind."""
    ts_1s = offline_samples["ts_no_audio_1s"]

    # D8: continuous=false vs true (aligned + blind)
    d8: dict[str, dict] = {}
    for sid, cont, blind, cuts in (
        ("D8a_ts_continuous_false", False, False, [0.0, 4.0, 8.0, 12.0]),
        ("D8b_ts_continuous_true_aligned", True, False, [0.0, 4.0, 8.0, 12.0]),
        ("D8c_ts_continuous_true_blind", True, True, [0.0, 4.3, 8.5, 12.0]),
    ):
        _, client = _fake_client()
        rec = (
            await run_volume_scenario(
                scenario_id=sid,
                group="continuous",
                focus="continuous",
                client=client,
                target_peer_id=PEER_ID,
                sample_path=ts_1s,
                evidence_tier="offline_simulated",
                container="ts",
                tracks="h264_only_cgop_1s",
                network_profile="fast",
                fanout=2,
                continuous=cont,
                forced_cuts=cuts,
                forced_blind=blind,
                verify_quality=True,
                expect_audio_tracks=0,
                sender_cls=FakeMtprotoSender,
                client_cls=FakeTelethonClient,
                hook_client_call=False,
            )
        ).to_public_dict()
        check_volumes_scenario(rec)
        d8[sid] = rec

    assert d8["D8a_ts_continuous_false"]["delivery_sha256"] == d8["D8b_ts_continuous_true_aligned"]["delivery_sha256"]
    assert (
        d8["D8b_ts_continuous_true_aligned"]["delivery_sha256"] == d8["D8c_ts_continuous_true_blind"]["delivery_sha256"]
    )
    assert (
        d8["D8b_ts_continuous_true_aligned"]["source_bytes_read"] <= d8["D8a_ts_continuous_false"]["source_bytes_read"]
    )
    assert (
        d8["D8b_ts_continuous_true_aligned"]["proxy_served_bytes"] < d8["D8a_ts_continuous_false"]["proxy_served_bytes"]
    )
    assert d8["D8b_ts_continuous_true_aligned"]["source_repeat_bytes"] == 0
    delta = compare_payloads(
        {
            "mode": "offline",
            "delivery_sha256": d8["D8a_ts_continuous_false"]["delivery_sha256"],
            "complete": True,
            "metrics": {
                "source_bytes": d8["D8a_ts_continuous_false"]["source_bytes_read"],
                "upload_bytes": d8["D8a_ts_continuous_false"]["upload_sent_bytes"],
                "verification_bytes": 0,
            },
        },
        {
            "mode": "offline",
            "delivery_sha256": d8["D8b_ts_continuous_true_aligned"]["delivery_sha256"],
            "complete": True,
            "metrics": {
                "source_bytes": d8["D8b_ts_continuous_true_aligned"]["source_bytes_read"],
                "upload_bytes": d8["D8b_ts_continuous_true_aligned"]["upload_sent_bytes"],
                "verification_bytes": 0,
            },
        },
    )
    assert delta["source_bytes"]["saved"] >= 0

    summary = build_volumes_summary(list(d8.values()))
    assert summary["failed"] == 0 and summary["optimization_hits"] >= 1
    assert_report_sanitized(summary, [str(PEER_ID), str(SENDER_ID)])


@pytest.mark.asyncio
@pytest.mark.parametrize("blind", [False, True])
async def test_d9_pause_disable_and_resume(offline_samples, isolated_env_db, blind):
    d9_pause = await _pause_resume(offline_samples["ts_no_audio_1s"], blind)
    check_volumes_scenario(d9_pause)
    assert d9_pause["pause_preserved_prior_volume"] is True
    assert d9_pause["quality_report"]["video_frames_exact_match"] is True
    assert d9_pause["quality_report"]["video_packets_exact_match"] is True
    summary = build_volumes_summary([d9_pause])
    assert summary["failed"] == 0
    assert_report_sanitized(summary, [str(PEER_ID), str(SENDER_ID)])


@pytest.mark.asyncio
async def test_d9_sparse_repair(offline_samples, isolated_env_db):
    _, c_sparse = _fake_client()
    d9_sparse = await _sparse(offline_samples["ts_no_audio_1s"], c_sparse)
    check_volumes_scenario(d9_sparse)
    with pytest.raises(AssertionError, match="sparse"):
        check_volumes_scenario({**d9_sparse, "sparse_skipped_delivered_middle": False})
    summary = build_volumes_summary([d9_sparse])
    assert summary["failed"] == 0
    assert_report_sanitized(summary, [str(PEER_ID), str(SENDER_ID)])


async def _pause_resume(ts_1s, blind):
    _, c_pause = _fake_client()
    return (
        await run_volume_scenario(
            scenario_id="D9a_ts_continuous_pause_disable",
            group="continuous",
            focus="continuous",
            client=c_pause,
            target_peer_id=PEER_ID,
            sample_path=ts_1s,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="pause_resume",
            fanout=2,
            continuous=True,
            forced_cuts=[0.0, 4.3, 8.5, 12.0] if blind else [0.0, 4.0, 8.0, 12.0],
            forced_blind=blind,
            pause_after_first_volume=True,
            disable_continuous_on_resume=True,
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()


async def _sparse(ts_1s, c_sparse):
    return (
        await run_volume_scenario(
            scenario_id="D9b_ts_continuous_sparse_repair",
            group="continuous",
            focus="continuous",
            client=c_sparse,
            target_peer_id=PEER_ID,
            sample_path=ts_1s,
            evidence_tier="offline_simulated",
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="sparse_repair",
            fanout=2,
            continuous=True,
            forced_cuts=[0.0, 4.0, 8.0, 12.0],
            sparse_fail_starts={0.0, 8.0},
            verify_quality=True,
            expect_audio_tracks=0,
            sender_cls=FakeMtprotoSender,
            client_cls=FakeTelethonClient,
            hook_client_call=False,
        )
    ).to_public_dict()


@pytest.mark.asyncio
async def test_d10_d11_d12_playback_and_fallbacks(offline_samples, isolated_env_db):
    # D10 & D11: Fallback on MP4, MKV, audio TS, multitrack TS, HEVC TS + full playback/audio quality matrix!
    all_records = []
    for sid, key, cont, tracks_lbl, audio_n, transcoded, exact_frames, exact_pkts in (
        ("D10a_mp4_audio_continuous_fallback", "mp4_audio_bf", "mp4", "h264+aac+bf2", 1, False, False, False),
        ("D10b_mkv_ac3_continuous_fallback", "mkv_ac3", "mkv", "h264+ac3_to_aac+bf2", 1, True, False, False),
        ("D10c_ts_audio_continuous_fallback", "ts_audio_bf", "ts", "h264+aac+bf2", 1, False, False, False),
        ("D11_ts_multitrack_copy_and_transcode", "ts_multitrack", "ts", "h264+aac+mp2_to_aac", 2, True, True, True),
        ("D10d_ts_hevc_continuous_fallback", "ts_hevc", "ts", "hevc_only", 0, False, True, False),
    ):
        sample_p = offline_samples[key]
        _, c_fb = _fake_client()
        rec = (
            await run_volume_scenario(
                scenario_id=sid,
                group="playback_quality",
                focus="continuous",
                client=c_fb,
                target_peer_id=PEER_ID,
                sample_path=sample_p,
                evidence_tier="offline_simulated",
                container=cont,
                tracks=tracks_lbl,
                network_profile="fast",
                fanout=2,
                continuous=True,
                threshold_bytes=int(sample_p.stat().st_size * 0.80),
                forced_cuts=[0.0, 6.0, 12.0],
                verify_quality=True,
                expect_audio_tracks=audio_n,
                audio_transcoded=transcoded,
                check_exact_video_frames=exact_frames,
                check_exact_video_packets=exact_pkts,
                sender_cls=FakeMtprotoSender,
                client_cls=FakeTelethonClient,
                hook_client_call=False,
            )
        ).to_public_dict()
        check_volumes_scenario(rec)
        all_records.append(rec)

    # D12: AAC overlap-add counterexample confirmation
    aac_check = verify_aac_overlap_counterexample()
    check_aac_counterexample(aac_check)
    with pytest.raises(AssertionError, match="bf_3"):
        check_aac_counterexample({**aac_check, "bf_3": {}})

    summary = build_volumes_summary(all_records, aac_check=aac_check)
    assert summary["failed"] == 0 and summary["safe_fallbacks"] >= 4
    assert_report_sanitized(summary, [str(PEER_ID), str(SENDER_ID)])


def test_mixed_volume_summary_counts_hits_and_fallbacks_independently():
    # D8-D11 run on separate workers. Exercise their combined counters in one report too.
    records = [
        {"outcome": "pass", "hit_status": status, "container": container}
        for status, container in [("control", "ts"), ("hit", "ts"), ("fallback", "mp4"), ("fallback", "mkv")]
    ]
    summary = build_volumes_summary(records)
    assert summary["passed"] == 4 and summary["failed"] == 0
    assert summary["optimization_hits"] == 1 and summary["safe_fallbacks"] == 2
    assert summary["by_container"] == {"ts": 2, "mp4": 1, "mkv": 1}


# ---------------------------------------------------------------------------
# Reporting parsers, approval gate, and Track 1 contract tests
# ---------------------------------------------------------------------------


def test_reporting_parsers_and_sanitization() -> None:
    sample_log = "\n".join(
        [
            "2026-12-24 INFO https://secret.invalid fMP4 volume=1 sizing=apply suggestion=source estimated_B=900000 estimated_s=4078.0 lower=3 suggested_parts=3",
            "2026-12-24 INFO fMP4 volume=1 applied_parts=3 predictive=False revision=2",
            "2026-12-24 INFO fMP4 part=1 volume=1 sizing=apply reason=source risk=time media_s=120.50 backlog_peak_B=524288 in_flight_peak_B=524288 source_repeat_B=0 expired_links=0 retry_B=0 sampled_peak_rss_B=150000000",
            "2026-12-24 INFO fMP4 sizing=apply planned_parts=4 delivered_parts=4 gaps=0 pending=0 undelivered_s=0.000",
            "2026-12-24 INFO fMP4 early_close=apply reason=size candidate_s=4.000000 keep_B=1200000 confirmed_B=1048576",
            "2026-12-24 INFO fMP4 early_close=apply result=committed inspected_B=65536 extra_probes=0 fragments=2 sampled_peak_rss_B=148000000",
            "2026-12-24 INFO fMP4 continuous fallback part=2.1 reason=explicit_durations",
            "2026-12-24 INFO fMP4 proxy source_B=2500000 ranges=10 served_B=2500000 unused_B=0 peak_pages=4 peak_fetches=2 source_repeat_B=0",
        ]
    )
    sizing = parse_fmp4_sizing_logs(sample_log)
    early = parse_fmp4_early_close_logs(sample_log)
    cont = parse_fmp4_continuous_logs(sample_log)
    proxy = parse_fmp4_proxy_logs(sample_log)
    assert len(sizing["advice"]) == 1 and sizing["advice"][0]["suggested_parts"] == 3
    assert len(sizing["applied"]) == 1 and sizing["applied"][0]["applied_parts"] == 3
    assert len(sizing["parts"]) == 1 and sizing["parts"][0]["sampled_peak_rss_B"] == 150000000
    assert len(sizing["summaries"]) == 1 and sizing["summaries"][0]["delivered_parts"] == 4
    assert len(early["candidates"]) == 1 and early["candidates"][0]["keep_B"] == 1200000
    assert len(early["results"]) == 1 and early["results"][0]["result"] == "committed"
    assert cont == [{"part": "2.1", "reason": "explicit_durations"}]
    assert proxy[0]["source_B"] == 2500000 and proxy[0]["ranges"] == 10
    assert_report_sanitized({"s": sizing, "e": early, "c": cont, "p": proxy}, ["secret.invalid"])


def test_volumes_live_approval_gate_and_service_comparison_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.delenv("E2E_VOLUMES_APPROVED", raising=False)
    monkeypatch.setenv("E2E_RECOVERY_APPROVED", "1")
    monkeypatch.setenv("E2E_STAGING_APPROVED", "1")
    with pytest.raises(pytest.skip.Exception, match="E2E_VOLUMES_APPROVED"):
        round_context.require_approval("volumes")

    good_arm = {
        "arm": "baseline_fanout0_off",
        "task_status": "completed",
        "duplicate_count": 0,
        "sample_size_bytes": 25_000_000,
        "target_audit": {"ok": True, "delivered_volumes": ["1", "2"]},
        "verify_downloads": True,
        "sample_identity_sha256": "a" * 64,
        "media_checks": [{"volume": "1", "ok": True}, {"volume": "2", "ok": True}],
    }
    check_volumes_service_comparison([good_arm, {**good_arm, "arm": "candidate_fanout3_continuous"}])
    for checks in (
        [],
        good_arm["media_checks"][:1],
        good_arm["media_checks"][:1] * 2,
        [{"volume": "1", "ok": True}, {"volume": "2", "ok": False}],
    ):
        with pytest.raises(AssertionError):
            check_volumes_service_arm({**good_arm, "media_checks": checks})
    with pytest.raises(AssertionError, match="same remote sample"):
        check_volumes_service_comparison([good_arm, {**good_arm, "arm": "other", "sample_identity_sha256": "b" * 64}])
    with pytest.raises(AssertionError, match="same remote sample"):
        check_volumes_service_comparison([good_arm, {**good_arm, "arm": "other", "sample_size_bytes": 24_000_000}])
    assert (
        service_arm._extract_volumes_arm_telemetry(
            "fMP4 early_close=apply result=committed inspected_B=10 extra_probes=0 fragments=2 sampled_peak_rss_B=99"
        )["natural_early_close_hit"]
        is True
    )
