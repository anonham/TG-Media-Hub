"""Volumes (#104) live acceptance suite: dynamic sizing, early close, continuous read & playback quality.

STRICTLY GATED:
- Skipped by default in ordinary pytest and CI (`tests/e2e_live/conftest.py`).
- Requires explicit process-level `E2E_LIVE=1` and `E2E_VOLUMES_APPROVED=1` authorization
  plus explicit test configuration (`--e2e-config` loads `tests/e2e_live/.env`).
- Never runs without explicit user authorization for the round.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest
from telethon import errors as tg_errors

from e2e_live.harness import env_gate
from e2e_live.harness.reporting import write_sanitized_report
from e2e_live.harness.round_budget import reserve_wire
from e2e_live.harness.round_context import RoundConfig, fault_group, forbidden_secrets, guard, require_approval
from e2e_live.harness.rpc_faults import FaultRule
from e2e_live.harness.service_arm import run_volumes_production_arm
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
    check_volumes_service_comparison,
    select_volume_arms,
)

pytestmark = [pytest.mark.e2e_live, pytest.mark.asyncio]


@pytest.fixture(scope="module")
def volumes_config() -> RoundConfig:
    return require_approval("volumes")


@pytest.fixture(scope="module")
def volumes_samples(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    return generate_matrix_samples(tmp_path_factory.mktemp("volumes_live_samples"), live=True)


async def _run_case(
    sender: Any,
    reader: Any,
    cfg: RoundConfig,
    trials: Any,
    records: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    reserve_wire("checkpoint")
    wm = await reader.max_message_id(cfg["peer_id"])
    rec = await run_volume_scenario(
        client=sender,
        target_peer_id=cfg["peer_id"],
        evidence_tier="real_fault_injected",
        reader_client=reader._client,
        target_wm=wm,
        trial=trials.begin(wm),
        **kwargs,
    )
    pub = rec.to_public_dict()
    records.append(pub)
    reserve_wire("checkpoint")
    try:
        check_volumes_scenario(pub)
    except AssertionError:
        pub["outcome"] = "fail"
        raise
    return pub


async def test_volumes_fault_layout_and_sizing(volumes_config, volumes_samples, monkeypatch) -> None:
    """Group D-G1: #80/#81 layout fanout (0 vs 3) and sizing (off/observe/apply) on slow TS-audio, MP4, MKV."""
    cfg = volumes_config
    ts_audio = volumes_samples["ts_audio_bf"]
    mp4_audio = volumes_samples["mp4_audio_bf"]
    mkv_ac3 = volumes_samples["mkv_ac3"]
    async with fault_group(cfg, monkeypatch, "volumes_sizing", "layout_and_sizing") as (
        _scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        _senders,
    ):
        # D1: #67 flagship scenario — slow H.264+AAC+B-frames TS comparing fanout=0/off vs fanout=3/observe vs apply.
        for sid, fanout, sizing in (
            ("D1a_ts_audio_fanout0_off_slow", 0, "off"),
            ("D1b_ts_audio_fanout3_observe_slow", 3, "observe"),
            ("D1c_ts_audio_fanout3_apply_slow", 3, "apply"),
        ):
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id=sid,
                group="layout_and_sizing",
                focus="sizing",
                sample_path=ts_audio,
                container="ts",
                tracks="h264+aac+bf2",
                network_profile="virtual_slow_4078s",
                fanout=fanout,
                sizing=sizing,
                threshold_bytes=int(ts_audio.stat().st_size * 0.80),
                forced_cuts=[0.0, 6.0, 12.0],
                forced_blind=True,
                on_before_stream=make_virtual_slow_sizing_hook(4078.0),
                verify_quality=False,
            )

        # D2: Indexed MP4 (H.264+AAC+B-frames) slow sizing (off vs apply) + short jitter non-abort + link refresh.
        for sid, sizing, net, hook, expire_req in (
            (
                "D2a_mp4_audio_fanout3_off_slow",
                "off",
                "virtual_slow_4078s",
                make_virtual_slow_sizing_hook(4078.0),
                None,
            ),
            (
                "D2b_mp4_audio_fanout3_apply_slow",
                "apply",
                "virtual_slow_4078s",
                make_virtual_slow_sizing_hook(4078.0),
                None,
            ),
            (
                "D2c_mp4_audio_apply_jitter_no_abort",
                "apply",
                "short_jitter_recover",
                make_virtual_slow_sizing_hook(4078.0, jitter_recover=True),
                None,
            ),
            ("D2d_mkv_ac3_apply_link_refresh", "apply", "link_refresh_403", None, 6),
        ):
            sample = mkv_ac3 if "mkv" in sid else mp4_audio
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id=sid,
                group="layout_and_sizing",
                focus="sizing",
                sample_path=sample,
                container="mkv" if "mkv" in sid else "mp4",
                tracks="h264+ac3+bf2" if "mkv" in sid else "h264+aac+bf2",
                network_profile=net,
                fanout=3,
                sizing=sizing,
                threshold_bytes=int(sample.stat().st_size * 0.80),
                forced_cuts=[0.0, 6.0, 12.0],
                expire_on_request=expire_req,
                on_before_stream=hook,
                verify_quality=False,
            )


async def test_volumes_fault_early_close(volumes_config, volumes_samples, monkeypatch) -> None:
    """Group D-G2: #82 early close (off/observe/apply) on audio-free TS (size, time, FloodPremiumWait) + fallbacks."""
    cfg = volumes_config
    ts_1s = volumes_samples["ts_no_audio_1s"]
    ts_audio = volumes_samples["ts_audio_bf"]
    cap_bytes = int(ts_1s.stat().st_size * 0.60)
    async with fault_group(cfg, monkeypatch, "volumes_early_close", "early_close") as (
        _scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        _senders,
    ):
        # D4: Single-track closed-GOP IDR H.264 TS under size pressure: off vs observe vs apply.
        for sid, mode, verify_q in (
            ("D4a_ts_no_audio_early_off", "off", False),
            ("D4b_ts_no_audio_early_observe", "observe", False),
            ("D4c_ts_no_audio_early_apply_size", "apply", True),
        ):
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id=sid,
                group="early_close",
                focus="early_close",
                sample_path=ts_1s,
                container="ts",
                tracks="h264_only_cgop_1s",
                network_profile="size_pressure",
                fanout=2,
                early_close=mode,
                forced_cuts=[0.0, 12.0],
                max_part_bytes_override=cap_bytes,
                verify_quality=verify_q,
                expect_audio_tracks=0,
            )

        # D5: Time-pressure early close ('slow' warning without hitting byte cap).
        with patch_virtual_early_close_time_pressure():
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id="D5_ts_no_audio_early_apply_time",
                group="early_close",
                focus="early_close",
                sample_path=ts_1s,
                container="ts",
                tracks="h264_only_cgop_1s",
                network_profile="time_pressure_virtual",
                fanout=2,
                early_close="apply",
                forced_cuts=[0.0, 12.0],
                max_part_bytes_override=ts_1s.stat().st_size * 3,
                verify_quality=False,
            )

        # D6: Non-Premium FloodPremiumWaitError during upload must NOT taint early_close!
        premium_rule = FaultRule(
            category="raw_part",
            action="fail_before_send",
            match_calls=(1,),
            error_factory=lambda req: tg_errors.FloodPremiumWaitError(req, capture=1),
            label="inject_flood_premium_wait_1s",
        )
        await _run_case(
            sender,
            reader,
            cfg,
            trials,
            records,
            scenario_id="D6_ts_no_audio_early_apply_flood_premium",
            group="early_close",
            focus="early_close",
            sample_path=volumes_samples["ts_premium"],
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="flood_premium_wait",
            fanout=2,
            early_close="apply",
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=int(volumes_samples["ts_premium"].stat().st_size * 0.65),
            rpc_rules=[premium_rule],
            verify_quality=False,
        )

        # D7: Audio-bearing H.264+AAC+B-frames TS must safely fall back (zero early-close commit).
        await _run_case(
            sender,
            reader,
            cfg,
            trials,
            records,
            scenario_id="D7_ts_audio_bf_early_fallback",
            group="early_close",
            focus="early_close",
            sample_path=ts_audio,
            container="ts",
            tracks="h264+aac+bf2",
            network_profile="size_pressure",
            fanout=2,
            early_close="apply",
            forced_cuts=[0.0, 12.0],
            max_part_bytes_override=int(ts_audio.stat().st_size * 0.60),
            verify_quality=False,
        )


async def test_volumes_fault_continuous_and_playback(volumes_config, volumes_samples, monkeypatch) -> None:
    """Group D-G3 & D-G4: #83 continuous read (false/true, blind, sparse, fallback) + real TG playback quality."""
    cfg = volumes_config
    ts_1s = volumes_samples["ts_no_audio_1s"]
    ts_audio = volumes_samples["ts_audio_bf"]
    mp4_audio = volumes_samples["mp4_audio_bf"]
    mkv_ac3 = volumes_samples["mkv_ac3"]
    async with fault_group(cfg, monkeypatch, "volumes_continuous_playback", "continuous_and_playback") as (
        _scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        _senders,
    ):
        # D8: Fixed layout continuous=false vs continuous=true (aligned & blind) on audio-free TS + quality verify.
        for sid, cont, blind, cuts, vq in (
            ("D8a_ts_no_audio_continuous_false", False, False, [0.0, 4.0, 8.0, 12.0], False),
            ("D8b_ts_no_audio_continuous_true_aligned", True, False, [0.0, 4.0, 8.0, 12.0], True),
            ("D8c_ts_no_audio_continuous_true_blind", True, True, [0.0, 4.3, 8.5, 12.0], False),
        ):
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id=sid,
                group="continuous",
                focus="continuous",
                sample_path=ts_1s,
                container="ts",
                tracks="h264_only_cgop_1s",
                network_profile="fast",
                fanout=2,
                continuous=cont,
                forced_cuts=cuts,
                forced_blind=blind,
                verify_quality=vq,
                expect_audio_tracks=0,
            )

        # D9: Pause + disable continuous + resume, and sparse retry-missing non-reread of middle volume.
        await _run_case(
            sender,
            reader,
            cfg,
            trials,
            records,
            scenario_id="D9a_ts_continuous_pause_disable_resume",
            group="continuous",
            focus="continuous",
            sample_path=ts_1s,
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="pause_resume",
            fanout=2,
            continuous=True,
            forced_cuts=[0.0, 4.0, 8.0, 12.0],
            pause_after_first_volume=True,
            disable_continuous_on_resume=True,
            verify_quality=False,
        )
        await _run_case(
            sender,
            reader,
            cfg,
            trials,
            records,
            scenario_id="D9b_ts_continuous_sparse_retry_missing",
            group="continuous",
            focus="continuous",
            sample_path=ts_1s,
            container="ts",
            tracks="h264_only_cgop_1s",
            network_profile="sparse_repair",
            fanout=2,
            continuous=True,
            forced_cuts=[0.0, 4.0, 8.0, 12.0],
            sparse_fail_starts={0.0, 8.0},
            verify_quality=False,
        )

        # D10 & D11: Fallback on audio-bearing TS, MP4 (AAC copy), and MKV (AC3->AAC transcode) + real TG doc verify!
        for sid, sample, cont_name, tracks_name, transcoded in (
            ("D10a_ts_audio_bf_continuous_fallback_quality", ts_audio, "ts", "h264+aac+bf2", False),
            ("D11a_mp4_audio_bf_copy_quality", mp4_audio, "mp4", "h264+aac+bf2", False),
            ("D11b_mkv_ac3_transcode_quality", mkv_ac3, "mkv", "h264+ac3_to_aac+bf2", True),
        ):
            await _run_case(
                sender,
                reader,
                cfg,
                trials,
                records,
                scenario_id=sid,
                group="playback_quality",
                focus="continuous",
                sample_path=sample,
                container=cont_name,
                tracks=tracks_name,
                network_profile="fast",
                fanout=2,
                continuous=True,
                threshold_bytes=int(sample.stat().st_size * 0.80),
                forced_cuts=[0.0, 6.0, 12.0],
                verify_quality=True,
                expect_audio_tracks=1,
                audio_transcoded=transcoded,
                check_exact_video_frames=False,
                check_exact_video_packets=False,
            )

        aac_check = verify_aac_overlap_counterexample()
        check_aac_counterexample(aac_check)
        summary = build_volumes_summary(records, aac_check=aac_check)
        write_sanitized_report(
            cfg.root / "volumes_fault_summary.json",
            {"group": "continuous_and_playback", "summary": summary},
            forbidden_secrets(cfg),
        )


async def test_volumes_production_artifact_compare(volumes_config) -> None:
    """Track 1: Uninstrumented source-service comparison on authorized isolated PikPak sample."""
    cfg = volumes_config
    if cfg.budget.arm_bytes <= 0 or env_gate.capture_mode():
        raise ValueError("Explicit service arm allowance and disabled capture required")
    if not cfg["pikpak_dir"]:
        pytest.skip("E2E_LIVE_PIKPAK_REMOTE_DIR required for source PikPak comparison")
    evidence = cfg.root
    host = env_gate.server_host()
    sample_name = os.environ.get("E2E_VOLUMES_SAMPLE", "").strip() or None
    verify_dl = os.environ.get("E2E_VOLUMES_VERIFY_DOWNLOADS", "").strip() == "1"
    arms = (
        (
            "baseline_fanout0_off",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "0",
                "PIKPAK_FMP4_SIZING": "off",
                "PIKPAK_FMP4_EARLY_CLOSE": "off",
                "PIKPAK_FMP4_CONTINUOUS": "false",
            },
        ),
        (
            "candidate_fanout3_observe",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "3",
                "PIKPAK_FMP4_SIZING": "observe",
                "PIKPAK_FMP4_EARLY_CLOSE": "off",
                "PIKPAK_FMP4_CONTINUOUS": "false",
            },
        ),
        (
            "candidate_fanout3_early_close",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "3",
                "PIKPAK_FMP4_SIZING": "off",
                "PIKPAK_FMP4_EARLY_CLOSE": "apply",
                "PIKPAK_FMP4_CONTINUOUS": "false",
            },
        ),
        (
            "candidate_fanout3_continuous",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "3",
                "PIKPAK_FMP4_SIZING": "off",
                "PIKPAK_FMP4_EARLY_CLOSE": "off",
                "PIKPAK_FMP4_CONTINUOUS": "true",
            },
        ),
    )
    selected_arms = select_volume_arms(arms, os.environ.get("E2E_VOLUMES_ARMS"))
    arm_reports: list[dict[str, Any]] = []
    keep_last = env_gate.keep_messages()
    with guard(cfg):
        for idx, (name, flags) in enumerate(selected_arms):
            cfg.budget.reserve()
            arm_reports.append(
                await run_volumes_production_arm(
                    cfg,
                    host,
                    name,
                    flags,
                    evidence,
                    evidence / f"scratch_prod_{name}",
                    sample_name=sample_name,
                    verify_downloads=verify_dl and idx == len(selected_arms) - 1,
                    keep_messages=keep_last and idx == len(selected_arms) - 1,
                )
            )
    if len(arm_reports) == 1:
        # The individual arm was already validated and persisted by the runner.
        return
    check_volumes_service_comparison(arm_reports)
    summary = build_volumes_summary([], service_arms=arm_reports)
    write_sanitized_report(
        evidence / "volumes_source_comparison.json",
        {"group": "uninstrumented_source", "arms": arm_reports, "summary": summary},
        forbidden_secrets(cfg),
    )
