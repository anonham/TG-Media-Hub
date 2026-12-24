"""Private staging (#103) live acceptance suite: staging, refresh, in-place delivery & reclaim.

STRICTLY GATED:
- Skipped by default in ordinary pytest and CI (`tests/e2e_live/conftest.py`).
- Additionally requires explicit process-level `E2E_STAGING_APPROVED=1` authorization,
  two distinct private broadcast channels (`E2E_LIVE_TARGET_CHAT` + `E2E_STAGE_CHANNEL`),
   and explicit test configuration (`--e2e-config` loads `tests/e2e_live/.env`).
- Never runs without explicit user authorization for the round.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from telethon import TelegramClient

from e2e_live.harness import env_gate
from e2e_live.harness import tg_reader as tg_reader_mod
from e2e_live.harness.delivery_journal import Trials
from e2e_live.harness.private_staging import (
    build_staging_summary,
    run_cancel_preservation_scenario,
    run_edit_refusal_staging_scenario,
    run_multi_dependency_scenario,
    run_source_anomaly_scenario,
    run_staging_scenario,
)
from e2e_live.harness.reporting import write_sanitized_report
from e2e_live.harness.round_budget import reserve_wire
from e2e_live.harness.round_context import (
    RoundConfig,
    forbidden_secrets,
    guard,
    open_sender,
    require_approval,
    staging_fault_group,
)
from e2e_live.harness.service_arm import run_staging_production_arm
from e2e_live.harness.staging_expectations import check_staging_scenario, check_staging_service_comparison
from e2e_live.harness.synthetic_media import generate_synthetic_video

pytestmark = [pytest.mark.e2e_live, pytest.mark.asyncio]


@pytest.fixture(scope="module")
def staging_config() -> RoundConfig:
    return require_approval("staging")


@pytest.fixture(scope="module")
def staging_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic ~12.5 MiB synthetic H.264/AAC MP4 sample (16s, 1s keyframes) for dual-child staging."""
    out = tmp_path_factory.mktemp("staging_samples") / "staging_synth_16s.mp4"
    path, size, _ = generate_synthetic_video(out, duration_s=16, video_bitrate="6500k")
    assert size > 10 * 1024 * 1024, f"Synthetic staging sample must exceed 10 MiB, got {size}"
    return path


@pytest.fixture(scope="module")
def staging_two_root_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic ~18 MiB synthetic H.264/AAC MP4 sample (24s, 1s keyframes) for 2-root cancel test."""
    out = tmp_path_factory.mktemp("staging_samples_2root") / "staging_synth_24s.mp4"
    path, size, _ = generate_synthetic_video(out, duration_s=24, video_bitrate="6000k")
    assert size > 12 * 1024 * 1024, f"Synthetic 2-root sample must exceed 12 MiB, got {size}"
    return path


async def _run_case(
    sender: TelegramClient,
    reader: tg_reader_mod.TgReader,
    cfg: RoundConfig,
    sample: Path,
    trials: Trials,
    records: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    reserve_wire("checkpoint")
    t_wm = await reader.max_message_id(cfg["peer_id"])
    s_wm = await reader.max_message_id(cfg["stage_peer_id"])
    rec, _ = await run_staging_scenario(
        client=sender,
        target_peer_id=cfg["peer_id"],
        stage_peer_id=cfg["stage_peer_id"],
        sample_path=sample,
        evidence_tier="real_observed",
        reader_client=reader._client,
        target_wm=t_wm,
        stage_wm=s_wm,
        trial=trials.begin(t_wm, stage_watermark=s_wm),
        **kwargs,
    )
    pub = rec.to_public_dict()
    records.append(pub)
    reserve_wire("checkpoint")
    check_staging_scenario(pub)
    return pub


async def test_staging_fault_controls_refresh_and_gap(staging_config, staging_sample, monkeypatch) -> None:
    """Group C-G1: zero-stage control (C1), staging-off vs staging-on waiting child (C2a/C2b),
    stale ref refresh & injected expiry refresh & optional real wait (C3a/C3b/C3c), and unrefreshable stage-gap (C4).
    """
    cfg = staging_config
    async with staging_fault_group(cfg, monkeypatch, "staging_core", "controls_refresh_and_gap") as (
        _scratch,
        sender,
        reader,
        _target_peer,
        _stage_peer,
        trials,
        records,
        _senders,
    ):
        # C1: All volumes succeed -> direct target delivery, 0 stage messages.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C1_all_volumes_ok_zero_stage",
            group="controls_and_refresh",
            staging_enabled=True,
            forced_parts=2,
            split_root_key=None,
            fail_child_keys=set(),
            fault_kind="none",
            verify_download_keys=set(),
        )

        # C2a: Control (PIKPAK_FMP4_STAGING=false) with waiting child + expired ref rejection -> re-streams 1.1.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C2a_waiting_child_staging_off_control",
            group="controls_and_refresh",
            staging_enabled=False,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_target_expired_calls=(1,),
            use_retry_missing=True,
            fault_kind="waiting_child_expired_ref_staging_off",
            verify_download_keys=set(),
        )

        # C2b: Candidate (PIKPAK_FMP4_STAGING=true) short wait + retry-missing + in-place dir card + SHA-256 + reclaim.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C2b_waiting_child_staging_on_short_wait",
            group="controls_and_refresh",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            use_retry_missing=True,
            fault_kind="waiting_child_short_wait_retry_missing",
            verify_download_keys={"1.1"},
        )

        # C3a: Corrupted/stale original ref refreshed from real staging message (0 re-upload vs C2a!).
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C3a_stale_ref_real_stage_refresh",
            group="controls_and_refresh",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            corrupt_staged_ref=True,
            use_retry_missing=True,
            fault_kind="stale_db_ref_refreshed_from_stage",
            verify_download_keys={"1.1"},
        )

        # C3b: Injected single FileReferenceExpiredError on target send -> refresh_stage(expired=True), refreshed==1.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C3b_injected_expired_retry_refresh",
            group="controls_and_refresh",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_target_expired_calls=(1,),
            use_retry_missing=True,
            fault_kind="injected_target_ref_expired_once",
            verify_download_keys=set(),
        )

        # C3c: Optional authorized real-wait tier(s) (`E2E_STAGING_WAIT_TIERS_S`, e.g., 60s/300s).
        for wait_s in cfg["wait_tiers"]:
            if wait_s <= 0:
                continue
            await _run_case(
                sender,
                reader,
                cfg,
                staging_sample,
                trials,
                records,
                scenario_id=f"C3c_real_wait_{int(wait_s)}s",
                group="controls_and_refresh",
                staging_enabled=True,
                forced_parts=1,
                split_root_key="1",
                fail_child_keys={"1.2"},
                wait_seconds=wait_s,
                use_retry_missing=True,
                fault_kind=f"real_wait_{int(wait_s)}s",
                verify_download_keys=set(),
            )

        # C4: Unrefreshable ref (double expiry rejection) -> mark_stage_gap -> retry-missing replacement -> reclaim.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C4_unrefreshable_ref_stage_gap_repair",
            group="controls_and_refresh",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_target_expired_calls=(1, 2),
            use_retry_missing=True,
            fault_kind="unrefreshable_ref_stage_gap",
            verify_download_keys=set(),
        )


async def test_staging_fault_edit_receipts_and_lifecycle(
    staging_config, staging_sample, staging_two_root_sample, monkeypatch
) -> None:
    """Group C-G2: edit refusal append (C5), lost stage send ack + late receipt (C6),
    unknown target receipt isolation (C7), pause + restart + disable new staging (C8a), and cancel preservation (C8b).
    """
    cfg = staging_config
    async with staging_fault_group(cfg, monkeypatch, "staging_lifecycle", "edit_receipts_and_lifecycle") as (
        scratch,
        sender,
        reader,
        _target_peer,
        _stage_peer,
        trials,
        records,
        senders,
    ):

        async def reconnect_sender() -> TelegramClient:
            nonlocal sender
            await tg_reader_mod.bounded_close(sender.disconnect)
            sender = await open_sender(scratch, cfg, model="tg-hub-staging-sender-restarted")
            senders.push_async_callback(tg_reader_mod.bounded_close, sender.disconnect)
            return sender

        # C5: Explicit edit refusal on staged 1.1 placeholder card -> appends exact same Document without re-upload.
        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_c5, _ = await run_edit_refusal_staging_scenario(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            sample_path=staging_sample,
            evidence_tier="real_observed",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial=trials.begin(t_wm, stage_watermark=s_wm),
        )
        records.append(rec_c5.to_public_dict())
        check_staging_scenario(records[-1])

        # C6: Stage send response lost + hidden candidates -> false release blocked -> late receipt reconciles (0 dup).
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C6_stage_send_lost_and_late_receipt",
            group="edit_and_lifecycle",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_stage_send_lost=True,
            use_retry_missing=True,
            fault_kind="stage_send_response_lost_late_receipt",
            verify_download_keys=set(),
        )

        # C7: Target send response lost -> pending blocks stage reclaim, never confuses stage msg with target receipt.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C7_target_send_unknown_receipt_isolation",
            group="edit_and_lifecycle",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_target_send_lost=True,
            reconnect_client_fn=reconnect_sender,
            use_retry_missing=True,
            fault_kind="target_send_response_lost_staging_isolated",
            verify_download_keys=set(),
        )

        # C8a: Pause right after stage -> reconnect new client + turn PIKPAK_FMP4_STAGING=false -> resume & reclaim.
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C8a_pause_restart_disable_new_staging",
            group="edit_and_lifecycle",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            pause_after_stage=True,
            disable_staging_on_resume=True,
            use_retry_missing=True,
            reconnect_client_fn=reconnect_sender,
            fault_kind="pause_restart_and_disable_new_staging",
            verify_download_keys=set(),
        )

        # C8b: Cancel does NOT withdraw delivered root 1 or held stage 2.1 -> post-cancel retry finishes & reclaims.
        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_c8b, _ = await run_cancel_preservation_scenario(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            sample_path=staging_two_root_sample,
            evidence_tier="real_observed",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial=trials.begin(t_wm, stage_watermark=s_wm),
        )
        records.append(rec_c8b.to_public_dict())
        check_staging_scenario(records[-1])


async def test_staging_fault_dependencies_anomalies_and_reclaim(staging_config, staging_sample, monkeypatch) -> None:
    """Group C-G3: multi-dependency reclaim guard (C9), simulated source anomalies (C10),
    and reclaim failure + lost delete ack independent retry (C11).
    """
    cfg = staging_config
    async with staging_fault_group(cfg, monkeypatch, "staging_reclaim", "dependencies_anomalies_and_reclaim") as (
        _scratch,
        sender,
        reader,
        _target_peer,
        _stage_peer,
        trials,
        records,
        _senders,
    ):
        # C9: Two tasks share 1 staged message -> reclaim blocked after Task A until Task B also confirms.
        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_c9, _, _ = await run_multi_dependency_scenario(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            sample_path=staging_sample,
            evidence_tier="real_observed",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial_a=trials.begin(t_wm, stage_watermark=s_wm),
            trial_b=trials.begin(t_wm, stage_watermark=s_wm),
        )
        records.append(rec_c9.to_public_dict())
        check_staging_scenario(records[-1])

        # C10: Simulated permission loss, media mismatch, noforwards -> preserve evidence, then recover & reclaim.
        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_c10, _ = await run_source_anomaly_scenario(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            sample_path=staging_sample,
            evidence_tier="real_observed",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial=trials.begin(t_wm, stage_watermark=s_wm),
        )
        records.append(rec_c10.to_public_dict())
        check_staging_scenario(records[-1])

        # C11: Reclaim fail before send + lost delete ack -> independent retry reconciles MessageEmpty (0 re-upload).
        await _run_case(
            sender,
            reader,
            cfg,
            staging_sample,
            trials,
            records,
            scenario_id="C11_reclaim_delete_lost_and_retry",
            group="dependencies_and_reclaim",
            staging_enabled=True,
            forced_parts=1,
            split_root_key="1",
            fail_child_keys={"1.2"},
            inject_reclaim_faults=True,
            use_retry_missing=True,
            fault_kind="reclaim_fail_and_lost_delete_response",
            verify_download_keys=set(),
        )


async def test_staging_production_artifact_compare(staging_config) -> None:
    """Track 1: Uninstrumented source-service comparison (`PIKPAK_FMP4_STAGING=false` vs `true`)."""
    cfg = staging_config
    if cfg.budget.arm_bytes <= 0 or env_gate.capture_mode():
        raise ValueError("Explicit service arm allowance and disabled capture required")
    if not cfg["pikpak_dir"]:
        pytest.skip("E2E_LIVE_PIKPAK_REMOTE_DIR required for source PikPak comparison")
    evidence = cfg.root
    host = env_gate.server_host()
    arms = (
        ("baseline_staging_off", {"PIKPAK_FMP4_STAGING": "false"}),
        ("candidate_staging_on", {"PIKPAK_FMP4_STAGING": "true"}),
    )
    arm_reports: list[dict[str, Any]] = []
    with guard(cfg):
        for name, flags in arms:
            cfg.budget.reserve()
            arm_reports.append(
                await run_staging_production_arm(cfg, host, name, flags, evidence, evidence / f"scratch_prod_{name}")
            )
    summary = build_staging_summary([], service_arms=arm_reports)
    write_sanitized_report(
        evidence / "staging_source_comparison.json",
        {"group": "uninstrumented_source", "arms": arm_reports, "summary": summary},
        forbidden_secrets(cfg),
    )
    check_staging_service_comparison(arm_reports, keep_messages=env_gate.keep_messages())
