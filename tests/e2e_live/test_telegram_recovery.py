"""Telegram recovery (#102) live acceptance suite: prefix repair, input reuse, and unknown receipts.

STRICTLY GATED:
- Skipped by default in ordinary pytest and CI (`tests/e2e_live/conftest.py`).
- Additionally requires explicit process-level `E2E_RECOVERY_APPROVED=1` authorization
  plus explicit test configuration (`--e2e-config tests/e2e_live/.env`).
- Never runs without explicit user authorization for the round.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from telethon import TelegramClient

from app.core.pipeline.placeholder import load_static_poster
from app.db.task_repository import TaskQueueRepository
from e2e_live.harness import env_gate
from e2e_live.harness import tg_reader as tg_reader_mod
from e2e_live.harness.delivery_journal import Trials
from e2e_live.harness.recovery_expectations import check_scenario
from e2e_live.harness.reporting import write_sanitized_report
from e2e_live.harness.round_budget import reserve_wire
from e2e_live.harness.round_context import (
    RoundConfig,
    fault_group,
    forbidden_secrets,
    guard,
    open_sender,
    require_approval,
)
from e2e_live.harness.rpc_faults import FaultRule
from e2e_live.harness.service_arm import run_production_arm
from e2e_live.harness.synthetic_media import generate_synthetic_video
from e2e_live.harness.telegram_recovery import (
    mark_manual_review_missing,
    release_pending_assembly,
    reset_pending_receipt_mapping,
    run_edit_unknown_delivery_scenario,
    run_known_total_active_drop,
    run_streaming_fmp4_scenario,
)

pytestmark = [pytest.mark.e2e_live, pytest.mark.asyncio]


@pytest.fixture(scope="module")
def recovery_config() -> RoundConfig:
    return require_approval("recovery")


@pytest.fixture(scope="module")
def recovery_big_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic >10 MiB (~12.5 MiB) synthetic H.264/AAC MP4 sample."""
    out = tmp_path_factory.mktemp("recovery_samples") / "recovery_synth_big_12m.mp4"
    path, size, _ = generate_synthetic_video(out, duration_s=16, video_bitrate="6500k")
    assert size > 10 * 1024 * 1024, f"Synthetic big sample must exceed 10 MiB, got {size}"
    return path


@pytest.fixture(scope="module")
def recovery_small_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic <4 MiB synthetic H.264/AAC MP4 sample for small-file non-reuse guards."""
    out = tmp_path_factory.mktemp("recovery_samples_small") / "recovery_synth_small_3m.mp4"
    path, size, _ = generate_synthetic_video(out, duration_s=8, video_bitrate="2500k", width=480, height=270)
    assert size < 8 * 1024 * 1024, f"Synthetic small sample must stay under 10 MiB, got {size}"
    return path


async def _run_case(
    sender: TelegramClient,
    reader: tg_reader_mod.TgReader,
    cfg: Any,
    sample: Path,
    trials: Trials,
    records: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    reserve_wire("checkpoint")
    wm = await reader.max_message_id(cfg["peer_id"])
    rec, _ = await run_streaming_fmp4_scenario(
        client=sender,
        peer_id=cfg["peer_id"],
        sample_path=sample,
        evidence_tier="real_observed",
        reader_client=reader._client,
        watermark=wm,
        trial=trials.begin(wm),
        **kwargs,
    )
    pub = rec.to_public_dict()
    records.append(pub)
    reserve_wire("checkpoint")
    check_scenario(pub, kwargs)
    return pub


async def test_recovery_fault_prefix_repair_active_drop(recovery_config, recovery_big_sample, monkeypatch) -> None:
    """Active drop group (#102): known total_parts control + streaming -1 part 1 & part 0 + control off."""
    cfg = recovery_config

    async with fault_group(cfg, monkeypatch, "active_drop", "prefix_repair_active_drop") as (
        _scratch,
        sender,
        reader,
        peer,
        trials,
        records,
        _senders,
    ):
        rec_known = await run_known_total_active_drop(
            sender,
            peer,
            cfg["peer_id"],
            recovery_big_sample,
            drop_part=1,
            evidence_tier="real_observed",
            trial=trials.begin(await reader.max_message_id(cfg["peer_id"])),
            reader_client=reader._client,
        )
        records.append(rec_known.to_public_dict())
        reserve_wire("checkpoint")
        check_scenario(records[-1], {})

        drop_p1 = FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1")
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B2_stream_drop_p1_repair_on",
            group="prefix_repair",
            prefix_repair=True,
            reuse_input=False,
            rules=[drop_p1],
            fault_kind="artificial_drop_part_1",
            verify_doc_reuse=True,
        )

        drop_p0 = FaultRule("raw_part", "drop_part_fake_ok", part_indices=(0,), match_calls=(1,), label="drop_p0")
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B2_stream_drop_p0_repair_on",
            group="prefix_repair",
            prefix_repair=True,
            reuse_input=False,
            rules=[drop_p0],
            fault_kind="artificial_drop_part_0",
            verify_doc_reuse=True,
        )

        drop_p1_ctrl = FaultRule(
            "raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1_ctrl"
        )
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B2_stream_drop_p1_repair_off",
            group="prefix_repair",
            prefix_repair=False,
            reuse_input=False,
            rules=[drop_p1_ctrl],
            fault_kind="artificial_drop_part_1",
            verify_download=False,
        )


async def test_recovery_fault_prefix_edges_and_natural_delay(recovery_config, recovery_big_sample, monkeypatch) -> None:
    """Prefix edge cases (uncached part 8, double missing, repair timeout received/unreceived, pause/cancel)
    plus configurable natural-delay observation tiers (`E2E_ASSEMBLY_DELAY_TIERS_S`, default `0`).
    """
    cfg = recovery_config
    delay_tiers = cfg["delay_tiers"]
    edge_specs: list[dict[str, Any]] = [
        {
            "scenario_id": "B3_stream_drop_uncached_p8",
            "rules": [FaultRule("raw_part", "drop_part_fake_ok", part_indices=(8,), match_calls=(1,), label="drop_p8")],
            "fault_kind": "artificial_drop_part_8",
            "verify_download": False,
        },
        {
            "scenario_id": "B4_stream_drop_double_p1_p2",
            "rules": [
                FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1, 2), match_calls=(1, 2), label="drop_p1_p2")
            ],
            "fault_kind": "artificial_drop_parts_1_2",
            "verify_download": False,
        },
        {
            "scenario_id": "B5_repair_timeout_received",
            "rules": [
                FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1"),
                FaultRule(
                    "repair_part",
                    "drop_response_after_server",
                    part_indices=(1,),
                    match_calls=(1,),
                    label="drop_repair_resp",
                ),
            ],
            "fault_kind": "repair_timeout_received",
            "verify_download": True,
        },
        {
            "scenario_id": "B6_repair_timeout_unreceived",
            "rules": [
                FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1"),
                FaultRule("repair_part", "fail_before_send", part_indices=(1,), match_calls=(1,), label="fail_repair"),
            ],
            "fault_kind": "repair_timeout_unreceived",
            "verify_download": False,
        },
        {
            "scenario_id": "B8_pause_after_repair",
            "rules": [FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1")],
            "fault_kind": "pause_after_repair",
            "verify_download": False,
            "pause_after_repair": True,
        },
        {
            "scenario_id": "B8_cancel_after_repair",
            "rules": [FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1")],
            "fault_kind": "cancel_after_repair",
            "verify_download": False,
            "cancel_after_repair": True,
        },
    ]

    async with fault_group(cfg, monkeypatch, "prefix_edges_and_delay", "prefix_edges_and_natural_delay") as (
        _scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        _senders,
    ):
        for spec in edge_specs:
            await _run_case(
                sender,
                reader,
                cfg,
                recovery_big_sample,
                trials,
                records,
                group="prefix_repair",
                prefix_repair=True,
                reuse_input=False,
                **spec,
            )
        for delay_s in delay_tiers:
            delay_rules = (
                [FaultRule("assembly", "delay", match_calls=(1,), delay_s=delay_s, label=f"delay:{delay_s:.1f}s")]
                if delay_s > 0
                else []
            )
            await _run_case(
                sender,
                reader,
                cfg,
                recovery_big_sample,
                trials,
                records,
                scenario_id=f"B7_natural_delay_{int(delay_s)}s",
                group="prefix_repair",
                prefix_repair=True,
                reuse_input=False,
                rules=delay_rules,
                fault_kind=f"artificial_delay:{delay_s:.1f}s" if delay_s > 0 else "none",
                verify_download=False,
            )


async def test_recovery_fault_assembly_reuse_and_unknown_receipts(
    recovery_config, recovery_big_sample, recovery_small_sample, monkeypatch
) -> None:
    """Thumb transient, assembled Document reuse, raw InputFileBig reuse (same-proc & reconnect),
    assembly response lost, uncommitted media crash, small-file guard, and send-lost reconcile.
    """
    cfg = recovery_config
    poster_bytes = load_static_poster()

    async with fault_group(cfg, monkeypatch, "reuse_and_receipts", "input_reuse_and_unknown_receipts") as (
        scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        senders,
    ):

        async def reconnect_sender() -> TelegramClient:
            nonlocal sender
            await tg_reader_mod.bounded_close(sender.disconnect)
            sender = await open_sender(scratch, cfg, model="tg-hub-acceptance-sender-restarted")
            senders.push_async_callback(tg_reader_mod.bounded_close, sender.disconnect)
            return sender

        async def release_first_assembly(tid: str, _c: Any) -> str:
            row = TaskQueueRepository.get_by_id(tid)
            assert row is not None
            fid = next(iter(row["params"]["volume_plans"]))
            return await release_pending_assembly(tid, fid, "1")

        # 1. Thumbnail transient failure never reruns main video stream.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B9a_thumb_transient_no_main_rerun",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=False,
            rules=[FaultRule("thumb_part", "fail_before_send", match_calls=(1, 2), label="thumb_transient")],
            fault_kind="thumb_transient_failure",
            thumbnail_data=poster_bytes,
            verify_download=False,
        )

        # 2. Assembled Document reuse (media committed before crash -> 0 part upload, 0 assembly on resume).
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B9b_assembled_document_reuse",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=False,
            rules=[],
            fault_kind="crash_after_media_commit",
            crash_point="media",
            crash_committed=True,
            verify_download=False,
        )

        # 3. Raw InputFileBig same-process reuse with REUSE_INPUT=true.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B9c_uploaded_same_proc_reuse_on",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=True,
            rules=[],
            fault_kind="crash_after_uploaded_same_proc",
            crash_point="uploaded",
            crash_committed=True,
            verify_download=False,
        )

        # 4. Control: REUSE_INPUT=false keeps assembly hold, release_assembly clears to gap.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B9d_uploaded_reuse_off_control",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=False,
            rules=[],
            fault_kind="crash_after_uploaded_reuse_off",
            crash_point="uploaded",
            crash_committed=True,
            after_first_run_hook=release_first_assembly,
            verify_download=False,
        )

        # 5. Raw InputFileBig reconnect/restart reuse with REUSE_INPUT=true.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B10_uploaded_crash_reconnect_reuse_on",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=True,
            rules=[],
            fault_kind="crash_after_uploaded_reconnect",
            crash_point="uploaded",
            crash_committed=True,
            reconnect_client_fn=reconnect_sender,
            verify_download=True,
        )

        # 6. Assembly response lost AFTER server assembled Document, test REUSE_INPUT=true.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B11_assembly_response_lost_after_server",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=True,
            rules=[FaultRule("assembly", "drop_response_after_server", match_calls=(1,), label="drop_asm_resp")],
            fault_kind="drop_assembly_response_after_server",
            verify_download=False,
        )

        # 7. Assembly succeeded on server, crash BEFORE media committed to DB ("组装成功引用未入账").
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B11b_assembly_media_uncommitted_crash",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=True,
            rules=[],
            fault_kind="crash_before_media_commit",
            crash_point="media",
            crash_committed=False,
            verify_download=False,
        )

        # 8. Small file (<10 MiB InputFile, big=False) never triggers big-file reuse.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_small_sample,
            trials,
            records,
            scenario_id="B12_small_file_non_reuse_guard",
            group="input_reuse",
            prefix_repair=False,
            reuse_input=True,
            rules=[],
            fault_kind="small_file_crash_after_uploaded",
            crash_point="uploaded",
            crash_committed=True,
            verify_download=False,
        )

        # 9. Send response lost AFTER server posted -> same-session reconcile, 0 duplicates.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B13_send_response_lost_reconcile",
            group="unknown_receipt",
            prefix_repair=False,
            reuse_input=False,
            rules=[FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp")],
            fault_kind="drop_send_response_after_server",
            verify_download=False,
        )

        # 10. Send response lost + reconnect reconcile (UpdateMessageID / readback), 0 duplicates.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B13b_send_lost_reconnect_reconcile",
            group="unknown_receipt",
            prefix_repair=False,
            reuse_input=False,
            rules=[
                FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp"),
                FaultRule("readback", "fail_before_send", match_calls=(1,), label="defer_readback_to_reconnect"),
            ],
            fault_kind="drop_send_then_reconnect",
            reconnect_client_fn=reconnect_sender,
            verify_download=False,
        )


async def test_recovery_fault_send_duplicate_edit_and_cancel(recovery_config, recovery_big_sample, monkeypatch) -> None:
    """Unknown receipt edge cases on real Telegram:
    - Send blocked before server -> manual review None -> same random_id replay (1 visible message),
    - Send succeeded + hidden readback + cleared mapping -> manual review None -> same random_id replay (RANDOM_ID_DUPLICATE / 0 dup),
    - Real VolumeDelivery card edit unknown response + MessageNotModifiedError (in-place, 0 dup),
    - Cancelled reviewed pending operation initiates zero new sends.
    """
    cfg = recovery_config

    async def review_first(tid: str, _c: Any) -> str:
        row = TaskQueueRepository.get_by_id(tid)
        assert row is not None
        fid = next(iter(row["params"]["volume_plans"]))
        return await mark_manual_review_missing(tid, fid, "1", part_index=1)

    async def reset_and_review(tid: str, _c: Any) -> str:
        reset_pending_receipt_mapping(tid)
        return await review_first(tid, _c)

    async with fault_group(cfg, monkeypatch, "receipt_edges", "unknown_receipt_edges") as (
        _scratch,
        sender,
        reader,
        _peer,
        trials,
        records,
        _senders,
    ):
        # 1. Send fails BEFORE reaching Telegram -> manual review None -> replay identical random_id.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B14_send_blocked_same_random_id_replay",
            group="unknown_receipt",
            prefix_repair=False,
            reuse_input=False,
            rules=[FaultRule("send", "fail_before_send", match_calls=(1,), label="fail_send_before_server")],
            fault_kind="fail_send_before_server",
            verify_download=False,
            after_first_run_hook=review_first,
        )

        # 2. Send succeeds on server + response dropped + readback returns empty on calls 1&2 + mapping cleared ->
        # manual review None -> replays identical random_id to real Telegram -> unblocked call 3 confirms 1 msg.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B15_send_lost_replay_random_id_duplicate",
            group="unknown_receipt",
            prefix_repair=False,
            reuse_input=False,
            rules=[
                FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp"),
                FaultRule("readback", "return_empty_history", match_calls=(1, 2), label="hide_readback_until_replay"),
            ],
            fault_kind="drop_send_and_replay_same_random_id",
            verify_download=False,
            after_first_run_hook=reset_and_review,
        )

        # 3. Real VolumeDelivery edit unknown response + MessageNotModifiedError reconciliation.
        wm_edit = await reader.max_message_id(cfg["peer_id"])
        rec_edit = await run_edit_unknown_delivery_scenario(
            sender,
            cfg["peer_id"],
            evidence_tier="real_observed",
            reader_client=reader._client,
            watermark=wm_edit,
            trial=trials.begin(wm_edit),
        )
        records.append(rec_edit.to_public_dict())
        reserve_wire("checkpoint")
        check_scenario(records[-1], {})

        # 4. Cancelled reviewed pending operation initiates zero new sends.
        await _run_case(
            sender,
            reader,
            cfg,
            recovery_big_sample,
            trials,
            records,
            scenario_id="B17_cancelled_reviewed_no_new_send",
            group="unknown_receipt",
            prefix_repair=False,
            reuse_input=False,
            rules=[FaultRule("send", "fail_before_send", match_calls=(1,), label="fail_send_before_cancel")],
            fault_kind="cancelled_after_manual_review",
            verify_download=False,
            after_first_run_hook=review_first,
            cancel_before_resume=True,
            max_resume_runs=1,
        )


async def test_recovery_production_artifact_compare(recovery_config) -> None:
    """Uninstrumented source comparison. The pytest interpreter cannot attest to production-only dependencies."""
    cfg = recovery_config
    if cfg.budget.arm_bytes <= 0 or env_gate.capture_mode():
        raise ValueError("Explicit service arm allowance and disabled capture required")
    if not cfg["pikpak_dir"]:
        pytest.skip("E2E_LIVE_PIKPAK_REMOTE_DIR required for source PikPak comparison")
    evidence = cfg.root
    host = env_gate.server_host()
    arms = (
        (
            "baseline",
            {
                "PIKPAK_FMP4_PREFIX_REPAIR": "false",
                "PIKPAK_FMP4_REUSE_INPUT": "false",
                "PIKPAK_FMP4_STAGING": "false",
            },
        ),
        (
            "candidate_prefix_repair",
            {
                "PIKPAK_FMP4_PREFIX_REPAIR": "true",
                "PIKPAK_FMP4_REUSE_INPUT": "false",
                "PIKPAK_FMP4_STAGING": "false",
            },
        ),
    )
    arm_reports = []
    with guard(cfg):
        for name, flags in arms:
            cfg.budget.reserve()
            arm_reports.append(
                await run_production_arm(cfg, host, name, flags, evidence, evidence / f"scratch_prod_{name}")
            )
    write_sanitized_report(
        evidence / "recovery_source_comparison.json",
        {"group": "uninstrumented_source", "arms": arm_reports},
        forbidden_secrets(cfg),
    )
    assert all(a["task_status"] == "completed" and a["target_audit"]["ok"] for a in arm_reports)
