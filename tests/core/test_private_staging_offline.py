"""Offline full-stack validation of private staging (#103) harness, refresh, edit & reclaim paths.

Uses a faithful dual-channel in-process FakeMtprotoServer with enforced file_reference
lifecycles, real SQLite scratch DB, real VolumePublisher / VolumeDelivery / private_stage /
private_stage_service / TaskLifecycleService, real RoundLedger, and zero network access.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest
from e2e_live.harness import env_gate, round_context
from e2e_live.harness.delivery_journal import Trial, Trials
from e2e_live.harness.fake_telegram import (
    CHANNEL_RAW_ID,
    PEER_ID,
    SENDER_ID,
    STAGE_CHANNEL_RAW_ID,
    STAGE_PEER_ID,
    FakeMtprotoSender,
    FakeMtprotoServer,
    FakeTelethonClient,
)
from e2e_live.harness.private_staging import (
    _check_shared_target,
    build_staging_summary,
    recover_staging_trial,
    run_cancel_preservation_scenario,
    run_edit_refusal_staging_scenario,
    run_multi_dependency_scenario,
    run_source_anomaly_scenario,
    run_staging_scenario,
)
from e2e_live.harness.receipts import Receipt, inventory_for
from e2e_live.harness.reporting import assert_report_sanitized
from e2e_live.harness.staging_expectations import check_staging_scenario, check_staging_service_comparison
from e2e_live.harness.synthetic_media import generate_synthetic_video
from fastapi import HTTPException
from telethon.tl import types

from app.config import settings
from app.core import private_stage
from app.db import volume_staging
from app.db.account_repository import SystemSettingsRepository
from app.db.database import db_cursor
from app.models.task import StageAction
from app.services import private_stage_service

FORBIDDEN_SECRETS = [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID), "synthetic_secret_hash"]


def _seed_account(account_id: int = 1, sender_id: int = SENDER_ID) -> None:
    with db_cursor(commit=True) as cur:
        cur.execute(
            """
            INSERT OR REPLACE INTO tg_accounts
            (id, account_name, phone, session_file, api_id, api_hash, is_active, is_default,
             status, max_concurrency, user_id, created_at, updated_at)
            VALUES (?, 'Offline Sender', '+10000000000', 'offline.session', 1, 'hash',
                    1, 1, 'ready', 2, ?, 0.0, 0.0)
            """,
            (account_id, sender_id),
        )


def _make_dual_server(
    *, enforce_file_refs: bool = True, idempotent_random_id: bool = True
) -> tuple[FakeMtprotoServer, FakeTelethonClient]:
    server = FakeMtprotoServer(
        channel_id=CHANNEL_RAW_ID,
        stage_channel_id=STAGE_CHANNEL_RAW_ID,
        enforce_file_refs=enforce_file_refs,
        idempotent_random_id=idempotent_random_id,
    )
    client = FakeTelethonClient(server, sender_id=SENDER_ID)
    return server, client


@pytest.fixture(scope="module")
def synth_staging_mp4(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("requires ffmpeg/ffprobe")
    dest = tmp_path_factory.mktemp("staging_offline_sample") / "staging_offline_10s.mp4"
    path, size, _ = generate_synthetic_video(
        dest, duration_s=10, video_bitrate="2600k", width=480, height=270, fps=20, include_audio=True
    )
    assert size > 2 * 1024 * 1024
    return path


@pytest.fixture(scope="module")
def synth_two_root_mp4(tmp_path_factory: pytest.TempPathFactory) -> Path:
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        pytest.skip("requires ffmpeg/ffprobe")
    dest = tmp_path_factory.mktemp("staging_offline_2root") / "staging_offline_16s.mp4"
    path, size, _ = generate_synthetic_video(
        dest, duration_s=16, video_bitrate="2600k", width=480, height=270, fps=20, include_audio=True
    )
    assert size > 3 * 1024 * 1024
    return path


async def _run_and_assert_case(sample: Path, **kwargs: Any) -> dict[str, Any]:
    server, client = _make_dual_server(enforce_file_refs=True)
    rec, _ = await run_staging_scenario(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=sample,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        **kwargs,
    )
    pub = rec.to_public_dict()
    assert_report_sanitized(pub, FORBIDDEN_SECRETS)
    check_staging_scenario(pub)
    assert not server.channel_messages[STAGE_CHANNEL_RAW_ID]
    return pub


async def test_c1_c2a_c2b_c3_switch_comparison_and_refresh_offline(synth_staging_mp4: Path) -> None:
    """Exercise C1 (zero stage), C2a (staging off re-upload), C2b (staging on + retry-missing),
    C3a (stale DB ref real stage refresh), C3b (injected target expiry refresh), and C3c (real wait).
    """
    _seed_account()
    pub_c1 = await _run_and_assert_case(
        synth_staging_mp4,
        scenario_id="C1_all_volumes_ok_zero_stage",
        group="controls_and_refresh",
        staging_enabled=True,
        forced_parts=2,
        split_root_key=None,
        fail_child_keys=set(),
        fault_kind="none",
        verify_download_keys=set(),
    )
    pub_c2a = await _run_and_assert_case(
        synth_staging_mp4,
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
    assert pub_c2a["source_repeated_bytes"] > 0

    pub_c2b = await _run_and_assert_case(
        synth_staging_mp4,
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
    pub_c3a = await _run_and_assert_case(
        synth_staging_mp4,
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
    assert pub_c3a["upload_sent_bytes"] < pub_c2a["upload_sent_bytes"]
    assert pub_c3a["source_bytes_served"] < pub_c2a["source_bytes_served"]

    pub_c3b = await _run_and_assert_case(
        synth_staging_mp4,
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
    pub_c3c = await _run_and_assert_case(
        synth_staging_mp4,
        scenario_id="C3c_real_wait_1s",
        group="controls_and_refresh",
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        wait_seconds=0.05,
        use_retry_missing=True,
        fault_kind="real_wait_0s",
        verify_download_keys=set(),
    )
    assert pub_c3c["natural_expiry_observed"] is False and pub_c3c["sample_insufficient"] is True

    summary = build_staging_summary([pub_c1, pub_c2a, pub_c2b, pub_c3a, pub_c3b, pub_c3c])
    assert_report_sanitized(summary, FORBIDDEN_SECRETS)
    assert summary["all_passed"] and summary["scenario_count"] == 6


async def test_c4_c5_c6_c7_gap_edit_and_unknown_receipts_offline(synth_staging_mp4: Path) -> None:
    """Exercise C4 (unrefreshable stage-gap), C5 (edit refusal append same doc),
    C6 (stage send lost + late receipt), and C7 (target send unknown isolation).
    """
    _seed_account()

    # C4: Unrefreshable ref -> stage_gap -> retry-missing out-of-order repair -> in-place dir card -> reclaim.
    s4, c4 = _make_dual_server(enforce_file_refs=True)
    rec_c4, _ = await run_staging_scenario(
        scenario_id="C4_unrefreshable_ref_stage_gap_repair",
        group="controls_and_refresh",
        client=c4,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        inject_target_expired_calls=(1, 2),
        use_retry_missing=True,
        fault_kind="unrefreshable_ref_stage_gap",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c4 = rec_c4.to_public_dict()
    assert_report_sanitized(pub_c4, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c4)
    assert not s4.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C5: Explicit edit refusal on staged 1.1 placeholder card -> appends exact same Document.
    s5, c5 = _make_dual_server(enforce_file_refs=True)
    rec_c5, _ = await run_edit_refusal_staging_scenario(
        client=c5,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c5 = rec_c5.to_public_dict()
    assert_report_sanitized(pub_c5, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c5)
    assert not s5.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C6: Stage send response lost + hidden candidates -> false release blocked -> late receipt reconciles.
    s6, c6 = _make_dual_server(enforce_file_refs=True)
    rec_c6, _ = await run_staging_scenario(
        scenario_id="C6_stage_send_lost_and_late_receipt",
        group="edit_and_lifecycle",
        client=c6,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        inject_stage_send_lost=True,
        use_retry_missing=True,
        fault_kind="stage_send_response_lost_late_receipt",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c6 = rec_c6.to_public_dict()
    assert_report_sanitized(pub_c6, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c6)
    assert not s6.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C7: Target send response lost -> pending blocks stage reclaim, reconnect reconciles target without dup.
    s7, c7 = _make_dual_server(enforce_file_refs=True)

    async def reconnect_c7() -> FakeTelethonClient:
        return FakeTelethonClient(s7, sender_id=SENDER_ID)

    rec_c7, _ = await run_staging_scenario(
        scenario_id="C7_target_send_unknown_receipt_isolation",
        group="edit_and_lifecycle",
        client=c7,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        inject_target_send_lost=True,
        reconnect_client_fn=reconnect_c7,
        use_retry_missing=True,
        fault_kind="target_send_response_lost_staging_isolated",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c7 = rec_c7.to_public_dict()
    assert_report_sanitized(pub_c7, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c7)
    assert not s7.channel_messages[STAGE_CHANNEL_RAW_ID]


async def test_c8_c9_c10_c11_lifecycle_deps_anomalies_and_reclaim_offline(
    synth_staging_mp4: Path, synth_two_root_mp4: Path
) -> None:
    """Exercise C8a (pause+restart+disable), C8b (cancel preserves target), C9 (multi-dep),
    C10 (simulated source anomalies), and C11 (reclaim failure + lost delete ack retry).
    """
    _seed_account()

    # C8a: Pause after stage -> reconnect + disable PIKPAK_FMP4_STAGING -> still delivers & reclaims.
    s8a, c8a = _make_dual_server(enforce_file_refs=True)

    async def reconnect_c8a() -> FakeTelethonClient:
        return FakeTelethonClient(s8a, sender_id=SENDER_ID)

    rec_c8a, _ = await run_staging_scenario(
        scenario_id="C8a_pause_restart_disable_new_staging",
        group="edit_and_lifecycle",
        client=c8a,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        pause_after_stage=True,
        disable_staging_on_resume=True,
        use_retry_missing=True,
        reconnect_client_fn=reconnect_c8a,
        fault_kind="pause_restart_and_disable_new_staging",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c8a = rec_c8a.to_public_dict()
    assert_report_sanitized(pub_c8a, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c8a)
    assert not s8a.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C8b: Cancel does not withdraw delivered root 1 or stage 2.1; post-cancel retry finishes & reclaims.
    s8b, c8b = _make_dual_server(enforce_file_refs=True)
    rec_c8b, _ = await run_cancel_preservation_scenario(
        client=c8b,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_two_root_mp4,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c8b = rec_c8b.to_public_dict()
    assert_report_sanitized(pub_c8b, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c8b)
    assert not s8b.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C9: Two tasks share 1 staged message -> reclaim blocked until BOTH tasks confirm delivery.
    s9, c9 = _make_dual_server(enforce_file_refs=True)
    rec_c9, _, _ = await run_multi_dependency_scenario(
        client=c9,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c9 = rec_c9.to_public_dict()
    assert_report_sanitized(pub_c9, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c9)
    assert not s9.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C10: Simulated permission loss, media mismatch, and noforwards preserve evidence without deleting/re-uploading.
    s10, c10 = _make_dual_server(enforce_file_refs=True)
    rec_c10, _ = await run_source_anomaly_scenario(
        client=c10,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c10 = rec_c10.to_public_dict()
    assert_report_sanitized(pub_c10, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c10)
    assert not s10.channel_messages[STAGE_CHANNEL_RAW_ID]

    # C11: Reclaim fail before send + lost delete ack -> retry reconciles MessageEmpty (0 extra deletes, 0 re-upload).
    s11, c11 = _make_dual_server(enforce_file_refs=True)
    rec_c11, _ = await run_staging_scenario(
        scenario_id="C11_reclaim_delete_lost_and_retry",
        group="dependencies_and_reclaim",
        client=c11,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        inject_reclaim_faults=True,
        use_retry_missing=True,
        fault_kind="reclaim_fail_and_lost_delete_response",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
    )
    pub_c11 = rec_c11.to_public_dict()
    assert_report_sanitized(pub_c11, FORBIDDEN_SECRETS)
    check_staging_scenario(pub_c11)
    assert not s11.channel_messages[STAGE_CHANNEL_RAW_ID]


@pytest.mark.parametrize(
    "refusal_mode",
    [
        "wrong_sender",
        "same_channel",
        "public_username",
        "linked_channel",
        "megagroup",
        "noforwards",
        "missing_delete_right",
        "missing_post_right",
        "transit_overlap",
    ],
)
async def test_c12_admission_permission_and_transit_refusals_offline(
    synth_staging_mp4: Path, refusal_mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """C12: Identity mismatch, same channel, public/linked/megagroup/noforwards, missing rights & transit overlap."""
    _seed_account()
    server, client = _make_dual_server(enforce_file_refs=True)
    if refusal_mode == "public_username":
        server.channel_flags[STAGE_CHANNEL_RAW_ID]["username"] = "public_stage_chan"
    elif refusal_mode == "linked_channel":
        server.channel_flags[STAGE_CHANNEL_RAW_ID]["has_link"] = True
    elif refusal_mode == "megagroup":
        server.channel_flags[STAGE_CHANNEL_RAW_ID]["megagroup"] = True
    elif refusal_mode == "noforwards":
        server.channel_flags[STAGE_CHANNEL_RAW_ID]["noforwards"] = True
    elif refusal_mode == "missing_delete_right":
        server.channel_flags[STAGE_CHANNEL_RAW_ID].update(
            creator=False, admin_rights=types.ChatAdminRights(post_messages=True, delete_messages=False)
        )
    elif refusal_mode == "missing_post_right":
        server.channel_flags[STAGE_CHANNEL_RAW_ID].update(
            creator=False, admin_rights=types.ChatAdminRights(post_messages=False, delete_messages=True)
        )
    elif refusal_mode == "transit_overlap":
        SystemSettingsRepository.set("transit_chat_id", str(STAGE_PEER_ID))

    # Exercise private_stage.configured() directly for sender/same-channel refusal.
    if refusal_mode in ("wrong_sender", "same_channel"):
        monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", True)
        monkeypatch.setattr(
            settings,
            "PIKPAK_FMP4_STAGE_SENDER",
            str(SENDER_ID + 1) if refusal_mode == "wrong_sender" else str(SENDER_ID),
        )
        monkeypatch.setattr(
            settings,
            "PIKPAK_FMP4_STAGE_CHANNEL",
            str(PEER_ID) if refusal_mode == "same_channel" else str(STAGE_PEER_ID),
        )
        assert private_stage.configured({"account": 1, "sender": SENDER_ID, "peer": PEER_ID}) == 0
        return

    # For channel-property and transit refusals, Source.run() MUST refuse with 0 stage sends!
    op = {
        "sender": SENDER_ID,
        "account": 1,
        "target": PEER_ID,
        "peer": STAGE_PEER_ID,
        "media_id": 501,
        "volume": "1.1",
        "binding": "b" * 64,
        "origin": "o" * 64,
        "random_id": 123456789,
        "caption": "#stage_refusal_check",
        "created": 1_700_000_000.0,
    }
    state = {
        "stage": op,
        "seal": private_stage.digest(op),
        "deps": [{"task": "t_refusal", "token": "tok", "volume": "1.1", "confirmed": False}],
        "phase": "prepared",
        "mid": 0,
        "source": 0,
        "problem": "",
        "rpc": 0,
        "refreshed": 0,
    }
    import json

    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO system_settings(key,value,category,updated_at) VALUES(?,?,'_internal',0)",
            (volume_staging.key(op), json.dumps(state)),
        )
    media = types.InputMediaDocument(types.InputDocument(501, 22, b"ref"))
    with pytest.raises(private_stage.SourceUnavailable) as exc_info:
        await private_stage.Source(client, op).run(media=media)
    expected_reason = "identity" if refusal_mode == "transit_overlap" else "permission"
    assert exc_info.value.args[0] == expected_reason
    assert not server.channel_messages[STAGE_CHANNEL_RAW_ID]
    assert volume_staging.read(op)["phase"] == "prepared"
    assert volume_staging.read(op)["problem"] == expected_reason


async def test_dual_channel_trial_ledger_and_business_reclaim_offline(synth_staging_mp4: Path, tmp_path: Path) -> None:
    """Verify segregated Trial logs (sends.jsonl + stage_sends.jsonl) and RoundLedger business stage retirement."""
    _seed_account()
    server, client = _make_dual_server(enforce_file_refs=True)
    db = Path(settings.DB_PATH)
    evidence_root = tmp_path / "evidence_round"
    evidence_root.mkdir(mode=0o700)
    trials = Trials(evidence_root, db, str(PEER_ID), SENDER_ID, stage=str(STAGE_PEER_ID))
    trial = trials.begin(watermark=0, stage_watermark=0)

    # Foreign peer rejected immediately.
    with pytest.raises(ValueError, match="Foreign"):
        trial.received_peer(-1009999999999, 1)

    rec, _task_id = await run_staging_scenario(
        scenario_id="C2b_waiting_child_staging_on_short_wait",
        group="controls_and_refresh",
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        sample_path=synth_staging_mp4,
        staging_enabled=True,
        forced_parts=1,
        split_root_key="1",
        fail_child_keys={"1.2"},
        use_retry_missing=True,
        fault_kind="trial_dual_ledger",
        verify_download_keys=set(),
        sender_cls=FakeMtprotoSender,
        client_cls=FakeTelethonClient,
        trial=trial,
    )
    assert rec.outcome == "pass"
    assert (trial.root / "sends.jsonl").is_file()
    assert (trial.root / "stage_sends.jsonl").is_file()
    assert trial.stage_reclaimed is True
    assert len(trial.observed) == 3  # dir card + 1.1 + 1.2
    assert len(trial.observed_stage) == 1
    assert not server.channel_messages[STAGE_CHANNEL_RAW_ID]
    assert len(server.channel_messages[CHANNEL_RAW_ID]) == 3

    # Fake reader wrapper matching TgReader interface for Trial.recover cleanup of target messages.
    class _FakeReader:
        async def resolve_chat(self, chat_ref: str) -> Any:
            return await client.get_input_entity(chat_ref)

        async def get_messages(self, entity: Any, ids: list[int]) -> list[Any]:
            return await client.get_messages(entity, ids=ids)

        async def delete_messages(self, entity: Any, mids: list[int]) -> None:
            await client.delete_messages(entity, mids)

    await trials.cleanup(_FakeReader(), keep=False)
    assert not server.channel_messages[CHANNEL_RAW_ID], "Target messages should be cleaned by RoundLedger"
    assert not server.channel_messages[STAGE_CHANNEL_RAW_ID], "Stage channel remains zero-residue"


@pytest.mark.parametrize("ids", [(101, 102, 103), (101,), (101, 101), (101, 102, 102), (101, 103)])
def test_c9_rejects_incomplete_or_untracked_target_readback(ids):
    from types import SimpleNamespace

    with pytest.raises(AssertionError, match="shared target"):
        _check_shared_target([SimpleNamespace(id=mid) for mid in ids], {101}, {102})


@pytest.mark.parametrize("flag", ["CI", "PYTEST_XDIST_WORKER"])
def test_staging_guard_excludes_live_in_ci_and_workers(monkeypatch, flag):
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("E2E_STAGING_APPROVED", "1")
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    monkeypatch.setenv(flag, "1")
    with pytest.raises(pytest.skip.Exception, match="excluded from CI"):
        round_context.require_approval("staging")


def test_staging_approval_gate_and_service_comparison_checks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Verify E2E_STAGING_APPROVED, distinct stage channel, wait-tier parsing, and Track 1 checks."""
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    monkeypatch.setattr(round_context, "_evidence_root", lambda _: tmp_path)
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("E2E_STAGING_APPROVED", "1")
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", str(PEER_ID))
    monkeypatch.setenv("E2E_SENDER", str(SENDER_ID))
    monkeypatch.setenv("E2E_TG_API_ID", "12345")
    monkeypatch.setenv("E2E_TG_API_HASH", "synthetic_hash")
    monkeypatch.setenv("E2E_STAGE_CHANNEL", str(PEER_ID))
    monkeypatch.setenv("E2E_MAX_BYTES", "1048576")
    monkeypatch.setenv("E2E_MAX_SECONDS", "60")
    monkeypatch.setenv("E2E_MAX_MESSAGES", "10")
    with pytest.raises(ValueError, match="Distinct staging"):
        round_context.require_approval("staging")

    monkeypatch.setenv("E2E_STAGE_CHANNEL", str(STAGE_PEER_ID))
    monkeypatch.setenv("E2E_STAGING_WAIT_TIERS_S", "-5")
    with pytest.raises(ValueError, match="wait tiers"):
        round_context.require_approval("staging")

    monkeypatch.setenv("E2E_STAGING_WAIT_TIERS_S", "0,60")
    cfg = round_context.require_approval("staging")
    assert cfg["stage_peer_id"] == STAGE_PEER_ID and cfg["wait_tiers"] == [0.0, 60.0]

    # Track 1 comparison checks: valid pair passes; baseline stage write or volume mismatch rejected.
    base = {
        "arm": "baseline_staging_off",
        "task_status": "completed",
        "duplicate_count": 0,
        "target_audit": {"ok": True, "delivered_volumes": ["1", "2"]},
        "stage_audit": {"visible": 0, "records_before_reclaim": 0, "residual_stage_messages": 0},
    }
    cand = {
        "arm": "candidate_staging_on",
        "task_status": "completed",
        "duplicate_count": 0,
        "target_audit": {"ok": True, "delivered_volumes": ["1", "2"]},
        "stage_audit": {"visible": 0, "records_before_reclaim": 0, "residual_stage_messages": 0},
    }
    check_staging_service_comparison([base, cand])
    with pytest.raises(AssertionError, match="touched staging"):
        check_staging_service_comparison([{**base, "stage_audit": {**base["stage_audit"], "visible": 1}}, cand])
    with pytest.raises(AssertionError, match="different volume"):
        check_staging_service_comparison([base, {**cand, "target_audit": {"ok": True, "delivered_volumes": ["1"]}}])
    with pytest.raises(AssertionError, match="residual"):
        check_staging_service_comparison(
            [base, {**cand, "stage_audit": {**cand["stage_audit"], "residual_stage_messages": 1}}]
        )
    retained = dict(visible=1, held=1, records_before_reclaim=1, records_after_reclaim=1, residual_stage_messages=1)
    check_staging_service_comparison([base, {**cand, "stage_audit": retained}], keep_messages=True)
    with pytest.raises(AssertionError, match="residual"):
        check_staging_service_comparison([{**base, "stage_audit": retained}, cand], keep_messages=True)
    with pytest.raises(AssertionError, match="verified inventory"):
        check_staging_service_comparison([base, {**cand, "stage_audit": {**retained, "held": 0}}], keep_messages=True)


async def test_offline_actual_source_deleted_marks_gone_without_blind_reupload(synth_staging_mp4: Path) -> None:
    """Offline proof that an actually deleted stage message produces MessageEmpty -> phase='gone', problem='deleted'."""
    _seed_account()
    _server, client = _make_dual_server(enforce_file_refs=True)
    # Run C2b up to held stage, then directly delete fake stage message and verify Source.run() marks phase='gone'.
    import json

    op = {
        "sender": SENDER_ID,
        "account": 1,
        "target": PEER_ID,
        "peer": STAGE_PEER_ID,
        "media_id": 501,
        "volume": "1.1",
        "binding": "c" * 64,
        "origin": "d" * 64,
        "random_id": 987654321,
        "caption": "#stage_gone_check",
        "created": 1_700_000_000.0,
    }
    state = {
        "stage": op,
        "seal": private_stage.digest(op),
        "deps": [{"task": "t_gone", "token": "tok", "volume": "1.1", "confirmed": False}],
        "phase": "held",
        "mid": 101,
        "source": 101,
        "problem": "",
        "rpc": 0,
        "refreshed": 0,
    }
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO system_settings(key,value,category,updated_at) VALUES(?,?,'_internal',0)",
            (volume_staging.key(op), json.dumps(state)),
        )
    # Stage channel has no message 101 -> channels.GetMessagesRequest returns MessageEmpty!
    doc = await private_stage.Source(client, op).run()
    assert doc is None
    after = volume_staging.read(op)
    assert after["phase"] == "gone" and after["problem"] == "deleted" and after["source"] == 101
    # Cleanup still blocked because dependency is not confirmed!
    with pytest.raises(HTTPException) as exc_info:
        await private_stage_service.review_stage(StageAction(record_id=after["seal"], cleanup=True))
    assert exc_info.value.status_code == 409


@pytest.fixture
def held_trial(tmp_path: Path):
    import json

    _seed_account()
    db = Path(settings.DB_PATH)
    op = {
        "sender": SENDER_ID,
        "account": 1,
        "target": PEER_ID,
        "peer": STAGE_PEER_ID,
        "media_id": 501,
        "volume": "1",
        "binding": "e" * 64,
        "origin": "f" * 64,
        "random_id": 555666777,
        "caption": "#stage_held_trial",
        "created": 1_700_000_000.0,
    }
    state = {
        "stage": op,
        "seal": private_stage.digest(op),
        "deps": [{"task": "t_held", "token": "tok", "volume": "1", "confirmed": True}],
        "phase": "held",
        "mid": 201,
        "source": 201,
        "problem": "",
        "rpc": 0,
        "refreshed": 0,
    }
    history = {
        "volume_history": {
            "f1": {
                "peer": PEER_ID,
                "sender": SENDER_ID,
                "messages": {"1": {"message": {"id": 101, "media_id": 501}}},
            }
        }
    }
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO task_queue(id,status,params_json,account_id,task_type,created_at,updated_at) "
            "VALUES('t_held','completed',?,1,'pikpak_publish',0,0)",
            (json.dumps(history),),
        )
        cur.execute(
            "INSERT INTO system_settings(key,value,category,updated_at) VALUES(?,?,'_internal',0)",
            (volume_staging.key(op), json.dumps(state)),
        )

    evidence = tmp_path / "evidence_held"
    evidence.mkdir(mode=0o700)
    trials = Trials(evidence, db, str(PEER_ID), SENDER_ID, stage=str(STAGE_PEER_ID))
    trial = trials.begin(watermark=100, task="t_held", stage_watermark=200)
    trial.received_peer(PEER_ID, 101)
    trial.received_peer(STAGE_PEER_ID, 201)

    from types import SimpleNamespace as NS

    target_msg = NS(id=101, chat_id=PEER_ID, document=NS(id=501), photo=None, message="[01/01] a.mp4")
    stage_msg = NS(id=201, chat_id=STAGE_PEER_ID, document=NS(id=501), photo=None, message="#stage_held_trial")
    inv = inventory_for(db, "t_held")
    t_rows = [r for r in inv.rows if r.kind == "message"]
    s_rows = [r for r in inv.rows if r.kind == "stage"]
    return trial, op, target_msg, stage_msg, t_rows, s_rows


async def test_trial_held_stage_business_reclaim_and_resume_offline(held_trial) -> None:
    """The reader must never delete stage posts directly."""
    trial, op, target_msg, stage_msg, t_rows, s_rows = held_trial
    trial.confirm(t_rows, [target_msg], stage_rows=s_rows, stage_msgs=[stage_msg])

    # Resume from disk and recover using business retire_stage (never raw delete on stage channel).
    approved = set(trial.approved) | set(trial.approved_stage)
    resumed = Trial.resume(trial.root, trial.db, trial.scope, approved)
    live_msgs: dict[tuple[str, int], Any] = {(str(PEER_ID), 101): target_msg, (str(STAGE_PEER_ID), 201): stage_msg}
    deleted_calls: list[tuple[str, list[int]]] = []
    retired_rows: list[Receipt] = []

    class _MockReader:
        async def resolve_chat(self, chat_ref: str) -> str:
            return chat_ref

        async def get_messages(self, entity: str, ids: list[int]) -> list[Any]:
            return [live_msgs.get((entity, mid)) for mid in ids]

        async def delete_messages(self, entity: str, mids: list[int]) -> None:
            deleted_calls.append((entity, list(mids)))
            for mid in mids:
                live_msgs.pop((entity, mid), None)

    async def retire_stage(row: Receipt, *, remote_absent: bool) -> bool:
        assert not remote_absent and row.peer == str(STAGE_PEER_ID) and row.mid == 201
        retired_rows.append(row)
        live_msgs.pop((str(STAGE_PEER_ID), 201), None)
        with db_cursor(commit=True) as cur:
            cur.execute("DELETE FROM system_settings WHERE key=?", (volume_staging.key(op),))
        return True

    async def confirm_retired(row: Receipt) -> bool:
        return row in retired_rows

    with pytest.raises(RuntimeError, match="business retirement"):
        await resumed.recover(_MockReader())
    assert not deleted_calls and not resumed.ledger.data["retiring"]
    await resumed.recover(_MockReader(), retire_stage=retire_stage, confirm_retired=confirm_retired)
    assert deleted_calls == [(str(PEER_ID), [101])], "Raw delete must target only the target channel"
    assert len(retired_rows) == 1 and retired_rows[0].mid == 201
    assert not live_msgs


@pytest.mark.parametrize("absent", [False, True])
async def test_rebuild_requires_both_approvals_and_durable_retirement(held_trial, monkeypatch, absent):
    import hashlib
    from dataclasses import replace
    from unittest.mock import AsyncMock

    trial, _, target, staged, t_rows, s_rows = held_trial
    server, client = _make_dual_server()
    client.resolve_chat = AsyncMock(side_effect=lambda ref: ref)
    server.messages[101] = target
    staged.out = True
    staged.peer_id = types.PeerChannel(STAGE_CHANNEL_RAW_ID)
    copies = server.channel_messages[STAGE_CHANNEL_RAW_ID]
    copies[201] = staged
    args = trial.root, trial.db, trial.scope
    approved = {
        replace(t_rows[0], run=trial.scope.run, kind="new"): hashlib.sha256(target.message.encode()).hexdigest()
    }
    with pytest.raises(RuntimeError, match="conflicting"):
        await Trial.reconcile(*args, approved, client, quiescent=True)
    stage = replace(s_rows[0], run=trial.scope.run)
    approved[stage] = "invalid"
    with pytest.raises(RuntimeError, match="mismatch"):
        await Trial.reconcile(*args, approved, client, quiescent=True)
    assert not (trial.root / "approved.json").exists()
    approved[stage] = hashlib.sha256(staged.message.encode()).hexdigest()
    await Trial.reconcile(*args, approved, client, quiescent=True)
    resumed = Trial.resume(*args, set(approved))
    if absent:
        copies.clear()

    # Lose the ledger commit after the service and its separate proof both committed.
    commit = resumed.ledger._commit

    def crash():
        if resumed.ledger.data["done"]:
            raise TimeoutError
        commit()

    monkeypatch.setattr(resumed.ledger, "_commit", crash)
    with pytest.raises(TimeoutError):
        await recover_staging_trial(resumed, client, client)
    assert not copies and not volume_staging.records() and server.messages
    proof = trial.root / "retired_201.json"
    saved = proof.read_bytes()
    proof.write_bytes(b"{}")
    with pytest.raises(RuntimeError, match="Missing retirement proof"):
        await recover_staging_trial(Trial.resume(*args, set(approved)), client, client)
    assert server.messages
    proof.write_bytes(saved)
    await recover_staging_trial(Trial.resume(*args, set(approved)), client, client)
    assert not server.messages


async def test_unmatched_stage_send_survives_rebuild_and_resume(held_trial):
    from dataclasses import replace

    trial, op, target, _, t_rows, _ = held_trial
    with db_cursor(commit=True) as cur:
        cur.execute("DELETE FROM system_settings WHERE key=?", (volume_staging.key(op),))
    args = trial.root, trial.db, trial.scope
    approved = {replace(t_rows[0], run=trial.scope.run, kind="new"): "test"}
    with pytest.raises(RuntimeError, match="Unverified stage send"):
        await Trial.reconcile(*args, approved, None, quiescent=True)
    assert not (trial.root / "approved.json").exists()
    with pytest.raises(RuntimeError, match="Unverified stage send"):
        trial.confirm(t_rows, [target])
    trial.confirm(t_rows, [target], stage_reclaimed=True)
    assert Trial.resume(*args, set(approved)).reclaimed_ids == {201}
    trial.received_stage(202)
    with pytest.raises(RuntimeError, match="Unverified stage send"):
        Trial.resume(*args, set(approved))
    with pytest.raises(RuntimeError, match="Unverified stage send"):
        await trial.recover(None)


async def test_service_stage_recovery_needs_inventory_even_without_wire_log(held_trial):
    trial, _, target, staged, t_rows, s_rows = held_trial
    trials = Trials(trial.root.parent, trial.db, str(PEER_ID), SENDER_ID, stage=str(STAGE_PEER_ID))
    arm = trials.begin(100, task=trial.scope.task, stage_watermark=200, service=True)
    with pytest.raises(RuntimeError, match="Unverified stage inventory"):
        arm.confirm(t_rows, [target], service=True)
    arm.confirm(t_rows, [target], service=True, reopening=True, stage_rows=s_rows, stage_msgs=[staged])
    approved = set(arm.approved) | set(arm.approved_stage)
    resumed = Trial.resume(arm.root, arm.db, arm.scope, approved)
    assert resumed.observed_stage == {201}
    assert not (arm.root / "stage_sends.jsonl").exists()
    with pytest.raises(RuntimeError, match="business retirement"):
        await trials.cleanup(None, keep=False)
    await trials.cleanup(None, keep=True)
    assert (arm.db.parent / "retain").exists()


async def test_staging_production_arm_dual_watermark_and_reclaim_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Offline contract check for Track 1 run_staging_production_arm (zero-stage baseline + candidate audit)."""
    import json
    from contextlib import asynccontextmanager
    from types import SimpleNamespace as NS

    from e2e_live.harness import publish_submission, service_arm

    _seed_account()
    db = Path(settings.DB_PATH)
    evidence = tmp_path / "arm_evidence"
    evidence.mkdir(mode=0o700)
    token = "a1b2c3d4e5f6"
    history = {
        "volume_history": {
            "f_sample": {
                "peer": PEER_ID,
                "sender": SENDER_ID,
                "messages": {
                    "1": {"message": {"id": 101, "media_id": 601}},
                    "2": {"message": {"id": 102, "media_id": 602}},
                },
            }
        }
    }
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO task_queue(id,status,params_json,account_id,task_type,created_at,updated_at) "
            "VALUES('t_arm','completed',?,1,'pikpak_publish',0,0)",
            (json.dumps(history),),
        )

    log_path = tmp_path / "server_stdout.log"
    log_path.write_text(
        "fMP4 part=1 result=ok source_B=1000 sent_B=900 ack_B=900 repair_B=0 thumb_B=0 evicted_unused_B=0\n"
        "fMP4 part=2 result=ok source_B=1000 sent_B=900 ack_B=900 repair_B=0 thumb_B=0 evicted_unused_B=0\n"
        "fMP4 proxy source_B=2300 ranges=3 served_B=3100 unused_B=0 source_repeat_B=0\n",
        encoding="utf-8",
    )
    target_msgs = [
        NS(
            id=101,
            chat_id=PEER_ID,
            document=NS(id=601),
            video=NS(id=601),
            photo=None,
            message=f"[01/02] staging.mp4\n#{token}_1",
        ),
        NS(
            id=102,
            chat_id=PEER_ID,
            document=NS(id=602),
            video=NS(id=602),
            photo=None,
            message=f"[02/02] staging.mp4\n#{token}_2",
        ),
    ]
    deleted: list[int] = []

    class _FakeReader:
        async def resolve_chat(self, ref: str) -> str:
            return ref

        async def max_message_id(self, entity: str) -> int:
            return 200 if entity == str(STAGE_PEER_ID) else 100

        async def collect_messages_after(self, entity: str, watermark: int) -> list[Any]:
            return [] if entity == str(STAGE_PEER_ID) else list(target_msgs)

        async def get_messages(self, entity: str, ids: list[int]) -> list[Any]:
            by_id = {m.id: m for m in target_msgs if m.id not in deleted}
            return [by_id.get(i) for i in ids] if entity == str(PEER_ID) else [None for _ in ids]

        async def delete_messages(self, entity: str, mids: list[int]) -> None:
            assert entity == str(PEER_ID)
            deleted.extend(mids)

    class _FakeApi:
        def wait_terminal(self, task_id: str, timeout: float = 0, checkpoint=None) -> dict[str, Any]:
            if checkpoint:
                checkpoint()
            return {"id": task_id, "status": "completed"}

        def get(self, path: str) -> Any:
            return NS(json=list)

    server = NS(
        log_path=log_path,
        child_env_snapshot={"MAX_FILE_SIZE_MB": "8", "PREMIUM_MAX_FILE_SIZE_MB": "12"},
        stop=lambda: None,
    )

    @asynccontextmanager
    async def fake_isolated_service(_cfg, _host, _flags, _scratch):
        yield server, _FakeApi(), db, 1, _FakeReader(), str(PEER_ID), 100

    monkeypatch.setattr(service_arm, "isolated_service", fake_isolated_service)
    monkeypatch.setattr(
        service_arm,
        "_authorized_sample",
        lambda _api, _dir: {
            "file_id": "f_sample",
            "name": "staging.mp4",
            "size_bytes": 12 * 1024 * 1024,
            "parent_id": "folder_1",
        },
    )

    def fake_submit(_api, _srv, trials_obj, watermark, _payload, _budget, *, stage_watermark):
        assert stage_watermark == 200
        return trials_obj.begin(watermark, task="t_arm", account=1, service=True, stage_watermark=stage_watermark)

    monkeypatch.setattr(publish_submission, "submit", fake_submit)

    for k, v in dict(
        MAX_BYTES=str(200 * 1024**2),
        MAX_SECONDS="120",
        MAX_MESSAGES="50",
        MAX_EDITS="20",
        SERVICE_ARM_BYTES=str(60 * 1024**2),
    ).items():
        monkeypatch.setenv("E2E_" + k, v)
    cfg = round_context.RoundConfig(
        {
            "target": str(PEER_ID),
            "domain": "staging",
            "stage": str(STAGE_PEER_ID),
            "stage_peer_id": STAGE_PEER_ID,
            "delay_tiers": [0.0],
            "wait_tiers": [0.0],
            "peer_id": PEER_ID,
            "sender": SENDER_ID,
            "api_id": 1,
            "api_hash": "synthetic_hash",
            "pikpak_dir": "/synthetic",
        }
    )
    with cfg.budget:
        report = await service_arm.run_staging_production_arm(
            cfg, "127.0.0.1", "candidate_staging_on", {"PIKPAK_FMP4_STAGING": "true"}, evidence, tmp_path / "sc"
        )
    assert_report_sanitized(report, FORBIDDEN_SECRETS)
    assert report["task_status"] == "completed"
    assert report["natural_staging_observed"] is False and report["sample_insufficient"] is True
    assert report["stage_audit"]["visible"] == 0 and report["stage_audit"]["residual_stage_messages"] == 0
    assert sorted(deleted) == [101, 102]
