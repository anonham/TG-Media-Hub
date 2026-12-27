"""Offline full-stack acceptance regressions for #105 (mixed-batch fault drills, rollback,
net-traffic accounting, formal-artifact runners, and item-by-item enablement decisions).

Runs in ordinary CI with synthetic media, loopback HTTP Range servers, in-memory dual-channel
``FakeMtprotoServer``, and isolated SQLite databases. Zero real Telegram or PikPak calls.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import patch

import pytest
from e2e_live.harness import env_gate, formal_artifact, round_context
from e2e_live.harness.batch_expectations import (
    check_batch_scenario,
    check_batch_service_comparison,
    check_enablement_matrix,
)
from e2e_live.harness.fake_telegram import (
    CHANNEL_RAW_ID,
    PEER_ID,
    SENDER_ID,
    STAGE_CHANNEL_RAW_ID,
    STAGE_PEER_ID,
    FakeMtprotoServer,
    FakeTelethonClient,
)
from e2e_live.harness.mixed_batch import (
    build_batch_summary,
    generate_batch_samples,
    run_e1_mixed_lifecycle,
    run_e2_edge_deliveries,
    run_e3_cancel_and_incomplete,
    run_e4_local_vs_global,
    run_e5_switch_off_rollback,
    run_e6_cleanup_retry_modes,
    run_e7_combined_comparison,
)
from e2e_live.harness.mixed_batch_support import seed_account_row
from e2e_live.harness.reporting import assert_report_sanitized
from e2e_live.harness.traffic_eval import (
    BASE_RECOVERY_KEY,
    CAPABILITY_KEYS,
    CapabilityDecision,
    DeliveryArmAccounting,
    archived_prior_pr_baseline,
    build_enablement_matrix,
    compare_delivery_arms,
)

from app.config import settings


@pytest.fixture(scope="module")
def offline_batch_samples(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    return generate_batch_samples(tmp_path_factory.mktemp("offline_batch_samples"), live=False)


def _make_dual_client(*, enforce_refs: bool = True) -> tuple[FakeMtprotoServer, FakeTelethonClient]:
    server = FakeMtprotoServer(
        channel_id=CHANNEL_RAW_ID,
        stage_channel_id=STAGE_CHANNEL_RAW_ID,
        enforce_file_refs=enforce_refs,
    )
    client = FakeTelethonClient(server, sender_id=SENDER_ID)
    seed_account_row(Path(settings.DB_PATH), account_id=1, sender_id=SENDER_ID)
    return server, client


async def test_e1_mixed_batch_core_lifecycle_offline(offline_batch_samples) -> None:
    server, client = _make_dual_client(enforce_refs=True)

    async def reconnect() -> FakeTelethonClient:
        return FakeTelethonClient(server, sender_id=SENDER_ID)

    rec = await run_e1_mixed_lifecycle(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
        reconnect_client_fn=reconnect,
        verify_download=True,
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])
    assert pub["media_integrity"] and pub["media_integrity"][0]["ok"] is True
    assert pub["stages"]["post_cleanup"]["cleanup_retry_resolved"] == 2
    assert pub["stages"]["post_cleanup"]["cloud"]["archived_files"] == ["file_later", "file_mid", "file_ok"]


async def test_e2_edit_refusal_unfinished_dir_and_unknown_receipt_offline(offline_batch_samples) -> None:
    _server, client = _make_dual_client(enforce_refs=False)
    rec = await run_e2_edge_deliveries(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])


async def test_e3_cancel_preserves_messages_and_incomplete_evidence_offline(offline_batch_samples) -> None:
    _server, client = _make_dual_client(enforce_refs=False)
    rec = await run_e3_cancel_and_incomplete(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])


async def test_e4_local_vs_global_failure_offline(offline_batch_samples) -> None:
    _server, client = _make_dual_client(enforce_refs=False)
    rec = await run_e4_local_vs_global(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])


async def test_e5_switch_off_rollback_compat_offline(offline_batch_samples) -> None:
    server, client = _make_dual_client(enforce_refs=True)

    async def reconnect() -> FakeTelethonClient:
        assert settings.PIKPAK_FMP4_SPLIT_FANOUT == 0
        assert settings.PIKPAK_FMP4_SIZING == settings.PIKPAK_FMP4_EARLY_CLOSE == "off"
        assert not (settings.PIKPAK_FMP4_CONTINUOUS or settings.PIKPAK_FMP4_REUSE_INPUT)
        assert not (settings.PIKPAK_FMP4_STAGING or settings.PIKPAK_FMP4_PREFIX_REPAIR)
        return FakeTelethonClient(server, sender_id=SENDER_ID)

    rec = await run_e5_switch_off_rollback(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
        reconnect_client_fn=reconnect,
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])


async def test_e6_cleanup_archive_and_delete_retry_offline(offline_batch_samples) -> None:
    _server, client = _make_dual_client(enforce_refs=False)
    rec = await run_e6_cleanup_retry_modes(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])


async def test_e7_combined_switches_ab_comparison_offline(offline_batch_samples) -> None:
    _server, client = _make_dual_client(enforce_refs=False)
    rec = await run_e7_combined_comparison(
        client=client,
        target_peer_id=PEER_ID,
        stage_peer_id=STAGE_PEER_ID,
        samples=offline_batch_samples,
        evidence_tier="offline_simulated",
        commit="a" * 40,
        artifact_id="offline-synthetic",
    )
    pub = rec.to_public_dict()
    check_batch_scenario(pub)
    assert_report_sanitized(pub, [str(PEER_ID), str(STAGE_PEER_ID), str(SENDER_ID)])
    # Continuous read must reduce FFmpeg starts on the audio-free TS while keeping MP4/MKV on fallback!
    assert (
        pub["stages"]["candidate_fanout3_continuous"]["ffmpeg_starts"]
        < pub["stages"]["baseline_all_off"]["ffmpeg_starts"]
    )
    summary = build_batch_summary([pub])
    assert summary["passed"] == 1 and summary["total_duplicates"] == 0
    for arm in pub["comparison_arms"]:
        stage = pub["stages"][arm["arm"]]
        counters = stage["proxy_per_file"]
        assert set(counters) == {"file_mp4", "file_ts", "file_mkv"}
        assert arm["proxy_served_bytes"] == sum(c["served_B"] for c in counters.values())
        assert arm["pikpak_unused_prefetch_bytes"] == sum(c["unused_B"] for c in counters.values())
        assert arm["tg_upload_confirmed_bytes"] == stage["rpc"]["raw_part_confirmed_bytes"] > 0
    assert all(delta["weighted_overall_benefit"] is None for delta in pub["comparisons"])
    with pytest.raises(AssertionError, match="missing baseline"):
        check_batch_scenario({**pub, "comparison_arms": pub["comparison_arms"][:-1]})
    pub["stages"]["baseline_all_off"]["delivery_scope"]["file_mp4"][0]["end_sec"] -= 1
    with pytest.raises(AssertionError, match="discontinuous"):
        check_batch_scenario(pub)


def test_traffic_eval_invariants_and_decision_matrix() -> None:
    fp = "b" * 64
    base = DeliveryArmAccounting(
        arm="baseline",
        mode="formal_artifact",
        commit="1" * 40,
        artifact_id="img-1",
        switches={"PIKPAK_FMP4_CONTINUOUS": False},
        sample_count=3,
        complete=True,
        delivery_fingerprint=fp,
        pikpak_source_bytes=10_000,
        tg_upload_requested_bytes=12_000,
        tg_upload_confirmed_bytes=10_000,
        verification_download_bytes=5_000,
        wire_bytes=None,
        elapsed_seconds=100.0,
    )
    cand = DeliveryArmAccounting(
        arm="candidate",
        mode="formal_artifact",
        commit="1" * 40,
        artifact_id="img-1",
        switches={"PIKPAK_FMP4_CONTINUOUS": True},
        sample_count=3,
        complete=True,
        delivery_fingerprint=fp,
        pikpak_source_bytes=8_000,
        tg_upload_requested_bytes=10_800,
        tg_upload_confirmed_bytes=10_000,
        verification_download_bytes=5_000,
        wire_bytes=None,
        elapsed_seconds=85.0,
    )
    delta = compare_delivery_arms(base, cand, applicable_sample_ratio=0.5)
    assert delta["pikpak"]["source_bytes"]["saved"] == 2_000
    assert delta["pikpak"]["source_bytes"]["denominator"] == 10_000
    assert delta["telegram"]["upload_requested_bytes"]["saved"] == 1_200
    assert delta["telegram"]["upload_confirmed_bytes"]["saved"] == 0
    assert delta["wire_traffic"]["measured"] is False and delta["wire_traffic"]["wire_bytes"] is None
    assert delta["weighted_overall_benefit"]["weighted_pikpak_source_saving"] == pytest.approx(0.1)

    # Reject incomplete, undelivered, duplicated, mismatched mode/fingerprint arms.
    for bad_kwargs in (
        {"complete": False},
        {"undelivered_s": 0.5},
        {"duplicate_messages": 1},
        {"mode": "real_fault_injected"},
        {"delivery_fingerprint": "c" * 64},
    ):
        bad = DeliveryArmAccounting(**{**cand.to_public_dict(), **bad_kwargs})
        with pytest.raises(ValueError, match=r"incomplete|undelivered|duplicate|observation modes|scope fingerprint"):
            compare_delivery_arms(base, bad)

    # Full 7 + 1 enablement matrix validation.
    decisions = [
        CapabilityDecision(
            capability=key,
            switch=key,
            current_default="off",
            recommended_verdict="explicit_opt_in" if key == "PIKPAK_FMP4_STAGING" else "keep_off",
            recommended_default="off",
            applicable_scope="fmp4 queue",
            evidence_sources=["#105"],
            formal_artifact_evidence="tested",
            fault_injection_evidence="tested",
            offline_simulation_evidence="tested",
            inferences=[],
            uncovered_gaps=[],
            known_risks=[],
            rollback_path="set env off and restart",
        )
        for key in (*CAPABILITY_KEYS, BASE_RECOVERY_KEY)
    ]
    matrix = build_enablement_matrix(decisions)
    check_enablement_matrix(matrix)

    # Staging must NEVER be default_enable.
    bad_stage = CapabilityDecision(
        capability="Private staging",
        switch="PIKPAK_FMP4_STAGING",
        current_default="false",
        recommended_verdict="default_enable",
        recommended_default="true",
        applicable_scope="all",
        evidence_sources=["#103"],
        formal_artifact_evidence="none",
        fault_injection_evidence="tested",
        offline_simulation_evidence="tested",
        inferences=[],
        uncovered_gaps=[],
        known_risks=[],
        rollback_path="set false",
    )
    with pytest.raises(ValueError, match="default_enable"):
        bad_stage.validate()

    prior = archived_prior_pr_baseline()
    assert prior["pr_b_102"]["issue_state"] == "open" and prior["pr_d_104"]["pr"] == 118


def test_formal_artifact_helpers_and_docker_server_contract(tmp_path, monkeypatch) -> None:
    assert formal_artifact.parse_docker_mem_bytes("196.5MiB / 1.5GiB") == round(196.5 * 1024**2)
    assert formal_artifact.parse_docker_mem_bytes("1.25GiB / 2GiB") == round(1.25 * 1024**3)
    assert formal_artifact.parse_docker_mem_bytes("invalid") is None

    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("E2E_BATCH_APPROVED", "1")
    monkeypatch.setenv("E2E_SENDER", "72")
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", str(PEER_ID))
    monkeypatch.setenv("E2E_STAGE_CHANNEL", str(STAGE_PEER_ID))
    monkeypatch.setenv("E2E_TG_API_ID", "1")
    monkeypatch.setenv("E2E_TG_API_HASH", "synthetic")
    monkeypatch.setenv("E2E_TG_BOT_TOKENS", "1:synthetic")

    from e2e_live.harness import scratch_env

    scratch = tmp_path / "scratch"
    scratch_env.new_database(scratch)
    monkeypatch.setattr(formal_artifact, "_local_docker_env", lambda: {"DOCKER_HOST": "unix:///fake"})
    monkeypatch.setattr(formal_artifact, "_daemon_id", lambda _env: "synthetic-daemon")
    monkeypatch.setattr(formal_artifact, "_prepare_mount", lambda *_args: None)
    monkeypatch.setattr(formal_artifact.evidence, "replace_record", lambda path, record: path.touch())
    calls: list[list[str]] = []

    def fake_run(cmd, **_kw):
        calls.append(list(cmd))
        if cmd[:2] == ["docker", "stats"]:
            return NS(returncode=0, stdout="210.0MiB / 1.5GiB\n", stderr="")
        if cmd[:2] == ["docker", "logs"]:
            return NS(returncode=0, stdout=b"fMP4 proxy source_B=10 ranges=1\n", stderr=b"")
        return NS(returncode=0, stdout="b" * 64 if cmd[1] == "create" else "", stderr="")

    with patch.object(subprocess, "run", side_effect=fake_run):
        srv = formal_artifact.DockerCandidateServer(
            "tg-media-hub:candidate",
            "sha256:" + "a" * 64,
            scratch,
            18500,
            "127.0.0.1",
            feature_flags={"PIKPAK_FMP4_SPLIT_FANOUT": "3"},
            domain="batch",
        )
        srv.start()
        assert srv.sample_rss() == 210 * 1024**2
        srv.stop()
        assert srv.peak_rss_bytes == 210 * 1024**2
        assert "fMP4 proxy" in srv.log_path.read_text(encoding="utf-8")
        run_cmd = calls[0]
        assert run_cmd[:3] == ["docker", "create", "--pull=never"]
        assert run_cmd[-1] == "sha256:" + "a" * 64
        assert calls[1] == ["docker", "start", "b" * 64]
        assert "127.0.0.1:18500:8500" in run_cmd
        assert "no-new-privileges:true" in run_cmd


def test_batch_approval_gate_and_service_comparison_checks(monkeypatch) -> None:
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("PYTEST_XDIST_WORKER", raising=False)
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("E2E_BATCH_APPROVED", "1")
    monkeypatch.setenv("E2E_SENDER", "72")
    monkeypatch.setenv("E2E_TG_API_ID", "1")
    monkeypatch.setenv("E2E_TG_API_HASH", "synthetic")
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", str(PEER_ID))
    monkeypatch.delenv("E2E_STAGE_CHANNEL", raising=False)
    # Batch domain requires a distinct staging channel!
    with pytest.raises(ValueError, match="Distinct staging channel"):
        round_context.require_approval("batch")


def test_batch_comparison_needs_identical_source_scope() -> None:
    arm_a = {
        "arm": "baseline_all_off",
        "task_status": "completed",
        "duplicate_count": 0,
        "batch_audit_ok": True,
        "stage_audit": {"residual_stage_messages": 0},
        "batch_identity_sha256": "d" * 64,
        "delivered_map": {"f1": ["1", "2"], "f2": ["1", "2"]},
    }
    arm_b = {**arm_a, "arm": "candidate_recommended"}
    assert check_batch_service_comparison([arm_a, arm_b]) is False
    with pytest.raises(AssertionError, match="mismatched"):
        check_batch_service_comparison([arm_a, {**arm_b, "delivered_map": {"f1": ["1"]}}])
    with pytest.raises(AssertionError, match="identical remote batch identity"):
        check_batch_service_comparison([arm_a, {**arm_b, "batch_identity_sha256": "e" * 64}])


def test_option_a_production_defaults_and_explicit_zero_rollback(tmp_path) -> None:
    """Verify Option A production defaults and ensure explicit PIKPAK_FMP4_SPLIT_FANOUT=0 rollback works."""
    import json
    import sys

    root = Path(__file__).resolve().parents[2]
    app_dir = tmp_path / "app"
    app_dir.mkdir()
    (app_dir / "config.py").write_bytes((root / "app/config.py").read_bytes())
    probe = (
        "import json; from app.config import settings as s; "
        "print(json.dumps({"
        "'fanout': s.PIKPAK_FMP4_SPLIT_FANOUT, "
        "'continuous': s.PIKPAK_FMP4_CONTINUOUS, "
        "'sizing': s.PIKPAK_FMP4_SIZING, "
        "'early_close': s.PIKPAK_FMP4_EARLY_CLOSE, "
        "'reuse_input': s.PIKPAK_FMP4_REUSE_INPUT, "
        "'prefix_repair': s.PIKPAK_FMP4_PREFIX_REPAIR, "
        "'staging': s.PIKPAK_FMP4_STAGING"
        "}))"
    )
    base_env = env_gate.isolated_env()
    defaults = json.loads(
        subprocess.check_output([sys.executable, "-c", probe], cwd=tmp_path, env=base_env, text=True).strip()
    )
    assert defaults == {
        "fanout": 3,
        "continuous": True,
        "sizing": "observe",
        "early_close": "off",
        "reuse_input": False,
        "prefix_repair": False,
        "staging": False,
    }

    # Explicit zero/false rollback must NOT fall back to default 3 / True.
    rollback_env = dict(base_env, PIKPAK_FMP4_SPLIT_FANOUT="0", PIKPAK_FMP4_CONTINUOUS="false")
    rolled = json.loads(
        subprocess.check_output([sys.executable, "-c", probe], cwd=tmp_path, env=rollback_env, text=True).strip()
    )
    assert rolled["fanout"] == 0 and rolled["continuous"] is False

    # Invalid fanout values must fail fast on import.
    for bad in ("1", "5", "abc"):
        res = subprocess.run(
            [sys.executable, "-c", "import app.config"],
            cwd=tmp_path,
            env=dict(base_env, PIKPAK_FMP4_SPLIT_FANOUT=bad),
            capture_output=True,
        )
        assert res.returncode != 0


def test_delivery_journal_multi_file_reclaimed_stage_ids_validation(tmp_path) -> None:
    """Multi-file batches retiring >1 stage copies must supply the exact observed stage ID set."""
    from e2e_live.harness.delivery_journal import Trial
    from e2e_live.harness.round_cleanup import Scope

    scope = Scope("run", "task", 1, SENDER_ID, str(PEER_ID), str(STAGE_PEER_ID))
    trial = Trial(tmp_path / "trial", tmp_path / "db.sqlite", scope, watermark=10, stage_watermark=50)
    trial.received_stage(51)
    trial.received_stage(52)

    # Without explicit reclaimed_ids, >1 observed stage copies must fail closed.
    with pytest.raises(RuntimeError, match="Ambiguous stage retirement"):
        trial._validate_stage_confirm([], [], service=False, setup=False, reclaimed=True)

    # Partial, extra, or <= stage_watermark sets must be rejected.
    for bad_ids in ({51}, {51, 52, 53}, {50, 51}):
        with pytest.raises(RuntimeError, match="Ambiguous stage retirement"):
            trial._validate_stage_confirm([], [], service=False, setup=False, reclaimed=True, reclaimed_ids=bad_ids)

    # Exact observed set passes cleanly.
    assert (
        trial._validate_stage_confirm([], [], service=False, setup=False, reclaimed=True, reclaimed_ids={51, 52}) == {}
    )
