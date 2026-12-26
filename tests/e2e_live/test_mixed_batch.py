"""Mixed-batch (#105) live acceptance suite: comprehensive fault drills, rollback & formal artifact comparison.

STRICTLY GATED:
- Skipped by default in ordinary pytest and CI (`tests/e2e_live/conftest.py`).
- Requires explicit process-level `E2E_LIVE=1` and `E2E_BATCH_APPROVED=1` authorization,
  two distinct private broadcast channels (`E2E_LIVE_TARGET_CHAT` + `E2E_STAGE_CHANNEL`),
  and explicit test configuration (`--e2e-config` loads `tests/e2e_live/.env`).
- Never runs without explicit user authorization for the round.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path
from typing import Any

import pytest
from telethon import TelegramClient

from e2e_live.harness import env_gate
from e2e_live.harness import tg_reader as tg_reader_mod
from e2e_live.harness.batch_coverage import load_batch_manifest
from e2e_live.harness.batch_expectations import check_batch_scenario, check_batch_service_comparison
from e2e_live.harness.formal_artifact import prepare_nodev_venv, verify_docker_image_archive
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
from e2e_live.harness.reporting import write_sanitized_report
from e2e_live.harness.round_budget import reserve_wire
from e2e_live.harness.round_context import (
    RoundConfig,
    batch_fault_group,
    forbidden_secrets,
    guard,
    open_sender,
    require_approval,
)
from e2e_live.harness.service_arm import run_batch_production_arm

pytestmark = [pytest.mark.e2e_live, pytest.mark.asyncio]


def _head_commit() -> str:
    res = subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(env_gate.REPO_ROOT), capture_output=True, text=True)
    return res.stdout.strip() if res.returncode == 0 else "unknown"


@pytest.fixture(scope="module")
def batch_config() -> RoundConfig:
    return require_approval("batch")


@pytest.fixture(scope="module")
def batch_samples(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Path]:
    return generate_batch_samples(tmp_path_factory.mktemp("batch_live_samples"), live=True)


async def test_batch_fault_mixed_lifecycle_and_recovery(batch_config, batch_samples, monkeypatch) -> None:
    """Group E-G1: E1 mixed-batch core lifecycle, E2 edit/dir/unknown receipts, E3 cancel & incomplete evidence."""
    cfg = batch_config
    async with batch_fault_group(cfg, monkeypatch, "batch_lifecycle", "mixed_lifecycle") as (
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
            sender = await open_sender(scratch, cfg, model="tg-hub-batch-sender-reconnected")
            senders.push_async_callback(tg_reader_mod.bounded_close, sender.disconnect)
            return sender

        for runner, kwargs in (
            (run_e1_mixed_lifecycle, {"reconnect_client_fn": reconnect_sender, "verify_download": True}),
            (run_e2_edge_deliveries, {}),
            (run_e3_cancel_and_incomplete, {}),
        ):
            reserve_wire("checkpoint")
            t_wm = await reader.max_message_id(cfg["peer_id"])
            s_wm = await reader.max_message_id(cfg["stage_peer_id"])
            rec = await runner(
                client=sender,
                target_peer_id=cfg["peer_id"],
                stage_peer_id=cfg["stage_peer_id"],
                samples=batch_samples,
                evidence_tier="real_fault_injected",
                reader_client=reader._client,
                target_wm=t_wm,
                stage_wm=s_wm,
                trial=trials.begin(t_wm, stage_watermark=s_wm),
                **kwargs,
            )
            pub = rec.to_public_dict()
            records.append(pub)
            check_batch_scenario(pub)


async def test_batch_fault_global_vs_local_and_rollback(batch_config, batch_samples, monkeypatch) -> None:
    """Group E-G2: E4 local vs global failure, E5 disable-all-switches rollback, E6 archive/delete cleanup retry."""
    cfg = batch_config
    async with batch_fault_group(cfg, monkeypatch, "batch_global_rollback", "global_and_rollback") as (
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
            sender = await open_sender(scratch, cfg, model="tg-hub-batch-rollback-reconnected")
            senders.push_async_callback(tg_reader_mod.bounded_close, sender.disconnect)
            return sender

        def new_trial(twm: int, swm: int) -> Any:
            return trials.begin(twm, stage_watermark=swm)

        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_e4 = await run_e4_local_vs_global(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            samples=batch_samples,
            evidence_tier="real_fault_injected",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial_factory=new_trial,
        )
        records.append(rec_e4.to_public_dict())
        check_batch_scenario(records[-1])

        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_e5 = await run_e5_switch_off_rollback(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            samples=batch_samples,
            evidence_tier="real_fault_injected",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial=trials.begin(t_wm, stage_watermark=s_wm),
            reconnect_client_fn=reconnect_sender,
        )
        records.append(rec_e5.to_public_dict())
        check_batch_scenario(records[-1])

        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_e6 = await run_e6_cleanup_retry_modes(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            samples=batch_samples,
            evidence_tier="real_fault_injected",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial_factory=new_trial,
        )
        records.append(rec_e6.to_public_dict())
        check_batch_scenario(records[-1])


async def test_batch_fault_combined_ab_comparison(batch_config, batch_samples, monkeypatch) -> None:
    """Group E-G3: E7 combined-switch A/B traffic comparison on identical heterogeneous 3-file batch."""
    cfg = batch_config
    commit = _head_commit()
    async with batch_fault_group(cfg, monkeypatch, "batch_combined_ab", "combined_comparison") as (
        _scratch,
        sender,
        reader,
        _target_peer,
        _stage_peer,
        trials,
        records,
        _senders,
    ):
        reserve_wire("checkpoint")
        t_wm = await reader.max_message_id(cfg["peer_id"])
        s_wm = await reader.max_message_id(cfg["stage_peer_id"])
        rec_e7 = await run_e7_combined_comparison(
            client=sender,
            target_peer_id=cfg["peer_id"],
            stage_peer_id=cfg["stage_peer_id"],
            samples=batch_samples,
            evidence_tier="real_fault_injected",
            commit=commit,
            artifact_id=f"source-{commit[:12]}",
            reader_client=reader._client,
            target_wm=t_wm,
            stage_wm=s_wm,
            trial_factory=lambda twm, swm: trials.begin(twm, stage_watermark=swm),
        )
        records.append(rec_e7.to_public_dict())
        check_batch_scenario(records[-1])
        write_sanitized_report(
            cfg.root / "batch_fault_summary.json",
            {"group": "combined_comparison", "summary": build_batch_summary(records)},
            forbidden_secrets(cfg),
        )


async def test_batch_production_artifact_compare(batch_config) -> None:
    """Track 1: Uninstrumented formal candidate artifact comparison on isolated PikPak batch samples.

    Process-level mode selectors (default: uninstrumented source):
    - ``E2E_BATCH_ARTIFACT_MODE=docker`` + ``E2E_BATCH_DOCKER_IMAGE=<ref>``: audits image archive via
      ``scripts/check_production.py`` and runs unmodified candidate container with container RSS sampling.
    - ``E2E_BATCH_ARTIFACT_MODE=nodev_source``: builds/verifies isolated ``--no-dev`` venv and launches ``run.py``.
    - ``E2E_BATCH_MANIFEST``: absolute JSON file alongside the approved local synthetic originals.
    - ``E2E_BATCH_SAMPLES=a.mp4,b.ts``: optional explicit basename subset of that manifest.
    - ``E2E_BATCH_VERIFY_DOWNLOADS=1`` verifies candidate Documents. Baseline downloads additionally require
      ``E2E_BATCH_VERIFY_BASELINE_DOWNLOADS=1``. Each unverified arm requires independent manifest volume keys.
    """
    cfg = batch_config
    if cfg.budget.arm_bytes <= 0 or env_gate.capture_mode():
        raise ValueError("Explicit service arm allowance and disabled capture required")
    if not cfg["pikpak_dir"]:
        pytest.skip("E2E_LIVE_PIKPAK_REMOTE_DIR required for formal batch comparison")
    evidence = cfg.root
    host = env_gate.server_host()
    artifact_mode = os.environ.get("E2E_BATCH_ARTIFACT_MODE", "source").strip().lower() or "source"
    if artifact_mode not in ("source", "nodev_source", "docker"):
        raise ValueError("Invalid E2E_BATCH_ARTIFACT_MODE")
    raw_samples = os.environ.get("E2E_BATCH_SAMPLES", "").strip()
    sample_names = [s.strip() for s in raw_samples.split(",")] if raw_samples else None
    downloads = set()
    if os.environ.get("E2E_BATCH_VERIFY_DOWNLOADS", "").strip() == "1":
        downloads.add("candidate_recommended")
        if os.environ.get("E2E_BATCH_VERIFY_BASELINE_DOWNLOADS", "").strip() == "1":
            downloads.add("baseline_all_off")
    manifest = load_batch_manifest(
        Path(os.environ.get("E2E_BATCH_MANIFEST", "").strip()), sample_names, downloads=downloads
    )

    python_exe: Path | None = None
    image_ref = os.environ.get("E2E_BATCH_DOCKER_IMAGE", "").strip()
    image_digest = ""
    if artifact_mode == "nodev_source":
        python_exe, _py_ver = prepare_nodev_venv(env_gate.REPO_ROOT / "tests/tmp/nodev_prod_venv")
    elif artifact_mode == "docker":
        if not image_ref:
            raise ValueError("E2E_BATCH_DOCKER_IMAGE required when E2E_BATCH_ARTIFACT_MODE=docker")
        tar_path = evidence / "candidate_image_audit.tar"
        try:
            image_digest = verify_docker_image_archive(image_ref, tar_path)
        finally:
            tar_path.unlink(missing_ok=True)

    arms = (
        (
            "baseline_all_off",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "0",
                "PIKPAK_FMP4_SIZING": "off",
                "PIKPAK_FMP4_EARLY_CLOSE": "off",
                "PIKPAK_FMP4_CONTINUOUS": "false",
                "PIKPAK_FMP4_REUSE_INPUT": "false",
                "PIKPAK_FMP4_PREFIX_REPAIR": "false",
                "PIKPAK_FMP4_STAGING": "false",
            },
        ),
        (
            "candidate_recommended",
            {
                "PIKPAK_FMP4_SPLIT_FANOUT": "3",
                "PIKPAK_FMP4_SIZING": "observe",
                "PIKPAK_FMP4_EARLY_CLOSE": "off",
                "PIKPAK_FMP4_CONTINUOUS": "true",
                "PIKPAK_FMP4_REUSE_INPUT": "false",
                "PIKPAK_FMP4_PREFIX_REPAIR": "false",
                "PIKPAK_FMP4_STAGING": "false",
            },
        ),
    )

    arm_reports: list[dict[str, Any]] = []
    keep_last = env_gate.keep_messages()
    with guard(cfg):
        for idx, (name, flags) in enumerate(arms):
            cfg.budget.reserve()
            arm_reports.append(
                await run_batch_production_arm(
                    cfg,
                    host,
                    name,
                    flags,
                    evidence,
                    evidence / f"scratch_prod_{name}",
                    manifest=manifest,
                    sample_names=list(manifest),
                    artifact_mode=artifact_mode,
                    python_exe=python_exe,
                    docker_image_ref=image_ref,
                    docker_image_digest=image_digest,
                    verify_downloads=name in downloads,
                    keep_messages=keep_last and idx == len(arms) - 1,
                )
            )
    coverage_verified = check_batch_service_comparison(arm_reports)
    write_sanitized_report(
        evidence / "batch_source_comparison.json",
        {
            "group": "formal_artifact_compare",
            "artifact_mode": artifact_mode,
            "docker_image_digest": image_digest or None,
            "arms": arm_reports,
            "delivery_comparison": "verified" if coverage_verified else "unverified",
            "summary": build_batch_summary([], service_arms=arm_reports),
        },
        forbidden_secrets(cfg),
    )
