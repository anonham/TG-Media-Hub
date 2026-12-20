"""PR B (#102) live acceptance suite: prefix repair, input reuse, and unknown receipts.

STRICTLY GATED:
- Skipped by default in ordinary pytest and CI (`tests/e2e_live/conftest.py`).
- Additionally requires explicit process-level `E2E_PR_B_APPROVED=1` authorization
  plus explicit test configuration (`--e2e-config tests/e2e_live/.env`).
- Never runs without explicit user authorization for the round.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path
from typing import Any

import pytest
from telethon import TelegramClient

from app.config import settings
from app.core.pipeline.placeholder import load_static_poster
from app.db.database import close_all_thread_connections, init_db
from app.db.task_repository import TaskQueueRepository
from e2e_live.harness import env_gate, pikpak_probe, scratch_env, server_proc
from e2e_live.harness import tg_reader as tg_reader_mod
from e2e_live.harness.api_client import LiveApiClient
from e2e_live.harness.evidence import private_dir
from e2e_live.harness.pr_b_runner import (
    generate_synthetic_mp4,
    mark_manual_review_missing,
    parse_fmp4_transfer_logs,
    release_pending_assembly,
    reset_pending_receipt_mapping,
    run_edit_unknown_delivery_scenario,
    run_known_total_active_drop,
    run_streaming_fmp4_scenario,
    write_sanitized_report,
)
from e2e_live.harness.receipts import inventory_for
from e2e_live.harness.rpc_faults import FaultRule
from e2e_live.harness.target_verify import verify_target_messages

pytestmark = [pytest.mark.e2e_live, pytest.mark.asyncio]


class _PrBConfig:
    """Opaque config holder whose repr never prints credentials or real channel IDs."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __repr__(self) -> str:
        return "<PrBConfig redacted>"


def _require_pr_b_approval() -> _PrBConfig:
    if not env_gate.is_enabled():
        pytest.skip("E2E_LIVE not enabled")
    if os.environ.get("E2E_PR_B_APPROVED", "").strip() != "1":
        pytest.skip("PR B live experiments require explicit E2E_PR_B_APPROVED=1 authorization")
    if os.environ.get("PYTEST_XDIST_WORKER") or os.environ.get("CI"):
        pytest.skip("PR B live experiments are serial and excluded from CI")
    target = env_gate.require_channel(env_gate.target_chat() or "")
    sender_raw = os.environ.get("E2E_SENDER", "").strip()
    api_id = os.environ.get("E2E_TG_API_ID", "").strip()
    api_hash = os.environ.get("E2E_TG_API_HASH", "").strip()
    if not (sender_raw.isdecimal() and api_id.isdecimal() and api_hash):
        pytest.skip("Explicit E2E_SENDER, E2E_TG_API_ID, and E2E_TG_API_HASH required")
    return _PrBConfig(
        {
            "target": target,
            "peer_id": int(target),
            "sender": int(sender_raw),
            "api_id": int(api_id),
            "api_hash": api_hash,
            "pikpak_dir": env_gate.pikpak_remote_dir(),
        }
    )


def _evidence_root() -> Path:
    label = os.environ.get("E2E_EVIDENCE_DIR", "").strip() or f"pr_b_{int(time.time())}"
    root = env_gate.REPO_ROOT / "tests" / "tmp" / label
    private_dir(root)
    return root


def _forbidden_secrets(cfg: Any) -> list[str]:
    vals = [
        cfg["target"],
        str(cfg["sender"]),
        cfg["api_hash"],
        os.environ.get("E2E_STAGE_CHANNEL", ""),
        os.environ.get("E2E_PIKPAK_TOKEN", ""),
        os.environ.get("E2E_TG_BOT_TOKENS", ""),
        os.environ.get("E2E_TG_DEFAULT_PHONE", ""),
    ]
    return [v for v in vals if v]


def _has_red_line_anomaly(records: list[dict[str, Any]]) -> bool:
    for rec in records:
        if int(rec.get("duplicate_count") or 0) > 0:
            return True
        audit = rec.get("target_audit") or {}
        if int(audit.get("untracked_messages") or 0) > 0:
            return True
        for media in rec.get("media_integrity") or []:
            if not media.get("ok"):
                return True
    return False


def _preserve_anomaly_evidence(scratch: Path, evidence: Path, label: str) -> None:
    """Copy non-secret DB/log files before scratch cleanup when an anomaly occurs."""
    dest = evidence / f"anomaly_{label}_{int(time.time())}"
    private_dir(dest)
    for fname in ("tg_service.db", "tg_service.db-wal", "tg_service.db-shm", "server.log", "server_stdout.log"):
        src = scratch / fname
        if src.is_file():
            shutil.copy2(src, dest / fname)


@pytest.fixture(scope="module")
def pr_b_config() -> _PrBConfig:
    return _require_pr_b_approval()


@pytest.fixture(scope="module")
def pr_b_big_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic >10 MiB (~12.5 MiB) synthetic H.264/AAC MP4 sample."""
    out = tmp_path_factory.mktemp("pr_b_samples") / "pr_b_synth_big_12m.mp4"
    path, size, _ = generate_synthetic_mp4(out, duration_s=16, video_bitrate="6500k")
    assert size > 10 * 1024 * 1024, f"Synthetic big sample must exceed 10 MiB, got {size}"
    return path


@pytest.fixture(scope="module")
def pr_b_small_sample(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Deterministic <4 MiB synthetic H.264/AAC MP4 sample for small-file non-reuse guards."""
    out = tmp_path_factory.mktemp("pr_b_samples_small") / "pr_b_synth_small_3m.mp4"
    path, size, _ = generate_synthetic_mp4(out, duration_s=8, video_bitrate="2500k", width=480, height=270)
    assert size < 8 * 1024 * 1024, f"Synthetic small sample must stay under 10 MiB, got {size}"
    return path


async def _open_sender(scratch_dir: Path, cfg: Any, *, model: str = "tg-hub-pr-b-sender") -> TelegramClient:
    sender_client = TelegramClient(
        str(scratch_dir / "userbot_session.session"),
        cfg["api_id"],
        cfg["api_hash"],
        device_model=model,
    )
    await sender_client.connect()
    if not await sender_client.is_user_authorized():
        await sender_client.disconnect()
        raise RuntimeError("Dedicated sender session is not authorized")
    me = await sender_client.get_me()
    if int(me.id) != cfg["sender"]:
        await sender_client.disconnect()
        raise RuntimeError("Dedicated sender session identity does not match E2E_SENDER")
    return sender_client


async def _open_isolated_clients(
    scratch_dir: Path, cfg: Any
) -> tuple[TelegramClient, tg_reader_mod.TgReader, Any, int]:
    """Open dedicated sender and reader clients from the leased scratch directory."""
    sender_client = await _open_sender(scratch_dir, cfg)
    reader = tg_reader_mod.TgReader(scratch_dir / "reader.session", cfg["api_id"], cfg["api_hash"])
    await reader.connect()
    await reader.resolve_chat(cfg["target"])
    peer = await sender_client.get_input_entity(cfg["peer_id"])
    watermark = await reader.max_message_id(cfg["peer_id"])
    return sender_client, reader, peer, watermark


async def _cleanup_or_preserve(
    reader: tg_reader_mod.TgReader,
    scratch: Path,
    evidence: Path,
    target: str,
    created_ids: list[int],
    records: list[dict[str, Any]],
    *,
    label: str,
    crashed: bool,
) -> None:
    close_all_thread_connections()
    if crashed or _has_red_line_anomaly(records):
        _preserve_anomaly_evidence(scratch, evidence, label)
        return
    if not created_ids or env_gate.keep_messages():
        return
    unique = sorted({mid for mid in created_ids if mid > 0})
    if not unique:
        return
    entity = await reader.resolve_chat(target)
    await reader.delete_messages(entity, unique)


def _bind_isolated_db(scratch_dir: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = scratch_dir / "tg_service.db"
    monkeypatch.setattr(settings, "DATA_DIR", str(scratch_dir))
    monkeypatch.setattr(settings, "DB_PATH", str(db_path))
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", False)
    init_db(str(db_path))
    return db_path


async def _run_case(
    sender: TelegramClient,
    reader: tg_reader_mod.TgReader,
    cfg: Any,
    sample: Path,
    created_ids: list[int],
    records: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    wm = await reader.max_message_id(cfg["peer_id"])
    rec, _ = await run_streaming_fmp4_scenario(
        client=sender,
        peer_id=cfg["peer_id"],
        sample_path=sample,
        evidence_tier="real_observed",
        reader_client=reader._client,
        watermark=wm,
        on_created_msg=created_ids.append,
        **kwargs,
    )
    pub = rec.to_public_dict()
    records.append(pub)
    return pub


async def test_pr_b_fault_prefix_repair_active_drop(pr_b_config, pr_b_big_sample, tmp_dir, monkeypatch) -> None:
    """Active drop group (#102): known total_parts control + streaming -1 part 1 & part 0 + control off."""
    cfg = pr_b_config
    scratch_root, evidence = Path(tmp_dir) / "scratch_active_drop", _evidence_root()
    created_ids: list[int] = []
    records: list[dict[str, Any]] = []
    crashed = False

    with scratch_env.managed_scratch(scratch_root, cfg["target"]) as scratch:
        _bind_isolated_db(scratch, monkeypatch)
        sender, reader, peer, _wm = await _open_isolated_clients(scratch, cfg)
        try:
            rec_known = await run_known_total_active_drop(
                sender,
                peer,
                cfg["peer_id"],
                pr_b_big_sample,
                drop_part=1,
                evidence_tier="real_observed",
                on_created_msg=created_ids.append,
            )
            records.append(rec_known.to_public_dict())

            drop_p1 = FaultRule("raw_part", "drop_part_fake_ok", part_indices=(1,), match_calls=(1,), label="drop_p1")
            await _run_case(
                sender,
                reader,
                cfg,
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
                records,
                scenario_id="B2_stream_drop_p1_repair_off",
                group="prefix_repair",
                prefix_repair=False,
                reuse_input=False,
                rules=[drop_p1_ctrl],
                fault_kind="artificial_drop_part_1",
                verify_download=False,
            )
        except BaseException:
            crashed = True
            raise
        finally:
            await _cleanup_or_preserve(
                reader, scratch, evidence, cfg["target"], created_ids, records, label="active_drop", crashed=crashed
            )
            await sender.disconnect()
            await reader.aclose()
            close_all_thread_connections()
            if records:
                write_sanitized_report(
                    evidence / "pr_b_active_drop.json",
                    {"group": "prefix_repair_active_drop", "records": records},
                    _forbidden_secrets(cfg),
                )

    assert all(r["duplicate_count"] == 0 for r in records)
    assert records[0]["outcome"] == "pass"
    assert records[1]["outcome"] == "pass"
    assert records[2]["outcome"] == "pass"


async def test_pr_b_fault_prefix_edges_and_natural_delay(pr_b_config, pr_b_big_sample, tmp_dir, monkeypatch) -> None:
    """Prefix edge cases (uncached part 8, double missing, repair timeout received/unreceived, pause/cancel)
    plus configurable natural-delay observation tiers (`E2E_PR_B_DELAY_TIERS_S`, default `0`).
    """
    cfg = pr_b_config
    scratch_root, evidence = Path(tmp_dir) / "scratch_prefix_edges", _evidence_root()
    created_ids: list[int] = []
    records: list[dict[str, Any]] = []
    delay_tiers = [float(x) for x in os.environ.get("E2E_PR_B_DELAY_TIERS_S", "0").split(",") if x.strip()]
    crashed = False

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

    with scratch_env.managed_scratch(scratch_root, cfg["target"]) as scratch:
        _bind_isolated_db(scratch, monkeypatch)
        sender, reader, _peer, _wm = await _open_isolated_clients(scratch, cfg)
        try:
            for spec in edge_specs:
                await _run_case(
                    sender,
                    reader,
                    cfg,
                    pr_b_big_sample,
                    created_ids,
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
                    pr_b_big_sample,
                    created_ids,
                    records,
                    scenario_id=f"B7_natural_delay_{int(delay_s)}s",
                    group="prefix_repair",
                    prefix_repair=True,
                    reuse_input=False,
                    rules=delay_rules,
                    fault_kind=f"artificial_delay:{delay_s:.1f}s" if delay_s > 0 else "none",
                    verify_download=False,
                )
        except BaseException:
            crashed = True
            raise
        finally:
            await _cleanup_or_preserve(
                reader, scratch, evidence, cfg["target"], created_ids, records, label="prefix_edges", crashed=crashed
            )
            await sender.disconnect()
            await reader.aclose()
            close_all_thread_connections()
            if records:
                write_sanitized_report(
                    evidence / "pr_b_prefix_edges_and_delay.json",
                    {"group": "prefix_edges_and_natural_delay", "records": records},
                    _forbidden_secrets(cfg),
                )

    assert all(r["duplicate_count"] == 0 for r in records)


async def test_pr_b_fault_assembly_reuse_and_unknown_receipts(
    pr_b_config, pr_b_big_sample, pr_b_small_sample, tmp_dir, monkeypatch
) -> None:
    """Thumb transient, assembled Document reuse, raw InputFileBig reuse (same-proc & reconnect),
    assembly response lost, uncommitted media crash, small-file guard, and send-lost reconcile.
    """
    cfg = pr_b_config
    scratch_root, evidence = Path(tmp_dir) / "scratch_reuse_receipts", _evidence_root()
    created_ids: list[int] = []
    records: list[dict[str, Any]] = []
    crashed = False
    poster_bytes = load_static_poster()

    with scratch_env.managed_scratch(scratch_root, cfg["target"]) as scratch:
        _bind_isolated_db(scratch, monkeypatch)
        sender, reader, _peer, _wm = await _open_isolated_clients(scratch, cfg)

        async def reconnect_sender() -> TelegramClient:
            nonlocal sender
            await sender.disconnect()
            sender = await _open_sender(scratch, cfg, model="tg-hub-pr-b-sender-restarted")
            return sender

        async def release_first_assembly(tid: str, _c: Any) -> str:
            row = TaskQueueRepository.get_by_id(tid)
            assert row is not None
            fid = next(iter(row["params"]["volume_plans"]))
            return await release_pending_assembly(tid, fid, "1")

        try:
            # 1. Thumbnail transient failure never reruns main video stream.
            await _run_case(
                sender,
                reader,
                cfg,
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_small_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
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
        except BaseException:
            crashed = True
            raise
        finally:
            await _cleanup_or_preserve(
                reader, scratch, evidence, cfg["target"], created_ids, records, label="reuse_receipts", crashed=crashed
            )
            await sender.disconnect()
            await reader.aclose()
            close_all_thread_connections()
            if records:
                write_sanitized_report(
                    evidence / "pr_b_reuse_and_receipts.json",
                    {"group": "input_reuse_and_unknown_receipts", "records": records},
                    _forbidden_secrets(cfg),
                )

    assert all(r["duplicate_count"] == 0 for r in records)


async def test_pr_b_fault_send_duplicate_edit_and_cancel(pr_b_config, pr_b_big_sample, tmp_dir, monkeypatch) -> None:
    """Unknown receipt edge cases on real Telegram:
    - Send blocked before server -> manual review None -> same random_id replay (1 visible message),
    - Send succeeded + hidden readback + cleared mapping -> manual review None -> same random_id replay (RANDOM_ID_DUPLICATE / 0 dup),
    - Real VolumeDelivery card edit unknown response + MessageNotModifiedError (in-place, 0 dup),
    - Cancelled reviewed pending operation initiates zero new sends.
    """
    cfg = pr_b_config
    scratch_root, evidence = Path(tmp_dir) / "scratch_receipt_edges", _evidence_root()
    created_ids: list[int] = []
    records: list[dict[str, Any]] = []
    crashed = False

    async def review_first(tid: str, _c: Any) -> str:
        row = TaskQueueRepository.get_by_id(tid)
        assert row is not None
        fid = next(iter(row["params"]["volume_plans"]))
        return await mark_manual_review_missing(tid, fid, "1", part_index=1)

    async def reset_and_review(tid: str, _c: Any) -> str:
        reset_pending_receipt_mapping(tid)
        return await review_first(tid, _c)

    with scratch_env.managed_scratch(scratch_root, cfg["target"]) as scratch:
        _bind_isolated_db(scratch, monkeypatch)
        sender, reader, _peer, _wm = await _open_isolated_clients(scratch, cfg)
        try:
            # 1. Send fails BEFORE reaching Telegram -> manual review None -> replay identical random_id.
            await _run_case(
                sender,
                reader,
                cfg,
                pr_b_big_sample,
                created_ids,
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
                pr_b_big_sample,
                created_ids,
                records,
                scenario_id="B15_send_lost_replay_random_id_duplicate",
                group="unknown_receipt",
                prefix_repair=False,
                reuse_input=False,
                rules=[
                    FaultRule("send", "drop_response_after_server", match_calls=(1,), label="drop_send_resp"),
                    FaultRule(
                        "readback", "return_empty_history", match_calls=(1, 2), label="hide_readback_until_replay"
                    ),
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
                on_created_msg=created_ids.append,
            )
            records.append(rec_edit.to_public_dict())

            # 4. Cancelled reviewed pending operation initiates zero new sends.
            await _run_case(
                sender,
                reader,
                cfg,
                pr_b_big_sample,
                created_ids,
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
        except BaseException:
            crashed = True
            raise
        finally:
            await _cleanup_or_preserve(
                reader, scratch, evidence, cfg["target"], created_ids, records, label="receipt_edges", crashed=crashed
            )
            await sender.disconnect()
            await reader.aclose()
            close_all_thread_connections()
            if records:
                write_sanitized_report(
                    evidence / "pr_b_receipt_edges.json",
                    {"group": "unknown_receipt_edges", "records": records},
                    _forbidden_secrets(cfg),
                )

    assert all(r["duplicate_count"] == 0 for r in records)


async def _run_production_arm(
    cfg: Any, host: str, arm_name: str, flags: dict[str, str], evidence: Path, scratch_root: Path
) -> dict[str, Any]:
    created_ids: list[int] = []
    arm_records: list[dict[str, Any]] = []
    crashed = False
    with scratch_env.managed_scratch(scratch_root, cfg["target"]) as scratch:
        reader = tg_reader_mod.TgReader(scratch / "reader.session", cfg["api_id"], cfg["api_hash"])
        server = server_proc.LiveServer(scratch, server_proc.find_free_port(host), host, feature_flags=flags)
        api: LiveApiClient | None = None
        try:
            await reader.connect()
            target_entity = await reader.resolve_chat(cfg["target"])
            watermark = await reader.max_message_id(target_entity)
            server.start()
            server.wait_ready()
            api = LiveApiClient(server.base_url)

            state = pikpak_probe.auth_state(api)
            if state != "logged_in":
                pytest.skip(f"PikPak CLI not logged in inside isolated scratch (state={state})")
            folder_id = pikpak_probe.resolve_remote_folder(api, cfg["pikpak_dir"])
            if folder_id is None:
                pytest.skip("Authorized PikPak sample folder not found")
            items = [f for f in pikpak_probe.list_remote_page(api, folder_id) if not f.get("is_dir")]
            if not items:
                pytest.skip("Authorized PikPak sample folder contains no files")
            chosen = items[0]

            t0 = time.monotonic()
            submit = api.post(
                "/api/pikpak/publish",
                json={
                    "remote_files": [
                        {
                            "file_id": chosen["file_id"],
                            "name": chosen["name"],
                            "is_dir": False,
                            "size_bytes": chosen.get("size_bytes") or 0,
                            "parent_id": chosen.get("parent_id") or folder_id,
                        }
                    ],
                    "target_channel": cfg["target"],
                    "split_strategy": "fmp4_universal",
                    "oversize_policy": "split",
                    "auto_cleanup_mode": "none",
                    "force_republish": True,
                    "upload_concurrency": 4,
                    "upload_in_flight_per_connection": 2,
                    "send_delay_seconds": 0.5,
                    "send_placeholder_card": False,
                },
                timeout=60.0,
            )
            submit.raise_for_status()
            task_id = str(submit.json()["task_id"])
            final = api.wait_terminal(task_id, timeout=1800.0)
            elapsed = time.monotonic() - t0

            inv = inventory_for(scratch / "tg_service.db", task_id)
            msgs = await reader.collect_messages_after(target_entity, watermark)
            created_ids.extend(int(m.id) for m in msgs)
            audit = verify_target_messages(
                msgs,
                inv,
                task=task_id,
                peer=cfg["peer_id"],
                sender=cfg["sender"],
                name=str(chosen.get("name") or ""),
                watermark=watermark,
                allow_partial=final.get("status") != "completed",
            )
            parsed_logs = parse_fmp4_transfer_logs(server.log_path.read_text(encoding="utf-8", errors="ignore"))
            natural_missing = any(
                r.get("repair_attempts", 0) > 0 or r.get("result") == "PartTtlExpiredError" for r in parsed_logs
            )
            result = {
                "arm": arm_name,
                "mode": "production-artifact",
                "evidence_tier": "real_observed",
                "switches": flags,
                "task_status": final.get("status"),
                "elapsed_seconds": round(elapsed, 3),
                "transfer_logs": parsed_logs,
                "natural_missing_observed": natural_missing,
                "sample_insufficient": not natural_missing,
                "duplicate_count": audit.duplicate_count,
                "target_audit": audit.to_public_dict(),
            }
            arm_records.append(result)
            return result
        except BaseException:
            crashed = True
            raise
        finally:
            if api is not None:
                api.close()
            server.stop()
            await _cleanup_or_preserve(
                reader,
                scratch,
                evidence,
                cfg["target"],
                created_ids,
                arm_records,
                label=f"prod_{arm_name}",
                crashed=crashed,
            )
            await reader.aclose()
            close_all_thread_connections()


async def test_pr_b_production_artifact_compare(pr_b_config, tmp_dir) -> None:
    """Production-artifact acceptance (#102): unmodified LiveServer, zero fault injection."""
    cfg = pr_b_config
    if not cfg["pikpak_dir"]:
        pytest.skip("E2E_LIVE_PIKPAK_REMOTE_DIR required for production-artifact PikPak comparison")
    evidence = _evidence_root()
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
    arm_reports = [
        await _run_production_arm(cfg, host, name, flags, evidence, Path(tmp_dir) / f"scratch_prod_{name}")
        for name, flags in arms
    ]
    write_sanitized_report(
        evidence / "pr_b_production_artifact.json",
        {"group": "production_artifact", "arms": arm_reports},
        _forbidden_secrets(cfg),
    )
    assert all(a["task_status"] == "completed" and a["target_audit"]["ok"] for a in arm_reports)
