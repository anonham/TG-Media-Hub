"""Isolated source-service runs and independently observed delivery."""

import asyncio
import hashlib
import json
import time
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from . import env_gate, pikpak_probe, publish_submission, scratch_env, server_proc
from . import tg_reader as tg_reader_mod
from .api_client import LiveApiClient
from .batch_coverage import BatchReference, check_remote_batch, expected_batch_files, summarize_coverage
from .batch_expectations import check_batch_service_arm
from .db_readonly import service_rows
from .delivery_journal import Trials
from .receipts import inventory_for
from .recovery_expectations import check_service_arm
from .reporting import (
    parse_fmp4_continuous_logs,
    parse_fmp4_early_close_logs,
    parse_fmp4_proxy_logs,
    parse_fmp4_sizing_logs,
    parse_fmp4_transfer_logs,
    service_totals,
    write_sanitized_report,
)
from .round_cleanup import Scope
from .round_context import forbidden_secrets
from .target_verify import (
    download_original_document,
    verify_batch,
    verify_original_document_bytes,
    verify_stage_messages,
    verify_target_messages,
)
from .volumes_expectations import check_volumes_service_arm


def _check_usage(server, budget):
    """A closed proxy supersedes its parts. Charge open-file parts until its final summary."""
    if hasattr(server, "refresh_logs"):
        server.refresh_logs()
    raw = server.log_path.read_text(encoding="utf-8", errors="ignore")
    complete = raw[: raw.rfind("\n") + 1]
    parts = parse_fmp4_transfer_logs(complete)
    proxies = parse_fmp4_proxy_logs(complete)
    if not proxies:
        budget.check_arm(parts)
        return
    tail = parse_fmp4_transfer_logs(complete.rpartition("fMP4 proxy ")[2])
    sources = [row["source_B"] for row in proxies + tail]
    if any(type(value) is not int or value < 0 for value in sources):
        raise ValueError("Incomplete proxy transfer measurements")
    budget.check_arm(parts, source_bytes=sum(sources))


def _finalize_metrics(result, budget, *, files, volumes):
    totals = service_totals(result, expected_files=files, expected_volumes=volumes)
    budget.check_arm(result["transfer_logs"], source_bytes=totals["source_bytes"])
    result["metrics"] = totals


def _authorized_sample(api, remote_dir):
    state = pikpak_probe.auth_state(api)
    if state == "not_bound":
        pytest.skip("Isolated PikPak authentication unavailable")
    try:
        folder = pikpak_probe.resolve_remote_folder(api, remote_dir)
    except Exception:
        if state != "logged_in":
            pytest.skip("Isolated PikPak authentication unavailable")
        raise
    if not folder:
        if state != "logged_in":
            pytest.skip("Isolated PikPak authentication unavailable")
        raise RuntimeError("Expected a dedicated non-root sample folder")
    items = pikpak_probe.list_remote_page(api, folder)
    if len(items) != 1 or items[0].get("is_dir"):
        raise RuntimeError("Expected one authorized sample")
    return {**items[0], "parent_id": folder}


@asynccontextmanager
async def isolated_service(cfg, host, flags, scratch_root):
    """No sender client in the controller. The child owns it exclusively until stopped."""
    if not flags or env_gate.capture_mode() or cfg.budget.arm_bytes <= 0:
        raise ValueError("Explicit, uninstrumented service arm required")
    with scratch_env.managed_scratch(scratch_root, cfg["target"], seed_pikpak=True) as scratch:
        reader = tg_reader_mod.TgReader(scratch / "reader.session", cfg["api_id"], cfg["api_hash"])
        server = server_proc.LiveServer(
            scratch, server_proc.find_free_port(host), host, feature_flags=flags, domain=cfg["domain"]
        )
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(asyncio.timeout(cfg.budget.remaining()))
            stack.push_async_callback(tg_reader_mod.bounded_close, reader.aclose)
            stack.callback(server.stop)
            await reader.connect()
            target_entity = await reader.resolve_chat(cfg["target"])
            watermark = await reader.max_message_id(target_entity)
            cfg.budget.reserve()
            server.start()
            server.wait_ready(timeout=min(300.0, cfg.budget.remaining()))
            api = LiveApiClient(server.base_url, headers=server.headers, remaining=cfg.budget.remaining)
            stack.callback(api.close)

            cfg.budget.reserve()
            db = scratch / "tg_service.db"
            account = scratch_env.verified_account(db)
            yield server, api, db, account, reader, target_entity, watermark


async def run_production_arm(
    cfg: Any, host: str, arm_name: str, flags: dict[str, str], evidence: Path, scratch_root: Path
) -> dict[str, Any]:
    if cfg["domain"] != "recovery":
        raise ValueError("Recovery comparison only")
    async with isolated_service(cfg, host, flags, scratch_root) as (
        server,
        api,
        db,
        account,
        reader,
        target_entity,
        watermark,
    ):
        chosen = _authorized_sample(api, cfg["pikpak_dir"])
        _reserve_source(cfg, server, db, account, chosen)
        t0 = time.monotonic()
        payload = {
            "account_id": account,
            "remote_files": [
                {
                    "file_id": chosen["file_id"],
                    "name": chosen["name"],
                    "is_dir": False,
                    "size_bytes": chosen.get("size_bytes") or 0,
                    "parent_id": chosen["parent_id"],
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
        }
        trials = Trials(evidence, db, cfg["target"], cfg["sender"])
        trial = publish_submission.submit(api, server, trials, watermark, payload, cfg.budget)
        task_id = trial.scope.task

        def check_usage():
            _check_usage(server, cfg.budget)

        final = api.wait_terminal(task_id, timeout=min(1800.0, cfg.budget.remaining()), checkpoint=check_usage)
        elapsed = time.monotonic() - t0

        server.stop()
        inv = inventory_for(db, task_id)
        msgs = await reader.collect_messages_after(target_entity, watermark)
        audit = verify_target_messages(
            msgs,
            inv,
            task=task_id,
            peer=cfg["peer_id"],
            sender=cfg["sender"],
            name=str(chosen.get("name") or ""),
            watermark=watermark,
            expected_keys={"1", "2"},
        )
        raw_log = server.log_path.read_text(encoding="utf-8", errors="ignore")
        parsed_logs = parse_fmp4_transfer_logs(raw_log)
        natural_missing = any(
            r.get("repair_attempts", 0) > 0 or r.get("result") == "PartTtlExpiredError" for r in parsed_logs
        )
        result = {
            "arm": arm_name,
            "mode": "uninstrumented-source",
            "production_dependencies_verified": False,
            "evidence_tier": "real_observed",
            "switches": {"PIKPAK_FMP4_SPLIT_FANOUT": "0", "PIKPAK_FMP4_CONTINUOUS": "false", **flags},
            "task_status": final.get("status"),
            "elapsed_seconds": round(elapsed, 3),
            "transfer_logs": parsed_logs,
            "proxy_logs": parse_fmp4_proxy_logs(raw_log),
            "natural_missing_observed": natural_missing,
            "sample_insufficient": not natural_missing,
            "duplicate_count": audit.duplicate_count,
            "target_audit": audit.to_public_dict(),
        }
        _finalize_metrics(result, cfg.budget, files=1, volumes=2)
        write_sanitized_report(evidence / f"{arm_name}.json", result, forbidden_secrets(cfg))
        check_service_arm(result)
        trial.confirm([r for r in inv.rows if r.kind == "message"], msgs, service=True)
        cfg.budget.reserve()
        cfg.budget.phase = "cleanup"
        await trials.cleanup(reader, keep=env_gate.keep_messages())
        cfg.budget.phase = "scenario"
        return result


def _reserve_source(cfg, server, db, account, chosen):
    from contextlib import closing

    from e2e_live.harness.db_readonly import connect_ro

    with closing(connect_ro(db)) as conn:
        (premium,) = conn.execute("SELECT is_premium FROM tg_accounts WHERE id=?", (account,)).fetchone()
    tier = "PREMIUM_MAX_FILE_SIZE_MB" if premium else "MAX_FILE_SIZE_MB"
    cfg.budget.reserve_arm(chosen, limit_mib=int(server.child_env_snapshot[tier]))


def _reserve_staging_source(cfg, server, db, account, chosen, flags):
    from contextlib import closing

    from e2e_live.harness.db_readonly import connect_ro

    with closing(connect_ro(db)) as conn:
        (premium,) = conn.execute("SELECT is_premium FROM tg_accounts WHERE id=?", (account,)).fetchone()
    tier = "PREMIUM_MAX_FILE_SIZE_MB" if premium else "MAX_FILE_SIZE_MB"
    limit_mib = int(server.child_env_snapshot[tier])
    threshold = limit_mib * 1024**2 * 975 // 1000
    size = int(chosen.get("size_bytes") or 0)
    if not str(chosen.get("name", "")).lower().endswith(".mp4") or size <= threshold:
        cfg.budget.stopped = True
        raise RuntimeError("Staging service arm requires an MP4 sample exceeding the volume threshold")
    cfg.budget.reserve_layout(
        [chosen],
        threshold,
        fanout=int(flags.get("PIKPAK_FMP4_SPLIT_FANOUT", "0")),
        staging=flags["PIKPAK_FMP4_STAGING"] == "true",
    )
    return limit_mib, threshold


def _reclaim_service_stages(api: Any, task_id: str) -> tuple[list[Any], int, list[Any]]:
    before = api.get(f"/api/tasks/staging/records?task_id={task_id}").json()
    reclaimed = 0
    if before and not env_gate.keep_messages():
        for rec in before:
            if rec.get("pending_cleanup"):
                resp = api.post("/api/tasks/staging/review", json={"record_id": rec["record_id"], "cleanup": True})
                resp.raise_for_status()
                reclaimed += 1
    after = api.get(f"/api/tasks/staging/records?task_id={task_id}").json()
    return before, reclaimed, after


def _check_staging_arm_result(
    final: dict[str, Any],
    audit: Any,
    delivered_keys: set[str],
    flags: dict[str, str],
    stage_audit: dict[str, Any],
    stage_records_before: list[Any],
    stage_records_after: list[Any],
    stage_msgs: list[Any],
) -> None:
    if (
        final.get("status") != "completed"
        or not audit.ok
        or audit.duplicate_count
        or audit.untracked_ids
        or len(delivered_keys) < 2
    ):
        raise AssertionError("Staging service arm lacks complete multi-volume target delivery")
    if flags.get("PIKPAK_FMP4_STAGING") == "false" and (stage_audit["visible"] != 0 or stage_records_before):
        raise AssertionError("Baseline arm with staging disabled wrote to staging channel")
    if not env_gate.keep_messages() and (stage_msgs or stage_records_after):
        raise AssertionError("Staging channel retained residual messages after arm completion")


async def run_staging_production_arm(
    cfg: Any, host: str, arm_name: str, flags: dict[str, str], evidence: Path, scratch_root: Path
) -> dict[str, Any]:
    """Uninstrumented source-service comparison arm for #103 (dual-channel staging)."""
    if cfg["domain"] != "staging" or not cfg["stage"]:
        raise ValueError("Staging comparison with distinct staging channel required")
    async with isolated_service(cfg, host, flags, scratch_root) as (
        server,
        api,
        db,
        account,
        reader,
        target_entity,
        watermark,
    ):
        stage_entity = await reader.resolve_chat(cfg["stage"])
        stage_watermark = await reader.max_message_id(stage_entity)
        chosen = _authorized_sample(api, cfg["pikpak_dir"])
        _reserve_staging_source(cfg, server, db, account, chosen, flags)
        t0 = time.monotonic()
        payload = {
            "account_id": account,
            "remote_files": [
                {
                    "file_id": chosen["file_id"],
                    "name": chosen["name"],
                    "is_dir": False,
                    "size_bytes": chosen.get("size_bytes") or 0,
                    "parent_id": chosen["parent_id"],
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
        }
        trials = Trials(evidence, db, cfg["target"], cfg["sender"], stage=cfg["stage"])
        trial = publish_submission.submit(
            api, server, trials, watermark, payload, cfg.budget, stage_watermark=stage_watermark
        )
        task_id = trial.scope.task

        def check_usage():
            _check_usage(server, cfg.budget)

        final = api.wait_terminal(task_id, timeout=min(1800.0, cfg.budget.remaining()), checkpoint=check_usage)
        elapsed = time.monotonic() - t0
        stage_before, reclaimed_count, stage_after = _reclaim_service_stages(api, task_id)
        server.stop()

        inv = inventory_for(db, task_id)
        msgs = await reader.collect_messages_after(target_entity, watermark)
        stage_msgs = await reader.collect_messages_after(stage_entity, stage_watermark)
        delivered_keys = {r.volume for r in inv.rows if r.kind == "message" and r.peer == cfg["target"]}
        audit = verify_target_messages(
            msgs,
            inv,
            task=task_id,
            peer=cfg["peer_id"],
            sender=cfg["sender"],
            name=str(chosen.get("name") or ""),
            watermark=watermark,
            expected_keys=delivered_keys,
        )
        stage_scope = Scope(evidence.name, task_id, account, cfg["sender"], cfg["target"], cfg["stage"])
        stage_audit = verify_stage_messages(
            stage_msgs,
            inv,
            stage_scope,
            watermark=stage_watermark,
            expected_keys={r.volume for r in inv.rows if r.kind == "stage"},
        )
        raw_log = server.log_path.read_text(encoding="utf-8", errors="ignore")
        parsed_logs = parse_fmp4_transfer_logs(raw_log)
        natural_staging = bool(stage_before or stage_audit["visible"] > 0 or reclaimed_count > 0)
        result: dict[str, Any] = {
            "arm": arm_name,
            "mode": "uninstrumented-source",
            "production_dependencies_verified": False,
            "evidence_tier": "real_observed",
            "switches": {"PIKPAK_FMP4_SPLIT_FANOUT": "0", "PIKPAK_FMP4_CONTINUOUS": "false", **flags},
            "task_status": final.get("status"),
            "elapsed_seconds": round(elapsed, 3),
            "transfer_logs": parsed_logs,
            "proxy_logs": parse_fmp4_proxy_logs(raw_log),
            "natural_staging_observed": natural_staging,
            "sample_insufficient": flags.get("PIKPAK_FMP4_STAGING") == "true" and not natural_staging,
            "duplicate_count": audit.duplicate_count,
            "target_audit": audit.to_public_dict(),
            "stage_audit": {
                **stage_audit,
                "records_before_reclaim": len(stage_before),
                "reclaimed_via_service": reclaimed_count,
                "records_after_reclaim": len(stage_after),
                "residual_stage_messages": len(stage_msgs),
            },
        }
        _finalize_metrics(result, cfg.budget, files=1, volumes=len(delivered_keys))
        write_sanitized_report(evidence / f"{arm_name}.json", result, forbidden_secrets(cfg))
        _check_staging_arm_result(
            final, audit, delivered_keys, flags, stage_audit, stage_before, stage_after, stage_msgs
        )
        target_rows = [r for r in inv.rows if r.kind in ("message", "card") and r.peer == cfg["target"]]
        trial.confirm(
            target_rows,
            msgs,
            service=True,
            stage_reclaimed=bool(reclaimed_count),
            stage_rows=[r for r in inv.rows if r.kind == "stage"],
            stage_msgs=stage_msgs,
        )
        cfg.budget.reserve()
        cfg.budget.phase = "cleanup"
        await trials.cleanup(reader, keep=env_gate.keep_messages())
        cfg.budget.phase = "scenario"
        return result


def _authorized_volumes_sample(api: Any, remote_dir: str, sample_name: str | None) -> dict[str, Any]:
    state = pikpak_probe.auth_state(api)
    if state == "not_bound":
        pytest.skip("Isolated PikPak authentication unavailable")
    try:
        folder = pikpak_probe.resolve_remote_folder(api, remote_dir)
    except Exception:
        if state != "logged_in":
            pytest.skip("Isolated PikPak authentication unavailable")
        raise
    if not folder:
        if state != "logged_in":
            pytest.skip("Isolated PikPak authentication unavailable")
        raise RuntimeError("Expected a dedicated non-root sample folder")
    items = [i for i in pikpak_probe.list_remote_page(api, folder) if not i.get("is_dir")]
    if sample_name:
        matches = [i for i in items if i.get("name") == sample_name]
        if len(matches) != 1:
            raise RuntimeError(f"Expected one authorized remote sample named {sample_name!r}")
        return {**matches[0], "parent_id": folder}
    if len(items) != 1:
        raise RuntimeError("Expected one authorized sample in remote directory")
    return {**items[0], "parent_id": folder}


def _reserve_volumes_source(
    cfg: Any, server: Any, db: Path, account: int, chosen: dict[str, Any], flags: dict[str, str]
) -> tuple[int, int]:
    from contextlib import closing

    from e2e_live.harness.db_readonly import connect_ro

    with closing(connect_ro(db)) as conn:
        (premium,) = conn.execute("SELECT is_premium FROM tg_accounts WHERE id=?", (account,)).fetchone()
    tier = "PREMIUM_MAX_FILE_SIZE_MB" if premium else "MAX_FILE_SIZE_MB"
    limit_mib = int(server.child_env_snapshot[tier])
    threshold = limit_mib * 1024**2 * 975 // 1000
    size = int(chosen.get("size_bytes") or 0)
    if size <= threshold:
        cfg.budget.stopped = True
        raise RuntimeError("Volumes service arm requires a sample exceeding the volume threshold")
    cfg.budget.reserve_layout([chosen], threshold, fanout=int(flags["PIKPAK_FMP4_SPLIT_FANOUT"]))
    return limit_mib, threshold


async def _verify_downloaded_volumes(
    reader: Any,
    msgs: list[Any],
    inv: Any,
    target_peer: str,
) -> tuple[list[dict[str, Any]], int]:
    by_id = {int(m.id): m for m in msgs if getattr(m, "id", 0)}
    vol_rows = sorted(
        [r for r in inv.rows if r.kind == "message" and r.peer == target_peer],
        key=lambda r: tuple(int(x) for x in r.volume.split(".")),
    )
    checks: list[dict[str, Any]] = []
    dl_bytes = 0
    for row in vol_rows:
        msg = by_id.get(row.mid)
        if msg is None or getattr(msg, "document", None) is None:
            continue
        blob = await download_original_document(reader._client, msg)
        dl_bytes += len(blob)
        integrity = verify_original_document_bytes(blob, volume=row.volume, check_ffmpeg=True)
        checks.append(integrity.to_public_dict())
    return checks, dl_bytes


def _extract_volumes_arm_telemetry(log_text: str) -> dict[str, Any]:
    transfer_logs = parse_fmp4_transfer_logs(log_text)
    sizing_logs = parse_fmp4_sizing_logs(log_text)
    early_logs = parse_fmp4_early_close_logs(log_text)
    continuous_fallbacks = parse_fmp4_continuous_logs(log_text)
    proxy_logs = parse_fmp4_proxy_logs(log_text)
    peak_rss = max(
        [0]
        + [int(r.get("sampled_peak_rss_B") or 0) for r in sizing_logs["parts"]]
        + [int(r.get("sampled_peak_rss_B") or 0) for r in early_logs["results"]]
    )
    return {
        "transfer_logs": transfer_logs,
        "sizing_logs": sizing_logs,
        "early_close_logs": early_logs,
        "continuous_fallbacks": continuous_fallbacks,
        "proxy_logs": proxy_logs,
        "natural_sizing_hit": bool(sizing_logs["applied"]),
        "natural_early_close_hit": any(r.get("result") == "committed" for r in early_logs["results"]),
        "sampled_peak_rss_bytes": peak_rss,
    }


def _checked_telemetry(server, budget, flags, *, files, volumes):
    """Stop on incomplete or over-budget service logs before any verification download."""
    raw_log = server.log_path.read_text(encoding="utf-8", errors="ignore")
    telemetry = _extract_volumes_arm_telemetry(raw_log)
    telemetry["switches"] = dict(flags)
    _finalize_metrics(telemetry, budget, files=files, volumes=volumes)
    return telemetry


def _sample_identity(chosen: dict[str, Any]) -> str:
    """Stable digest of the selected remote metadata. Not a content hash."""
    identity = [chosen.get(k) for k in ("file_id", "parent_id", "name", "size_bytes", "hash", "md5_checksum")]
    return hashlib.sha256(json.dumps(identity, ensure_ascii=True).encode()).hexdigest()


async def run_volumes_production_arm(
    cfg: Any,
    host: str,
    arm_name: str,
    flags: dict[str, str],
    evidence: Path,
    scratch_root: Path,
    *,
    sample_name: str | None = None,
    verify_downloads: bool = False,
    keep_messages: bool | None = None,
) -> dict[str, Any]:
    """Uninstrumented source-service comparison arm for #104 (sizing / early-close / continuous)."""
    if cfg["domain"] != "volumes":
        raise ValueError("Volumes comparison domain required")
    async with isolated_service(cfg, host, flags, scratch_root) as (
        server,
        api,
        db,
        account,
        reader,
        target_entity,
        watermark,
    ):
        chosen = _authorized_volumes_sample(api, cfg["pikpak_dir"], sample_name)
        limit_mib, threshold = _reserve_volumes_source(cfg, server, db, account, chosen, flags)
        t0 = time.monotonic()
        remote_item: dict[str, Any] = {
            "file_id": chosen["file_id"],
            "name": chosen["name"],
            "is_dir": False,
            "size_bytes": chosen.get("size_bytes") or 0,
            "parent_id": chosen["parent_id"],
        }
        for opt_key in ("duration_s", "width", "height"):
            if chosen.get(opt_key) is not None:
                remote_item[opt_key] = chosen[opt_key]
        payload = {
            "account_id": account,
            "remote_files": [remote_item],
            "target_channel": cfg["target"],
            "split_strategy": "fmp4_universal",
            "oversize_policy": "split",
            "auto_cleanup_mode": "none",
            "force_republish": True,
            "upload_concurrency": 4,
            "upload_in_flight_per_connection": 2,
            "send_delay_seconds": 0.5,
            "send_placeholder_card": False,
        }
        trials = Trials(evidence, db, cfg["target"], cfg["sender"])
        trial = publish_submission.submit(api, server, trials, watermark, payload, cfg.budget)
        task_id = trial.scope.task

        def check_usage() -> None:
            _check_usage(server, cfg.budget)

        final = api.wait_terminal(task_id, timeout=min(1800.0, cfg.budget.remaining()), checkpoint=check_usage)
        elapsed = time.monotonic() - t0
        server.stop()

        inv = inventory_for(db, task_id)
        msgs = await reader.collect_messages_after(target_entity, watermark)
        delivered_keys = {r.volume for r in inv.rows if r.kind == "message" and r.peer == cfg["target"]}
        audit = verify_target_messages(
            msgs,
            inv,
            task=task_id,
            peer=cfg["peer_id"],
            sender=cfg["sender"],
            name=str(chosen.get("name") or ""),
            watermark=watermark,
            expected_keys=delivered_keys,
        )
        telemetry = _checked_telemetry(server, cfg.budget, flags, files=1, volumes=len(delivered_keys))
        media_checks: list[dict[str, Any]] = []
        verification_dl_bytes = 0
        if verify_downloads and audit.ok:
            media_checks, verification_dl_bytes = await _verify_downloaded_volumes(reader, msgs, inv, cfg["target"])
        telemetry["metrics"]["verification_bytes"] = verification_dl_bytes
        result: dict[str, Any] = {
            "arm": arm_name,
            "mode": "uninstrumented-source",
            "production_dependencies_verified": False,
            "evidence_tier": "real_observed",
            "sample_identity_sha256": _sample_identity(chosen),
            "verify_downloads": verify_downloads,
            "sample_ext": Path(str(chosen.get("name") or "")).suffix.lower(),
            "sample_size_bytes": int(chosen.get("size_bytes") or 0),
            "limit_mib": limit_mib,
            "threshold_bytes": threshold,
            "task_status": final.get("status"),
            "elapsed_seconds": round(elapsed, 3),
            "duplicate_count": audit.duplicate_count,
            "target_audit": audit.to_public_dict(),
            "media_checks": media_checks,
            "verification_download_bytes": verification_dl_bytes,
            **telemetry,
        }
        write_sanitized_report(evidence / f"{arm_name}.json", result, forbidden_secrets(cfg))
        check_volumes_service_arm(result)
        target_rows = [r for r in inv.rows if r.kind in ("message", "card") and r.peer == cfg["target"]]
        trial.confirm(target_rows, msgs, service=True)
        cfg.budget.reserve()
        cfg.budget.phase = "cleanup"
        keep_flag = env_gate.keep_messages() if keep_messages is None else bool(keep_messages)
        await trials.cleanup(reader, keep=keep_flag)
        cfg.budget.phase = "scenario"
        result["kept_messages"] = keep_flag
        return result


def _authorized_batch_samples(api: Any, remote_dir: str, sample_names: list[str] | None) -> list[dict[str, Any]]:
    state = pikpak_probe.auth_state(api)
    if state == "not_bound":
        pytest.skip("Isolated PikPak authentication unavailable")
    folder = pikpak_probe.resolve_remote_folder(api, remote_dir)
    if not folder:
        if state != "logged_in":
            pytest.skip("Isolated PikPak authentication unavailable")
        raise RuntimeError("Expected a dedicated non-root sample folder")
    items = [i for i in pikpak_probe.list_remote_page(api, folder) if not i.get("is_dir")]
    if not sample_names or len(set(sample_names)) != len(sample_names):
        raise ValueError("Explicit unique batch sample selection required")
    selected = []
    for name in sample_names:
        matches = [i for i in items if i.get("name") == name]
        if len(matches) != 1 or (matches[0].get("parent_id") or folder) != folder:
            raise RuntimeError("Missing, ambiguous or misplaced authorized batch sample")
        selected.append({**matches[0], "parent_id": folder})
    return selected


def _batch_identity(samples: list[dict[str, Any]]) -> str:
    rows = [[s.get(k) for k in ("file_id", "parent_id", "name", "size_bytes", "hash", "md5_checksum")] for s in samples]
    return hashlib.sha256(json.dumps(rows, ensure_ascii=True).encode()).hexdigest()


def _reserve_batch_sources(
    cfg: Any,
    server: Any,
    db: Path,
    account: int,
    samples: list[dict[str, Any]],
    flags: dict[str, str],
    *,
    read_rows=service_rows,
) -> tuple[int, int]:
    [(premium,)] = read_rows(db, "SELECT is_premium FROM tg_accounts WHERE id=?", (account,))
    tier = "PREMIUM_MAX_FILE_SIZE_MB" if premium else "MAX_FILE_SIZE_MB"
    limit_mib = int(server.child_env_snapshot[tier])
    threshold = limit_mib * 1024**2 * 975 // 1000
    cfg.budget.reserve_layout(
        samples,
        threshold,
        fanout=int(flags["PIKPAK_FMP4_SPLIT_FANOUT"]),
        staging=flags["PIKPAK_FMP4_STAGING"] == "true",
    )
    return limit_mib, threshold


@asynccontextmanager
async def _isolated_batch_server(
    cfg: Any,
    host: str,
    flags: dict[str, str],
    scratch_root: Path,
    *,
    artifact_mode: str = "source",
    python_exe: str | Path | None = None,
    docker_image_ref: str = "",
    docker_image_digest: str = "",
):
    if not flags or env_gate.capture_mode() or cfg.budget.arm_bytes <= 0:
        raise ValueError("Explicit, uninstrumented service arm required")
    with scratch_env.managed_scratch(
        scratch_root, cfg["target"], seed_pikpak=True, separate_reader=artifact_mode == "docker"
    ) as scratch:
        reader = tg_reader_mod.TgReader(scratch_env.reader_session(scratch), cfg["api_id"], cfg["api_hash"])
        port = server_proc.find_free_port(host)
        server: Any
        if artifact_mode == "docker":
            from .formal_artifact import DockerCandidateServer

            if not docker_image_ref or not docker_image_digest:
                raise ValueError("Docker formal artifact arm requires verified image ref and digest")
            server = DockerCandidateServer(
                docker_image_ref,
                docker_image_digest,
                scratch,
                port,
                host,
                feature_flags=flags,
                domain=cfg["domain"],
            )
        else:
            server = server_proc.LiveServer(
                scratch,
                port,
                host,
                feature_flags=flags,
                domain=cfg["domain"],
                python_exe=python_exe,
                direct_run_py=(artifact_mode == "nodev_source"),
            )
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(asyncio.timeout(cfg.budget.remaining()))
            stack.push_async_callback(tg_reader_mod.bounded_close, reader.aclose)
            stack.callback(server.stop)
            await reader.connect()
            target_entity = await reader.resolve_chat(cfg["target"])
            stage_entity = await reader.resolve_chat(cfg["stage"]) if cfg["stage"] else None
            target_wm = await reader.max_message_id(target_entity)
            stage_wm = await reader.max_message_id(stage_entity) if stage_entity is not None else 0
            cfg.budget.reserve()
            server.start()
            server.wait_ready(timeout=min(300.0, cfg.budget.remaining()))
            api = LiveApiClient(server.base_url, headers=server.headers, remaining=cfg.budget.remaining)
            stack.callback(api.close)
            cfg.budget.reserve()
            db = scratch / "tg_service.db"
            read_rows = server.read_rows if artifact_mode == "docker" else service_rows
            account = scratch_env.verified_account(db, read_rows=read_rows)
            yield server, api, db, account, reader, target_entity, stage_entity, target_wm, stage_wm


def _build_batch_publish_payload(account: int, target: str, samples: list[dict[str, Any]]) -> dict[str, Any]:
    remote_files = []
    for sample in samples:
        entry: dict[str, Any] = {
            "file_id": sample["file_id"],
            "name": sample["name"],
            "is_dir": False,
            "size_bytes": sample.get("size_bytes") or 0,
            "parent_id": sample["parent_id"],
        }
        for opt_key in ("duration_s", "width", "height"):
            if sample.get(opt_key) is not None:
                entry[opt_key] = sample[opt_key]
        remote_files.append(entry)
    return {
        "account_id": account,
        "remote_files": remote_files,
        "target_channel": target,
        "split_strategy": "fmp4_universal",
        "oversize_policy": "split",
        "auto_cleanup_mode": "none",
        "force_republish": True,
        "upload_concurrency": 4,
        "upload_in_flight_per_connection": 2,
        "send_delay_seconds": 0.5,
        "send_placeholder_card": False,
    }


async def _verify_batch_downloaded_volumes(
    reader: Any,
    msgs: list[Any],
    inv: Any,
    target_peer: str,
    samples: list[dict[str, Any]],
    manifest: dict[str, BatchReference],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], int]:
    """Download every delivered original Document once and run per-volume + per-file audio/container checks."""
    import tempfile
    from itertools import groupby

    from .media_quality import _probe_single_volume

    name_by_fid = {str(s["file_id"]): str(s["name"]) for s in samples}
    by_id = {int(m.id): m for m in msgs if getattr(m, "id", 0)}
    vol_rows = sorted(
        [r for r in inv.rows if r.kind == "message" and r.peer == target_peer],
        key=lambda r: (r.file_id, tuple(int(x) for x in r.volume.split("."))),
    )
    checks: list[dict[str, Any]] = []
    per_file: dict[str, dict[str, Any]] = {}
    dl_bytes = 0
    with tempfile.TemporaryDirectory(prefix="tg_batch_dl_verify_") as td:
        tmp = Path(td)
        for fid, rows in groupby(vol_rows, key=lambda row: row.file_id):
            name = name_by_fid[fid]
            ref = manifest[name]
            volumes = []
            frames: list[str] = []
            integrity_ok = True
            for row in rows:
                msg = by_id.get(row.mid)
                if msg is None or getattr(msg, "document", None) is None:
                    raise AssertionError("Missing target Document during full batch verification")
                blob = await download_original_document(reader._client, msg)
                dl_bytes += len(blob)
                integrity = verify_original_document_bytes(blob, volume=row.volume, check_ffmpeg=True)
                vq, decoded, _ = _probe_single_volume(
                    tmp, len(checks), row.volume, blob, expect_audio_tracks=ref.audio_tracks, include_packets=False
                )
                integrity_ok = integrity_ok and integrity.ok
                volumes.append(vq)
                frames.extend(decoded)
                checks.append(
                    {
                        **integrity.to_public_dict(),
                        **vq.to_public_dict(),
                        "file_name": name,
                        "decodable": integrity.decodable and vq.decodable,
                        "seekable": integrity.seekable and vq.seek_points_ok,
                        "ok": integrity.ok and vq.ok,
                        "errors": [*integrity.errors, *vq.errors],
                    }
                )
            per_file[name] = summarize_coverage(ref, volumes, frames, integrity_ok)
    return checks, per_file, dl_bytes


def _collect_delivered_map(inv: Any, target: str) -> dict[str, list[str]]:
    delivered_map: dict[str, list[str]] = {}
    for row in inv.rows:
        if row.kind == "message" and row.peer == target and row.file_id:
            delivered_map.setdefault(row.file_id, []).append(row.volume)
    return {fid: sorted(vols, key=lambda k: tuple(int(x) for x in k.split("."))) for fid, vols in delivered_map.items()}


def _public_delivered_map(delivered_map: dict[str, list[str]], samples: list[dict[str, Any]]) -> dict[str, list[str]]:
    name_by_fid = {str(s["file_id"]): str(s["name"]) for s in samples}
    return {name_by_fid.get(fid, fid): vols for fid, vols in delivered_map.items()}


async def run_batch_production_arm(
    cfg: Any,
    host: str,
    arm_name: str,
    flags: dict[str, str],
    evidence: Path,
    scratch_root: Path,
    *,
    manifest: dict[str, BatchReference],
    sample_names: list[str] | None = None,
    artifact_mode: str = "source",
    python_exe: str | Path | None = None,
    docker_image_ref: str = "",
    docker_image_digest: str = "",
    verify_downloads: bool = False,
    keep_messages: bool | None = None,
) -> dict[str, Any]:
    """Track 1 uninstrumented formal/source mixed-batch service arm for #105."""
    if cfg["domain"] != "batch":
        raise ValueError("Batch comparison domain required")
    async with _isolated_batch_server(
        cfg,
        host,
        flags,
        scratch_root,
        artifact_mode=artifact_mode,
        python_exe=python_exe,
        docker_image_ref=docker_image_ref,
        docker_image_digest=docker_image_digest,
    ) as (server, api, db, account, reader, target_entity, stage_entity, watermark, stage_watermark):
        selected = list(manifest) if sample_names is None else sample_names
        samples = _authorized_batch_samples(api, cfg["pikpak_dir"], selected)
        check_remote_batch(samples, manifest, arm_name, verify_downloads)
        read_rows = server.read_rows if artifact_mode == "docker" else service_rows
        limit_mib, threshold = _reserve_batch_sources(cfg, server, db, account, samples, flags, read_rows=read_rows)
        t0 = time.monotonic()
        payload = _build_batch_publish_payload(account, cfg["target"], samples)
        trials = Trials(evidence, db, cfg["target"], cfg["sender"], stage=cfg["stage"])
        trial = publish_submission.submit(
            api, server, trials, watermark, payload, cfg.budget, stage_watermark=stage_watermark, read_rows=read_rows
        )
        task_id = trial.scope.task

        def check_usage() -> None:
            if hasattr(server, "sample_rss"):
                server.sample_rss()
            _check_usage(server, cfg.budget)

        final = api.wait_terminal(task_id, timeout=min(3600.0, cfg.budget.remaining()), checkpoint=check_usage)
        elapsed = time.monotonic() - t0
        stage_before, reclaimed_count, stage_after = _reclaim_service_stages(api, task_id)
        server.stop()

        inv = inventory_for(db, task_id)
        msgs = await reader.collect_messages_after(target_entity, watermark)
        stage_msgs = (
            await reader.collect_messages_after(stage_entity, stage_watermark) if stage_entity is not None else []
        )
        delivered_map = _collect_delivered_map(inv, cfg["target"])
        expected = expected_batch_files(samples, manifest, arm_name, msgs)
        scope = Scope(evidence.name, task_id, account, cfg["sender"], cfg["target"], cfg["stage"])
        audits = verify_batch(msgs, inv, scope, expected, watermark=watermark)
        stage_audit = (
            verify_stage_messages(
                stage_msgs,
                inv,
                scope,
                watermark=stage_watermark,
                expected_keys={r.volume for r in inv.rows if r.kind == "stage"},
            )
            if cfg["stage"]
            else {"visible": 0, "held": 0, "dependency": False}
        )
        telemetry = _checked_telemetry(
            server, cfg.budget, flags, files=len(samples), volumes=sum(map(len, delivered_map.values()))
        )
        media_checks, per_file_media, verification_dl_bytes = (
            await _verify_batch_downloaded_volumes(reader, msgs, inv, cfg["target"], samples, manifest)
            if verify_downloads
            else ([], {}, 0)
        )
        telemetry["metrics"]["verification_bytes"] = verification_dl_bytes
        mode_label = {
            "docker": "formal-candidate-docker",
            "nodev_source": "formal-candidate-nodev-source",
            "source": "uninstrumented-source",
        }.get(artifact_mode, "uninstrumented-source")
        result: dict[str, Any] = {
            "arm": arm_name,
            "mode": mode_label,
            "production_dependencies_verified": artifact_mode in ("docker", "nodev_source"),
            "docker_image_digest": docker_image_digest or None,
            "evidence_tier": "formal_artifact" if artifact_mode in ("docker", "nodev_source") else "real_observed",
            "batch_identity_sha256": _batch_identity(samples),
            "source_manifest": {name: ref.sha256 for name, ref in manifest.items()},
            "manifest_layouts": {
                name: sorted(ref.layouts[arm_name]) for name, ref in manifest.items() if arm_name in ref.layouts
            },
            "sample_count": len(samples),
            "sample_total_bytes": sum(int(s.get("size_bytes") or 0) for s in samples),
            "limit_mib": limit_mib,
            "threshold_bytes": threshold,
            "task_status": final.get("status"),
            "elapsed_seconds": round(elapsed, 3),
            "batch_audit_ok": True,
            "duplicate_count": sum(a["duplicate_count"] for a in audits),
            "delivered_map": _public_delivered_map(delivered_map, samples),
            "batch_audits": audits,
            "stage_audit": {
                **stage_audit,
                "records_before_reclaim": len(stage_before),
                "reclaimed_via_service": reclaimed_count,
                "records_after_reclaim": len(stage_after),
                "residual_stage_messages": len(stage_msgs),
            },
            "verify_downloads": verify_downloads,
            "media_checks": media_checks,
            "per_file_media_quality": per_file_media,
            "coverage_verified": (
                verify_downloads
                and per_file_media.keys() == manifest.keys()
                and all(report["all_ok"] for report in per_file_media.values())
            ),
            "verification_download_bytes": verification_dl_bytes,
            "process_peak_rss_bytes": getattr(server, "peak_rss_bytes", 0) or None,
            **telemetry,
        }
        keep_flag = env_gate.keep_messages() if keep_messages is None else bool(keep_messages)
        result["kept_messages"] = keep_flag
        write_sanitized_report(evidence / f"{arm_name}.json", result, forbidden_secrets(cfg))
        check_batch_service_arm(result)
        target_rows = [r for r in inv.rows if r.kind in ("message", "card") and r.peer == cfg["target"]]
        trial.confirm(
            target_rows,
            msgs,
            service=True,
            stage_reclaimed=bool(reclaimed_count),
            stage_rows=[r for r in inv.rows if r.kind == "stage"],
            stage_msgs=stage_msgs,
        )
        cfg.budget.reserve()
        cfg.budget.phase = "cleanup"
        await trials.cleanup(reader, keep=keep_flag)
        cfg.budget.phase = "scenario"
        return result
