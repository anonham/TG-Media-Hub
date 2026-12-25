"""Independent acceptance assertions for #105 (mixed-batch fault drills, formal artifact & enablement matrix)."""

from __future__ import annotations

import re
from typing import Any

from .traffic_eval import BASE_RECOVERY_KEY, CAPABILITY_KEYS


def _require(code: str, ok: bool, msg: str) -> None:
    if not ok:
        raise AssertionError(f"{code}: {msg}")


def check_batch_scenario(rec: dict[str, Any]) -> None:
    """Assert strict per-scenario delivery, isolation, recovery, settlement, and cleanup invariants."""
    sid = str(rec["scenario_id"])
    match = re.fullmatch(r"(E[1-7])[a-z]?", sid.partition("_")[0])
    if not match:
        raise AssertionError(f"Unknown mixed-batch scenario {sid}")
    code = match[1]

    _require(code, rec["outcome"] == "pass", f"scenario failed: {rec.get('errors')}")
    _require(code, rec["target_duplicate_count"] == 0, "duplicate target messages observed")
    _require(code, rec["stage_residual_messages"] == 0, "residual staging messages after teardown")
    _require(code, rec["unresolved_items"] == 0, "unresolved ledger items remained")

    stages = rec.get("stages") or {}
    _require(code, bool(stages), "missing stage-by-stage state snapshots")

    if code == "E1":
        _check_e1_mixed_lifecycle(code, rec, stages)
    elif code == "E2":
        _check_e2_edge_deliveries(code, rec)
    elif code == "E3":
        _check_e3_cancel_and_incomplete(code, rec, stages)
    elif code == "E4":
        _check_e4_local_vs_global(code, rec)
    elif code == "E5":
        _check_e5_switch_off_rollback(code, rec)
    elif code == "E6":
        _check_e6_cleanup_retry_modes(code, rec)
    elif code == "E7":
        _check_e7_combined_comparison(code, rec)


def _check_e1_mixed_lifecycle(code: str, rec: dict[str, Any], stages: dict[str, Any]) -> None:
    for stage_name in (
        "pre_fault",
        "post_fault",
        "post_restart",
        "post_retry_missing",
        "post_settlement",
        "post_cleanup",
    ):
        _require(code, stage_name in stages, f"missing stage snapshot {stage_name}")
    pf = stages["post_fault"]
    _require(
        code,
        set(pf["settled_files"]) == {"file_ok", "file_later"} and pf["open_plan_files"] == ["file_mid"],
        "file_ok and file_later must settle independently while file_mid holds open plan",
    )
    _require(code, "file_mid" not in pf["pending_cleanup_ids"], "gap file entered cleanup before settlement")
    _require(code, pf["stage_held_count"] == 1, "waiting child 2.1 was not staged during fault")
    prm = stages["post_retry_missing"]
    _require(code, prm["retry_missing_streamed_files"] == ["file_mid"], "retry-missing re-read unrelated files")
    _require(code, prm["retry_missing_streamed_keys"] == ["2.2"], "retry-missing re-uploaded non-missing volume")
    _require(code, prm["stage_refreshed"] is True, "staged waiting child did not refresh on expired ref")
    ps = stages["post_settlement"]
    _require(
        code,
        ps["task_status"] == "completed"
        and set(ps["settled_files"]) == {"file_ok", "file_mid", "file_later"}
        and not ps["open_plan_files"]
        and not ps["volume_gaps"],
        "atomic batch settlement incomplete",
    )
    pc = stages["post_cleanup"]
    _require(
        code,
        pc["cleanup_retry_upload_rpcs"] == 0
        and pc["cleanup_retry_send_rpcs"] == 0
        and not pc["pending_cleanup_ids"]
        and pc["stage_reclaimed"] is True,
        "cleanup retry must not re-send video and must clear pending cleanup + stage",
    )
    _require(code, rec["batch_audit_ok"] is True, "final verify_batch failed")


def _check_e2_edge_deliveries(code: str, rec: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("in_place_edit_ok") is True, "in-place edit path failed")
    _require(code, checks.get("edit_refusal_appended_same_doc") is True, "edit refusal did not reuse Document")
    _require(code, checks.get("unfinished_dir_retained_plan") is True, "unfinished directory settled prematurely")
    _require(code, checks.get("unfinished_dir_retry_zero_video_uploads") is True, "directory retry re-uploaded videos")
    _require(code, checks.get("unknown_receipt_blocked_retry_missing") is True, "pending receipt allowed retry_missing")
    _require(code, checks.get("unknown_receipt_reconciled_zero_dup") is True, "unknown receipt created duplicate")
    _require(code, rec["batch_audit_ok"] is True, "final verify_batch failed")


def _check_e3_cancel_and_incomplete(code: str, rec: dict[str, Any], stages: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("cancel_did_not_withdraw_messages") is True, "cancel withdrew posted messages")
    _require(code, checks.get("incomplete_evidence_blocked_settlement") is True, "incomplete plan allowed settlement")
    _require(code, checks.get("incomplete_evidence_retained_source") is True, "incomplete file entered cleanup")
    _require(code, checks.get("post_cancel_retry_skipped_settled_file") is True, "post-cancel retry re-sent file_ok")
    _require(code, checks.get("post_cancel_retry_skipped_delivered_vol") is True, "post-cancel retry re-sent vol 1")
    _require(code, "post_cancel" in stages and "post_settlement" in stages, "missing cancel/settlement stages")
    _require(code, rec["batch_audit_ok"] is True, "final verify_batch failed")


def _check_e4_local_vs_global(code: str, rec: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("local_failure_isolated_later_file_ok") is True, "local failure blocked later file")
    for global_kind in ("permission_denied", "pikpak_quota", "global_flood_wait", "pikpak_risk_control"):
        _require(code, checks.get(f"global_{global_kind}_stopped_batch") is True, f"{global_kind} did not halt batch")
        _require(
            code,
            checks.get(f"global_{global_kind}_preserved_prior_file") is True,
            f"{global_kind} lost prior settled file",
        )


def _check_e5_switch_off_rollback(code: str, rec: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("all_switches_disabled_before_restart") is True, "switches were not turned off")
    _require(code, checks.get("saved_v2_fanout_recovered") is True, "saved v2 fanout layout failed recovery")
    _require(code, checks.get("saved_early_close_boundary_verified") is True, "saved early boundary failed recovery")
    _require(
        code, checks.get("saved_continuous_plan_recovered_per_vol") is True, "saved continuous plan failed fallback"
    )
    _require(code, checks.get("saved_stage_refreshed_and_reclaimed") is True, "saved stage failed after disable")
    _require(code, checks.get("zero_new_stage_posts_after_disable") is True, "new stage created while disabled")
    _require(code, checks.get("saved_assembly_held_and_released") is True, "saved assembly auto-ran with reuse off")
    _require(code, checks.get("late_receipt_reconciled") is True, "late receipt failed after switch-off")
    _require(code, rec["batch_audit_ok"] is True, "final verify_batch failed")


def _check_e6_cleanup_retry_modes(code: str, rec: dict[str, Any]) -> None:
    checks = rec["checks"]
    for mode in ("archive", "delete"):
        _require(code, checks.get(f"{mode}_failed_first_retained_pending") is True, f"{mode} lost pending cleanup")
        _require(code, checks.get(f"{mode}_clear_finished_protected") is True, f"{mode} clear_finished removed pending")
        _require(code, checks.get(f"{mode}_retry_cleanup_zero_video_rpcs") is True, f"{mode} retry re-sent video")
        _require(code, checks.get(f"{mode}_retry_cleanup_resolved") is True, f"{mode} cleanup did not resolve")
        _require(code, checks.get(f"{mode}_gap_file_never_cleaned") is True, f"{mode} touched unsettled gap file")


def _check_e7_combined_comparison(code: str, rec: dict[str, Any]) -> None:
    arms = rec.get("comparison_arms") or []
    deltas = rec.get("comparisons") or []
    _require(code, len(arms) >= 2 and len(deltas) >= 1, "missing baseline/candidate combined comparison")
    fingerprints = {arm["delivery_fingerprint"] for arm in arms}
    _require(code, len(fingerprints) == 1, "combined comparison arms delivered different scopes")
    for arm in arms:
        _require(code, arm["complete"] is True and arm["undelivered_s"] == 0.0, f"incomplete arm {arm['arm']}")
        _require(code, arm["duplicate_messages"] == 0, f"duplicate messages in arm {arm['arm']}")
    for delta in deltas:
        inv = delta.get("accounting_invariants") or {}
        _require(
            code,
            inv.get("requested_and_confirmed_kept_separate") is True
            and inv.get("verification_download_segregated") is True
            and inv.get("failed_attempts_included") is True,
            "traffic delta violated accounting invariants",
        )


def check_batch_service_arm(arm: dict[str, Any]) -> None:
    name = arm["arm"]
    if arm["task_status"] != "completed" or arm["duplicate_count"] != 0:
        raise AssertionError(f"Batch service arm {name} failed completion or had duplicates")
    if arm.get("batch_audit_ok") is not True:
        raise AssertionError(f"Batch service arm {name} failed verify_batch")
    stage = arm.get("stage_audit") or {}
    if not arm.get("kept_messages") and stage.get("residual_stage_messages", 0) != 0:
        raise AssertionError(f"Batch service arm {name} retained staging messages")
    if arm.get("verify_downloads"):
        checks = arm.get("media_checks") or []
        if not checks or any(mc.get("ok") is not True for mc in checks):
            raise AssertionError(f"Batch service arm {name} failed downloaded media verification")


def check_batch_service_comparison(arms: list[dict[str, Any]]) -> None:
    if len(arms) < 2 or len({a["arm"] for a in arms}) != len(arms):
        raise AssertionError("Batch service comparison requires distinct baseline and candidate arms")
    for arm in arms:
        check_batch_service_arm(arm)
    identities = {arm.get("batch_identity_sha256") for arm in arms}
    if len(identities) != 1 or not next(iter(identities)):
        raise AssertionError("Batch service arms did not run on the identical remote batch identity")
    delivered = {tuple(sorted((fid, tuple(vols)) for fid, vols in arm["delivered_map"].items())) for arm in arms}
    if len(delivered) != 1:
        raise AssertionError("Batch service arms delivered mismatched file/volume scopes")


def check_enablement_matrix(matrix: dict[str, Any]) -> None:
    entries = matrix.get("capabilities") or []
    switches = {e["switch"] for e in entries}
    required = set(CAPABILITY_KEYS) | {BASE_RECOVERY_KEY}
    if switches != required:
        raise AssertionError(f"Enablement matrix switches mismatch: {switches ^ required}")
    for entry in entries:
        if entry["switch"] == "PIKPAK_FMP4_STAGING" and entry["recommended_verdict"] == "default_enable":
            raise AssertionError("Private staging must remain explicit opt-in or off")
        if not entry.get("rollback_path") or not entry.get("applicable_scope"):
            raise AssertionError(f"Entry {entry['switch']} missing rollback_path or applicable_scope")
