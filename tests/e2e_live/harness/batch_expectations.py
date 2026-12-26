"""Independent acceptance assertions for #105 (mixed-batch fault drills, formal artifact & enablement matrix)."""

from __future__ import annotations

import re
from typing import Any

from .batch_delivery import check_plan_scope, e7_fingerprint
from .traffic_eval import BASE_RECOVERY_KEY, CAPABILITY_KEYS, DeliveryArmAccounting, compare_delivery_arms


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

    failed_checks = [key for key, value in rec.get("checks", {}).items() if value is not True]
    _require(code, rec["outcome"] == "pass", f"scenario failed: {failed_checks or rec.get('errors')}")
    _require(code, rec.get("batch_audit_ok") is True, "final verify_batch failed")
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
        "post_reconnect",
        "post_retry_missing",
        "post_settlement",
        "post_cleanup",
    ):
        _require(code, stage_name in stages, f"missing stage snapshot {stage_name}")
    pf = stages["post_fault"]
    after = stages["post_reconnect"]
    _require(code, after.get("client_reconnected") is True and pf.items() <= after.items(), "lost state on reconnect")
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


def _check_e2_edge_deliveries(code: str, rec: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("in_place_edit_ok") is True, "in-place edit path failed")
    _require(code, checks.get("edit_refusal_appended_same_doc") is True, "edit refusal did not reuse Document")
    _require(code, checks.get("unfinished_dir_retained_plan") is True, "unfinished directory settled prematurely")
    _require(code, checks.get("unfinished_dir_retry_zero_video_uploads") is True, "directory retry re-uploaded videos")
    _require(code, checks.get("unknown_receipt_blocked_retry_missing") is True, "pending receipt allowed retry_missing")
    _require(code, checks.get("unknown_receipt_reconciled_zero_dup") is True, "unknown receipt created duplicate")


def _check_e3_cancel_and_incomplete(code: str, rec: dict[str, Any], stages: dict[str, Any]) -> None:
    checks = rec["checks"]
    _require(code, checks.get("cancel_did_not_withdraw_messages") is True, "cancel withdrew posted messages")
    _require(code, checks.get("incomplete_evidence_blocked_settlement") is True, "incomplete plan allowed settlement")
    _require(code, checks.get("incomplete_evidence_retained_source") is True, "incomplete file entered cleanup")
    _require(code, checks.get("post_cancel_retry_skipped_settled_file") is True, "post-cancel retry re-sent file_ok")
    _require(code, checks.get("post_cancel_retry_skipped_delivered_vol") is True, "post-cancel retry re-sent vol 1")
    _require(code, "post_cancel" in stages and "post_settlement" in stages, "missing cancel/settlement stages")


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
    _require(code, checks.get("all_switches_disabled_before_reconnect") is True, "switches were not turned off")
    _require(code, checks.get("pending_before_reconnect") is True, "no pending send before reconnect")
    before = rec["stages"]["post_phase1_all_on"]["delivery_scope"]
    after = rec["stages"]["post_phase2_all_off"]["delivery_scope"]
    check_plan_scope(code, before)
    _require(code, before == after, "rollback changed the saved boundaries")
    _require(code, checks.get("saved_v2_fanout_recovered") is True, "saved v2 fanout layout failed recovery")
    _require(code, checks.get("saved_early_close_boundary_verified") is True, "saved early boundary failed recovery")
    _require(
        code, checks.get("saved_continuous_plan_recovered_per_vol") is True, "saved continuous plan failed fallback"
    )
    _require(code, checks.get("saved_stage_refreshed_and_reclaimed") is True, "saved stage failed after disable")
    _require(code, checks.get("zero_new_stage_posts_after_disable") is True, "new stage created while disabled")
    _require(code, checks.get("saved_assembly_held_and_released") is True, "saved assembly auto-ran with reuse off")
    _require(code, checks.get("late_receipt_reconciled") is True, "late receipt failed after switch-off")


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
    names = ["baseline_all_off", "candidate_fanout3_continuous", "candidate_combined_opt"]
    _require(code, [a["arm"] for a in arms] == names and len(deltas) == 2, "missing baseline/candidate comparison")
    _require(code, set(rec["stages"]) == set(names), "missing per-arm evidence")
    baseline = DeliveryArmAccounting(**arms[0])
    for arm in arms:
        stage = rec["stages"][arm["arm"]]
        fingerprint = e7_fingerprint(stage.get("source_sha256") or {}, stage.get("delivery_scope") or {})
        _require(code, arm["delivery_fingerprint"] == fingerprint == baseline.delivery_fingerprint, "scope mismatch")
        _require(code, stage["task_status"] == "completed", "batch not settled")
        _require(
            code,
            arm["sample_count"] == 3 and arm["visible_messages"] == stage["visible_messages"] == 9,
            "incomplete fixture delivery",
        )
        _require(code, arm["complete"] is True and arm["undelivered_s"] == 0.0, f"incomplete arm {arm['arm']}")
        _require(code, arm["duplicate_messages"] == 0, f"duplicate messages in arm {arm['arm']}")
        _require(
            code,
            arm["attempts"] is not None
            and arm["failed_attempts"] is not None
            and 0 <= arm["failed_attempts"] < arm["attempts"],
            "missing upload attempts",
        )
        _require(code, 0 < arm["tg_upload_confirmed_bytes"] <= arm["tg_upload_requested_bytes"], "missing video ACKs")
    for candidate, delta in zip(arms[1:], deltas, strict=True):
        expected = compare_delivery_arms(baseline, DeliveryArmAccounting(**candidate))
        _require(code, delta == expected, "traffic delta violated accounting invariants")


def _check_downloaded_batch(arm: dict[str, Any]) -> None:
    delivered = arm["delivered_map"]
    manifest = arm.get("source_manifest") or {}
    checks = arm.get("media_checks") or []
    quality = arm.get("per_file_media_quality") or {}
    pairs = [(mc.get("file_name"), mc.get("volume")) for mc in checks]
    expected = [(name, key) for name, keys in delivered.items() for key in keys]
    if (
        not expected
        or set(pairs) != set(expected)
        or len(pairs) != len(set(expected))
        or any(mc.get("ok") is not True for mc in checks)
        or quality.keys() != delivered.keys()
        or manifest.keys() != delivered.keys()
        or arm.get("coverage_verified") is not True
    ):
        raise AssertionError(f"Batch service arm {arm['arm']} failed downloaded media verification")
    for name, report in quality.items():
        if (
            not delivered[name]
            or report.get("volumes") != delivered[name]
            or report.get("source_sha256") != manifest[name]
            or report.get("all_ok") is not True
            or report.get("duration_ok") is not True
            or report.get("video_frames_exact_match") is not True
            or report.get("audio_coverage_ok") is not True
        ):
            raise AssertionError(f"Batch service arm {arm['arm']} lacks complete source coverage")


def check_batch_service_arm(arm: dict[str, Any]) -> None:
    name = arm["arm"]
    if arm["task_status"] != "completed" or arm["duplicate_count"] != 0:
        raise AssertionError(f"Batch service arm {name} failed completion or had duplicates")
    if arm.get("batch_audit_ok") is not True:
        raise AssertionError(f"Batch service arm {name} failed verify_batch")
    stage = arm.get("stage_audit") or {}
    if not arm.get("kept_messages") and stage.get("residual_stage_messages", 0) != 0:
        raise AssertionError(f"Batch service arm {name} retained staging messages")
    layouts = arm.get("manifest_layouts") or {}
    delivered = arm["delivered_map"]
    if any(sorted(delivered.get(file, ())) != sorted(keys) for file, keys in layouts.items()):
        raise AssertionError("Batch service arm delivered mismatched volume keys")
    if arm.get("verify_downloads") is True:
        _check_downloaded_batch(arm)
    elif arm.get("source_manifest") and layouts.keys() != delivered.keys():
        raise AssertionError("Batch service arm lacks independent volume keys")
    elif arm.get("coverage_verified") or arm.get("media_checks") or arm.get("verification_download_bytes"):
        raise AssertionError("Unexpected media evidence without download authorization")


def check_batch_service_comparison(arms: list[dict[str, Any]]) -> bool:
    """Validate observation scope. Only full content comparison permits a net-benefit verdict."""
    if len(arms) < 2 or len({a["arm"] for a in arms}) != len(arms):
        raise AssertionError("Batch service comparison requires distinct baseline and candidate arms")
    for arm in arms:
        check_batch_service_arm(arm)
    identities = {arm.get("batch_identity_sha256") for arm in arms}
    if len(identities) != 1 or not next(iter(identities)):
        raise AssertionError("Batch service arms did not run on the identical remote batch identity")
    files = arms[0]["delivered_map"].keys()
    if not files or any(arm["delivered_map"].keys() != files for arm in arms):
        raise AssertionError("Batch service arms delivered mismatched file scopes")
    manifest = arms[0].get("source_manifest")
    if any(arm.get("source_manifest") != manifest for arm in arms):
        raise AssertionError("Batch service arms used different source originals")
    return all(arm.get("coverage_verified") is True for arm in arms)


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
