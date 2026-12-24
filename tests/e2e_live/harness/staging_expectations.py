"""Independent acceptance criteria for the approved private staging (#103) scenarios."""

from __future__ import annotations

from typing import Any


def check_staging_scenario(rec: dict[str, Any]) -> None:
    """Assert strict, independent per-scenario invariants on sanitized staging reports."""
    sid = rec["scenario_id"]
    code = sid.split("_", 1)[0]
    rpc = rec["rpc"]
    audit = rec["target_audit"]
    notes = rec["notes"]

    def require(ok: bool, msg: str) -> None:
        if not ok:
            raise AssertionError(f"{code}: {msg}")

    require(rec["outcome"] == "pass" and rec["target_duplicate_count"] == 0, "unsuccessful scenario or duplicates")
    require(audit["ok"] and not audit["untracked_count"] and not audit["duplicate_count"], "invalid target audit")
    require(rec["unresolved_items"] == 0, "unresolved staging record remained")
    require(rec["stage_residual_messages"] == 0, "staging channel has residual messages after reclaim")

    if code == "C1":
        require(not rec["stage_hit"] and rec["stage_added_messages"] == 0, "ordinary success must not stage")
        require(rpc["stage_send_rpcs"] == 0 and audit["delivered_volumes"] == ["1", "2"], "unexpected C1 layout")
        return

    if code == "C2a":
        require(not rec["switches"]["PIKPAK_FMP4_STAGING"] and not rec["stage_hit"], "C2a control must disable staging")
        require(rec["stage_added_messages"] == 0 and rpc["stage_send_rpcs"] == 0, "C2a must not touch stage channel")
        require(rec["stream_runs"] == 3, "C2a expired ref without staging must re-upload 1.1 (3 total streams)")
        if rec["expiry_mode"] == "injected_target_rejection":
            require("inject_target_ref_expired" in rpc["interception_points"], "C2a expiry fault did not fire")
        require(rec["card_in_place_edited"] is True and rec["directory_links_verified"] is True, "C2a dir card check")
        return

    # All remaining scenarios (C2b..C11) MUST prove actual staging execution + clean business reclaim!
    require(rec["stage_hit"] is True and rec["stage_added_messages"] == 1, "staging path did not actually execute")
    require(rec["stage_reclaimed"] is True, "staged message was not independently reclaimed")
    require(rpc["stage_send_rpcs"] == 1, f"expected exactly 1 stage send RPC, got {rpc['stage_send_rpcs']}")
    if code != "C8a":
        require(rec["directory_links_verified"] is True, "directory card links missing or invalid")
        require(rec["card_in_place_edited"] is True, "directory card was not edited in place")

    _check_scenario_specifics(code, rec, rpc, notes, require)


def _check_refresh_group(code: str, rec: dict[str, Any], rpc: dict[str, Any], notes: list[str], require) -> None:
    if code == "C2b":
        require(rec["stream_runs"] == 2, "C2b must not re-stream staged 1.1")
        require(rec["dependency_blocked_cleanup"] is True, "cleanup not blocked while dependency active")
        require(rec["task_delete_blocked"] is True and rec["account_remove_blocked"] is True, "owner guards failed")
        require(len(rec["media_integrity"]) == 1 and rec["media_integrity"][0]["ok"], "C2b media integrity failed")
    elif code == "C3a":
        require(rec["expiry_mode"] == "stale_db_ref" and rec["stream_runs"] == 2, "C3a must refresh without re-upload")
        require(rec["stage_ref_changed_on_refresh"] is True, "C3a refreshed ref did not replace stale ref")
        require(rec["avoided_reupload_bytes_est"] > 0, "C3a avoided re-upload estimate missing")
        require(len(rec["media_integrity"]) == 1 and rec["media_integrity"][0]["ok"], "C3a media integrity failed")
    elif code == "C3b":
        require(rec["stage_refreshes_recorded"] == 1 and rec["stream_runs"] == 2, "C3b expired retry refresh missing")
        require("inject_target_ref_expired" in rpc["interception_points"], "C3b fault did not fire")
    elif code == "C3c":
        require(rec["expiry_mode"] == "real_wait" and rec["wait_seconds"] > 0, "C3c real wait missing")
        require(rec["stream_runs"] == 2, "C3c must not re-stream staged 1.1")
    elif code == "C4":
        require(rec["stage_refreshes_recorded"] == 1 and rec["stream_runs"] == 3, "C4 must repair after stage_gap")
        require("stage_gap_marked_dep_retained" in notes, "C4 stage_gap transition missing")
        require("mark_stage_gap" in rec["manual_actions"], "C4 manual stage_gap action missing")


def _check_lifecycle_and_reclaim_group(
    code: str, rec: dict[str, Any], rpc: dict[str, Any], notes: list[str], require
) -> None:
    if code == "C5":
        require(rec["edit_refusal_appended"] is True and rec["stream_runs"] == 2, "C5 edit refusal append failed")
        require("refuse_edit_1_1_time_expired" in rpc["interception_points"], "C5 edit refusal fault did not fire")
        require(len(rec["media_integrity"]) == 1 and rec["media_integrity"][0]["ok"], "C5 media integrity failed")
    elif code == "C6":
        require("drop_stage_send_resp" in rpc["interception_points"], "C6 stage send drop did not fire")
        require("false_release_blocked" in notes, "C6 false release guard did not execute")
    elif code == "C7":
        require("drop_target_send_resp" in rpc["interception_points"], "C7 target send drop did not fire")
        require("target_pending_blocked_stage_reclaim" in notes, "C7 pending target did not block stage reclaim")
        require(rpc["target_send_rpcs"] == 3, "C7 must send dir card + 1.1 + 1.2 without duplicate target sends")
    elif code == "C8a":
        require("new_staging_disabled_on_resume" in notes and "reconnected" in notes, "C8a restart/disable missing")
        require(rec["stream_runs"] == 2, "C8a must reuse staged 1.1 after restart with staging disabled")
    elif code == "C8b":
        require(rec["cancel_preserved_target"] is True, "C8b cancel withdrew target message")
        require(rec["dependency_blocked_cleanup"] is True and rec["task_delete_blocked"] is True, "C8b guards failed")
        require(rec["stream_runs"] == 3, "C8b must only stream root 1 + child 2.1 + child 2.2 (3 streams)")
    elif code == "C9":
        require("shared_stage_single_message_two_deps" in notes, "C9 did not share single stage message")
        require("reclaim_blocked_until_second_dep_confirmed" in notes, "C9 multi-dep reclaim guard missing")
        require(rec["dependency_blocked_cleanup"] is True, "C9 dependency block flag missing")
    elif code == "C10":
        for marker in (
            "perm_loss_preserved_evidence",
            "media_mismatch_preserved_evidence",
            "noforwards_preserved_evidence",
        ):
            require(marker in notes, f"C10 missing {marker}")
    elif code == "C11":
        require(rec["stage_reclaim_attempts"] == 3 and rpc["stage_delete_rpcs"] == 1, "C11 reclaim retry mismatch")
        require("reclaim_fail_before_send" in rpc["interception_points"], "C11 fail_before_send did not fire")
        require("reclaim_drop_delete_resp" in rpc["interception_points"], "C11 drop_delete_resp did not fire")
        require(rec["stream_runs"] == 2, "C11 reclaim retry must never re-upload or re-publish")


def _check_scenario_specifics(code: str, rec: dict[str, Any], rpc: dict[str, Any], notes: list[str], require) -> None:
    if code in {"C2b", "C3a", "C3b", "C3c", "C4"}:
        _check_refresh_group(code, rec, rpc, notes, require)
    else:
        _check_lifecycle_and_reclaim_group(code, rec, rpc, notes, require)


def check_staging_service_comparison(arms: list[dict[str, Any]], *, keep_messages: bool = False) -> None:
    """Validate Track 1 uninstrumented staging on/off comparison arms."""
    if len(arms) != 2:
        raise AssertionError("Expected baseline and candidate staging service arms")
    by_name = {a["arm"]: a for a in arms}
    base = by_name["baseline_staging_off"]
    cand = by_name["candidate_staging_on"]
    for arm in (base, cand):
        if arm["task_status"] != "completed" or not arm["target_audit"]["ok"] or arm["duplicate_count"]:
            raise AssertionError(f"Service arm {arm['arm']} failed target delivery verification")
        stage = arm["stage_audit"]
        residual = stage["residual_stage_messages"]
        if keep_messages and arm is cand:
            if any(
                stage.get(k, 0) != residual
                for k in ("visible", "held", "records_before_reclaim", "records_after_reclaim")
            ):
                raise AssertionError("Retained staging messages do not match the verified inventory")
        elif residual or stage.get("records_after_reclaim", 0):
            raise AssertionError(f"Service arm {arm['arm']} left residual staging messages")
    if base["stage_audit"]["visible"] != 0 or base["stage_audit"]["records_before_reclaim"] != 0:
        raise AssertionError("Baseline arm with PIKPAK_FMP4_STAGING=false touched staging channel")
    if base["target_audit"]["delivered_volumes"] != cand["target_audit"]["delivered_volumes"]:
        raise AssertionError("Baseline and candidate arms delivered different volume sets")
