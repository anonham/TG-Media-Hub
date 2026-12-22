"""Independent acceptance criteria for the approved Telegram recovery scenarios."""

from typing import Any


def check_scenario(rec: dict[str, Any], spec: dict[str, Any]) -> None:
    """Raise immediately, including when the transport returned a failure without raising."""
    name = rec["scenario_id"].split("_", 1)[0]
    rpc, audit = rec["rpc"], rec["target_audit"]
    notes = rec["notes"]

    def require(ok, message):
        if not ok:
            raise AssertionError(f"{name}: {message}")

    require(rec["outcome"] == "pass" and rec["duplicate_count"] == 0, "unsuccessful scenario")
    if name != "B16":
        require(audit["ok"] and not audit["untracked_count"] and not audit["duplicate_count"], "invalid audit")
    for rule in spec.get("rules", []):
        require(rule.label in rpc["interception_points"], "fault did not trigger")
    if spec.get("crash_point"):
        require("crash_triggered" in notes, "checkpoint was not interrupted")
    if spec.get("reconnect_client_fn"):
        require("reconnected" in notes and "resumed" in notes, "no recovery after reconnect")
    if name in {"B8", "B9d", "B17"}:
        require(not rec["visible_messages"] and not rpc["send_rpcs"], "unexpected delivery")
        return
    fallback = name in {"B3", "B4", "B6"} or (name == "B2" and not spec["prefix_repair"])
    if name not in {"B1", "B16", "B7"}:
        require(audit["delivered_volumes"] == (["1.1", "1.2"] if fallback else ["1"]), "wrong delivery layout")
        require(not audit["pending_volumes"], "unresolved operation")
    if fallback:
        require(rec["stream_runs"] == 3 and rpc["repair_part_rpcs"] == int(name == "B4"), "unexpected fallback")
    elif name in {"B1", "B2", "B5"}:
        require(
            rec["stream_runs"] == 1 and rpc["repair_part_rpcs"] == 1 and rpc["assembly_rpcs"] == 2, "missing repair"
        )
        require(rec["missing_part_index"] == (0 if "_p0_" in rec["scenario_id"] else 1), "wrong missing part")
    if name == "B1" or (spec.get("verify_download", True) and name != "B16"):
        checks = rec["media_integrity"]
        require(
            len(checks) == (2 if fallback else 1) and all(c["ok"] and c["sha256_match"] for c in checks),
            "missing or invalid original document",
        )
    _check_recovery(rec, name, require)


def _check_recovery(rec, name, require):
    rpc, notes = rec["rpc"], rec["notes"]
    if name in {"B9a", "B9b", "B9c", "B10", "B11", "B11b"}:
        require(rec["stream_runs"] == 1, "unexpected retransmission")
    if name == "B9b":
        require("resumed" in notes and rpc["assembly_rpcs"] == 1, "assembled document was not reused")
    if name in {"B9c", "B10", "B11", "B11b"}:
        require("resumed" in notes and rec["server_input_reusable"] is True, "input reuse not demonstrated")
    if name in {"B13", "B13b", "B14", "B15"}:
        require("single_send_id" in notes and rec["visible_messages"] == 1, "unexpected send identity")
        require(rpc["send_rpcs"] >= 2 if name == "B15" else rpc["send_rpcs"] == 1, "unexpected send count")
    if name in {"B14", "B15"}:
        require(rec["manual_review_result"] == "reviewed_missing_replay_same_id", "missing review")
    if name == "B16":
        require(
            rpc["send_rpcs"] == 1 and rpc["edit_rpcs"] == 2 and "MessageNotModifiedError" in rpc["server_errors"],
            "in-place edit recovery not observed",
        )


def check_service_arm(result: dict[str, Any]) -> None:
    audit = result["target_audit"]
    if (
        result["task_status"] != "completed"
        or not audit["ok"]
        or audit["duplicate_count"]
        or audit["untracked_count"]
        or audit["pending_volumes"]
        or audit["delivered_volumes"] != ["1", "2"]
        or [log["part"] for log in result["transfer_logs"] if log["result"] == "ok"] != [1, 2]
    ):
        raise AssertionError("Service arm lacks complete two-volume delivery evidence")
