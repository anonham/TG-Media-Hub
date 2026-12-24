"""Independent acceptance assertions for #104 (multi-volume sizing, early close, continuous read, playback)."""

from __future__ import annotations

from typing import Any


def _require(code: str, ok: bool, msg: str) -> None:
    if not ok:
        raise AssertionError(f"{code}: {msg}")


def check_volumes_scenario(rec: dict[str, Any]) -> None:
    """Assert strict per-scenario delivery, boundary, fallback, and playback invariants."""
    sid = str(rec["scenario_id"])
    code = sid.split("_", 1)[0]
    audit = rec["target_audit"]
    switches = rec["switches"]
    quality = rec.get("quality_report")

    _require(code, rec["outcome"] == "pass" and rec["duplicate_count"] == 0, "unsuccessful scenario or duplicates")
    _require(code, audit["ok"] and not audit["untracked_count"] and not audit["duplicate_count"], "target audit failed")
    _require(code, rec["undelivered_s"] == 0.0 and rec["gaps"] == 0, "incomplete delivery cannot count as pass")
    _require(code, rec["delivered_parts"] >= 2, f"expected multi-volume delivery, got {rec['delivered_parts']}")

    if quality is not None:
        _require(code, quality["ok"], f"playback/media quality failed: {quality.get('errors')}")
        _require(code, quality["all_decodable"] and quality["all_seekable"], "volume decode or seek failed")
        _require(
            code, quality["all_sidx_present"] and quality["all_mfhd_one"] and quality["all_tfdt_zero"], "fmp4 box check"
        )

    if code == "D4":
        _check_d4_early_close(code, sid, rec, switches)
    elif code == "D5":
        _require(code, rec["early_close_committed"] is True, "D5 time-pressure early close did not commit")
        _require(
            code, rec["early_close_reason"] in ("slow", "time"), f"unexpected D5 reason {rec['early_close_reason']}"
        )
        _require(code, rec["early_close_reopen_distinct_file_id"] is True, "D5 remainder reused parent file_id")
    elif code == "D6":
        _require(code, rec["early_close_committed"] is True, "D6 FloodPremiumWaitError tainted early close")
        _require(code, rec["early_close_no_oob_bytes"] is True, "D6 sent out-of-bounds bytes")
    elif code == "D7":
        _require(code, rec["early_close_committed"] is False, "D7 unsupported layout must NOT early-close")
        _require(code, rec["hit_status"] == "fallback", f"D7 expected fallback, got {rec['hit_status']}")
    elif code == "D8":
        _check_d8_continuous(code, sid, rec, switches)
    elif code == "D9":
        _check_d9_lifecycle(code, sid, rec)
    elif code == "D10":
        _require(code, rec["continuous_shared"] is False, "D10 unsupported layout must NOT share FFmpeg")
        _require(code, rec["hit_status"] == "fallback", f"D10 expected fallback, got {rec['hit_status']}")
    elif code == "D11":
        _require(code, quality is not None and quality["ok"], "D11 requires verified media quality report")


def _check_d4_early_close(code: str, sid: str, rec: dict[str, Any], switches: dict[str, Any]) -> None:
    mode = switches["PIKPAK_FMP4_EARLY_CLOSE"]
    if mode == "off":
        _require(
            code,
            rec["early_close_committed"] is False and rec["early_close_candidates"] == 0,
            "off mode logged early close",
        )
    elif mode == "observe":
        _require(code, rec["early_close_committed"] is False, "observe mode must never commit early close")
        _require(code, rec["early_close_candidates"] >= 1, "observe mode did not observe candidate boundary")
        _require(code, rec["hit_status"] == "observed_only", "observed candidate must not count as early-closed")
    elif mode == "apply":
        _require(code, rec["early_close_committed"] is True, f"{sid}: apply mode failed to commit early close")
        _require(code, rec["early_close_no_oob_bytes"] is True, "early close sent bytes past committed boundary")
        _require(code, rec["early_close_reopen_distinct_file_id"] is True, "remainder must use a new file_id")
        _require(code, rec["early_close_keep_bytes"] > 0, "early close recorded zero retained bytes")
        _require(code, rec["hit_status"] == "hit", "apply early close must be recorded as hit")


def _check_d8_continuous(code: str, sid: str, rec: dict[str, Any], switches: dict[str, Any]) -> None:
    if switches["PIKPAK_FMP4_CONTINUOUS"]:
        _require(code, rec["continuous_shared"] is True, f"{sid}: adjacent volumes did not share FFmpeg")
        _require(code, rec["ffmpeg_starts"] == 1, f"{sid}: expected 1 FFmpeg start, got {rec['ffmpeg_starts']}")
        _require(code, rec["hit_status"] == "hit", "continuous true must be recorded as hit")
    else:
        _require(code, rec["continuous_shared"] is False, "continuous false must not share FFmpeg")
        _require(code, rec["ffmpeg_starts"] >= rec["delivered_parts"], "per-volume mode must spawn per volume")


def _check_d9_lifecycle(code: str, sid: str, rec: dict[str, Any]) -> None:
    if "sparse" in sid:
        _require(code, rec["sparse_skipped_delivered_middle"] is True, "sparse repair re-read delivered middle volume")
        _require(code, rec["continuous_shared"] is False, "sparse non-adjacent repair must not share FFmpeg across gap")
    elif "pause" in sid:
        _require(code, rec["pause_preserved_prior_volume"] is True, "pause/disable did not preserve delivered volume")


def check_volumes_service_comparison(arms: list[dict[str, Any]]) -> None:
    """Validate Track 1 uninstrumented source-service comparison arms for #104."""
    if len(arms) < 2:
        raise AssertionError("Expected at least baseline and one candidate volumes service arm")
    delivered_sets = []
    for arm in arms:
        if arm["task_status"] != "completed" or not arm["target_audit"]["ok"] or arm["duplicate_count"]:
            raise AssertionError(f"Volumes service arm {arm['arm']} failed target delivery verification")
        if len(arm["target_audit"]["delivered_volumes"]) < 2:
            raise AssertionError(f"Volumes service arm {arm['arm']} did not split into >= 2 volumes")
        for mc in arm.get("media_checks") or []:
            if not mc.get("ok"):
                raise AssertionError(f"Volumes service arm {arm['arm']} failed media check: {mc.get('errors')}")
        delivered_sets.append(arm["sample_size_bytes"])
    if len(set(delivered_sets)) != 1:
        raise AssertionError("Service comparison arms did not test the exact same remote sample")
