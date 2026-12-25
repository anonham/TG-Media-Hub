"""Independent acceptance assertions for #104 (multi-volume sizing, early close, continuous read, playback)."""

from __future__ import annotations

import re
from typing import Any


def _require(code: str, ok: bool, msg: str) -> None:
    if not ok:
        raise AssertionError(f"{code}: {msg}")


def check_volumes_scenario(rec: dict[str, Any]) -> None:
    """Assert strict per-scenario delivery, boundary, fallback, and playback invariants."""
    sid = str(rec["scenario_id"])
    match = re.fullmatch(r"(D(?:[1-9]|10|11))[a-z]?", sid.partition("_")[0])
    if not match:
        raise AssertionError(f"Unknown volumes scenario {sid}")
    code = match[1]
    audit = rec["target_audit"]
    switches = rec["switches"]
    quality = rec.get("quality_report")

    _require(code, rec["outcome"] == "pass" and rec["duplicate_count"] == 0, "unsuccessful scenario or duplicates")
    _require(code, audit["ok"] and not audit["untracked_count"] and not audit["duplicate_count"], "target audit failed")
    _require(code, rec["undelivered_s"] == 0.0 and rec["gaps"] == 0, "incomplete delivery cannot count as pass")
    _require(code, rec["delivered_parts"] >= 2, f"expected multi-volume delivery, got {rec['delivered_parts']}")

    _require(code, rec["planned_parts"] == rec["delivered_parts"] == len(audit["delivered_volumes"]), "plan mismatch")
    _require(code, rec["upload_sent_bytes"] >= rec["upload_confirmed_bytes"] > 0, "invalid upload counters")
    _require(code, not rec["quality_requested"] or quality is not None, "missing requested playback checks")
    if quality is not None:
        _require(code, quality["ok"], f"playback/media quality failed: {quality.get('errors')}")
        _require(code, quality["all_decodable"] and quality["all_seekable"], "volume decode or seek failed")
        _require(
            code, quality["all_sidx_present"] and quality["all_mfhd_one"] and quality["all_tfdt_zero"], "fmp4 box check"
        )

    if rec["early_close_committed"]:
        _require(
            code, rec["early_close_keep_bytes"] > 0 and rec["early_close_no_oob_bytes"], "unverified retained bytes"
        )
        _require(code, rec["early_close_reopen_distinct_file_id"], "remainder reused parent file_id")
    if code in ("D1", "D2", "D3"):
        _check_sizing(code, rec)
    elif code == "D4":
        _check_d4_early_close(code, sid, rec, switches)
    elif code == "D5":
        _require(code, rec["early_close_committed"] is True, "D5 time-pressure early close did not commit")
        _require(
            code, rec["early_close_reason"] in ("slow", "time"), f"unexpected D5 reason {rec['early_close_reason']}"
        )
        _require(code, rec["early_close_reopen_distinct_file_id"] is True, "D5 remainder reused parent file_id")
    elif code == "D6":
        _require(code, rec["early_close_committed"] is True, "D6 FloodPremiumWaitError tainted early close")
        _require(
            code,
            "inject_flood_premium_wait_1s" in rec["interception_points"]
            and rec["premium_wait_before_commit"]
            and rec["early_close_confirmed_bytes"] > 0,
            "missing in-flight Premium wait before close",
        )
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


def _check_sizing(code: str, rec: dict[str, Any]) -> None:
    mode = rec["switches"]["PIKPAK_FMP4_SIZING"]
    fanout = rec["switches"]["PIKPAK_FMP4_SPLIT_FANOUT"]
    splits = rec["applied_parts"]
    status = rec["hit_status"]
    profile = rec["network_profile"]
    if code == "D3":
        _require(
            code,
            fanout == 0
            and mode == "apply"
            and set(rec["sizing_modes"]) == {"observe"}
            and splits[:1] == [2]
            and status != "hit",
            "fanout=0 must downgrade to observe",
        )
    elif code == "D1" and mode == "apply":
        _require(
            code,
            status == "fallback"
            and rec["fallback_reason"] == "no_safe_cut"
            and not splits
            and rec["delivered_parts"] == 2,
            "unsafe TS cut or missing fallback",
        )
    elif code == "D1":
        off = mode == "off"
        _require(
            code,
            fanout == (0 if off else 3)
            and splits[:1] == ([2] if off else [3])
            and status == ("control" if off else "observed_only"),
            "unexpected TS fanout or sizing attribution",
        )
    elif profile == "link_refresh_403":
        _require(code, rec["expired_403_count"] > 0 and rec["fresh_requests"] > 0, "link refresh not exercised")
    elif profile == "short_jitter_recover":
        _require(
            code, not rec["false_aborts"] and not splits and rec["delivered_parts"] == 2, "aborted on short jitter"
        )
    else:
        _require(
            code, profile == "virtual_slow_4078s" and splits[:1] == [3] and fanout == 3, "expected three-way MP4 split"
        )
        _require(code, status == ("hit" if mode == "apply" else "control"), "wrong MP4 sizing attribution")


def check_aac_counterexample(results: dict[str, Any]) -> None:
    for case in ("bf_0", "bf_3"):
        for metric in (
            "video_frames_match",
            "audio_sample_counts_match",
            "first_aac_frame_differs_without_preroll",
            "subsequent_aac_frames_match",
            "preroll_fragment_restores_exact_pcm",
        ):
            _require("D12", results.get(case, {}).get(metric) is True, f"{case} missing or failed {metric}")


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


def select_volume_arms(arms: tuple, requested: str | None) -> tuple:
    if requested is None:
        return arms
    names = [item.strip() for item in requested.split(",")]
    known = {name for name, _ in arms}
    if not set(names) <= known or len(set(names)) != len(names):
        raise ValueError("Unknown, empty or duplicate E2E_VOLUMES_ARMS entry")
    return tuple(arm for arm in arms if arm[0] in names)


def check_volumes_service_arm(arm: dict[str, Any]) -> None:
    name = arm["arm"]
    audit = arm["target_audit"]
    if arm["task_status"] != "completed" or not audit["ok"] or arm["duplicate_count"]:
        raise AssertionError(f"Volumes service arm {name} failed target delivery verification")
    delivered = audit["delivered_volumes"]
    if len(set(delivered)) < 2 or len(set(delivered)) != len(delivered):
        raise AssertionError(f"Volumes service arm {name} needs distinct volumes")
    checks = arm.get("media_checks") or []
    if arm.get("verify_downloads") or checks:
        if len(checks) != len(delivered) or {mc.get("volume") for mc in checks} != set(delivered):
            raise AssertionError(f"Volumes service arm {name} has incomplete verification")
        if any(mc.get("ok") is not True for mc in checks):
            raise AssertionError(f"Volumes service arm {name} failed media check")


def check_volumes_service_comparison(arms: list[dict[str, Any]]) -> None:
    """Validate comparable arms using remote identity, never size alone."""
    if len(arms) < 2 or len({arm["arm"] for arm in arms}) != len(arms):
        raise AssertionError("Expected at least two distinct volumes service arms")
    for arm in arms:
        check_volumes_service_arm(arm)
    identities = {(arm.get("sample_identity_sha256"), arm["sample_size_bytes"]) for arm in arms}
    if len(identities) != 1 or not arms[0].get("sample_identity_sha256"):
        raise AssertionError("Service comparison arms did not test the exact same remote sample")
