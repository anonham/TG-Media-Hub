"""Net-traffic accounting, weighted benefit calculation, and item-by-item enablement decisions for #105.

Lives strictly under ``tests/e2e_live/harness/`` and is never imported by ``app/``.
Enforces #85/#105 measurement rules:
- Same complete delivery scope required before computing deltas (`undelivered_s == 0`, `complete=True`).
- PikPak and Telegram sides are reported separately with explicit denominators.
- Upload requested payload (`sent_B + thumb_B`) and confirmed payload (`ack_B`) are NEVER summed.
- Verification downloads and wire-level traffic (`wire_bytes=None` when unmeasured) stay segregated.
- Formal artifact, fault-injected, offline-simulated, inferred, and uncovered evidence stay strictly separated.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass, field
from typing import Any

CAPABILITY_KEYS: tuple[str, ...] = (
    "PIKPAK_FMP4_SPLIT_FANOUT",
    "PIKPAK_FMP4_SIZING",
    "PIKPAK_FMP4_EARLY_CLOSE",
    "PIKPAK_FMP4_CONTINUOUS",
    "PIKPAK_FMP4_REUSE_INPUT",
    "PIKPAK_FMP4_PREFIX_REPAIR",
    "PIKPAK_FMP4_STAGING",
)
BASE_RECOVERY_KEY = "BASE_VOLUME_RECOVERY"
ALLOWED_VERDICTS: frozenset[str] = frozenset(
    {"default_enable", "explicit_opt_in", "observe_only", "keep_off", "base_active"}
)


@dataclass(frozen=True)
class DeliveryArmAccounting:
    """Normalized application-layer counters for one complete delivery arm (including all failed attempts)."""

    arm: str
    mode: str  # "formal_artifact" | "uninstrumented-source" | "real_fault_injected" | "offline_simulated"
    commit: str
    artifact_id: str
    switches: dict[str, Any]
    sample_count: int
    complete: bool
    delivery_fingerprint: str
    undelivered_s: float = 0.0
    # PikPak side (application/proxy counters)
    pikpak_source_bytes: int = 0
    pikpak_repeated_bytes: int = 0
    pikpak_unused_prefetch_bytes: int | None = None
    proxy_served_bytes: int | None = None
    # Telegram side (NEVER add requested + confirmed together!)
    tg_upload_requested_bytes: int = 0  # sent_B (incl. retries & repair_B) + thumb_B
    tg_upload_confirmed_bytes: int = 0  # ack_B (observation only)
    tg_retransmit_bytes: int = 0
    tg_repair_bytes: int = 0
    tg_extra_rpcs: int = 0
    # Segregated verification & unmeasured wire traffic
    verification_download_bytes: int = 0
    wire_bytes: int | None = None
    # Quality & operational metrics
    elapsed_seconds: float = 0.0
    false_aborts: int | None = None
    attempts: int | None = None
    failed_attempts: int | None = None
    visible_messages: int = 0
    duplicate_messages: int = 0
    manual_interventions: int = 0
    peak_rss_bytes: int | None = None
    notes: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def compute_side_delta(baseline: int | float, candidate: int | float) -> dict[str, Any]:
    """Return absolute delta, saved amount, denominator, and relative change (candidate - baseline) / baseline."""
    if not all(math.isfinite(v) and v >= 0 for v in (baseline, candidate)):
        raise ValueError("Traffic and counter values must be finite and nonnegative")
    delta = candidate - baseline
    saved = baseline - candidate
    rel = (delta / baseline) if baseline > 0 else None
    frac_saved = (saved / baseline) if baseline > 0 else None
    return {
        "baseline": baseline,
        "candidate": candidate,
        "denominator": baseline,
        "delta": delta,
        "saved": saved,
        "relative_change": round(rel, 6) if rel is not None else None,
        "fraction_saved": round(frac_saved, 6) if frac_saved is not None else None,
    }


def _optional_delta(baseline: int | None, candidate: int | None) -> dict[str, Any] | None:
    if baseline is None or candidate is None:
        return None
    return compute_side_delta(baseline, candidate)


def _validate_comparable_arms(baseline: DeliveryArmAccounting, candidate: DeliveryArmAccounting) -> None:
    if not baseline.complete or not candidate.complete:
        raise ValueError("Cannot compare incomplete delivery arms; reduced delivery never counts as savings")
    if baseline.undelivered_s != 0.0 or candidate.undelivered_s != 0.0:
        raise ValueError("Cannot count savings unless undelivered duration is zero")
    if baseline.duplicate_messages != 0 or candidate.duplicate_messages != 0:
        raise ValueError("Cannot count savings when duplicate messages occurred")
    if baseline.mode != candidate.mode:
        raise ValueError("Cannot mix different observation modes in one net-traffic delta")
    if not baseline.delivery_fingerprint or baseline.delivery_fingerprint != candidate.delivery_fingerprint:
        raise ValueError("Baseline and candidate must cover the exact same delivery scope fingerprint")
    if baseline.sample_count <= 0 or baseline.sample_count != candidate.sample_count:
        raise ValueError("Baseline and candidate must cover the same positive sample count")


def compare_delivery_arms(
    baseline: DeliveryArmAccounting,
    candidate: DeliveryArmAccounting,
    *,
    applicable_sample_ratio: float | None = None,
) -> dict[str, Any]:
    """Compute deltas for identical complete delivery scope.

    Supply applicable_sample_ratio only when extrapolating a measured subset
    to a broader population. A whole-batch delta already includes fallback files.
    """
    _validate_comparable_arms(baseline, candidate)
    if applicable_sample_ratio is not None and not 0.0 <= applicable_sample_ratio <= 1.0:
        raise ValueError("applicable_sample_ratio must be in [0.0, 1.0]")

    pikpak = {
        "source_bytes": compute_side_delta(baseline.pikpak_source_bytes, candidate.pikpak_source_bytes),
        "repeated_bytes": compute_side_delta(baseline.pikpak_repeated_bytes, candidate.pikpak_repeated_bytes),
        "unused_prefetch_bytes": _optional_delta(
            baseline.pikpak_unused_prefetch_bytes, candidate.pikpak_unused_prefetch_bytes
        ),
        "proxy_served_bytes": _optional_delta(baseline.proxy_served_bytes, candidate.proxy_served_bytes),
    }
    telegram = {
        "upload_requested_bytes": compute_side_delta(
            baseline.tg_upload_requested_bytes, candidate.tg_upload_requested_bytes
        ),
        "upload_confirmed_bytes": compute_side_delta(
            baseline.tg_upload_confirmed_bytes, candidate.tg_upload_confirmed_bytes
        ),
        "retransmit_bytes": compute_side_delta(baseline.tg_retransmit_bytes, candidate.tg_retransmit_bytes),
        "repair_bytes": compute_side_delta(baseline.tg_repair_bytes, candidate.tg_repair_bytes),
        "extra_rpcs": compute_side_delta(baseline.tg_extra_rpcs, candidate.tg_extra_rpcs),
    }
    verification = {
        "verification_download_bytes": compute_side_delta(
            baseline.verification_download_bytes, candidate.verification_download_bytes
        ),
    }
    wire_measured = baseline.wire_bytes is not None and candidate.wire_bytes is not None
    wire: dict[str, Any] = (
        {
            "measured": True,
            "wire_bytes": compute_side_delta(baseline.wire_bytes or 0, candidate.wire_bytes or 0),
            "limitation": None,
        }
        if wire_measured
        else {
            "measured": False,
            "wire_bytes": None,
            "limitation": "NIC/TCP wire bytes not captured; application payload counters reported only.",
        }
    )

    weighted: dict[str, Any] | None = None
    if applicable_sample_ratio is not None:
        src_frac = pikpak["source_bytes"]["fraction_saved"]
        tg_frac = telegram["upload_requested_bytes"]["fraction_saved"]
        weighted = {
            "applicable_sample_ratio": applicable_sample_ratio,
            "weighted_pikpak_source_saving": round(src_frac * applicable_sample_ratio, 6)
            if src_frac is not None
            else None,
            "weighted_tg_upload_saving": round(tg_frac * applicable_sample_ratio, 6) if tg_frac is not None else None,
        }

    return {
        "mode": baseline.mode,
        "commit_baseline": baseline.commit,
        "commit_candidate": candidate.commit,
        "artifact_baseline": baseline.artifact_id,
        "artifact_candidate": candidate.artifact_id,
        "delivery_fingerprint": baseline.delivery_fingerprint,
        "sample_count": baseline.sample_count,
        "baseline_arm": baseline.arm,
        "candidate_arm": candidate.arm,
        "baseline_switches": dict(baseline.switches),
        "candidate_switches": dict(candidate.switches),
        "pikpak": pikpak,
        "telegram": telegram,
        "verification": verification,
        "wire_traffic": wire,
        "operational": {
            "elapsed_seconds": compute_side_delta(baseline.elapsed_seconds, candidate.elapsed_seconds),
            "false_aborts": _optional_delta(baseline.false_aborts, candidate.false_aborts),
            "attempts": _optional_delta(baseline.attempts, candidate.attempts),
            "failed_attempts": _optional_delta(baseline.failed_attempts, candidate.failed_attempts),
            "visible_messages": compute_side_delta(baseline.visible_messages, candidate.visible_messages),
            "manual_interventions": compute_side_delta(baseline.manual_interventions, candidate.manual_interventions),
            "peak_rss_bytes": {
                "baseline": baseline.peak_rss_bytes,
                "candidate": candidate.peak_rss_bytes,
                "delta": (
                    candidate.peak_rss_bytes - baseline.peak_rss_bytes
                    if baseline.peak_rss_bytes is not None and candidate.peak_rss_bytes is not None
                    else None
                ),
            },
        },
        "weighted_overall_benefit": weighted,
        "accounting_invariants": {
            "requested_and_confirmed_kept_separate": True,
            "verification_download_segregated": True,
            "failed_attempts_included": baseline.failed_attempts is not None and candidate.failed_attempts is not None,
        },
    }


@dataclass(frozen=True)
class CapabilityDecision:
    """One item-by-item enablement decision entry matching #85 and #105 requirements."""

    capability: str
    switch: str
    current_default: str
    recommended_verdict: str  # default_enable | explicit_opt_in | observe_only | keep_off | base_active
    recommended_default: str
    applicable_scope: str
    evidence_sources: list[str]
    formal_artifact_evidence: str
    fault_injection_evidence: str
    offline_simulation_evidence: str
    inferences: list[str]
    uncovered_gaps: list[str]
    known_risks: list[str]
    rollback_path: str

    def validate(self) -> None:
        if self.recommended_verdict not in ALLOWED_VERDICTS:
            raise ValueError(f"Unsupported verdict {self.recommended_verdict!r} for {self.capability}")
        if self.switch == "PIKPAK_FMP4_STAGING" and self.recommended_verdict == "default_enable":
            raise ValueError("PIKPAK_FMP4_STAGING must never be default_enable; private location is explicit opt-in")
        if not self.applicable_scope or not self.rollback_path:
            raise ValueError(f"Capability {self.capability} requires explicit applicable_scope and rollback_path")

    def to_public_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_enablement_matrix(decisions: list[CapabilityDecision]) -> dict[str, Any]:
    """Validate completeness across all 7 configurable switches plus base recovery."""
    seen: set[str] = set()
    for dec in decisions:
        dec.validate()
        if dec.switch in seen:
            raise ValueError(f"Duplicate capability decision entry: {dec.switch}")
        seen.add(dec.switch)
    required = set(CAPABILITY_KEYS) | {BASE_RECOVERY_KEY}
    missing = required - seen
    if missing:
        raise ValueError(f"Enablement decision matrix missing entries: {sorted(missing)}")
    return {
        "capabilities": [dec.to_public_dict() for dec in decisions],
        "counts_by_verdict": {
            verdict: sum(1 for dec in decisions if dec.recommended_verdict == verdict)
            for verdict in sorted(ALLOWED_VERDICTS)
        },
    }


def archived_prior_pr_baseline() -> dict[str, Any]:
    """Structured sanitized summary of archived evidence from PR A (#106), PR B (#108), PR C (#117), PR D (#118).

    Clearly tagged as historical archived observations from earlier commits, never mixed with
    PR E live runs or certified as formal container-image evidence.
    """
    return {
        "evidence_status": "archived_prior_prs",
        "design_baseline_commit": "381b86f",
        "offline_impl_snapshot": "27deb66",
        "pr_a_101": {
            "pr": 106,
            "commit": "05de65c",
            "issue_state": "closed",
            "verified": ["offline_isolation", "no_dev_source_startup", "dockerfile_allowlist", "round_ledger"],
            "uncovered": ["real_docker_build_and_image_tar_inspection"],
        },
        "pr_b_102": {
            "pr": 108,
            "commit": "18a7d47",
            "live_report_commit": "1a458db",
            "issue_state": "open",
            "track1_uninstrumented_source": {
                "production_dependencies_verified": False,
                "sample_size_bytes": 22_643_044,
                "arms": {
                    "baseline": {
                        "source_bytes": 22_643_044,
                        "sent_bytes": 29_912_801,
                        "ack_bytes": 22_767_100,
                        "elapsed_s": 134.36,
                        "natural_missing": False,
                    },
                    "candidate_prefix_repair": {
                        "source_bytes": 22_643_044,
                        "sent_bytes": 26_961_404,
                        "ack_bytes": 22_767_100,
                        "elapsed_s": 132.23,
                        "natural_missing": False,
                    },
                },
            },
            "track2_fault_injected": {
                "prefix_repair_active_drop_pass": "4/4",
                "prefix_repair_natural_missing_observed": "0/3",
                "input_reuse_short_window_pass": "4/4",
                "receipt_recovery_duplicates": 0,
                "verified_original_docs": 5,
            },
            "uncovered": [
                "natural_missing_parts_long_delay",
                "live_input_file_small_non_reuse",
                "live_random_id_duplicate",
                "full_os_process_restart",
            ],
        },
        "pr_c_103": {
            "pr": 117,
            "commit": "5273d60",
            "live_report_commit": "2532b20",
            "issue_state": "closed",
            "track1_uninstrumented_source": {
                "production_dependencies_verified": False,
                "sample_size_bytes": 23_531_693,
                "arms": {
                    "baseline_staging_off": {
                        "source_bytes": 23_531_693,
                        "sent_bytes": 33_173_238,
                        "ack_bytes": 23_654_360,
                        "elapsed_s": 166.70,
                        "stage_visible": 0,
                    },
                    "candidate_staging_on": {
                        "source_bytes": 23_531_693,
                        "sent_bytes": 35_794_678,
                        "ack_bytes": 23_654_360,
                        "elapsed_s": 166.47,
                        "stage_visible": 0,
                        "natural_staging": False,
                    },
                },
            },
            "track2_fault_injected": {
                "scenarios_passed": "15/15",
                "c3b_vs_c2a_injected_expiry_confirmed_delta_bytes": -7_017_500,
                "c3b_vs_c2a_injected_expiry_confirmed_relative": -0.3385,
                "natural_expiry_60s_wait": "0/1",
                "stage_residuals": 0,
                "verified_original_docs": 4,
            },
            "uncovered": [
                "natural_staging_frequency",
                "natural_file_reference_expiry_ttl",
                "live_destructive_channel_permission_mutation",
            ],
        },
        "pr_d_104": {
            "pr": 118,
            "commit": "7bdc603",
            "live_report_commit": "5b60094",
            "issue_state": "closed",
            "track1_uninstrumented_source": {
                "production_dependencies_verified": False,
                "audio_free_ts_bytes": 27_140_996,
                "audio_free_continuous_ffmpeg_starts": "1 vs 3 (-66.7%)",
                "audio_free_continuous_proxy_served_delta": "-44.3% (27,140,996 vs 48,763,852 B)",
                "audio_free_continuous_cdn_source_delta": "0 B (27,140,996 vs 27,140,996 B)",
                "audio_free_continuous_exact_frames": "960/960",
                "audio_bearing_ts_bytes": 27_733_384,
                "audio_bearing_ts_note": "retained historical run pre-690a276 failed audio_coverage_ok (31.0s/32.02s)",
            },
            "track2_fault_injected": {
                "d4c_early_close_size_upload_saved_bytes": 524_288,
                "d8b_continuous_proxy_served_delta": "-83.9% (3,011,384 vs 18,737,120 B)",
                "d6_historical_premium_wait_fired": False,
                "d2d_historical_refresh_evidenced": False,
                "aac_counterexample_verified": True,
            },
            "uncovered": [
                "audio_bearing_ts_post_690a276_live_recheck",
                "d6_24mb_live_premium_wait",
                "d2d_live_link_refresh_counters",
                "multi_gb_natural_slow_and_cdn_savings",
                "manual_desktop_ios_android_playback",
            ],
        },
    }
