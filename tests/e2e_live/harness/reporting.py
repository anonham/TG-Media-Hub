"""Only public observations belong in comparisons. Keep the receipt journal separate."""

import json
import re
from pathlib import Path
from typing import Any

from .evidence import private_dir, replace_record


def assert_report_sanitized(payload: dict[str, Any], forbidden_tokens: list[str]) -> None:
    """Fail closed if any real secret, channel ID, phone, or reference leaks into report JSON."""
    raw = json.dumps(payload, ensure_ascii=False)
    for token in forbidden_tokens:
        if token and len(token) >= 4 and token in raw:
            raise ValueError("Sanitization check failed: forbidden value appeared in public report")
    if re.search(r"-100\d{10}|https?://|access_hash|file_reference|auth_key", raw, re.IGNORECASE):
        raise ValueError("Sanitization check failed: private identifier, reference or link in report")


def write_sanitized_report(dest: Path, report: dict[str, Any], forbidden_tokens: list[str]) -> None:
    """Validate report sanitization and persist atomically inside a private directory."""
    assert_report_sanitized(report, forbidden_tokens)
    private_dir(dest.parent)
    replace_record(dest, report, indent=2)


_TRANSFER_FIELDS = frozenset(
    [
        "part",
        "elapsed_s",
        "temp_s",
        "risk_margin_s",
        "eta_s",
        "assembly_s",
        "source_B",
        "ranges",
        "l0",
        "l1",
        "evicted_unused_B",
        "prefetched_pending_B",
        "source_wait_ms",
        "source_Bps",
        "sent_B",
        "ack_B",
        "ack_Bps",
        "rpc_worker_s",
        "stream_attempt",
        "thumb_attempts",
        "thumb_B",
        "repair_attempts",
        "repair_B",
        "repair_ack_B",
        "assembly_attempts",
    ]
)


def parse_fmp4_transfer_logs(log_text: str) -> list[dict[str, Any]]:
    """Read only known TransferBudget fields. A log prefix or URL must not enter public JSON."""
    records = []
    for line in log_text.splitlines():
        _, sep, text = line.partition("fMP4 part=")
        if not sep or " result=" not in text:
            continue
        parsed = {}
        for key, val in re.findall(r"\b([a-zA-Z0-9_]+)=([^\s]+)", "part=" + text):
            if key == "result":
                parsed[key] = val if re.fullmatch(r"[A-Za-z_]{1,48}", val) else "unknown"
            elif key in _TRANSFER_FIELDS:
                if re.fullmatch(r"-?\d+", val):
                    parsed[key] = int(val)
                elif re.fullmatch(r"-?\d+\.\d+", val):
                    parsed[key] = float(val)
                else:
                    parsed[key] = None
        if "part" in parsed and "result" in parsed:
            records.append(parsed)
    return records


_SAFE_TOKEN_RE = re.compile(r"[A-Za-z0-9._-]{1,48}")
_SIZING_ENUM_FIELDS = frozenset({"volume", "sizing", "suggestion", "reason", "risk", "predictive"})
_SIZING_NUM_FIELDS = frozenset(
    {
        "part",
        "estimated_B",
        "estimated_s",
        "lower",
        "suggested_parts",
        "applied_parts",
        "revision",
        "media_s",
        "backlog_peak_B",
        "in_flight_peak_B",
        "source_repeat_B",
        "expired_links",
        "retry_B",
        "sampled_peak_rss_B",
        "planned_parts",
        "delivered_parts",
        "gaps",
        "pending",
        "undelivered_s",
    }
)
_EARLY_ENUM_FIELDS = frozenset({"early_close", "reason", "result"})
_EARLY_NUM_FIELDS = frozenset(
    {"candidate_s", "keep_B", "confirmed_B", "inspected_B", "extra_probes", "fragments", "sampled_peak_rss_B"}
)
_PROXY_NUM_FIELDS = frozenset(
    {"source_B", "ranges", "served_B", "unused_B", "peak_pages", "peak_fetches", "source_repeat_B"}
)


def _parse_kv_fields(
    text: str, *, enum_fields: frozenset[str], num_fields: frozenset[str], required: tuple[str, ...]
) -> dict[str, Any] | None:
    parsed: dict[str, Any] = {}
    for key, val in re.findall(r"\b([a-zA-Z0-9_]+)=([^\s]+)", text):
        if key in enum_fields:
            if val in ("True", "False"):
                parsed[key] = val == "True"
            else:
                parsed[key] = val if _SAFE_TOKEN_RE.fullmatch(val) else "unknown"
        elif key in num_fields:
            if re.fullmatch(r"-?\d+", val):
                parsed[key] = int(val)
            elif re.fullmatch(r"-?\d+\.\d+", val):
                parsed[key] = float(val)
            else:
                parsed[key] = None
    return parsed if all(k in parsed for k in required) else None


def parse_fmp4_sizing_logs(log_text: str) -> dict[str, list[dict[str, Any]]]:
    """Parse allowlisted sizing advice, applied splits, per-part sizing telemetry, and summaries."""
    out: dict[str, list[dict[str, Any]]] = {"advice": [], "applied": [], "parts": [], "summaries": []}
    for line in log_text.splitlines():
        _, sep, body = line.partition("fMP4 ")
        if not sep:
            continue
        if " suggestion=" in body and body.startswith("volume="):
            if rec := _parse_kv_fields(
                body, enum_fields=_SIZING_ENUM_FIELDS, num_fields=_SIZING_NUM_FIELDS, required=("volume", "suggestion")
            ):
                out["advice"].append(rec)
        elif " applied_parts=" in body and body.startswith("volume="):
            if rec := _parse_kv_fields(
                body,
                enum_fields=_SIZING_ENUM_FIELDS,
                num_fields=_SIZING_NUM_FIELDS,
                required=("volume", "applied_parts"),
            ):
                out["applied"].append(rec)
        elif " sizing=" in body and " reason=" in body and body.startswith("part="):
            if rec := _parse_kv_fields(
                body, enum_fields=_SIZING_ENUM_FIELDS, num_fields=_SIZING_NUM_FIELDS, required=("part", "sizing")
            ):
                out["parts"].append(rec)
        elif (
            body.startswith("sizing=")
            and " planned_parts=" in body
            and (
                rec := _parse_kv_fields(
                    body,
                    enum_fields=_SIZING_ENUM_FIELDS,
                    num_fields=_SIZING_NUM_FIELDS,
                    required=("sizing", "planned_parts"),
                )
            )
        ):
            out["summaries"].append(rec)
    return out


def parse_fmp4_early_close_logs(log_text: str) -> dict[str, list[dict[str, Any]]]:
    """Parse allowlisted early-close candidate and final-result lines."""
    out: dict[str, list[dict[str, Any]]] = {"candidates": [], "results": []}
    for line in log_text.splitlines():
        _, sep, body = line.partition("fMP4 early_close=")
        if not sep:
            continue
        text = "early_close=" + body
        if " candidate_s=" in text:
            if rec := _parse_kv_fields(
                text,
                enum_fields=_EARLY_ENUM_FIELDS,
                num_fields=_EARLY_NUM_FIELDS,
                required=("early_close", "reason", "candidate_s"),
            ):
                out["candidates"].append(rec)
        elif " result=" in text and (
            rec := _parse_kv_fields(
                text,
                enum_fields=_EARLY_ENUM_FIELDS,
                num_fields=_EARLY_NUM_FIELDS,
                required=("early_close", "result"),
            )
        ):
            out["results"].append(rec)
    return out


def parse_fmp4_continuous_logs(log_text: str) -> list[dict[str, Any]]:
    """Parse allowlisted continuous-read fallback lines."""
    fallbacks: list[dict[str, Any]] = []
    for line in log_text.splitlines():
        _, sep, body = line.partition("fMP4 continuous fallback ")
        if not sep:
            continue
        if rec := _parse_kv_fields(
            body,
            enum_fields=frozenset({"part", "reason"}),
            num_fields=frozenset(),
            required=("part", "reason"),
        ):
            fallbacks.append(rec)
    return fallbacks


def parse_fmp4_proxy_logs(log_text: str) -> list[dict[str, Any]]:
    """Parse allowlisted per-file LocalPagedRangeProxy summary lines."""
    rows: list[dict[str, Any]] = []
    for line in log_text.splitlines():
        _, sep, body = line.partition("fMP4 proxy ")
        if not sep:
            continue
        if rec := _parse_kv_fields(
            body, enum_fields=frozenset(), num_fields=_PROXY_NUM_FIELDS, required=("source_B", "ranges")
        ):
            rows.append(rec)
    return rows


def transfer_totals(logs, *, verification_bytes=0):
    """Sum all attempts. sent_B already includes repair_B. ACKs are observations only."""
    keys = ("source_B", "sent_B", "thumb_B", "ack_B", "repair_B", "evicted_unused_B")
    if (
        not logs
        or type(verification_bytes) is not int
        or verification_bytes < 0
        or any(type(row.get(k)) is not int or row[k] < 0 for row in logs for k in keys)
    ):
        raise ValueError("Incomplete transfer measurements")
    totals = {k: sum(row[k] for row in logs) for k in keys}
    return dict(
        source_bytes=totals["source_B"],
        upload_bytes=totals["sent_B"] + totals["thumb_B"],
        confirmed_bytes=totals["ack_B"],
        repair_bytes=totals["repair_B"],
        unused_bytes=totals["evicted_unused_B"],
        verification_bytes=verification_bytes,
        attempts=len(logs),
        failed_attempts=sum(row["result"] != "ok" for row in logs),
        wire_bytes=None,
    )


def service_totals(report, *, expected_files, expected_volumes, verification_bytes=0):
    """Use full-file proxy counters, including probes made outside transfer attempts."""
    proxies = report["proxy_logs"]
    parts = report["transfer_logs"]
    if (
        not expected_files
        or not expected_volumes
        or len(proxies) != expected_files
        or sum(row.get("result") == "ok" for row in parts) < expected_volumes
        or any(
            type(row.get(k)) is not int or row[k] < 0
            for row in proxies
            for k in ("source_B", "served_B", "unused_B", "ranges")
        )
    ):
        raise ValueError("Incomplete service transfer measurements")
    totals = transfer_totals(parts, verification_bytes=verification_bytes)
    # With sizing off, the provider never starts its range tracker. Its initial 0 is not evidence.
    if report["switches"].get("PIKPAK_FMP4_SIZING") == "off":
        for row in proxies:
            row["source_repeat_B"] = None
    repeats = [row.get("source_repeat_B") for row in proxies]
    totals.update(
        source_bytes=sum(row["source_B"] for row in proxies),
        proxy_served_bytes=sum(row["served_B"] for row in proxies),
        unused_bytes=sum(row["unused_B"] for row in proxies),
        repeated_bytes=sum(repeats) if all(type(v) is int and v >= 0 for v in repeats) else None,
    )
    return totals


def compare_payloads(baseline, candidate):
    """Caller supplies the same verified source/quality/delivery fingerprint for both arms."""
    if (
        not re.fullmatch("[a-f0-9]{64}", baseline.get("delivery_sha256", ""))
        or baseline.get("delivery_sha256") != candidate.get("delivery_sha256")
        or not baseline.get("mode")
        or baseline["mode"] != candidate.get("mode")
        or any(arm.get("complete") is not True for arm in (baseline, candidate))
    ):
        raise ValueError("Incomparable delivery or observation mode")
    deltas = {}
    for key in ("source_bytes", "upload_bytes", "verification_bytes"):
        before, after = (arm["metrics"][key] for arm in (baseline, candidate))
        if any(type(v) is not int or v < 0 for v in (before, after)):
            raise ValueError("Invalid application payload")
        deltas[key] = dict(
            baseline=before,
            candidate=after,
            saved=before - after,
            fraction_saved=(before - after) / before if before else None,
        )
    return deltas
