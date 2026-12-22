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
