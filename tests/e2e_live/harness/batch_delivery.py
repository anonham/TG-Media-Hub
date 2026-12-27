"""Independent delivery contracts for the synthetic, fault-injected #105 fixtures."""

from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any

from .target_verify import ExpectedFile

# Fixed roots and injected splits are specified before looking at any delivery
# evidence. E5 has a dynamic early-close time, but must still yield two TS leaves.
_PAIR = ("1", "2")
_TRIPLE = ("1", "2", "3")
_SPLIT_SECOND = ("1", "2.1", "2.2")
_LAYOUTS = {
    "E1": {"file_ok": _PAIR, "file_mid": _SPLIT_SECOND, "file_later": _PAIR},
    "E2": {"file_a": _PAIR, "file_b": _SPLIT_SECOND},
    "E3": {"file_ok": _PAIR, "file_mid": _PAIR, "file_later": _PAIR},
    "E4": {"file_ok": _PAIR, "file_mid": _PAIR, "file_later": _PAIR},
    "E5": {"file_ts": ("1.1", "1.2"), "file_mp4": ("1.1", "1.2", "1.3", "2")},
    "E6": {"file_ok": _PAIR, "file_gap": _PAIR},
    "E7": {"file_ts": _TRIPLE, "file_mp4": _TRIPLE, "file_mkv": _TRIPLE},
}


def expected_batch(code: str, files: dict[str, Path]) -> dict[str, ExpectedFile]:
    layout = _LAYOUTS[code]
    if files.keys() != layout.keys():
        raise AssertionError(f"{code}: wrong source fixture set")
    return {fid: ExpectedFile(files[fid].name, frozenset(keys)) for fid, keys in layout.items()}


def plan_scope(code: str, plans: dict[str, Any], *, settled: bool = True) -> dict[str, Any]:
    """Read leaf spans before settlement collapses the plan to just message IDs."""
    scope = {}
    for fid, plan in plans.items():
        parents = {v["parent"] for v in plan["volumes"]}
        leaves = [v for v in plan["volumes"] if v["key"] not in parents]
        if settled and any(not v.get("message") for v in leaves):
            raise AssertionError(f"{code}: {fid} has unconfirmed leaves")
        scope[fid] = [
            {"key": v["key"], "start_sec": v["spec"]["start_sec"], "end_sec": v["spec"]["end_sec"]}
            for v in sorted(leaves, key=lambda v: v["spec"]["start_sec"])
        ]
    check_plan_scope(code, scope)
    return scope


def check_plan_scope(code: str, scope: dict[str, Any]) -> None:
    """Verify the full fixture timeline independently of the returned receipts.

    This proves planned coverage only. Packet-level claims require original documents.
    """
    layout = _LAYOUTS[code]
    if scope.keys() != layout.keys():
        raise AssertionError(f"{code}: incomplete file scope")
    for fid, keys in layout.items():
        spans = scope[fid]
        if tuple(v["key"] for v in spans) != keys:
            raise AssertionError(f"{code}: incomplete or unexpected leaves for {fid}")
        end = 0.0
        for span in spans:
            start, stop = span["start_sec"], span["end_sec"]
            if not (math.isfinite(stop) and start == end and stop > start):
                raise AssertionError(f"{code}: invalid or discontinuous range for {fid}")
            end = stop
        # The AC3 mux can add a few milliseconds of padding to the 12 s fixture.
        if not math.isclose(end, 12.0, abs_tol=0.02 if fid == "file_mkv" else 1e-6):
            raise AssertionError(f"{code}: source duration mismatch for {fid}")
        if code == "E7" and [v["start_sec"] for v in spans] != [0.0, 4.0, 8.0]:
            raise AssertionError(f"E7: {fid} missed forced cuts")
        if code == "E5" and fid == "file_mp4" and spans[-1]["start_sec"] != 6.0:
            raise AssertionError("E5: shifted MP4 split root")


def e7_fingerprint(shas: dict[str, str], scope: dict[str, Any]) -> str:
    """Bind each fixture to the audited delivery plan, without claiming decoded coverage."""
    check_plan_scope("E7", scope)
    if shas.keys() != scope.keys() or not all(re.fullmatch(r"[0-9a-f]{64}", sha) for sha in shas.values()):
        raise AssertionError("E7: missing source digest")
    payload = json.dumps([shas, scope], sort_keys=True).encode()
    return hashlib.sha256(payload).hexdigest()
