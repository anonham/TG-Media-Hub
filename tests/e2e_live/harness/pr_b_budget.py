"""One shared application-payload allowance per PR B invocation."""

import os
from contextvars import ContextVar
from dataclasses import asdict
from pathlib import Path

from ..acceptance import Budget, Meter, Stop
from .evidence import replace_record

_current: ContextVar["RoundBudget | None"] = ContextVar("pr_b_budget", default=None)


class RoundBudget:
    """Charge attempts, including retries and verification. Never refund an ambiguous operation."""

    def __init__(self, root: Path):
        limits = Budget(*(int(os.environ.get("E2E_MAX_" + key, "0")) for key in ("BYTES", "SECONDS", "MESSAGES")))
        if min(limits.bytes, limits.seconds, limits.messages) <= 0:
            raise ValueError("Positive PR B byte, time and message limits required")
        self.meter = Meter(limits, root)
        self.edits = 0
        self.edit_limit = int(os.environ.get("E2E_MAX_EDITS", "0"))
        self.arm_bytes = int(os.environ.get("E2E_PR_B_ARM_BYTES", "0"))
        self.stopped = False
        self.sample = None
        self.reason = None
        self.phase = "scenario"

    def remaining(self):
        self.reserve()
        return self.meter.budget.seconds - self.meter.count.elapsed_seconds

    def reserve(self, *, edits=0, **amounts):
        try:
            if self.stopped or self.edits + edits > self.edit_limit or (self.meter.root.parent / "STOP").exists():
                raise Stop
            self.meter.reserve(**amounts)
            self.edits += edits
        except Stop:
            self.stopped = True
            raise

    def reserve_arm(self, sample, *, limit_mib):
        # The uninstrumented child cannot pre-charge individual RPCs. Reserve its
        # entire approved allowance before submission and check its transfer logs.
        size = int(sample.get("size_bytes") or 0)
        key = (sample["file_id"], sample["name"], size)
        # Plain MP4 only. Match the account threshold and the planner's VBR margin.
        threshold = limit_mib * 1024**2 * 975 // 1000
        if not sample["name"].lower().endswith(".mp4") or not threshold < size <= 2 * int(threshold * 0.90):
            self.stopped = True
            raise Stop("Sample outside two-volume planning range")
        if size <= 0 or self.arm_bytes < 2 * size or (self.sample is not None and self.sample != key):
            self.stopped = True
            raise Stop("Invalid or changed sample, or insufficient per-arm reservation")
        self.sample = key
        # Default fanout disabled: each root can split once, plus one directory card.
        self.reserve(read=size, upload=self.arm_bytes - size, messages=6)

    def check_arm(self, logs):
        self.reserve()
        payloads = [row.get(key) for row in logs for key in ("source_B", "sent_B", "thumb_B")]
        if any(not isinstance(v, int) or v < 0 for v in payloads) or sum(payloads) > self.arm_bytes:
            self.stopped = True
            raise Stop("Service arm outside its reserved payload")

    def save(self):
        replace_record(
            self.meter.root / "reservations.json",
            {
                "reserved": asdict(self.meter.count),
                "limits": asdict(self.meter.budget),
                "edit_attempts": self.edits,
                "edit_limit": self.edit_limit,
                "per_service_arm_bytes": self.arm_bytes,
                "stopped": self.stopped,
                "reason": self.reason,
            },
        )

    def __enter__(self):
        self.phase = "scenario"
        self.token = _current.set(self)
        return self

    def __exit__(self, kind, value, tb):
        if kind or self.stopped:
            if (self.meter.root / "STOP").exists() or (self.meter.root.parent / "STOP").exists():
                self.reason = "operator_stop"
            elif self.stopped or isinstance(value, (Stop, TimeoutError)):
                self.reason = "budget_or_timeout"
            else:
                self.reason = self.phase + "_failure"
            self.stopped = True
        _current.reset(self.token)
        self.save()


def reserve_wire(category: str, payload: int = 0) -> None:
    if budget := _current.get():
        budget.reserve(upload=payload, messages=int(category == "send"), edits=int(category == "edit"))


def reserve_download(document) -> None:
    if budget := _current.get():
        size = getattr(document, "size", 0)
        if not isinstance(size, int) or size <= 0:
            budget.stopped = True
            raise Stop("Verification download lacks a known size")
        budget.reserve(verify=size)
