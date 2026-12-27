"""One shared application-payload allowance across an acceptance round."""

import math
import os
from contextvars import ContextVar
from dataclasses import asdict
from pathlib import Path

from app.volume_plan import MAX_DEPTH, MAX_FANOUT, MAX_LEAVES, MAX_VOLUMES

from ..acceptance import Budget, Meter, Stop
from .evidence import replace_record

_current: ContextVar["RoundBudget | None"] = ContextVar("round_budget", default=None)


class RoundBudget:
    """Charge attempts, including retries and verification. Never refund an ambiguous operation."""

    def __init__(self, root: Path):
        limits = Budget(*(int(os.environ.get("E2E_MAX_" + key, "0")) for key in ("BYTES", "SECONDS", "MESSAGES")))
        if min(limits.bytes, limits.seconds, limits.messages) <= 0:
            raise ValueError("Positive byte, time and message limits required")
        self.meter = Meter(limits, root)
        self.edits = 0
        self.edit_limit = int(os.environ.get("E2E_MAX_EDITS", "0"))
        self.arm_bytes = int(os.environ.get("E2E_SERVICE_ARM_BYTES", "0"))
        self.stopped = False
        self.sample = None
        self.reason = None
        self.phase = "scenario"

    def remaining(self):
        self.reserve()
        return self.meter.budget.seconds - self.meter.count.elapsed_seconds

    def reserve(self, *, edits=0, **amounts):
        try:
            if type(edits) is not int or edits < 0:
                raise Stop("Invalid edit reservation")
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
        # Plain MP4 only. Match the account threshold and the planner's VBR margin.
        threshold = limit_mib * 1024**2 * 975 // 1000
        if not sample["name"].lower().endswith(".mp4") or not threshold < size <= 2 * int(threshold * 0.90):
            self.stopped = True
            raise Stop("Sample outside two-volume planning range")
        self.reserve_layout([sample], threshold, fanout=0)

    def reserve_layout(self, samples, threshold, *, fanout, staging=False):
        """Reserve a fresh service plan before submission. The child cannot charge each RPC."""
        if fanout not in (0, *range(2, MAX_FANOUT + 1)) or threshold <= 0:
            self.stopped = True
            raise Stop("Unsupported service split limits")
        roots = 0
        for sample in samples:
            size = sample.get("size_bytes")
            if type(size) is not int or size <= threshold:
                self.stopped = True
                raise Stop("Service comparison requires a bounded split sample")
            count = max(2, math.ceil(size / max(1, int(threshold * 0.90))))
            if fanout and count > MAX_VOLUMES:
                self.stopped = True
                raise Stop("Sample exceeds volume layout capacity")
            roots += count
        # v1 permits one binary split. v2 children split in two at each subsequent depth.
        leaves = min(MAX_LEAVES, fanout * 2 ** (MAX_DEPTH - 1)) if fanout else 2
        # Reserve every directory update as a possible append (edit refused), including
        # the final group refresh. An expired poster may need a second edit attempt.
        updates = leaves + 1 if fanout else 0
        messages = roots * (leaves + 1 + updates + (leaves if staging else 0))
        self.reserve_batch(samples, messages=messages, edits=roots * 2 * updates)

    def reserve_batch(self, samples, *, messages, edits=0):
        """Pin the ordered input set across arms. The caller supplies a per-layout upper bound."""
        key = tuple((s.get("file_id"), s.get("name"), s.get("size_bytes"), s.get("parent_id")) for s in samples)
        if (
            not key
            or len({k[0] for k in key}) != len(key)
            or any(not fid or not name or type(size) is not int or size <= 0 for fid, name, size, _ in key)
            or type(messages) is not int
            or messages < len(key)
            or (self.sample is not None and self.sample != key)
        ):
            self.stopped = True
            raise Stop("Invalid or changed service batch")
        size = sum(k[2] for k in key)
        if self.arm_bytes < 2 * size:
            self.stopped = True
            raise Stop("Insufficient per-arm reservation")
        self.sample = key
        self.reserve(read=size, upload=self.arm_bytes - size, messages=messages, edits=edits)

    def check_arm(self, logs, *, source_bytes=None):
        self.reserve()
        sources = [row.get("source_B") for row in logs]
        uploads = [row.get(key) for row in logs for key in ("sent_B", "thumb_B")]
        if any(type(v) is not int or v < 0 for v in sources + uploads):
            self.stopped = True
            raise Stop("Incomplete service transfer measurements")
        if source_bytes is None:
            source_bytes = sum(sources)
        if type(source_bytes) is not int or source_bytes < sum(sources):
            self.stopped = True
            raise Stop("Invalid per-file source accounting")
        if source_bytes + sum(uploads) > self.arm_bytes:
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
