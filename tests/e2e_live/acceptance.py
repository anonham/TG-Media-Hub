"""Single-scenario offline controller for #85. No client, service or pytest imports."""

import argparse
import hashlib
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from time import monotonic
from unittest.mock import patch

if __package__:
    from .harness.env_gate import load_config
    from .harness.evidence import private_dir, replace_record, sync_dir
else:
    from harness.env_gate import load_config
    from harness.evidence import private_dir, replace_record, sync_dir

FEATURES = {"recovery": "prefix_repair", "staging": "staging", "volumes": "continuous", "batch": "reuse_input"}


@dataclass(frozen=True)
class Budget:
    bytes: int
    seconds: int
    messages: int


@dataclass
class Counters:
    source_read: int = 0
    repeated_read: int = 0
    wasted_prefetch: int = 0
    upload_payload: int = 0
    confirmed_payload: int = 0
    retransmit: int = 0
    retries: int = 0
    dropped_acks: int = 0
    rpc: int = 0
    messages: int = 0
    verification_download: int = 0
    wire_bytes: int | None = None
    rss_peak: int | None = None
    pending: int = 0
    elapsed_seconds: float = 0


class Stop(Exception):
    """Retain all observations and stop before another operation."""


class Meter:
    def __init__(self, budget: Budget, root: Path, clock=monotonic):
        self.budget = budget
        self.root = root
        self.clock = clock
        self.start = clock()
        self.count = Counters()

    def reserve(self, *, read=0, upload=0, verify=0, messages=0):
        if any(type(n) is not int or n < 0 for n in (read, upload, verify, messages)):
            raise Stop("Invalid reservation")
        c = self.count
        c.elapsed_seconds = self.clock() - self.start
        if (self.root / "STOP").exists() or c.elapsed_seconds >= self.budget.seconds:
            raise Stop
        total = c.source_read + c.upload_payload + c.verification_download + read + upload + verify
        if total > self.budget.bytes or c.messages + messages > self.budget.messages:
            raise Stop
        c.source_read += read
        c.upload_payload += upload
        c.verification_download += verify
        c.messages += messages


class FakeRPC:
    def __init__(self, meter):
        self.meter = meter

    def acknowledge(self, size):
        self.meter.count.confirmed_payload += size

    def upload(self, size):
        self.meter.reserve(upload=size)
        self.meter.count.rpc += 1
        self.acknowledge(size)


def _simulate(meter, scenario, injected, candidate):
    """Synthetic accounting example, never an estimate of a production optimization."""
    rpc = FakeRPC(meter)
    c = meter.count
    c.pending = 1
    meter.reserve(read=1024)
    c.wasted_prefetch = 128
    if injected:
        with patch.object(rpc, "acknowledge", return_value=None):
            rpc.upload(128)
        c.dropped_acks += 1
        meter.reserve(read=128)
        c.repeated_read += 128
    rpc.upload(128)
    if injected:
        c.retries += 1
        c.retransmit += 128
    rpc.upload(768)
    if scenario == "staging" and candidate:
        meter.reserve(messages=1)
        c.rpc += 1
    meter.reserve(messages=2)
    c.rpc += 2
    meter.reserve(verify=896)
    c.pending = 0
    # Fixed fixture values are always labelled synthetic.
    c.rss_peak = 32 * 1024 * 1024
    meter.reserve()
    return "hit" if candidate else "fallback"


def _validate(config):
    scenario = config.get("E2E_SCENARIO")
    target = config.get("E2E_LIVE_TARGET_CHAT", "")
    stage = config.get("E2E_STAGE_CHANNEL", "")
    if scenario not in FEATURES or config.get("E2E_INJECTION", "none") not in ("none", "mock_ack"):
        raise ValueError("Select one scenario and a supported observation mode")
    if any(config.get(k) for k in ("E2E_LIVE_BASE_URL", "E2E_UI_BASE_URL", "E2E_UI_BACKEND_URL")):
        raise ValueError("Attach cannot prove isolation")
    if (
        not re.fullmatch(r"[1-9]\d{0,17}", config.get("E2E_SENDER", ""))
        or config.get("E2E_LIVE_PIKPAK_REMOTE_DIR") != "/synthetic"
    ):
        raise ValueError("Explicit sender and synthetic sample scope required")
    peers = [target, stage] if stage or scenario in ("staging", "batch") else [target]
    if target == stage or not all(re.fullmatch(r"-100[0-9]{10}", p) and int(p[4:]) for p in peers):
        raise ValueError("Explicit distinct channel IDs required")
    budget = Budget(*(int(config.get("E2E_MAX_" + k, "0")) for k in ("BYTES", "SECONDS", "MESSAGES")))
    if min(asdict(budget).values()) <= 0:
        raise ValueError("Positive per-arm limits required")
    return scenario, budget


def _persist_report(path: Path, report: dict) -> bool:
    """A single retry protects the report if Ctrl+C interrupts the atomic write."""
    try:
        replace_record(path, report, indent=2)
        return True
    except KeyboardInterrupt:
        try:
            # Each arm has a fresh path. A completed rename already published a full report.
            if path.exists():
                sync_dir(path.parent)
            else:
                report["status"] = "stopped"
                replace_record(path, report, indent=2)
        except (KeyboardInterrupt, OSError, ValueError) as exc:
            raise RuntimeError(f"Interrupted report persistence incomplete: {path.name}") from exc
        return False


def compare(config, root: Path, commit: str, *, simulate=_simulate):
    scenario, budget = _validate(config)
    if not re.fullmatch("[a-f0-9]{40}", commit):
        raise ValueError("Pin the business commit")
    private_dir(root, exclusive=True)
    injected = config.get("E2E_INJECTION") == "mock_ack"
    for arm in ("baseline", "candidate"):
        meter = Meter(budget, root)
        candidate = arm == "candidate"
        report = dict(
            offline=True,
            scenario=scenario,
            arm=arm,
            commit=commit,
            artifact="synthetic-source-" + commit,
            dependencies={"python": sys.version.split()[0], "rpc": "simulated"},
            sample_sha256=hashlib.sha256(bytes(1024)).hexdigest(),
            samples=1,
            budget=asdict(budget),
            mode="fault-injection" if injected else "production-artifact",
            injection="FakeRPC.acknowledge" if injected else None,
            observation="synthetic RPC counters",
            switches={FEATURES[scenario]: candidate},
            uncovered=["real artifact", "network", "Telegram", "PikPak", "playback"],
            status="failed",
            outcome="unmeasured",
        )
        try:
            outcome = simulate(meter, scenario, injected, candidate)
            if outcome not in ("hit", "fallback", "unmeasured", "not-hit"):
                raise ValueError("Invalid observation")
            report.update(status="pending" if meter.count.pending else "complete", outcome=outcome)
        except (Stop, KeyboardInterrupt):
            report["status"] = "stopped"
            return False
        finally:
            counts = meter.count
            report.update(
                metrics=asdict(counts), triggered=injected and bool(counts.dropped_acks), extra_rpc=counts.retries
            )
            persisted = _persist_report(root / f"{arm}.json", report)
        if not persisted or counts.pending:
            return False
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    args = parser.parse_args()
    if args.config.resolve().parent != Path(__file__).resolve().parent or not args.config.resolve().name.startswith(
        ".env.offline"
    ):
        parser.error("Use a dedicated tests/e2e_live/.env.offline file")
    config = load_config(args.config)
    label = config.get("E2E_EVIDENCE_DIR", "")
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}", label):
        parser.error("Use a new evidence directory name")
    root = Path(__file__).resolve().parents[1] / "tmp" / label
    return 0 if compare(config, root, args.commit) else 2


if __name__ == "__main__":
    raise SystemExit(main())
