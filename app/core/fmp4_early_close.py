"""One bounded lookahead per fragment. No source reads or media persistence."""

import logging
import struct
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from app.core.fmp4_transfer import TransferBudget
from app.core.iso_bmff.early_close import MAX_MOOF, Run, UnsupportedRun, Video, idr_digest
from app.core.iso_bmff.fragmented import Fmp4PartPlan
from app.core.volume_timing import OutputTiming
from app.volume_plan import MIN_SECONDS
from app.volume_ranges import UnsafeCut

logger = logging.getLogger(__name__)
Proof = dict[str, Any]
Commit = Callable[[float, Proof, Proof], Awaitable[Fmp4PartPlan]]


class UnsupportedContinuous(UnsafeCut):
    """Discard the uncommitted reader and retry the same leaf independently."""


@dataclass
class ClosePolicy:
    plan: Fmp4PartPlan
    commit: Commit | None = None  # absent for observation and child verification
    expected: Proof | None = None
    required: bool = False
    align: Callable[[float], Awaitable[Fmp4PartPlan]] | None = None
    aligned: Fmp4PartPlan | None = None
    committing: bool = False
    closed: Fmp4PartPlan | None = None

    @property
    def mode(self) -> str:
        return "verify" if self.expected else "apply" if self.commit else "observe"


class BoundaryReader:
    def __init__(self, policy: ClosePolicy, budget: TransferBudget, timing: OutputTiming) -> None:
        self.policy = policy
        self.budget = budget
        self.budget.early_mode = policy.mode
        self.budget.sample_memory(time.monotonic())
        self.timing = timing
        self.video: Video | None = None
        self.first: Proof | None = None
        self.next: Proof | None = None
        self.origin_ticks = 0
        self.ticks = 0
        self.count = 0
        self.disabled = False
        self.packet_validation_only = False
        self.probed = 0
        self.reason = "no_boundary"

    def reject(self, reason: str) -> None:
        self.reason = reason
        self.disabled = True
        if self.policy.expected or self.policy.required:
            raise UnsafeCut("提前收卷后无法重新验证视频边界 · " + reason)

    def init(self, moov: bytes, reserved: bool) -> None:
        try:
            if self.video or not reserved:
                raise ValueError("init_space")
            self.video = Video.parse(moov)
        except (ValueError, IndexError, struct.error) as exc:
            self.reject(str(exc))

    def parse(self, moof: bytes, payload: int, head: int, *, shared: bool = False) -> Run | None:
        try:
            if not self.video or len(moof) > MAX_MOOF:
                raise ValueError("header")
            run = Run.parse(moof, self.video, self.count + 1, payload, head)
            if run.dts != self.ticks or (
                self.first and (self.first["tick"], self.first["delay"]) != (run.tick, run.delay)
            ):
                raise ValueError("clock")
            return run
        except UnsupportedRun as exc:
            # Saved early-close proofs must always be revalidated. Otherwise
            # a standalone stream can use the strict packet and index checks.
            if exc.dts != self.ticks:
                self.reject("clock")
            elif self.policy.expected or not self.policy.required:
                self.reject(str(exc))
            elif shared:
                raise UnsupportedContinuous(str(exc)) from exc
            else:
                self.reason = str(exc)
                self.disabled = self.packet_validation_only = True
            return None
        except (ValueError, IndexError, struct.error) as exc:
            self.reject(str(exc))
            return None

    def aligned(self, run: Run) -> bool:
        track = self.timing.tracks.get("v0")
        return bool(
            self.video
            and track
            and not self.timing.invalid
            and len(self.timing.tracks) == 1
            and track["origin"] == (0, -run.delay)
            and track["scale"] == self.video.scale
            and track["packet"] == run.tick
            and track["next"] >= self.origin_ticks + run.dts - run.delay + run.tick
        )

    def consider(self, run: Run, sample: bytes, size: int, upcoming: int, limit: int, reserve: int) -> bool:
        video = self.video
        assert video is not None
        self.probed += len(sample)
        try:
            digest = idr_digest(sample, video.parameter_sets if self.policy.required or self.policy.expected else ())
        except (ValueError, struct.error) as exc:
            self.reject(str(exc))
            return False
        proof = dict(config=video.config, scale=video.scale, tick=run.tick, delay=run.delay, idr=digest)
        if self.first is None:
            if self.policy.expected and proof != dict(self.policy.expected, idr=self.policy.expected["idr"] or digest):
                self.reject("changed_idr_or_config")
            self.first = proof
        elif not self.policy.expected:
            sec = self.ticks / video.scale
            remaining = self.policy.plan.duration_sec - sec
            reason = self.budget.close_reason(time.monotonic(), size, upcoming, limit)
            if 40 + 12 * self.count > reserve or max(self.ticks, sec * video.movie_scale) > 0xFFFFFFFF:
                self.reject("index_capacity")
                return False
            if min(sec, remaining) < MIN_SECONDS or not self.aligned(run):
                reason = "unverified_span"
            self.reason = reason
            if reason in ("size", "slow", "time"):
                logger.info(
                    "fMP4 early_close=%s reason=%s candidate_s=%.6f keep_B=%d confirmed_B=%d",
                    self.policy.mode,
                    reason,
                    self.policy.plan.start_sec + sec,
                    size,
                    self.budget.confirmed,
                )
                if self.policy.commit:
                    self.next = proof
                    return True
        self.count += 1
        self.ticks += run.duration
        return False

    def verify_prefix(
        self, fragments: list[tuple[int, int, bool | None]], size: int, header: int, reserve: int
    ) -> None:
        video = self.video
        track = self.timing.tracks.get("v0")
        if (
            not video
            or not self.first
            or not track
            or self.timing.invalid
            or track["origin"] != (0, -self.first["delay"])
            or track["scale"] != video.scale
            or track["packet"] != self.first["tick"]
            or len(fragments) != self.count
            or any(sap is not True for _, _, sap in fragments)
            or sum(n for n, _, _ in fragments) + header + reserve != size
            or sum(t for _, t, _ in fragments) != self.ticks
            or 40 + 12 * self.count > reserve
            or max(self.ticks, self.ticks / video.scale * video.movie_scale) > 0xFFFFFFFF
        ):
            raise UnsafeCut("提前收卷媒体范围与索引无法核对")

    async def commit(self) -> dict[str, list[float]]:
        policy = self.policy
        assert self.video and self.first and self.next and policy.commit
        start = policy.plan.start_sec
        elapsed = self.ticks / self.video.scale
        end = start + elapsed
        # A failure or cancellation during this CAS may leave a durable split.
        # The original parent must never re-enter the stream retry loop.
        policy.committing = True
        policy.closed = await policy.commit(end, self.first, self.next)
        self.budget.duration = elapsed
        return {"v0": [start, end, self.video.scale, self.first["tick"]]}

    def finish(self) -> None:
        self.budget.sample_memory(time.monotonic())
        logger.info(
            "fMP4 early_close=%s result=%s inspected_B=%d extra_probes=0 fragments=%d sampled_peak_rss_B=%d",
            self.policy.mode,
            "committed" if self.policy.closed else self.reason,
            self.probed,
            self.count,
            self.budget.peak_rss,
        )
