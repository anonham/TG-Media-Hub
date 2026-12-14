"""Pure, file-local estimates. No probing, journal writes or media buffers."""

import math
from dataclasses import dataclass

from app.core.iso_bmff.fragmented import RESERVED_SIDX_SPACE
from app.volume_plan import MAX_FANOUT, MIN_SECONDS

CANDIDATE_NET_S = 1800  # Independent of both sample lifetime and the running stream's stop threshold.


@dataclass(frozen=True)
class Flow:
    media_rate: float  # complete media seconds / wall second, including source waits
    ack_rate: float  # unique bytes / wall second
    output_rate: float  # bytes / media second
    cause: str
    prefix_s: float = 0
    prefix_bytes: int = 0

    def payload(self, t: float) -> float:
        if self.prefix_s and t <= self.prefix_s:
            return self.prefix_bytes * t / self.prefix_s
        return self.prefix_bytes + (t - self.prefix_s) * self.output_rate

    def seconds(self, duration: float, size: float) -> float:
        # Reads, muxing and RPCs overlap. Bytes awaiting confirmation drain on
        # the same link as future output, including the deferred first block.
        return max(duration / self.media_rate, size / self.ack_rate)


@dataclass(frozen=True)
class Advice:
    reason: str
    expected_bytes: int = 0
    expected_s: float = 0
    lower: int = 1
    cuts: tuple[float, ...] = ()


def recommend(
    flow: Flow,
    start: float,
    end: float,
    cues: list[float],
    threshold: int,
    limit: int = MAX_FANOUT,
    net_s: float = CANDIDATE_NET_S,
) -> Advice:
    """Find the fewest feasible children, then minimize the worst child's utilization."""
    safe = max(1, int(0.9 * threshold))
    size = math.ceil(flow.payload(end - start)) + RESERVED_SIDX_SPACE
    seconds = flow.seconds(end - start, size)
    lower = max(math.ceil(size / safe), math.ceil(seconds / net_s))
    if lower <= 1:
        return Advice("fits", size, seconds)
    if lower > limit:
        return Advice("fanout_limit", size, seconds, lower)

    # States keyed by the last cue. A cheaper path to that cue dominates all
    # others with the same count. Inputs are the journal's bounded candidates.
    points = sorted({p for p in cues if start + MIN_SECONDS <= p <= end - MIN_SECONDS} | {end})
    payload = {p: flow.payload(p - start) for p in [start, *points]}
    states: dict[float, tuple[float, tuple[float, ...]]] = {start: (0.0, ())}
    for _ in range(limit):
        following: dict[float, tuple[float, tuple[float, ...]]] = {}
        for b in points:
            for a, (worst, path) in states.items():
                if b - a < MIN_SECONDS:
                    continue
                child = payload[b] - payload[a] + RESERVED_SIDX_SPACE
                cost = max(worst, child / safe, flow.seconds(b - a, child) / net_s)
                if cost <= 1 and (b not in following or cost < following[b][0]):
                    following[b] = cost, (*path, b)
        if end in following:
            return Advice(flow.cause, size, seconds, lower, following[end][1][:-1])
        states = following
    return Advice("no_safe_cut", size, seconds, lower)
