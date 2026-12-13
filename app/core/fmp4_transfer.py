"""Per-attempt fMP4 timing. No URLs, media names or account data in diagnostics."""

import asyncio
import logging
import time
from collections import deque
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from types import TracebackType
from typing import Any, TypeVar

from app.core.stream_readahead_proxy import LocalPagedRangeProxy

logger = logging.getLogger(__name__)
T = TypeVar("T")
HISTORY_TTL_S = 1800
RISK_S = 2400
RESERVE_S = 90
STALL_S = 240


class SlowVolumeError(Exception):
    """No document has been assembled. The volume executor owns further recovery."""


@dataclass
class TransferHistory:
    # Local to a single execution of one file. Never carry across restarts or accounts.
    seconds_per_media_second: float = 0.0
    observed_at: float = 0.0

    def record(self, ratio: float, *, slow: bool) -> None:
        if slow or self.seconds_per_media_second:
            self.seconds_per_media_second = ratio
            self.observed_at = time.monotonic()

    def at_risk(self, duration: float) -> bool:
        return (
            time.monotonic() - self.observed_at < HISTORY_TTL_S
            and duration * self.seconds_per_media_second + RESERVE_S > RISK_S
        )


class TransferBudget:
    def __init__(
        self,
        duration: float,
        queued: bool,
        proxy: LocalPagedRangeProxy | None,
        history: TransferHistory | None,
        part: int = 0,
    ) -> None:
        self.part = part
        self.duration = duration
        self.queued = queued
        self.proxy = proxy
        self.history = history
        self.created = time.monotonic()
        self.started: float | None = None
        self.first_part: float | None = None
        self.media_s = 0.0
        self.emitted = 0
        self.sent = 0
        self.confirmed = 0
        self.rpc_s = 0.0
        self.stream_attempt = 1
        self.thumb_attempts = 0
        self.thumb_sent = 0
        self.repair_attempts = 0
        self.repair_sent = 0
        self.repair_confirmed = 0
        self.assembly_attempts = 0
        self.retry_reason: str | None = None
        self.assembling: float | None = None
        self.assembly_finished: float | None = None
        self.assembled: float | None = None
        self.eta: float | None = None
        self._last_progress = self.created
        self._previous = (0, 0)
        self._risk_since: float | None = None
        self._samples: deque[tuple[float, float, int]] = deque()
        self._source = self.source_counts()

    def __enter__(self) -> None:
        return None

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        result = str(exc) if isinstance(exc, SlowVolumeError) else exc_type.__name__ if exc_type else "ok"
        self.finish(self.part, self.retry_reason or result)

    def source_counts(self) -> tuple[int, ...]:
        p = self.proxy
        if p is None:
            return (0,) * 6
        return (
            getattr(p.provider, "range_bytes", 0),
            getattr(p.provider, "range_requests", 0),
            p.l0_hits,
            p.l1_hits,
            p.wasted_bytes,
            round(p.wait_s * 1000),
        )

    def check(self, now: float, *, cooling: bool = False) -> None:
        if self.started is None or not self.queued:
            return
        progress = (self.emitted, self.confirmed)
        if cooling or progress != self._previous:
            self._last_progress = now
            self._previous = progress
        if cooling:
            # Pause decisions, but retain evidence and count wall time across waits.
            return
        if now - max(self._last_progress, self.started) >= STALL_S:
            raise SlowVolumeError("stall")
        if self.first_part is None:
            return
        part_age = now - self.first_part
        stream_age = now - self.started
        if self._samples and now - self._samples[-1][0] < 5:
            return
        self._samples.append((now, self.media_s, self.confirmed))
        while len(self._samples) > 1 and self._samples[1][0] < now - 180:
            self._samples.popleft()
        start, media, ack = self._samples[0]
        window = now - start
        # Completed mdat durations, never the upload size cap. Use the faster
        # of recent and overall rates so a recovering source gets a chance.
        if part_age < 300 or window < 120 or self.media_s <= 0 or self.confirmed <= 0:
            return
        media_rate = max(self.media_s / stream_age, (self.media_s - media) / window)
        ack_rate = max(self.confirmed / part_age, (self.confirmed - ack) / window)
        remaining = max(0.0, self.duration - self.media_s)
        backlog = max(0, self.emitted - self.confirmed)
        self.eta = remaining / media_rate + backlog / ack_rate
        if part_age + self.eta + RESERVE_S <= RISK_S or self.eta < 120 or remaining <= self.duration * 0.05:
            self._risk_since = None
            return
        if self._risk_since is None:
            self._risk_since = now
        elif now - self._risk_since >= 90:
            if self.history:
                self.history.record(1 / media_rate, slow=True)
            raise SlowVolumeError("persistent_slow_flow")

    async def watch(
        self,
        stream: Coroutine[Any, Any, T],
        control: Callable[[], None],
        cooling: Callable[[], bool],
        blocked: Callable[[], bool],
    ) -> T:
        """Only cancel the data plane. Never race uploadMedia or journal writes."""
        proxy = self.proxy
        if proxy:
            proxy.read_error = None
            proxy.set_backpressure(False)
        task = asyncio.create_task(stream)
        try:
            while not task.done():
                await asyncio.wait((task,), timeout=0.5)
                control()
                if proxy and proxy.read_error:
                    raise proxy.read_error
                if not task.done():
                    if proxy:
                        proxy.set_backpressure(blocked() or self.media_s >= self.duration * 0.95)
                    self.check(time.monotonic(), cooling=cooling())
            return task.result()
        finally:
            if not task.done():
                task.cancel()
            try:
                if proxy:
                    await proxy.end_read()
            finally:
                await asyncio.gather(task, return_exceptions=True)

    def finish(self, part: int, outcome: str) -> None:
        now = time.monotonic()
        elapsed = max(0.001, (self.assembled or now) - (self.started if self.started is not None else self.created))
        age = (self.assembled or now) - self.first_part if self.first_part is not None else 0
        assembly_s = 0.0
        if self.assembly_finished is not None and self.assembling is not None:
            assembly_s = self.assembly_finished - self.assembling
        if self.history and self.assembled is not None and self.duration > 0 and age > 0:
            self.history.record(elapsed / self.duration, slow=False)
        source, ranges, l0, l1, wasted, wait_ms = (
            x - y for x, y in zip(self.source_counts(), self._source, strict=True)
        )
        logger.info(
            "fMP4 part=%d result=%s elapsed_s=%.2f temp_s=%.2f risk_margin_s=%.1f eta_s=%s "
            "assembly_s=%.2f source_B=%d ranges=%d l0=%d l1=%d evicted_unused_B=%d prefetched_pending_B=%d "
            "source_wait_ms=%d source_Bps=%.0f sent_B=%d ack_B=%d ack_Bps=%.0f rpc_worker_s=%.2f "
            "stream_attempt=%d thumb_attempts=%d thumb_B=%d repair_attempts=%d repair_B=%d repair_ack_B=%d "
            "assembly_attempts=%d",
            part,
            outcome,
            elapsed,
            age,
            RISK_S - age,
            round(self.eta) if self.eta is not None else None,
            assembly_s,
            source,
            ranges,
            l0,
            l1,
            wasted,
            self.proxy.unused_bytes if self.proxy else 0,
            wait_ms,
            source / elapsed,
            self.sent,
            self.confirmed,
            self.confirmed / elapsed,
            self.rpc_s,
            self.stream_attempt,
            self.thumb_attempts,
            self.thumb_sent,
            self.repair_attempts,
            self.repair_sent,
            self.repair_confirmed,
            self.assembly_attempts,
        )
