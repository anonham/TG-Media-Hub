"""Per-attempt fMP4 timing. No URLs, media names or account data in diagnostics."""

import asyncio
import logging
import time
from collections import deque
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from types import TracebackType
from typing import Any, TypeVar

import psutil

from app.core.fmp4_sizing import Advice, Flow
from app.core.stream_readahead_proxy import LocalPagedRangeProxy

logger = logging.getLogger(__name__)
T = TypeVar("T")
HISTORY_TTL_S = 1800
RISK_S = 2400
RESERVE_S = 90
STALL_S = 240
SAMPLE_S = 300
PERSIST_S = 90


class SlowVolumeError(Exception):
    """No document has been assembled. The volume executor owns further recovery."""


@dataclass
class TransferHistory:
    # Local to a single execution of one file. Never carry across restarts or accounts.
    seconds_per_media_second: float = 0.0
    observed_at: float = 0.0
    mode: str = "off"
    recent: Flow | None = None
    measured_at: float = 0.0
    evaluate: Callable[[Flow], Advice] | None = None
    decision: Advice | None = None
    safe_bytes: int = 0
    key: str = ""

    def fresh(self) -> Flow | None:
        return self.recent if time.monotonic() - self.measured_at < HISTORY_TTL_S else None

    def reset(self) -> None:
        self.recent = self.decision = None

    def log_advice(self, key: str, advice: Advice) -> None:
        logger.info(
            "fMP4 volume=%s sizing=%s suggestion=%s estimated_B=%d estimated_s=%.1f lower=%d suggested_parts=%d",
            key,
            self.mode,
            advice.reason,
            advice.expected_bytes,
            advice.expected_s,
            advice.lower,
            len(advice.cuts) + 1,
        )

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
        self.shared_reader = False
        self.history = history
        self.created = time.monotonic()
        self.started: float | None = None
        self.first_part: float | None = None
        self.media_s = 0.0
        self.fragment_bytes = 0
        self.emitted = 0
        self.sent = 0
        self.confirmed = 0
        self.rpc_s = 0.0
        self.retry_bytes = 0
        self.in_flight = 0
        self.peak_in_flight = 0
        self.peak_backlog = 0
        self.peak_rss = 0
        self.ffmpeg_pid: int | None = None
        self.reason = "sampling"
        self._blocked = False
        self._cooldown = False
        self._flow: Flow | None = None
        self._forecast_since: float | None = None
        self._risk_kind = ""
        self._last_rss = -10.0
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
        self.early_mode = "off"
        self._early_flow: Flow | None = None
        self._warning_since: float | None = None
        self._samples: deque[tuple[float, float, int, int]] = deque()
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
            return (0,) * 8
        return (
            getattr(p.provider, "range_bytes", 0),
            getattr(p.provider, "range_requests", 0),
            p.l0_hits,
            p.l1_hits,
            p.wasted_bytes,
            round(p.wait_s * 1000),
            getattr(p.provider, "repeat_bytes", 0),
            getattr(p.provider, "expired_links", 0),
        )

    def sample_memory(self, now: float) -> None:
        if now - self._last_rss < 5 or (self.early_mode == "off" and (not self.history or self.history.mode == "off")):
            return
        self._last_rss = now
        try:
            rss = psutil.Process().memory_info().rss
            self.peak_rss = max(self.peak_rss, rss)
            if self.ffmpeg_pid:
                self.peak_rss = max(self.peak_rss, rss + psutil.Process(self.ffmpeg_pid).memory_info().rss)
        except (psutil.Error, OSError):
            # The muxer can exit between polling the pipe and reading its RSS.
            logger.debug("fMP4 RSS unavailable")

    def forecast(self, now: float, flow: Flow, remaining: float, eta: float, age: float) -> bool:
        """Shadow decisions never interrupt the legacy watch. Apply needs a complete safe cut set."""
        history = self.history
        if not history or history.mode == "off":
            return False
        predictive = history.mode == "apply" and history.evaluate is not None
        source = self.source_counts()
        if self._cooldown or source[7] != self._source[7] or self.stream_attempt > 1:
            self.reason = "cooldown" if self._cooldown else "link_or_retry"
            history.reset()
            return predictive
        self._flow = flow
        self.reason = flow.cause
        oversize = history.safe_bytes and flow.payload(self.duration) > history.safe_bytes
        risk = "size" if oversize else "time" if age + eta + RESERVE_S > RISK_S else ""
        if remaining <= self.duration * 0.05 or eta < 120 or not risk:
            self._forecast_since = None
            history.decision = None
            self.reason = "near_tail" if remaining <= self.duration * 0.05 or eta < 120 else "within_budget"
        elif self._forecast_since is None or self._risk_kind != risk:
            self._forecast_since = now
            self._risk_kind = risk
        elif now - self._forecast_since >= PERSIST_S and history.evaluate:
            history.decision = history.evaluate(flow)
            self.reason = history.decision.reason
            if history.decision.cuts and history.mode == "apply":
                history.recent = flow
                history.measured_at = time.monotonic()
                raise SlowVolumeError("persistent_slow_flow")
        return predictive

    def check(self, now: float, *, cooling: bool = False, waiting: bool = False) -> None:
        if self.started is None or not self.queued:
            return
        self.peak_backlog = max(self.peak_backlog, self.emitted - self.confirmed)
        progress = (self.emitted, self.confirmed)
        if cooling or waiting or progress != self._previous:
            self._last_progress = now
            self._previous = progress
        if cooling:
            # The wall clock and legacy risk window span waits. A wait taints
            # this entire attempt's rates for sizing, including after it ends.
            self._cooldown = True
            self.reason = "cooldown"
            return
        if waiting:
            # Server-directed rate shaping suspends stall detection without
            # tainting sizing/early-close evidence or resetting the part TTL.
            return
        if now - max(self._last_progress, self.started) >= STALL_S:
            self.reason = "stall"
            raise SlowVolumeError("stall")
        if self.first_part is None:
            return
        part_age = now - self.first_part
        stream_age = now - self.started
        if self._samples and now - self._samples[-1][0] < 5:
            return
        # Never extrapolate a partially consumed mdat over the previous fragment's duration.
        completed = self.fragment_bytes or (self.emitted if self.media_s > 0 else 0)
        self._samples.append((now, self.media_s, self.confirmed, completed))
        while len(self._samples) > 1 and self._samples[1][0] < now - 180:
            self._samples.popleft()
        start, media, ack, emitted = self._samples[0]
        window = now - start
        # Completed mdat durations, never the upload size cap. Use the faster
        # of recent and overall rates so a recovering source gets a chance.
        if part_age < SAMPLE_S or window < 120 or self.media_s <= 0 or self.confirmed <= 0:
            return
        media_rate = max(self.media_s / stream_age, (self.media_s - media) / window)
        ack_rate = max(self.confirmed / part_age, (self.confirmed - ack) / window)
        remaining = max(0.0, self.duration - self.media_s)
        backlog = max(0, self.emitted - self.confirmed)
        rate = (completed - emitted) / (self.media_s - media) if self.media_s > media else 0
        flow = Flow(
            media_rate,
            ack_rate,
            rate or completed / self.media_s,
            self.bottleneck(backlog, stream_age),
            self.media_s,
            completed,
        )
        # The partial mdat is already included in the projection of the remaining media.
        pending = max(self.in_flight, backlog, flow.payload(self.duration) - self.confirmed)
        eta = flow.seconds(remaining, pending)
        self._warn(now, flow, remaining, eta, part_age)
        if self.forecast(now, flow, remaining, eta, part_age):
            self.eta = eta
        else:
            self.legacy_risk(now, part_age, flow, remaining, backlog)

    def _warn(self, now: float, flow: Flow, remaining: float, eta: float, part_age: float) -> None:
        if self.early_mode != "off":
            self._early_flow = flow
            if remaining > self.duration * 0.05 and eta >= 120 and part_age + eta + RESERVE_S > RISK_S:
                if self._warning_since is None:
                    self._warning_since = now
            else:
                self._warning_since = None

    def close_reason(self, now: float, size: int, upcoming: int, limit: int) -> str:
        """Soft warning only. Keep the watchdog and the byte cap independent."""
        if self._cooldown or self.stream_attempt > 1 or self.source_counts()[7] != self._source[7]:
            return "tainted"
        if limit and size > limit:
            return "crossed"
        age = now - self.first_part if self.first_part is not None else 0
        # size includes part zero, the pending full block, the partial tail,
        # queued RPCs and all in-flight bytes. Only unique ACKs can subtract.
        backlog = max(self.in_flight, size - self.confirmed)
        flow = self._early_flow
        rate = flow.ack_rate if flow else self.confirmed / age if age > 0 else 0
        margin = RISK_S - age - RESERVE_S
        if margin <= 0 or (rate and backlog / rate >= margin) or (not rate and age >= SAMPLE_S):
            return "too_late"
        if limit and size + upcoming > limit:
            return "size"
        if flow and self._warning_since is not None and now - self._warning_since >= PERSIST_S / 2:
            return "slow"
        return "time" if rate and (backlog + upcoming) / rate >= margin else "continue"

    def legacy_risk(self, now: float, part_age: float, flow: Flow, remaining: float, backlog: int) -> None:
        # Observe and off preserve the production stop rule verbatim.
        self.eta = remaining / flow.media_rate + backlog / flow.ack_rate
        if part_age + self.eta + RESERVE_S <= RISK_S or self.eta < 120 or remaining <= self.duration * 0.05:
            self._risk_since = None
            return
        if self._risk_since is None:
            self._risk_since = now
        elif now - self._risk_since >= PERSIST_S:
            if self.history:
                self.history.record(1 / flow.media_rate, slow=True)
            raise SlowVolumeError("persistent_slow_flow")

    def bottleneck(self, backlog: int, elapsed: float) -> str:
        if self._blocked or backlog > self.in_flight + 1024**2:
            return "upload"
        if self.source_counts()[5] - self._source[5] >= elapsed * 1000 * 0.2:
            return "source"
        return "mux"

    def _resume_source(self, proxy: LocalPagedRangeProxy) -> None:
        if self.shared_reader:
            proxy.pause_consumer(False)
        else:
            proxy.read_error = None
        proxy.set_backpressure(False)

    async def watch(
        self,
        stream: Coroutine[Any, Any, T],
        control: Callable[[], None],
        cooling: Callable[[], bool],
        blocked: Callable[[], bool],
        *,
        waiting: Callable[[], bool] | None = None,
    ) -> T:
        """Only cancel the data plane. Never race uploadMedia or journal writes."""
        proxy = self.proxy
        if proxy:
            self._resume_source(proxy)
        task = asyncio.create_task(stream)
        try:
            while not task.done():
                await asyncio.wait((task,), timeout=0.5)
                control()
                if proxy and proxy.read_error:
                    raise proxy.read_error
                if not task.done():
                    self.sample_memory(time.monotonic())
                    self._blocked = blocked()
                    if proxy:
                        proxy.set_backpressure(self._blocked or self.media_s >= self.duration * 0.95)
                    self.check(time.monotonic(), cooling=cooling(), waiting=bool(waiting and waiting()))
            return task.result()
        finally:
            if not task.done():
                task.cancel()
            try:
                if proxy:
                    if self.shared_reader:
                        proxy.pause_consumer(True)
                    else:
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
        source, ranges, l0, l1, wasted, wait_ms, repeated, expired = (
            x - y for x, y in zip(self.source_counts(), self._source, strict=True)
        )
        if self.history and self.history.mode != "off":
            if self.history.decision:
                self.history.log_advice(self.history.key, self.history.decision)
            self.finish_forecast(outcome, now, age, expired)
            self.sample_memory(now)
            logger.info(
                "fMP4 part=%d volume=%s sizing=%s reason=%s risk=%s media_s=%.2f backlog_peak_B=%d in_flight_peak_B=%d "
                "source_repeat_B=%d expired_links=%d retry_B=%d sampled_peak_rss_B=%d",
                part,
                self.history.key,
                self.history.mode,
                self.reason,
                self._risk_kind or "none",
                self.media_s,
                self.peak_backlog,
                self.peak_in_flight,
                repeated,
                expired,
                self.retry_bytes,
                self.peak_rss,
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

    def finish_forecast(self, outcome: str, now: float, age: float, expired: int) -> None:
        history = self.history
        if not history or history.mode == "off":
            return
        if self._cooldown or expired or self.stream_attempt > 1:
            self.reason = "cooldown" if self._cooldown else "link_or_retry"
            history.reset()
        elif outcome == "persistent_slow_flow" and self._flow:
            history.recent = self._flow
            history.measured_at = now
        elif self.assembled is not None and self.duration > 0 and self.confirmed and age > 0:
            # A fast child can revoke a prior slow prediction immediately. Short
            # transfers alone cannot establish evidence for the next root.
            prior = history.fresh()
            history.reset()
            if age >= SAMPLE_S + PERSIST_S:
                media_rate = self.duration / age
                ack_rate = self.confirmed / age
                if self._flow:
                    media_rate = max(media_rate, self._flow.media_rate)
                    ack_rate = max(ack_rate, self._flow.ack_rate)
                cause = self._flow.cause if self._flow else self.bottleneck(0, age)
                history.recent = Flow(media_rate, ack_rate, self.emitted / self.duration, cause)
                history.measured_at = now
            elif prior:
                # Short samples may relax, but never strengthen or prolong, the last observation.
                history.recent = Flow(
                    max(prior.media_rate, self.duration / age),
                    max(prior.ack_rate, self.confirmed / age),
                    prior.output_rate,
                    prior.cause,
                )
        else:
            history.reset()
