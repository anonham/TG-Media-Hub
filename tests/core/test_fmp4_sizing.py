"""Issue #81. Virtual wall clock, synthetic payload counters, no accounts."""

import time

import pytest

from app.core.fmp4_sizing import Flow, recommend
from app.core.fmp4_transfer import HISTORY_TTL_S, SlowVolumeError, TransferBudget, TransferHistory
from app.core.iso_bmff.fragmented import RESERVED_SIDX_SPACE

MIB = 1024**2
CUES = [225, 300, 450, 600, 675]


def budget_for(mode="apply", duration=900, cues=CUES):
    history = TransferHistory(mode=mode)
    history.evaluate = lambda flow: recommend(flow, 0, duration, cues, 2000 * MIB)
    budget = TransferBudget(duration, True, None, history)
    budget.started = budget.first_part = 0
    return budget


def advance(budget, t, media, size, backlog=MIB // 2):
    budget.media_s = media
    budget.emitted = int(size)
    budget.confirmed = max(0, budget.emitted - backlog)
    budget.check(t)


def replay(seconds, size, count, mode):
    budget = budget_for(mode, 900 / count, [x / count for x in CUES])
    for t in range(0, int(seconds / count), 5):
        try:
            advance(budget, t, 900 * t / seconds, size * t / seconds)
        except SlowVolumeError:
            break
    else:
        return None
    assert t == 390
    return budget


@pytest.mark.parametrize(
    ("seconds", "mib", "confirmed", "minimum", "candidate"),
    [
        (5872, 1.55 * 1024, 104.9, 3, 4),
        (4078, 1.12 * 1024, 109.2, 2, 3),
        (3361, 906, 104.6, 2, 2),
        (3003, 790, 102.1, 2, 2),
    ],
)
def test_equal_work_replay(seconds, mib, confirmed, minimum, candidate):
    size = int(mib * MIB)
    flow = Flow(900 / seconds, size / seconds, size / 900, "source")
    assert recommend(flow, 0, 900, CUES, 2000 * MIB, net_s=2310).lower == minimum
    assert recommend(flow, 0, 900, CUES, 2000 * MIB).lower == candidate
    baseline, shadow, active = (replay(seconds, size, 1, mode) for mode in ("off", "observe", "apply"))
    assert baseline.confirmed == shadow.confirmed == active.confirmed
    assert round(active.confirmed / MIB, 1) == confirmed
    assert active.history.decision == shadow.history.decision
    assert len(active.history.decision.cuts) + 1 == candidate
    assert replay(seconds, size, candidate, "apply") is None
    assert replay(seconds, size, minimum, "off") is None

    # Complete the SAME 900s even for a failed binary split, charging both
    # aborted halves and all four fallback grandchildren to the baseline.
    half = replay(seconds, size, 2, "off")
    assert bool(half) == (seconds == 5872)
    if half:
        assert replay(seconds, size, 4, "off") is None
        assert (baseline.confirmed + 2 * half.confirmed) / MIB == pytest.approx(315, abs=1)

    def cost(strategy, leaves, failed):
        return seconds + 390 * failed, size + leaves * RESERVED_SIDX_SPACE + strategy.confirmed * failed

    original = cost(baseline, 4 if half else 2, 3 if half else 1)
    assert cost(shadow, 4 if half else 2, 3 if half else 1) == original
    adaptive = cost(active, candidate, 1)
    assert adaptive[0] == original[0] - (780 if half else 0)
    assert adaptive[1] - original[1] <= RESERVED_SIDX_SPACE


def test_variable_rate_prefix_overhead_and_cue_constraints():
    # 70 MiB in the first 20 seconds. The midpoint would exceed 90 MiB.
    flow = Flow(1, MIB, MIB, "upload", 20, 70 * MIB)
    result = recommend(flow, 0, 100, [10, 30, 50], 100 * MIB)
    assert result.lower == 2 and result.cuts == (30,)
    assert recommend(flow, 0, 100, [50], 100 * MIB).reason == "no_safe_cut"
    assert recommend(flow, 0, 100, [50], 20 * MIB).reason == "fanout_limit"
    # Each child pays its own initialization cost, even if the parent fits twice the cap.
    steady = Flow(1, MIB, MIB, "mux")
    heavy = recommend(steady, 0, 179.9, [60, 89.95, 120], 100 * MIB)
    assert heavy.lower == 2 and heavy.cuts == (60, 120)
    assert not recommend(steady, 0, 1.9, [0.95], 2 * MIB).cuts
    assert not recommend(steady, 0, 100, [float("nan"), 0.5, 99.5], 100 * MIB).cuts


def test_upload_queue_is_bottleneck_and_backlog_is_counted_once():
    budget = budget_for()
    budget.in_flight = MIB
    for t in range(0, 390, 5):
        advance(budget, t, t, t * MIB, 3 * t * MIB // 4)
    # 900 MiB total, 0.25 MiB/s, no extra charge for concurrent FFmpeg or in-flight bytes.
    assert budget.eta == pytest.approx(3600 - 385)
    assert budget.reason == "upload"
    with pytest.raises(SlowVolumeError):
        advance(budget, 390, 390, 390 * MIB, 3 * 390 * MIB // 4)
    assert budget.history.decision.lower == 3  # 1800s plus the child's own header


@pytest.mark.parametrize("mode", ["observe", "apply"])
def test_size_alone_requires_sustained_complete_fragment_evidence(mode):
    budget = budget_for(mode)
    budget.history.safe_bytes = 1800 * MIB
    for t in range(0, 390, 5):
        budget.fragment_bytes = 3 * t * MIB
        advance(budget, t, t, budget.fragment_bytes + MIB)
    if mode == "apply":
        with pytest.raises(SlowVolumeError):
            budget.check(390)
    else:
        budget.check(390)
    advice = budget.history.decision
    assert advice.cuts == (450,) and advice.expected_s < 1800
    assert advice.expected_bytes == 2700 * MIB + RESERVED_SIDX_SPACE


def test_link_refresh_blocks_predictive_stop_and_invalidates_evidence():
    from types import SimpleNamespace

    from app.core.stream_readahead_proxy import LocalPagedRangeProxy

    budget = budget_for()
    provider = SimpleNamespace(file_id="synthetic", total_bytes=1000, expired_links=0)
    budget.proxy = LocalPagedRangeProxy(provider, adaptive=True)
    budget.proxy.wait_s = 250
    for t in range(0, 390, 5):
        advance(budget, t, t / 5, t * MIB)
    assert budget.reason == "source"
    provider.expired_links += 1
    budget.check(390)
    assert budget.reason == "link_or_retry" and not budget.history.fresh()


@pytest.mark.parametrize("event", ["cooldown", "retry", "refresh"])
def test_excluded_volumes_keep_legacy_slow_stop_after_recovery(event):
    from types import SimpleNamespace

    from app.core.stream_readahead_proxy import LocalPagedRangeProxy

    budget = budget_for()
    budget.history.evaluate = None  # child or manually selected repair
    prior = Flow(1, MIB, MIB, "mux")
    budget.history.recent = prior
    budget.history.measured_at = time.monotonic()
    assert budget.history.fresh() is prior
    provider = SimpleNamespace(file_id="synthetic", total_bytes=1000, expired_links=0)
    budget.proxy = LocalPagedRangeProxy(provider, adaptive=True)
    if event == "retry":
        budget.stream_attempt = 2
    for t in range(0, 390, 5):
        if t == 350 and event == "cooldown":
            budget.check(t, cooling=True)
            continue
        if t == 350 and event == "refresh":
            provider.expired_links += 1
        advance(budget, t, t / 5, t * MIB)
    with pytest.raises(SlowVolumeError, match="persistent_slow_flow"):
        advance(budget, 390, 78, 390 * MIB)
    assert budget.history.decision is None
    assert budget.history.recent is None


@pytest.mark.parametrize("scenario", ["recovered", "near_tail", "no_cues", "cooldown", "retry"])
def test_no_false_stop_or_stale_reuse(scenario):
    budget = budget_for(cues=[] if scenario == "no_cues" else CUES)
    if scenario == "retry":
        budget.stream_attempt = 2
    for t in range(0, 600, 5):
        if scenario == "cooldown" and t == 350:
            budget.check(t, cooling=True)
            continue
        media = t / 5
        if scenario == "recovered" and t > 330:
            media = 66 + (t - 330)
        if scenario == "near_tail":
            media = 860 + t / 20
        advance(budget, t, media, media * MIB, 820 * MIB if scenario == "near_tail" else MIB // 2)
    assert budget.reason in {"within_budget", "near_tail", "no_safe_cut", "cooldown", "link_or_retry"}
    budget.assembled = 600
    budget.finish(1, "ok")
    if scenario in {"retry", "cooldown"}:
        assert not budget.history.fresh()
    if scenario == "recovered":
        assert not budget.history.evaluate(budget.history.fresh()).cuts
    budget.history.measured_at = time.monotonic() - HISTORY_TTL_S
    assert not budget.history.fresh() and not TransferHistory().fresh()


def test_short_outlier_cannot_create_or_amplify_history():
    budget = budget_for(duration=10)
    budget.confirmed = budget.emitted = MIB
    budget.assembled = 200
    budget.finish(1, "ok")
    assert not budget.history.fresh()
    prior = Flow(1, MIB, MIB, "mux")
    budget.history.recent = prior
    measured = budget.history.measured_at = time.monotonic()
    budget.finish(1, "ok")
    assert budget.history.fresh() == prior and budget.history.measured_at == measured
    budget.check(5)
    with pytest.raises(SlowVolumeError, match="stall"):
        budget.check(245)
