"""Service reservations and independent byte counters, without a live service."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from e2e_live.acceptance import Stop
from e2e_live.harness import server_proc, service_arm
from e2e_live.harness.round_budget import RoundBudget

SAMPLE = {"name": "sample.mp4", "file_id": "file", "size_bytes": 150}
PART = "fMP4 part=1 result=ok source_B=50 sent_B=40 thumb_B=2 ack_B=38 repair_B=3 evicted_unused_B=1\n"
PROXY = "fMP4 proxy source_B=80 ranges=3 served_B=160 unused_B=7 source_repeat_B=0\n"


@pytest.fixture
def budget(tmp_path, monkeypatch):
    for key in ("BYTES", "SECONDS", "MESSAGES", "EDITS"):
        monkeypatch.setenv("E2E_MAX_" + key, "1000")
    monkeypatch.setenv("E2E_SERVICE_ARM_BYTES", "400")
    return RoundBudget(tmp_path)


@pytest.mark.parametrize(
    ("fanout", "staging", "messages", "edits"),
    [(0, False, 6, 0), (0, True, 10, 0), (3, False, 28, 28), (3, True, 40, 28), (4, False, 36, 36)],
)
def test_reserve_children_directory_replacements_and_staging(budget, fanout, staging, messages, edits):
    budget.reserve_layout([SAMPLE], threshold=100, fanout=fanout, staging=staging)
    assert budget.meter.count.messages == messages
    assert budget.edits == edits


@pytest.mark.parametrize(("limit", "value"), [("MESSAGES", 27), ("EDITS", 27)])
def test_reserve_rejects_insufficient_layout_allowance(tmp_path, monkeypatch, budget, limit, value):
    monkeypatch.setenv("E2E_MAX_" + limit, str(value))
    limited = RoundBudget(tmp_path)
    with pytest.raises(Stop):
        limited.reserve_layout([SAMPLE], threshold=100, fanout=3)
    assert limited.stopped and limited.meter.count.messages == 0


@pytest.mark.parametrize(("size", "fanout"), [(100, 3), (101, 1), (150, 5)])
def test_unbounded_or_invalid_layout_stops_before_submission(budget, size, fanout):
    with pytest.raises(Stop):
        budget.reserve_layout([{**SAMPLE, "size_bytes": size}], threshold=100, fanout=fanout)
    assert budget.stopped


@pytest.mark.parametrize("domain", ["recovery", "staging"])
def test_historical_service_arms_pin_rollout_defaults(domain):
    flags = server_proc.feature_env(domain, {"PIKPAK_FMP4_STAGING": "false"})
    assert flags["PIKPAK_FMP4_SPLIT_FANOUT"] == "0"
    assert flags["PIKPAK_FMP4_CONTINUOUS"] == "false"


def test_service_checkpoint_refreshes_log_and_counts_closed_and_active_sources_once(tmp_path, budget):
    path = tmp_path / "server.log"
    server = SimpleNamespace(log_path=path, refresh_logs=Mock(side_effect=lambda: path.write_text(PART + PROXY + PART)))
    budget.arm_bytes = 80 + 50 + 2 * 42
    service_arm._check_usage(server, budget)
    server.refresh_logs.assert_called_once()
    budget.arm_bytes -= 1
    with pytest.raises(Stop, match="outside"):
        service_arm._check_usage(server, budget)


@pytest.mark.parametrize(("sizing", "repeat"), [("off", None), ("observe", 0)])
def test_final_proxy_includes_probes_without_double_charging_repairs(tmp_path, budget, sizing, repeat):
    server = SimpleNamespace(log_path=tmp_path / "server.log")
    server.log_path.write_text(
        PART.replace("result=ok", "result=timeout").replace("source_B=50", "source_B=5") + PART + PROXY
    )
    report = service_arm._checked_telemetry(server, budget, {"PIKPAK_FMP4_SIZING": sizing}, files=1, volumes=1)
    metrics = report["metrics"]
    assert metrics["source_bytes"] == 80 and metrics["proxy_served_bytes"] == 160
    assert metrics["unused_bytes"] == 7
    assert metrics["repeated_bytes"] == report["proxy_logs"][0]["source_repeat_B"] == repeat
    assert metrics["upload_bytes"] == 84 and metrics["confirmed_bytes"] == 76
    assert metrics["failed_attempts"] == 1 and metrics["repair_bytes"] == 6
    assert metrics["wire_bytes"] is None


@pytest.mark.parametrize("logs", [PART, PROXY, PART + PROXY * 2, PART + PROXY.replace("unused_B=7", "unused_B=?")])
def test_missing_or_duplicate_final_telemetry_refuses_verification(tmp_path, budget, logs):
    server = SimpleNamespace(log_path=tmp_path / "server.log")
    server.log_path.write_text(logs)
    with pytest.raises(ValueError, match="Incomplete"):
        service_arm._checked_telemetry(server, budget, {}, files=1, volumes=1)


@pytest.mark.parametrize("source", [49, 359])
def test_final_check_detects_contradictory_or_excessive_source_totals(tmp_path, budget, source):
    server = SimpleNamespace(log_path=tmp_path / "server.log")
    server.log_path.write_text(PART + PROXY.replace("source_B=80", f"source_B={source}"))
    with pytest.raises(Stop):
        service_arm._checked_telemetry(server, budget, {}, files=1, volumes=1)
    assert budget.stopped
