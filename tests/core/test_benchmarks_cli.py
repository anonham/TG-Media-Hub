"""Smoke tests for standalone micro-benchmark scripts under scripts/benchmarks/."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _load_module(rel_path: str, module_name: str):
    target = REPO_ROOT / rel_path
    spec = importlib.util.spec_from_file_location(module_name, target)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_bench_iso_bmff_cli_json(capsys):
    """Verify bench_iso_bmff.py --json emits valid schema without requiring coverage/xdist."""
    mod = _load_module("scripts/benchmarks/bench_iso_bmff.py", "bench_iso_bmff_mod")
    rc = mod.main(["--suite", "uniform_stsz", "--warmup", "1", "--iterations", "2", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    entry = payload[0]
    assert entry["name"] == "uniform_stsz_350m"
    assert entry["iterations"] == 2
    assert entry["warmup"] == 1
    assert entry["min_ms"] >= 0.0
    assert entry["object_bytes"] < 1024
    assert entry["peak_bytes"] < 10240


def test_bench_sqlite_logs_cli_json(capsys):
    """Verify bench_sqlite_logs.py --json runs in an isolated temp DB and restores settings."""
    from app.config import settings

    saved_data_dir = settings.DATA_DIR
    saved_db_path = settings.DB_PATH
    mod = _load_module("scripts/benchmarks/bench_sqlite_logs.py", "bench_sqlite_logs_mod")
    rc = mod.main(["--seeded-rows", "100", "--samples", "5", "--json"])
    assert rc == 0
    assert saved_data_dir == settings.DATA_DIR
    assert saved_db_path == settings.DB_PATH

    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    entry = payload[0]
    assert entry["name"] == "sqlite_append_log_100k_rows"
    assert entry["seeded_rows"] == 100
    assert entry["samples"] == 5
    assert entry["avg_ms"] >= 0.0
    assert entry["min_ms"] >= 0.0
    assert entry["sla_min_ms"] == 1.0


def test_bench_iso_bmff_cli_json_file(capsys, tmp_path):
    """Verify --json-file writes parseable JSON while stdout keeps the human table."""
    mod = _load_module("scripts/benchmarks/bench_iso_bmff.py", "bench_iso_bmff_mod")
    out_file = tmp_path / "bench_iso_bmff.json"
    rc = mod.main(["--suite", "uniform_stsz", "--warmup", "1", "--iterations", "2", "--json-file", str(out_file)])
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "ISO-BMFF Micro-Benchmark Results" in stdout, "表格输出必须保留在 stdout"

    entry = json.loads(out_file.read_text(encoding="utf-8"))[0]
    assert entry["name"] == "uniform_stsz_350m"
    assert entry["iterations"] == 2
    assert entry["min_ms"] >= 0.0


def test_bench_sqlite_logs_cli_json_file(capsys, tmp_path):
    """Verify --json-file writes parseable JSON in an isolated temp DB and restores settings."""
    from app.config import settings

    saved_data_dir = settings.DATA_DIR
    saved_db_path = settings.DB_PATH
    mod = _load_module("scripts/benchmarks/bench_sqlite_logs.py", "bench_sqlite_logs_mod")
    out_file = tmp_path / "bench_sqlite_logs.json"
    rc = mod.main(["--seeded-rows", "100", "--samples", "5", "--json-file", str(out_file)])
    assert rc == 0
    assert saved_data_dir == settings.DATA_DIR
    assert saved_db_path == settings.DB_PATH
    stdout = capsys.readouterr().out
    assert "SQLite Log Micro-Benchmark Results" in stdout, "表格输出必须保留在 stdout"

    entry = json.loads(out_file.read_text(encoding="utf-8"))[0]
    assert entry["name"] == "sqlite_append_log_100k_rows"
    assert entry["samples"] == 5
    assert entry["sla_min_ms"] == 1.0


def test_bench_vsse_pipeline_cli_json_and_file(capsys, tmp_path):
    """Verify bench_vsse_pipeline.py supports both --json stdout and --json-file output."""
    mod = _load_module("scripts/benchmarks/bench_vsse_pipeline.py", "bench_vsse_pipeline_mod")
    rc = mod.main(["--suite", "ttfb_large", "--warmup", "1", "--iterations", "2", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    assert payload[0]["name"] == "vsse_ttfb_large_envelope"
    assert payload[0]["min_ms"] >= 0.0

    out_file = tmp_path / "bench_vsse_pipeline.json"
    rc = mod.main(["--suite", "streaming_memory", "--warmup", "1", "--iterations", "1", "--json-file", str(out_file)])
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "VSSE Pipeline Micro-Benchmark Results" in stdout
    file_entry = json.loads(out_file.read_text(encoding="utf-8"))[0]
    assert file_entry["name"] == "vsse_streaming_50mib_o1"
    assert file_entry["sla_peak_mib"] == 5.0


async def test_circuit_breaker_benchmark_parses_corrupt_moov():
    from app.core.iso_bmff import box_parser

    mod = _load_module("scripts/benchmarks/bench_vsse_pipeline.py", "bench_vsse_corrupt_moov")
    with patch.object(box_parser, "parse_moov", wraps=box_parser.parse_moov) as parse:
        await mod.run_circuit_breaker_benchmark(warmup=0, iterations=1)
    parse.assert_called_with(b"\x00\x00\x00\x1emoovCORRUPTED_MOOV_PAYLOAD")


@pytest.mark.parametrize(
    ("totals", "volumes", "expected"),
    [([80.0], [60.0], False), ([80.0], [50.0], False), ([80.0], [40.0], True), ([80.0, 110.0], [60.0, 40.0], False)],
)
async def test_multi_volume_sla_requires_both_limits_in_same_run(monkeypatch, totals, volumes, expected):
    mod = _load_module("scripts/benchmarks/bench_vsse_pipeline.py", "bench_vsse_sla_mod")

    async def fake_peak(fn):
        return 1.0

    async def fake_latencies(fn, *, warmup, iterations, results):
        results.extend(volumes)
        return totals

    monkeypatch.setattr(mod, "_measure_async_peak_mib", fake_peak)
    monkeypatch.setattr(mod, "_measure_async_latencies", fake_latencies)
    result = await mod.run_ttfb_multi_volume_benchmark(warmup=1, iterations=len(totals))
    assert result.sla_passed is expected


async def test_latency_measurement_retains_only_measured_results():
    mod = _load_module("scripts/benchmarks/bench_vsse_pipeline.py", "bench_vsse_measure_mod")
    values = iter([99.0, 10.0, 20.0])

    async def run_once():
        return next(values)

    results = []
    samples = await mod._measure_async_latencies(run_once, warmup=1, iterations=2, results=results)
    assert len(samples) == 2
    assert results == [10.0, 20.0]


@pytest.mark.parametrize("succeeds", [True, False])
async def test_tcp_benchmark_retries_short_read_or_exits_nonzero(monkeypatch, tmp_path, succeeds):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock, patch

    with patch.object(sys, "stdout", MagicMock()), patch.object(sys, "stderr", MagicMock()):
        mod = _load_module("scripts/benchmarks/bench_true_multi_tcp.py", "bench_tcp")
    payloads = [b"a", b"abc"] if succeeds else [b"a"] * 3
    call = AsyncMock(side_effect=[SimpleNamespace(bytes=data) for data in payloads])
    manager = SimpleNamespace(initialize=AsyncMock(), disconnect=AsyncMock(), userbot=SimpleNamespace(_call=call))
    sender = SimpleNamespace(disconnect=AsyncMock())
    monkeypatch.setattr(mod, "client_manager", manager)
    monkeypatch.setattr(mod, "MTProtoSender", type(sender))
    monkeypatch.setattr(mod, "create_independent_sender", AsyncMock(return_value=sender))
    monkeypatch.setattr(mod, "get_input_location", lambda _: (1, object()))
    monkeypatch.setattr(
        mod.DownloaderService, "resolve_message_from_link", AsyncMock(return_value=(1, SimpleNamespace(media=object())))
    )
    monkeypatch.setattr(mod.DownloaderService, "get_file_name_and_size", lambda _: ("media", 3))
    monkeypatch.setattr(mod.settings, "DOWNLOAD_DIR", str(tmp_path))
    monkeypatch.setattr(mod.asyncio, "sleep", AsyncMock())
    if succeeds:
        await mod.benchmark_true_multi_tcp(num_senders=1)
        assert await mod.asyncio.to_thread((tmp_path / "test_multi_tcp.mp4").read_bytes) == b"abc"
    else:
        with pytest.raises(SystemExit, match="short read"):
            await mod.benchmark_true_multi_tcp(num_senders=1)
    assert call.await_count == len(payloads)
    sender.disconnect.assert_awaited_once()
    manager.disconnect.assert_awaited_once()


@pytest.mark.parametrize(
    ("script", "entry_point"),
    [("bench_download_speed", "main"), ("bench_multi_client_speed", "run_multi_account_download")],
)
@pytest.mark.parametrize("outcome", ["success", "short", "cancelled", "init_failed"])
async def test_download_benchmark_cleans_temporary_files_and_connections(
    monkeypatch, tmp_path, script, entry_point, outcome
):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, MagicMock, patch

    with patch.object(sys, "stdout", MagicMock()), patch.object(sys, "stderr", MagicMock()):
        mod = _load_module(f"scripts/benchmarks/{script}.py", script)

    manager = SimpleNamespace(
        initialize=AsyncMock(),
        disconnect=AsyncMock(),
        userbot=object(),
        bots=[],
        get_all_clients=lambda: [object()],
    )
    monkeypatch.setattr(mod, "client_manager", manager)
    monkeypatch.setattr(mod.settings, "DOWNLOAD_DIR", str(tmp_path))
    monkeypatch.setattr(
        mod.DownloaderService, "resolve_message_from_link", AsyncMock(return_value=(1, SimpleNamespace(media=object())))
    )
    monkeypatch.setattr(mod.DownloaderService, "get_file_name_and_size", lambda _: ("media", 3))

    async def fake_download(*, benchmark_dir, **kwargs):
        output = Path(benchmark_dir) / "media"
        assert output.parent.parent == tmp_path
        if outcome == "cancelled":
            output.with_suffix(".part").write_bytes(b"a")
            raise asyncio.CancelledError
        output.write_bytes(b"abc" if outcome == "success" else b"a")
        return str(output)

    transfer = AsyncMock(side_effect=fake_download)
    monkeypatch.setattr(mod.DownloaderService, "download_single_message", transfer)
    run_benchmark = getattr(mod, entry_point)
    if outcome == "success":
        await run_benchmark()
    elif outcome == "short":
        with pytest.raises(SystemExit, match="下载未完整完成"):
            await run_benchmark()
    elif outcome == "cancelled":
        with pytest.raises(asyncio.CancelledError):
            await run_benchmark()
    else:
        manager.initialize.side_effect = RuntimeError("partial startup")
        with pytest.raises(RuntimeError, match="partial startup"):
            await run_benchmark()
        transfer.assert_not_awaited()
    manager.disconnect.assert_awaited_once()
    assert not list(tmp_path.iterdir())
