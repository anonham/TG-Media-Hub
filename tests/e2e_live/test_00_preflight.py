"""E2E-LIVE-01 harness preflight 。

验证: 新建 scratch可用 / 服务器在 scratch 上启动就绪 / 版本两腿一致 / 低阈值
注入契约 / 非法 SPLIT_STRATEGY 启动期 fail-fast (承 E2E-CFG-09)。
preflight 不发送任何 Telegram 消息 (零真账号发送副作用)。
"""

import subprocess
import sys
import time
from pathlib import Path

import pytest

from e2e_live.harness import env_gate, server_proc

pytestmark = [pytest.mark.e2e_live]


def test_scratch_is_clean(scratch_data_dir: Path) -> None:
    from e2e_live.harness.scratch_env import check_empty

    check_empty(scratch_data_dir)
    for name in ("userbot_session.session", "reader.session"):
        assert (scratch_data_dir / name).is_file()


def test_server_boots_on_scratch_and_settings_ready(live_api, live_server, scratch_data_dir: Path) -> None:
    resp = live_api.get("/api/settings")
    assert resp.status_code == 200
    payload = resp.json()
    assert isinstance(payload.get("app_version"), str) and payload["app_version"]
    if live_server.child_env_snapshot is None:
        pytest.skip("attach 模式无路径重定向可断言")
    assert (scratch_data_dir / "tg_service.lock").is_file()
    assert live_server.child_env_snapshot["DATA_DIR"] == str(scratch_data_dir)


def test_app_version_consistent_with_backend_constant(live_api) -> None:
    """版本两腿一致: API 响应 app_version == 代码常量 (前端腿归 E2E-UI-01)。"""
    from app import APP_VERSION

    assert live_api.get("/api/settings").json()["app_version"] == APP_VERSION


def test_threshold_injection_contract(live_server) -> None:
    """§9.0 低阈值注入契约: 子进程 env 必须携带与 env_gate 一致的低门限与 scratch DATA_DIR。

    行为级验证 (小样本实际切出 2 分卷) 由 E2E-LIVE-07 承担。
    """
    snapshot = live_server.child_env_snapshot
    if snapshot is None:
        pytest.skip("attach 模式 (E2E_LIVE_BASE_URL) 无子进程 env 可断言")
    expected = {
        "MAX_FILE_SIZE_MB": str(env_gate.max_file_size_mb()),
        "PREMIUM_MAX_FILE_SIZE_MB": str(env_gate.premium_max_file_size_mb()),
        "DATA_DIR": str(live_server.data_dir),
    }
    for key, value in expected.items():
        assert snapshot.get(key) == value, f"子进程 {key} 注入不符: {snapshot.get(key)!r} != {value!r}"


def test_invalid_split_strategy_fails_fast(tmp_path: Path) -> None:
    """承 E2E-CFG-09: 非法 SPLIT_STRATEGY 启动期中止并列出允许选项 (本地-dummy)。

    经 scratch 引导器启动 (与主服务器同机制, 零真实数据接触): 锁落在 tmp_path,
    validate_required 在锁之后执行并以非零码退出 (run.py __main__ 次序: 锁 → 校验)。
    """
    from e2e_live.harness.scratch_env import new_database

    tmp_path = tmp_path / "scratch"
    new_database(tmp_path)
    host = "127.0.0.1"
    port = server_proc.find_free_port(host)
    log_path = tmp_path / "failfast_stdout.log"
    env = server_proc.child_env(tmp_path, port, host)
    env["SPLIT_STRATEGY"] = "invalid_strategy"
    with open(log_path, "wb") as log:
        proc = subprocess.Popen(
            [sys.executable, str(server_proc.BOOTSTRAP_PATH), str(tmp_path)],
            cwd=str(env_gate.REPO_ROOT),
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline and proc.poll() is None:
            time.sleep(0.5)
        if proc.poll() is None:
            proc.kill()
            pytest.fail("非法 SPLIT_STRATEGY 未在 60s 内中止启动 (fail-fast 失效)")
    text = log_path.read_text(encoding="utf-8", errors="ignore")
    assert proc.returncode != 0, "fail-fast 应以非零码退出"
    assert "非法切片策略" in text, f"错误信息未指明非法策略:\n{text[-2000:]}"
    assert "vsse_with_fallback" in text, "错误信息未列出允许选项"
