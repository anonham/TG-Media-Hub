"""Start only a fresh loopback instance with an explicit environment allowlist."""

import os
import secrets
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from pathlib import Path

from . import env_gate, scratch_env

_BOOL = {"true", "false"}
_MODES = {"off", "observe", "apply"}
_RECOVERY = {"PIKPAK_FMP4_PREFIX_REPAIR": _BOOL, "PIKPAK_FMP4_REUSE_INPUT": _BOOL}
_VOLUMES = {
    "PIKPAK_FMP4_SPLIT_FANOUT": {"0", "2", "3", "4"},
    "PIKPAK_FMP4_SIZING": _MODES,
    "PIKPAK_FMP4_EARLY_CLOSE": _MODES,
    "PIKPAK_FMP4_CONTINUOUS": _BOOL,
}
_STAGING = {"PIKPAK_FMP4_STAGING": _BOOL}
_FEATURES = {
    "recovery": _RECOVERY | {"PIKPAK_FMP4_STAGING": {"false"}},
    "volumes": _VOLUMES,
    "staging": _STAGING | {"PIKPAK_FMP4_SPLIT_FANOUT": _VOLUMES["PIKPAK_FMP4_SPLIT_FANOUT"]},
    "batch": _RECOVERY | _VOLUMES | _STAGING,
}


def feature_env(domain, flags):
    allowed = _FEATURES[domain]
    if any(key not in allowed or value not in allowed[key] for key, value in flags.items()):
        raise ValueError("Disallowed experiment switch or value")
    result = dict(flags)
    if domain in {"recovery", "staging"}:
        # Keep B/C independent of later rollout defaults, including the layout being budgeted.
        result.setdefault("PIKPAK_FMP4_SPLIT_FANOUT", "0")
        result["PIKPAK_FMP4_CONTINUOUS"] = "false"
    if flags.get("PIKPAK_FMP4_STAGING") == "true":
        sender = os.environ.get("E2E_SENDER", "")
        target = env_gate.require_channel(env_gate.target_chat() or "")
        stage = env_gate.require_channel(os.environ.get("E2E_STAGE_CHANNEL", ""))
        forward = env_gate.chat_ref_from_link(os.environ.get("E2E_LIVE_FORWARD_TARGET", ""))
        if (
            not sender.isascii()
            or not sender.isdecimal()
            or sender.startswith("0")
            or len(sender) > 18
            or len({target, stage, forward}) != 3
        ):
            raise ValueError("Require explicit sender and distinct channels")
        result.update(PIKPAK_FMP4_STAGE_SENDER=sender, PIKPAK_FMP4_STAGE_CHANNEL=stage)
    return result


_READY_ENDPOINT = "/api/settings"
_STDOUT_CAPTURE = "server_stdout.log"
# 服务器经 scratch 引导器启动 (路径族重定向), 而非直接执行 run.py——
# config 路径族不读 DATA_DIR env, 详见 server_bootstrap.py 模块文档
BOOTSTRAP_PATH = Path(__file__).resolve().parent / "server_bootstrap.py"


def find_free_port(host: str) -> int:
    address = env_gate.loopback_address(host)
    family = socket.AF_INET6 if address.version == 6 else socket.AF_INET
    with socket.socket(family, socket.SOCK_STREAM) as sock:
        sock.bind((str(address), 0))
        return int(sock.getsockname()[1])


def child_env(
    data_dir: Path,
    port: int,
    host: str,
    *,
    feature_flags: Mapping[str, str] | None = None,
    domain: str = "recovery",
) -> dict[str, str]:
    """Only explicit test credentials and scratch-local paths reach the server."""
    env = env_gate.isolated_env()
    for key in ("TG_API_ID", "TG_API_HASH", "TG_BOT_TOKENS", "TG_DEFAULT_PHONE", "PIKPAK_TOKEN"):
        env[key] = os.environ.get("E2E_" + key, "")
    pikpak_dir = str(data_dir.resolve() / ".pikpak")
    env.update(
        {
            "DATA_DIR": str(data_dir),
            "TG_RUNTIME_DIR": str(data_dir.resolve()),
            "PIKPAK_DIR": pikpak_dir,
            "PIKPAK_NO_SKILL_SYNC": "1",
            "HOME": pikpak_dir,
            "USERPROFILE": pikpak_dir,
            "AUTO_RESUME_TASKS_ON_STARTUP": "false",
            "DEFAULT_TARGET_CHANNEL": env_gate.chat_ref_from_link(
                os.environ.get("E2E_UI_TARGET_CHAT")
                if env_gate.enabled("E2E_UI") and os.environ.get("E2E_UI_TARGET_CHAT")
                else env_gate.target_chat() or ""
            ),
            "PYTHONUTF8": "1",
            "PORT": str(port),
            "MAX_FILE_SIZE_MB": str(env_gate.max_file_size_mb()),
            "PREMIUM_MAX_FILE_SIZE_MB": str(env_gate.premium_max_file_size_mb()),
            # open-mode: harness 本地实例不做鉴权, 鉴权矩阵由 tests/api/test_auth_api.py 锁定
            "API_KEY": "",
            "TG_API_KEY": "",
            "CONSOLE_REQUIRE_API_KEY": "false",
            "HOST": str(env_gate.loopback_address(host)),
            # harness 自起实例关闭 API 限流 (对齐 open-mode 精神): 终态轮询/注入时序探测
            # 属秒级高频 GET, 120 次/分钟默认档必然误触 429 (包 5 实跑实证); 限流矩阵
            # 本身由 tests/api/test_auth_api.py 429 族锁定, attach 形态不受控 → 测试侧另有退避
            "RATE_LIMIT_PER_MINUTE": "0",
        }
    )
    if feature_flags:
        env.update(feature_env(domain, feature_flags))
    if env_gate.capture_mode():
        # E2E-LIVE-17 前置: capture 取证三件套的服务器侧开关 (getenv 类配置, env 注入有效)
        env["E2E_CAPTURE_MODE"] = "true"
    return env


def _probe_ready(base_url: str, timeout: float = 5.0, *, headers=None) -> bool:
    """就绪探测: 空代理 handler 显式绕过环境代理 (对齐仓库 trust_env=False 传输规约)。"""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(
            urllib.request.Request(f"{base_url}{_READY_ENDPOINT}", headers=headers or {}), timeout=timeout
        ) as resp:
            return resp.status == 200
    except (urllib.error.URLError, ConnectionError, OSError):
        return False


class LiveServer:
    """live harness 自起的真实服务器进程。"""

    def __init__(
        self,
        data_dir: Path,
        port: int,
        host: str,
        *,
        feature_flags: Mapping[str, str] | None = None,
        domain: str = "recovery",
        python_exe: str | Path | None = None,
        direct_run_py: bool = False,
    ) -> None:
        address = env_gate.loopback_address(host)
        self.data_dir = data_dir
        self.port = port
        self.host = str(address)
        self.headers: dict[str, str] = {}
        self.domain = domain
        self.feature_flags = dict(feature_flags) if feature_flags else None
        self.python_exe = str(python_exe) if python_exe else sys.executable
        self.direct_run_py = direct_run_py
        url_host = f"[{self.host}]" if address.version == 6 else self.host
        self.base_url = f"http://{url_host}:{port}"
        self.proc: subprocess.Popen[bytes] | None = None
        self.child_env_snapshot: dict[str, str] | None = None
        self.log_path = data_dir / _STDOUT_CAPTURE
        self.peak_rss_bytes: int = 0

    def sample_rss(self) -> int | None:
        if self.proc is None or self.proc.poll() is not None:
            return None
        try:
            import psutil

            parent = psutil.Process(self.proc.pid)
            total = int(parent.memory_info().rss)
            for child in parent.children(recursive=True):
                try:
                    total += int(child.memory_info().rss)
                except psutil.Error:
                    continue
            self.peak_rss_bytes = max(self.peak_rss_bytes, total)
            return total
        except Exception:
            return None

    def start(self) -> None:
        scratch_env.check_empty(self.data_dir)
        if self.feature_flags and not (
            env_gate.is_enabled() and os.environ.get(f"E2E_{self.domain.upper()}_APPROVED") == "1"
        ):
            raise RuntimeError("Missing domain-specific approval")
        env = child_env(self.data_dir, self.port, self.host, feature_flags=self.feature_flags, domain=self.domain)
        if self.feature_flags:
            self.headers = _secure_arm(env)
        self.child_env_snapshot = {k: env[k] for k in ("DATA_DIR", "MAX_FILE_SIZE_MB", "PREMIUM_MAX_FILE_SIZE_MB")}
        if self.direct_run_py:
            import sqlite3
            from contextlib import closing

            with closing(sqlite3.connect(self.data_dir / "tg_service.db")) as db, db:
                db.execute(
                    "UPDATE system_settings SET value=?,updated_at=? WHERE key='default_target_channel'",
                    (env["DEFAULT_TARGET_CHANNEL"], int(time.time())),
                )
            cmd = [self.python_exe, str(env_gate.REPO_ROOT / "run.py")]
        else:
            cmd = [self.python_exe, str(BOOTSTRAP_PATH), str(self.data_dir)]
        with self.log_path.open("wb") as log:
            self.proc = subprocess.Popen(
                cmd,
                cwd=str(env_gate.REPO_ROOT),
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def wait_ready(self, timeout: float = 300.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(f"服务器进程提前退出 (code={self.proc.returncode})\n{self.log_tail()}")
            if _probe_ready(
                self.base_url, headers=self.headers, timeout=min(5, max(0.001, deadline - time.monotonic()))
            ):
                scratch_env.verified_account(self.data_dir / "tg_service.db")
                return
            time.sleep(min(1.0, max(0, deadline - time.monotonic())))
        raise RuntimeError(f"服务器 {timeout}s 内未就绪\n{self.log_tail()}")

    def log_tail(self, limit: int = 4000) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="ignore")[-limit:]
        except OSError:
            return "<无日志>"

    def stop(self) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            if sys.platform == "win32":
                # uv venv 的 python.exe 是 trampoline 启动器 (真实解释器为其子进程):
                # 必须整树击杀, 单纯 terminate 可能只杀启动器而遗留孤儿服务器 (R-1 风险面)
                subprocess.run(
                    ["taskkill", "/PID", str(self.proc.pid), "/T", "/F"],
                    timeout=10,
                    capture_output=True,
                    check=False,
                )
            else:
                self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        self.proc = None


class ExternalServer:
    """attach 形态 (E2E_LIVE_BASE_URL 指向已起服务器): harness 不管理其生命周期。"""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.data_dir: Path | None = None
        self.proc = None
        self.child_env_snapshot: dict[str, str] | None = None

    def wait_ready(self, timeout: float = 60.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if _probe_ready(self.base_url):
                return
            time.sleep(1.0)
        raise RuntimeError(f"外部服务器 {self.base_url} {timeout}s 内未就绪")

    def stop(self) -> None:
        return


def _secure_arm(env):
    from unittest.mock import patch

    from app.api.auth import issue_2fa_token
    from app.config import settings

    key, secret = secrets.token_urlsafe(48), secrets.token_urlsafe(48)
    with patch.multiple(settings, API_KEY=key, SECRET_KEY=secret):
        token = issue_2fa_token()
    if not token:
        raise RuntimeError("Missing private arm authentication")
    env.update(API_KEY=key, SECRET_KEY=secret, CONSOLE_REQUIRE_API_KEY="true")
    return {"X-API-Key": key, "X-2FA-Token": token}
