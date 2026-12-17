"""Explicit test-only configuration. No checkout dotenv or credential fallback."""

import ipaddress
import os
import uuid
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]

_TRUTHY = ("1", "true", "yes")


def is_enabled() -> bool:
    """E2E_LIVE 总开关 (默认 skip; D7: 不进 CI)。"""
    return enabled("E2E_LIVE")


def keep_scratch() -> bool:
    return os.environ.get("E2E_LIVE_KEEP_SCRATCH", "").strip().lower() in _TRUTHY


def keep_messages() -> bool:
    return os.environ.get("E2E_LIVE_KEEP_MSGS", "").strip().lower() in _TRUTHY


def max_file_size_mb() -> int:
    """切片族低阈值注入·标准门限 (§9.0 裁决, 默认 64)。"""
    return int(os.environ.get("E2E_LIVE_MAX_FILE_SIZE_MB", DEFAULTS["E2E_LIVE_MAX_FILE_SIZE_MB"]))


def premium_max_file_size_mb() -> int:
    """切片族低阈值注入·Premium 门限 (§9.0 裁决, 默认 128)。"""
    return int(os.environ.get("E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB", DEFAULTS["E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB"]))


def pikpak_remote_dir() -> str:
    """PikPak 远端测试目录 (E2E-LIVE-06 ~ 17 切片族前置); 未设则逐项 skip。"""
    return os.environ.get("E2E_LIVE_PIKPAK_REMOTE_DIR", "").strip()


def capture_mode() -> bool:
    """E2E_LIVE_CAPTURE: 启动套件时向服务器子进程注入 E2E_CAPTURE_MODE=true
    (E2E-LIVE-17 前置; capture 磁盘成本 ≈3× 源体积/item)。"""
    return any(os.environ.get(key, "").strip().lower() in _TRUTHY for key in ("E2E_LIVE_CAPTURE", "E2E_CAPTURE_MODE"))


def resolve_scratch_dir() -> Path:
    """为每次运行分配独立的 scratch 目录。"""
    override = os.environ.get("E2E_LIVE_DATA_DIR", "").strip()
    if override:
        return Path(override).resolve()
    stamp = uuid.uuid4().hex
    if keep_scratch():
        return REPO_ROOT / "tests" / "tmp" / f"e2e_live_{stamp}"
    return REPO_ROOT / "tests" / ".tmp" / f"e2e_live_{stamp}"


def server_host() -> str:
    """harness 的回环监听及客户端连接地址，默认 127.0.0.1。

    与项目实例的 HOST 配置独立。
    """
    return os.environ.get("E2E_LIVE_HOST", "").strip() or DEFAULTS["E2E_LIVE_HOST"]


def loopback_address(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    try:
        address = ipaddress.ip_address("127.0.0.1" if host.lower() == "localhost" else host)
    except ValueError as exc:
        raise ValueError("E2E_LIVE_HOST 必须是回环地址") from exc
    if not address.is_loopback:
        raise ValueError("E2E_LIVE_HOST 必须是回环地址")
    return address


def base_url() -> str | None:
    """外部已起服务器地址 (attach 形态); 未设置时 harness 自起服务器 (默认形态, D2)。"""
    return os.environ.get("E2E_LIVE_BASE_URL", "").strip() or None


def target_chat() -> str | None:
    """测试频道: 仅从显式测试配置读取 (不新造键)。"""
    return os.environ.get("E2E_LIVE_TARGET_CHAT", "").strip() or os.environ.get("TEST_CHANNEL_LINK") or None


def sample_dir() -> Path | None:
    raw = os.environ.get("E2E_LIVE_SAMPLE_DIR", "").strip()
    raw = raw or os.environ.get("TEST_SAMPLE_FOLDER") or ""
    return Path(raw) if raw else None


def chat_ref_from_link(link: str) -> str:
    """把 TEST_CHANNEL_LINK 形态的值归一为 API/Telethon 通用的 chat 引用。

    - https://t.me/c/<internal>/... → -100<internal> (私密频道数字 ID)
    - https://t.me/<username>       → <username>
    - 已是 -100... / @username / 其他形态 → 原样返回
    """
    text = (link or "").strip()
    if text.startswith(("-", "@")):
        return text
    marker = "t.me/"
    idx = text.find(marker)
    if idx == -1:
        return text
    tail = text[idx + len(marker) :].strip("/")
    if tail.startswith("c/"):
        internal = tail[2:].split("/")[0]
        return f"-100{internal}"
    return tail.split("/")[0]


# Switches enabling real clients must come from the invoking process, never a file.
DEFAULTS = {
    "TEST_CHANNEL_LINK": "",
    "TEST_SAMPLE_FOLDER": "",
    "E2E_CAPTURE_MODE": False,
    "E2E_CAPTURE_DIR": "data/e2e_capture",
    "E2E_TG_API_ID": "",
    "E2E_TG_API_HASH": "",
    "E2E_TG_BOT_TOKENS": "",
    "E2E_TG_DEFAULT_PHONE": "",
    "E2E_PIKPAK_TOKEN": "",
    "E2E_SENDER": "",
    "E2E_STAGE_CHANNEL": "",
    "E2E_SCENARIO": "",
    "E2E_MAX_BYTES": 0,
    "E2E_MAX_SECONDS": 0,
    "E2E_MAX_MESSAGES": 0,
    "E2E_EVIDENCE_DIR": "",
    "E2E_INJECTION": "none",
    "E2E_LIVE_TARGET_CHAT": "",
    "E2E_LIVE_SAMPLE_DIR": "",
    "E2E_LIVE_PIKPAK_REMOTE_DIR": "",
    "E2E_LIVE_FORWARD_TARGET": "",
    "E2E_LIVE_LOCAL_SAMPLES": "",
    "E2E_LIVE_DATA_DIR": "",
    "E2E_LIVE_KEEP_SCRATCH": False,
    "E2E_LIVE_KEEP_MSGS": False,
    "E2E_LIVE_CAPTURE": False,
    "E2E_LIVE_MAX_FILE_SIZE_MB": 64,
    "E2E_LIVE_PREMIUM_MAX_FILE_SIZE_MB": 128,
    "E2E_LIVE_HOST": "127.0.0.1",
    "E2E_LIVE_BASE_URL": "",
    "E2E_UI_TARGET_CHAT": "",
    "E2E_UI_BACKEND_URL": "",
    "E2E_UI_BASE_URL": "",
    "E2E_UI_HEADLESS": True,
}


def enabled(switch: str) -> bool:
    return (
        os.environ.get(switch, "").lower() in _TRUTHY
        and os.environ.get("E2E_CONFIG_LOADED") == "1"
        and not os.environ.get("CI")
        and not os.environ.get("PYTEST_XDIST_WORKER")
    )


def load_config(path: Path) -> dict[str, str]:
    values = {}
    seen = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or key not in DEFAULTS or key in seen:
            raise ValueError("Unknown or duplicate test setting")
        seen.add(key)
        value = value.strip().strip('"').strip("'")
        default = DEFAULTS[key]
        if isinstance(default, bool) and value.lower() not in (*_TRUTHY, "0", "false", "no"):
            raise ValueError(key)
        if type(default) is int and not value.isdecimal():
            raise ValueError(key)
        if value:
            values[key] = value
    return values


def isolated_env() -> dict[str, str]:
    allowed = {"PATH", "SYSTEMROOT", "TEMP", "TMP", "TMPDIR", "WINDIR", "COMSPEC", "PATHEXT", "LANG", "SYSTEMDRIVE"}
    return {k: v for k, v in os.environ.items() if k.upper() in allowed}
