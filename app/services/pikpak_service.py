"""PikPak CLI 服务包装。

设计要点 (docs/architecture/STREAMING_AND_SPLITTING.md §1):
- 子进程: asyncio.create_subprocess_exec(settings.PIKPAK_CLI_BIN, *args[, -F json]);
  全局 spawn 信号量限流 (2C2G 防树浏览器高频 ls 打爆); 单调用超时 + kill 兜底。
- 子进程 env: os.environ 复制 + PIKPAK_TOKEN (settings 有值才注入, 保证 token_source
  探测与 CLI 实际行为一致——CLI 凭据优先级 env > PAT > OAuth) + PIKPAK_NO_UPDATE_NOTIFIER
  + PIKPAK_NO_LOG; PIKPAK_DIR 不新增 config 字段, 由容器 ENV/用户环境透传。
- 错误映射: CLI 统一 stderr schema (-F json 时 {"error":{code,...}}, 退出码 1/2, 错误码
  大写归一) → PikPakError 体系; message 全部经 redact_text, 不含凭据/直链。
- 凭据恢复单飞: 并发 PikPakAuthError 经 asyncio.Lock 只触发一次恢复探针; 探针结局
  分类 (ok/auth/transient/cli) 供 auth/status 三态交叉归因, 仅探针成功置恢复窗。
- 日志红线: 直链/Token 永不落日志 (公共脱敏器 redact_text 全量兜底)。

命名冲突注记: 本模块 PikPakRiskControlError (CLI 控制面) 与
app/core/stream_chunk_provider.py 的同名类 (CDN Content-Type 数据面) 不同层,
import 时不得混用。
"""

import asyncio
import collections
import errno
import json
import logging
import os
import re
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from app.config import settings
from app.core.pikpak.expander import ParsedFileItem
from app.core.pikpak.taxonomy import (
    PikPakArchiveMoveError,
    PikPakArchiveMoveNotSubmittedError,
    PikPakArchiveMoveStartCancelled,
    PikPakArchiveTargetNotFoundError,
    PikPakAuthError,
    PikPakCliError,
    PikPakCliStartCancelled,
    PikPakCliStartError,
    PikPakCliStartTimeoutError,
    PikPakCliTimeoutError,
    PikPakError,
    PikPakNotFoundError,
    PikPakQuotaError,
    PikPakRiskControlError,
    PikPakTransientError,
)
from app.core.redact import redact_text

logger = logging.getLogger(__name__)

DEFAULT_CLI_TIMEOUT_S = 60.0
_RecordArchiveMove = Callable[[str, str | None], Awaitable[None]]
THUMBNAIL_LOOKUP_TIMEOUT_S = 2.5
# spawn 限流上限
_CLI_SPAWN_LIMIT = 3
# 强杀后的管道排水超时 (秒): taskkill 失败/超时 (suppress 吞掉) 时孙进程会孤儿化并继续
# 持有 stdout/stderr 管道 —— 无界 communicate 将永不返回并占死 spawn 信号量槽, 3 次即
# 堵死全部 CLI 操作; 超时即放弃排水并留日志
_CLI_DRAIN_TIMEOUT_S = 10.0
# 恢复探针成功后的时间窗: 窗口内的并发恢复请求直接复用 (不重复探针)
_RECOVERY_GUARD_S = 30.0
# 探针失败结局 memo 复用窗: 持续断网下并发/高频请求复用失败结局, 防探针风暴
# (成功窗只挡成功复用 —— 失败路径原实现无任何复用, N 并发会产生 N 次探针)
_PROBE_REUSE_S = 15.0


@dataclass
class PikPakServiceState:
    """PikPak CLI 服务运行态容器 (替代裸 global 变量修改)"""

    spawn_semaphore: asyncio.Semaphore | None = None
    refresh_lock: asyncio.Lock | None = None
    refresh_success_at: float = 0.0
    last_probe: tuple = (0.0, "")


pikpak_service_state = PikPakServiceState()
_spawn_semaphore: asyncio.Semaphore | None = None
_refresh_lock: asyncio.Lock | None = None
_refresh_success_at: float = 0.0
# 最近一次恢复探针结局 (monotonic, ok|auth|transient|cli): 供 classify_auth_failure 交叉归因复用
_last_probe: tuple = (0.0, "")


def _set_pikpak_attr(name: str, val: Any) -> None:
    setattr(sys.modules[__name__], name, val)


# ---------------------------------------------------------------------------
# 错误体系 (唯一实现在 core/pikpak/taxonomy.py, 本模块仅内部消费;
# _map_cli_error 映射表不变; isinstance 语义不变 —— 同一类对象)
# ---------------------------------------------------------------------------


def _get_spawn_semaphore() -> asyncio.Semaphore:
    sem = _spawn_semaphore
    if sem is None:
        sem = asyncio.Semaphore(_CLI_SPAWN_LIMIT)
        pikpak_service_state.spawn_semaphore = sem
        _set_pikpak_attr("_spawn_semaphore", sem)
    return sem


def _get_refresh_lock() -> asyncio.Lock:
    lock = _refresh_lock
    if lock is None:
        lock = asyncio.Lock()
        pikpak_service_state.refresh_lock = lock
        _set_pikpak_attr("_refresh_lock", lock)
    return lock


def reset_runtime_state_for_tests() -> None:
    """测试辅助: 重置事件循环绑定的模块级原语 (pytest-asyncio 每用例新 loop, 复用会跨 loop 报错)"""
    pikpak_service_state.spawn_semaphore = None
    pikpak_service_state.refresh_lock = None
    pikpak_service_state.refresh_success_at = 0.0
    pikpak_service_state.last_probe = (0.0, "")
    _set_pikpak_attr("_spawn_semaphore", None)
    _set_pikpak_attr("_refresh_lock", None)
    _set_pikpak_attr("_refresh_success_at", 0.0)
    _set_pikpak_attr("_last_probe", (0.0, ""))
    _auth_status_cache.clear()


# ---------------------------------------------------------------------------
# CLI 进程包装与错误映射
# ---------------------------------------------------------------------------

_ERROR_CODE_RE = re.compile(r"Code:\s*([A-Za-z0-9_]+)")

_AUTH_CODES = {
    "UNAUTHENTICATED",
    "UNAUTHORIZED",
    "TOKEN_EXPIRED",
    "TOKEN_REFRESH_FAILED",
    "CREDENTIALS_ERROR",
    "ACCESS_DENIED",
}
_QUOTA_CODES = {"CONNECTED_APPS_QUOTA_EXCEEDED", "FILE_SPACE_NOT_ENOUGH", "TRANSFER_QUOTA_EXCEEDED"}
_NOT_FOUND_CODES = {"FILE_NOT_FOUND", "INVALID_FILE_ID", "INVALID_PARENT_ID"}
_TRANSIENT_CODES = {"NETWORK_ERROR", "TIMEOUT", "REQUEST_FAILED"}
_RISK_HINTS = ("risk", "verify", "captcha")


def _extract_error_code(stderr_text: str) -> str | None:
    """优先 stderr JSON 的 error.code, 回退文本行 `Code: XXX`; 错误码大写归一"""
    text = stderr_text.strip()
    if text:
        with suppress(json.JSONDecodeError):
            data = json.loads(text)
            code = (data.get("error") or {}).get("code") if isinstance(data, dict) else None
            if code:
                return str(code).upper()
    match = _ERROR_CODE_RE.search(stderr_text)
    if match:
        return match.group(1).upper()
    return None


def _map_cli_error(stderr_text: str, returncode: int) -> PikPakError:
    """CLI 失败 → PikPakError 子类; message 只含 code/摘要, 全文经 redact_text (安全红线)"""
    code = _extract_error_code(stderr_text)
    lowered = stderr_text.lower()
    if code in _AUTH_CODES:
        return PikPakAuthError(f"PikPak 认证/授权失败 ({code})")
    if code in _QUOTA_CODES:
        return PikPakQuotaError(f"PikPak 配额受限 ({code})")
    if code in _NOT_FOUND_CODES:
        return PikPakNotFoundError(f"PikPak 资源不存在 ({code})")
    if code in _TRANSIENT_CODES:
        return PikPakTransientError(f"PikPak 网络瞬断 ({code})")
    if any(h in lowered for h in _RISK_HINTS):
        return PikPakRiskControlError(f"PikPak 风控拦截 (rc={returncode})")
    return PikPakCliError(redact_text(f"PikPak CLI 调用失败 (rc={returncode}, code={code or 'UNKNOWN'})"))


async def _kill_process_tree(proc: asyncio.subprocess.Process) -> None:
    """超时兜底: 强杀进程树。Windows 下 launcher (.cmd) 会派生 cmd.exe→CLI 孙进程,
    TerminateProcess 只杀直接子进程, 孙进程会被孤儿化并继续持有 stdout/stderr 管道
    (communicate 永不返回) —— 用 taskkill /T 连树杀; POSIX kill 直杀单进程即可。"""
    with suppress(Exception):
        if sys.platform == "win32" and proc.returncode is None:
            killer = await asyncio.create_subprocess_exec(
                "taskkill",
                "/T",
                "/F",
                "/PID",
                str(proc.pid),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(killer.wait(), timeout=5.0)
    with suppress(Exception):
        proc.kill()
    with suppress(Exception):
        # 有界排水: 上方 taskkill 失败/超时被吞时, 孙进程仍持管道,
        # 无界 communicate 会占死 spawn 信号量槽 —— 超时即放弃并留日志
        await asyncio.wait_for(proc.communicate(), timeout=_CLI_DRAIN_TIMEOUT_S)
        return
    logger.warning("PikPak CLI 强杀后管道排水超时 (%.1fs), 放弃等待孤儿管道关闭", _CLI_DRAIN_TIMEOUT_S)


# Windows 批处理启动器场景下参数中的 shell 元字符 (CWE-78): cmd.exe 解释 .bat/.cmd 命令行时,
# 未加引号的 & | < > ^ 是命令/重定向分隔符, % ! 触发变量/延迟展开, 引号破坏 list2cmdline 配对
_BATCH_LAUNCHER_SUFFIXES = (".cmd", ".bat")
_BATCH_METACHAR_RE = re.compile(r'[&|<>^%!"\r\n]')


def _reject_batch_launcher_metachars(argv: list[str]) -> None:
    """PIKPAK_CLI_BIN 指向 Windows .cmd/.bat 时, 子进程经 shell 解释执行, Python 对批处理
    参数不做任何转义防护 (list2cmdline 仅按空格/引号决定是否加引号) —— 远端目录/文件名可携带
    shell 元字符注入命令。批处理启动器场景下含元字符的参数一律拒绝, 引导改用直连可执行文件;
    非 batch 启动器 (.exe/无后缀) 无 shell 介入, 参数按字面传递, 不受影响。"""
    launcher = str(settings.PIKPAK_CLI_BIN or "")
    if not launcher.lower().endswith(_BATCH_LAUNCHER_SUFFIXES):
        return
    for a in argv:
        if _BATCH_METACHAR_RE.search(a):
            raise PikPakCliStartError(
                f"PIKPAK_CLI_BIN 为 Windows 批处理启动器, 参数含 shell 元字符已拒绝执行 "
                f"(请改用直接可执行文件): {redact_text(a)}"
            )


async def _communicate_with_deadline(
    proc: asyncio.subprocess.Process,
    cmd_name: str,
    deadline: float,
    timeout_s: float,
) -> tuple[bytes, bytes]:
    """按剩余总体截止预算等待子进程退出，超时或取消时强杀整棵进程树。"""
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            await _kill_process_tree(proc)
            logger.warning("PikPak CLI 调用超时已强杀: %s", cmd_name)
            raise PikPakCliTimeoutError(f"PikPak CLI 调用超时 ({timeout_s}s), 进程已终止")
        return await asyncio.wait_for(proc.communicate(), timeout=remaining)
    except TimeoutError:
        await _kill_process_tree(proc)
        logger.warning("PikPak CLI 调用超时已强杀: %s", cmd_name)
        raise PikPakCliTimeoutError(f"PikPak CLI 调用超时 ({timeout_s}s), 进程已终止") from None
    except asyncio.CancelledError:
        # 调用方取消: communicate 被取消不会终止进程 —— 先杀树再放行
        # 信号量槽, 否则孤儿 CLI 继续存活且 spawn 并发上限被绕过; 控制流异常原样上抛
        await _kill_process_tree(proc)
        raise


async def _spawn_cli(argv: Sequence[str], env: dict[str, str]) -> asyncio.subprocess.Process:
    try:
        return await asyncio.create_subprocess_exec(
            settings.PIKPAK_CLI_BIN,
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
        )
    except OSError as exc:
        if not isinstance(exc, (FileNotFoundError, NotADirectoryError, PermissionError)) and exc.errno != errno.ENOEXEC:
            raise
        raise PikPakCliStartError("无法启动 PikPak CLI，请检查可执行文件和权限") from exc


async def _acquire_cli_slot(cmd_name: str, deadline: float, timeout_s: float) -> asyncio.Semaphore:
    sem = _get_spawn_semaphore()
    try:
        await asyncio.wait_for(sem.acquire(), timeout=max(0.01, deadline - time.monotonic()))
    except TimeoutError:
        logger.warning("PikPak CLI 等待并发槽超时: %s", cmd_name)
        raise PikPakCliStartTimeoutError(f"PikPak CLI 调用超时 ({timeout_s}s)") from None
    except asyncio.CancelledError as exc:
        raise PikPakCliStartCancelled(*exc.args) from exc
    return sem


async def _run_cli(args: Sequence[str], *, timeout_s: float = DEFAULT_CLI_TIMEOUT_S, json_mode: bool = True) -> Any:
    """执行 `PIKPAK_CLI_BIN <args...> [-F json]`, 返回解析后的 JSON (json_mode) 或 stdout 文本。

    spawn 信号量内执行; 超时 kill 兜底; 非零退出 → _map_cli_error; JSON 解析失败 → PikPakCliError。
    Windows 注记: PIKPAK_CLI_BIN 可指向 .cmd launcher (CreateProcess 空应用名语义支持批处理);
    Python 对 .bat/.cmd 参数不做 shell 转义防护, 批处理启动器场景下含 shell 元字符的参数
    在 spawn 前被 _reject_batch_launcher_metachars 拒绝。"""
    argv = list(args)
    if json_mode and "-F" not in argv:
        argv += ["-F", "json"]
    _reject_batch_launcher_metachars(argv)
    env = dict(os.environ)
    env.pop("TG_BOOTSTRAP_TOKEN", None)
    if settings.PIKPAK_TOKEN:
        env["PIKPAK_TOKEN"] = settings.PIKPAK_TOKEN
    env["PIKPAK_NO_UPDATE_NOTIFIER"] = "1"
    env["PIKPAK_NO_LOG"] = "1"

    # 控制面代理隔离: 仅在 CLI 子进程 env 副本显式注入代理, 主进程与 aiohttp 绝对不受污染
    proxy_url = None
    try:
        from app.db.account_repository import SystemSettingsRepository

        proxy_url = SystemSettingsRepository.get_str(
            "pikpak_proxy_url", getattr(settings, "PIKPAK_PROXY_URL", "") or ""
        )
    except Exception:
        proxy_url = getattr(settings, "PIKPAK_PROXY_URL", "") or ""

    if proxy_url and str(proxy_url).strip():
        clean_proxy = str(proxy_url).strip()
        env["HTTP_PROXY"] = clean_proxy
        env["HTTPS_PROXY"] = clean_proxy
        env["http_proxy"] = clean_proxy
        env["https_proxy"] = clean_proxy
        env["all_proxy"] = clean_proxy

    cmd_name = str(argv[0]) if argv else "<empty>"
    deadline = time.monotonic() + max(0.01, float(timeout_s))
    sem = await _acquire_cli_slot(cmd_name, deadline, timeout_s)

    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise PikPakCliStartTimeoutError(f"PikPak CLI 调用超时 ({timeout_s}s)")
        proc = await _spawn_cli(argv, env)
        stdout_b, stderr_b = await _communicate_with_deadline(proc, cmd_name, deadline, timeout_s)
    finally:
        sem.release()

    stderr_text = stderr_b.decode("utf-8", "replace")
    if proc.returncode is not None and proc.returncode != 0:
        raise _map_cli_error(stderr_text, proc.returncode)

    stdout_text = stdout_b.decode("utf-8", "replace")
    if not json_mode:
        return stdout_text
    return _parse_cli_json(stdout_text, cmd_name, auth_status=argv[:2] == ["auth", "status"])


def _parse_cli_json(stdout_text: str, cmd_name: str, *, auth_status: bool = False) -> Any:
    """Only auth status can prefix its JSON object with a non-fatal VIP diagnostic."""
    try:
        return json.loads(stdout_text)
    except json.JSONDecodeError:
        # Never resynchronize inside an incomplete response, even at a valid nested object.
        if auth_status:
            diagnostic, _, body = stdout_text.lstrip().partition("\n")
            if diagnostic.startswith("VIP Error: [REQUEST_FAILED] get VIP info failed") and body.lstrip().startswith(
                "{"
            ):
                with suppress(json.JSONDecodeError):
                    return json.loads(body)
    raise PikPakCliError(f"PikPak CLI 输出 JSON 解析失败 ({cmd_name})")


# ---------------------------------------------------------------------------
# 凭据刷新单飞
# ---------------------------------------------------------------------------


async def _credential_recovery_barrier() -> str:
    """恢复探针 (`auth status`, 让 CLI 内部自然刷新并保存凭据): asyncio.Lock 串行 +
    双重复用窗——30s 成功窗 (既有) 与 15s 失败结局 memo (防探针风暴)。

    返回探针结局: "ok"=探针成功 (唯一置 _refresh_success_at 的路径) | "ok_window"=成功窗
    内复用 | "auth"=探针报认证错误 (真未绑定/凭据失效) | "transient"=探针网络瞬断 |
    "cli"=探针 CLI 异常。缺陷③修复 (tristate plan §1.1): 仅探针成功才置成功时间戳——
    探针非认证失败 (网络瞬断/CLI 异常) 不再伪占 30s 恢复窗; 探针任何失败不再上抛,
    结局经返回值分类, 供 _with_auth_recovery 与 auth/status 交叉归因消费。"""
    async with _get_refresh_lock():
        now = time.monotonic()
        if now - _refresh_success_at < _RECOVERY_GUARD_S:
            return "ok_window"
        last_ts, last_outcome = _last_probe
        if last_outcome in ("auth", "transient", "cli") and now - last_ts < _PROBE_REUSE_S:
            return last_outcome
        try:
            await _run_cli(["auth", "status"])
        except PikPakAuthError:
            probe_val = (time.monotonic(), "auth")
            pikpak_service_state.last_probe = probe_val
            _set_pikpak_attr("_last_probe", probe_val)
            return "auth"
        except PikPakTransientError:
            probe_val = (time.monotonic(), "transient")
            pikpak_service_state.last_probe = probe_val
            _set_pikpak_attr("_last_probe", probe_val)
            return "transient"
        except PikPakError:
            probe_val = (time.monotonic(), "cli")
            pikpak_service_state.last_probe = probe_val
            _set_pikpak_attr("_last_probe", probe_val)
            return "cli"
        success_ts = time.monotonic()
        probe_ok = (success_ts, "ok")
        pikpak_service_state.refresh_success_at = success_ts
        pikpak_service_state.last_probe = probe_ok
        _set_pikpak_attr("_refresh_success_at", success_ts)
        _set_pikpak_attr("_last_probe", probe_ok)
        return "ok"


async def _with_auth_recovery[T](coro_factory: Callable[[], Awaitable[T]]) -> T:
    """执行 CLI 调用; PikPakAuthError → 经单飞恢复屏障分类: 探针结局 ok/ok_window
    (恢复有望) 重试一次; 探针证实仍失败 (auth/transient/cli) → 不做必然失败的无效
    重试, 直接上抛原认证错误。"""
    try:
        return await coro_factory()
    except PikPakAuthError:
        outcome = await _credential_recovery_barrier()
        if outcome in ("ok", "ok_window"):
            return await coro_factory()
        raise


# ---------------------------------------------------------------------------
# LRU 缓存原语
# ---------------------------------------------------------------------------


class _LruCache:
    """容量上限与可选 TTL LRU (OrderedDict; 存储 (expire_at, value); 命中移队尾, 超容或超时淘汰)"""

    def __init__(self, max_entries: int, default_ttl_s: float | None = None):
        self._max = max(1, int(max_entries))
        self._default_ttl_s = float(default_ttl_s) if default_ttl_s is not None else None
        self._store: collections.OrderedDict[tuple, tuple[float | None, Any]] = collections.OrderedDict()

    def get(self, key, now: float | None = None):
        if key not in self._store:
            return None
        expire_at, value = self._store[key]
        curr = time.monotonic() if now is None else now
        if expire_at is not None and curr >= expire_at:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return value

    def put(self, key, value, ttl_s: float | None = None, now: float | None = None) -> None:
        eff_ttl = ttl_s if ttl_s is not None else self._default_ttl_s
        curr = time.monotonic() if now is None else now
        expire_at = (curr + eff_ttl) if eff_ttl is not None else None
        self._store[key] = (expire_at, value)
        self._store.move_to_end(key)
        while len(self._store) > self._max:
            self._store.popitem(last=False)

    def remove_prefix(self, prefix) -> int:
        """移除键首段 == prefix 的全部条目, 返回移除数"""
        doomed = [k for k in self._store if k[0] == prefix]
        for k in doomed:
            self._store.pop(k, None)
        return len(doomed)

    def remove_key(self, key) -> bool:
        """移除精确命中的单个缓存键, 返回是否命中"""
        return self._store.pop(key, None) is not None

    def items_snapshot(self) -> list[tuple[Any, Any]]:
        """返回当前缓存 (key, value) 快照 (供定向失效遍历, 避免迭代期修改)"""
        return [(k, v) for k, (_expire_at, v) in self._store.items()]

    def clear(self) -> None:
        self._store.clear()

    def __len__(self) -> int:
        return len(self._store)


# 鉴权状态 60s 内存 TTL 缓存 (默认命中快照免除 6s 冷启动)
_auth_status_cache = _LruCache(4, default_ttl_s=60.0)


# ---------------------------------------------------------------------------
# 鉴权域
# ---------------------------------------------------------------------------


async def auth_status(force: bool = False, *, timeout_s: float = DEFAULT_CLI_TIMEOUT_S) -> dict:
    """`auth status -F json` → 账号/空间摘要 + token_source 探测。

    支持 60s 内存 TTL 缓存 (force=False 默认命中快照, force=True 强制刷新)。
    token_source: 'env' if settings.PIKPAK_TOKEN else 'stored' (本服务推断口径;
    CLI 凭据优先级 env > PAT > OAuth, 注入行为见 _run_cli)。未登录 → PikPakAuthError。"""
    cache_key = ("status", settings.PIKPAK_TOKEN)
    if not force:
        cached = _auth_status_cache.get(cache_key)
        if cached is not None:
            return dict(cached)

    data = await _with_auth_recovery(lambda: _run_cli(["auth", "status"], timeout_s=timeout_s))
    if not isinstance(data, dict) or not data.get("logged_in"):
        raise PikPakAuthError("PikPak 未登录 (CLI 凭据缺失或已失效)")
    res = {
        "logged_in": True,
        "user_id": data.get("user_id", ""),
        "name": data.get("name", ""),
        "email": data.get("email", ""),
        "vip": data.get("vip") or {},
        "storage": data.get("storage") or {},
        "additional_quotas": data.get("additional_quotas") or {},
        "token_source": "env" if settings.PIKPAK_TOKEN else "stored",
    }
    _auth_status_cache.put(cache_key, res)
    return dict(res)


async def classify_auth_failure() -> str:
    """认证域失败交叉归因 (tristate plan §2.3): 区分「真未绑定/凭据失效」与「够不到 PikPak」。

    返回 "not_bound" | "transient"。优先复用 _last_probe 新鲜结局 —— 认证错误走
    _with_auth_recovery 时屏障必然刚执行过探针, memo 必新鲜, 本函数通常零额外 spawn;
    无新鲜结局 (防御性, 理论不达) → 经屏障单飞补一次探针。"""
    last_ts, last_outcome = _last_probe
    if last_outcome in ("auth", "transient", "cli") and time.monotonic() - last_ts < _PROBE_REUSE_S:
        return "transient" if last_outcome in ("transient", "cli") else "not_bound"
    outcome = await _credential_recovery_barrier()
    return "transient" if outcome in ("transient", "cli") else "not_bound"


async def device_login_start(*, timeout_s: float = DEFAULT_CLI_TIMEOUT_S) -> dict:
    """`auth login -m device -F json` → {device_code, verification_uri, user_code, expires_in,
    interval} (CLI 输出后即退出, 不自动轮询); 轮询节奏/终止判定由调用方 驱动。"""
    data = await _run_cli(["auth", "login", "-m", "device"], timeout_s=timeout_s)
    for key in ("device_code", "verification_uri", "user_code"):
        if not isinstance(data, dict) or not data.get(key):
            raise PikPakCliError(f"设备码登录启动响应缺少字段: {key}")
    return data


async def device_login_poll(device_code: str, *, timeout_s: float = DEFAULT_CLI_TIMEOUT_S) -> dict:
    """`auth login --continue <device_code> -F json` 单次轮询。

    status=='success' → 完成 (含账号摘要); 非 success 状态原样上呈 (授权等待/过期/拒绝;
    非 success 状态值属「待校准」输入缺口, 不得写死到 UI 文案)。"""
    data = await _run_cli(["auth", "login", "--continue", device_code], timeout_s=timeout_s)
    if not isinstance(data, dict) or not data.get("status"):
        raise PikPakCliError("设备码轮询响应缺少 status 字段")
    if data.get("status") == "success":
        _auth_status_cache.clear()
        _files_lru.clear()
        _meta_cache.clear()
        _archive_folder_lru.clear()
    return data


# ---------------------------------------------------------------------------
# 文件域: ls 分页 LRU / JIT 直链 / mv / rm / audit / 封面
# ---------------------------------------------------------------------------

# auto_cleanup 默认 archive 归档模式 (
# 不立即释放配额、mv 不变); delete (rm) 为显式可选模式
ARCHIVE_FOLDER_NAME = "已发布归档"


# ParsedFileItem 实现在 core/pikpak/expander.py (顶部 import);
# `ls --raw` 解析 (_parse_ls_item) 仍留在本模块 —— 它是 CLI 包装层的 IO 域逻辑。


def _parse_ls_item(raw: dict) -> ParsedFileItem:
    params = raw.get("params") or {}
    medias = raw.get("medias") or []
    audio_codec = None
    for m in medias:
        if isinstance(m, dict) and "video" in m and isinstance(m["video"], dict):
            audio_codec = m["video"].get("audio_codec")
            if audio_codec:
                break
    if not audio_codec and isinstance(params, dict) and "audio" in params and isinstance(params["audio"], dict):
        audio_codec = params["audio"].get("audio_codec") or params["audio"].get("codec")

    video_codec = None
    for m in medias:
        if isinstance(m, dict) and "video" in m and isinstance(m["video"], dict):
            video_codec = m["video"].get("video_codec") or m["video"].get("codec")
            if video_codec:
                break
    if not video_codec and isinstance(params, dict) and "video" in params and isinstance(params["video"], dict):
        video_codec = params["video"].get("video_codec") or params["video"].get("codec")

    return ParsedFileItem(
        file_id=str(raw.get("id", "")),
        name=str(raw.get("name", "")),
        is_dir=(raw.get("kind") == "drive#folder"),
        size_bytes=int(raw.get("size") or 0),  # raw 的 size 为字符串字节 ("392927574")
        audit=raw.get("audit") or {},
        thumbnail_link=raw.get("thumbnail_link") or None,
        duration_s=params.get("duration"),
        width=params.get("width"),
        height=params.get("height"),
        parent_id=str(raw.get("parent_id") or ""),
        audio_codec=audio_codec,
        video_codec=video_codec,
    )


DEFAULT_FILES_CACHE_TTL_S = 60.0
DEFAULT_ARCHIVE_FOLDER_CACHE_TTL_S = 300.0
# 异步 mv 任务终态与落地核验的有界轮询退避 (秒)
_MV_TASK_POLL_INTERVALS_S: tuple[float, ...] = (0.25, 0.5, 0.75, 1.0, 1.0, 1.5)
_MV_VERIFY_INTERVALS_S: tuple[float, ...] = (0.0, 0.3, 0.7, 1.2)
_MV_TASK_ID_TEXT_RE = re.compile(r"task[_ ]?id\s*[:=]\s*([A-Za-z0-9_-]+)", re.IGNORECASE)
_TARGET_MISSING_HINTS = (
    "target folder no longer exists",
    "folder no longer exists",
    "parent folder no longer exists",
    "target folder does not exist",
    "target folder not found",
    "invalid_parent_id",
    "invalid parent",
    "parent does not exist",
    "parent not found",
)

# 模块级单例: ls 分页缓存 (键 (folder_id, page_token), 容量默认 128, 默认 60s TTL) 与
# audit/thumbnail 内存缓存 (键 file_id, 容量 256; 仅供 封面注入与 audit
# 拦截消费——禁落盘/禁 DB/禁 WS), 以及归档目录查找 LRU 缓存 (键 (parent_id, name), 默认 300s TTL)
_files_lru = _LruCache(128, default_ttl_s=DEFAULT_FILES_CACHE_TTL_S)
_meta_cache = _LruCache(256)
_archive_folder_lru = _LruCache(128, default_ttl_s=DEFAULT_ARCHIVE_FOLDER_CACHE_TTL_S)


def reset_files_cache_for_tests() -> None:
    """测试辅助: 清空文件域缓存与鉴权状态缓存 (跨用例隔离)"""
    _files_lru.clear()
    _meta_cache.clear()
    _archive_folder_lru.clear()
    _auth_status_cache.clear()


def invalidate_folder_cache(folder_id: str) -> int:
    """mv/rm/mkdir 等变更操作后按目录失效分页缓存 (供上层/后续包调用)。

    解耦设计: 常规文件移动/删除仅改变目录内文件列表, 绝不在此处顺带抹除 _archive_folder_lru;
    归档目录失效或被外部删除时，由 invalidate_archive_folder_cache 定向清理。
    """
    return _files_lru.remove_prefix(folder_id)


def _collect_ancestor_archive_keys(
    entries: list[tuple[Any, Any]],
    folder_id: str,
) -> tuple[set[tuple[Any, Any]], set[str], set[str]]:
    doomed_keys: set[tuple[Any, Any]] = set()
    doomed_ids: set[str] = {folder_id}
    affected_parents: set[str] = {folder_id}
    changed = True
    while changed:
        changed = False
        for (p, n), v in entries:
            key = (p, n)
            if str(v) in doomed_ids and key not in doomed_keys:
                doomed_keys.add(key)
                affected_parents.add(str(p or ""))
                if p and str(p) not in doomed_ids:
                    doomed_ids.add(str(p))
                    changed = True
    return doomed_keys, doomed_ids, affected_parents


def _collect_descendant_archive_keys(
    entries: list[tuple[Any, Any]],
    doomed_keys: set[tuple[Any, Any]],
    doomed_ids: set[str],
    affected_parents: set[str],
) -> None:
    changed = True
    while changed:
        changed = False
        for (p, n), v in entries:
            key = (p, n)
            if str(p) in doomed_ids and key not in doomed_keys:
                doomed_keys.add(key)
                affected_parents.add(str(p))
                if v and str(v) not in doomed_ids:
                    doomed_ids.add(str(v))
                    affected_parents.add(str(v))
                    changed = True


def invalidate_archive_folder_cache(
    folder_id: str | None = None,
    *,
    parent_id: str | None = None,
    name: str | None = None,
) -> int:
    """定向或全量失效归档目录缓存 _archive_folder_lru，并同步失效关联目录的 _files_lru。

    - 全参为空: 清空 _archive_folder_lru 并失效涉及目录与网盘根的 _files_lru。
    - 指定 folder_id: 沿缓存链向上追溯祖先 (防整棵 [已发布归档] 被删时复用旧根 ID)
      并向下扩散后代子目录，同步清理所有关联父目录的 _files_lru。
    - 指定 parent_id (可选 name): 清理匹配条目及后代子树，同步清理 _files_lru。
    """
    entries = _archive_folder_lru.items_snapshot()
    if folder_id is None and parent_id is None and name is None:
        affected = {"", *(str(p or "") for (p, _n), _v in entries), *(str(v) for _k, v in entries if v)}
        _archive_folder_lru.clear()
        for pid in affected:
            _files_lru.remove_prefix(pid)
        return len(entries)

    doomed_keys: set[tuple[Any, Any]] = set()
    doomed_ids: set[str] = set()
    affected_parents: set[str] = set()

    if folder_id is not None:
        anc_keys, anc_ids, anc_parents = _collect_ancestor_archive_keys(entries, str(folder_id))
        doomed_keys.update(anc_keys)
        doomed_ids.update(anc_ids)
        affected_parents.update(anc_parents)

    if parent_id is not None:
        pid_str = str(parent_id)
        affected_parents.add(pid_str)
        for (p, n), v in entries:
            if str(p) == pid_str and (name is None or n == name):
                doomed_keys.add((p, n))
                if v:
                    doomed_ids.add(str(v))
                    affected_parents.add(str(v))

    _collect_descendant_archive_keys(entries, doomed_keys, doomed_ids, affected_parents)
    for key in doomed_keys:
        _archive_folder_lru.remove_key(key)
    for pid in affected_parents:
        _files_lru.remove_prefix(pid)
    return len(doomed_keys)


async def list_files_raw(
    folder_id: str = "",
    page_token: str | None = None,
    *,
    use_cache: bool = True,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> tuple:
    """`ls --raw` 单页列表: 返回 (ParsedFileItem 列表, next_page_token)。

    分页严格按返回的 next_page_token 透传 (`-l` 小于 10 会被服务端抬到 10, 以实际
    token 为准; 本封装不传 -l); 命中 LRU 不 spawn CLI (配合 spawn 限流)。
    不提供任何 search 封装——服务端已禁用 search, 树浏览只能逐级 ls。
    mv/rm/mkdir 等变更操作后必须 invalidate_folder_cache(folder_id)。"""
    key = (folder_id, page_token)
    if use_cache:
        cached = _files_lru.get(key)
        if cached is not None:
            return cached
    args = ["ls", "--raw"]
    if folder_id:
        args += ["-p", folder_id]
    if page_token:
        args += ["-t", page_token]
    data = await _with_auth_recovery(lambda: _run_cli(args, timeout_s=timeout_s))
    items = [_parse_ls_item(raw) for raw in (data.get("files") or [])]
    next_token = data.get("next_page_token") or None
    for item in items:
        if not item.is_dir:
            _meta_cache.put(
                item.file_id,
                {
                    "audit": item.audit,
                    "thumbnail_link": item.thumbnail_link,
                    "duration_s": item.duration_s,
                    "width": item.width,
                    "height": item.height,
                    "audio_codec": item.audio_codec,
                    "video_codec": item.video_codec,
                },
            )
    result = (items, next_token)
    _files_lru.put(key, result)
    return result


async def get_download_links(
    file_ids: Sequence[str],
    *,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> list:
    """`download <ids...> --url-only` 单次 spawn 批量 JIT 直链 (禁止 get --url-type
    download, 省一次探活请求); 输出为纯文本直链逐行 (非 JSON)。

    红线: 直链只存内存、只传给 Provider, 禁止写日志/DB/WS;
    本函数不产生任何含 URL 的日志。"""
    if not file_ids:
        return []
    args = ["download", *file_ids, "--url-only"]
    text = await _with_auth_recovery(lambda: _run_cli(args, timeout_s=timeout_s, json_mode=False))
    links = [ln.strip() for ln in text.splitlines() if ln.strip()]
    if len(links) != len(file_ids):
        raise PikPakCliError(f"直链数量不符: 请求 {len(file_ids)} 实得 {len(links)}")
    return links


async def get_thumbnail_link(
    file_id: str,
    *,
    timeout_s: float = THUMBNAIL_LOOKUP_TIMEOUT_S,
) -> str | None:
    """`get <file_id> --raw -F json` 单次有界回查官方封面链接 (不走鉴权恢复与重试)。

    仅返回顶层合法 http(s) 字符串, 缺失或非法返回 None; 失败降级由传输引擎按 best-effort 管理。
    红线: 封面 URL 只存内存, 禁止写日志/DB/WS。"""
    if not file_id or not str(file_id).strip():
        return None
    data = await _run_cli(["get", str(file_id).strip(), "--raw"], timeout_s=timeout_s)
    if not isinstance(data, dict):
        return None
    link = data.get("thumbnail_link")
    if isinstance(link, str):
        cleaned = link.strip()
        if cleaned.lower().startswith(("http://", "https://")):
            return cleaned
    return None


async def get_file_raw(
    file_id: str,
    *,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> dict[str, Any]:
    """`get <file_id> --raw -F json` 获取单文件/目录原始元数据 (含 parent_id/trashed/kind/phase)。"""
    fid = str(file_id or "").strip()
    if not fid:
        raise PikPakNotFoundError("PikPak 资源 ID 为空")
    data = await _with_auth_recovery(lambda: _run_cli(["get", fid, "--raw"], timeout_s=timeout_s))
    if not isinstance(data, dict):
        raise PikPakCliError("PikPak CLI get 响应格式非法")
    return data


async def get_task_status(
    task_id: str,
    *,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> dict[str, Any]:
    """`task get <task_id> -F json` 获取服务端异步任务状态。"""
    tid = str(task_id or "").strip()
    if not tid:
        raise PikPakCliError("PikPak task_id 为空")
    data = await _with_auth_recovery(lambda: _run_cli(["task", "get", tid], timeout_s=timeout_s))
    if not isinstance(data, dict):
        raise PikPakCliError("PikPak CLI task get 响应格式非法")
    return data


def _parse_optional_json(text: str) -> dict[str, Any] | None:
    stripped = (text or "").strip()
    if not stripped or not stripped.startswith("{"):
        return None
    try:
        parsed = json.loads(stripped)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


def _extract_mv_task_id(raw_output: str, payload: dict[str, Any] | None) -> str | None:
    if isinstance(payload, dict):
        for key in ("task_id", "move_task_id"):
            val = payload.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        task_obj = payload.get("task")
        if isinstance(task_obj, dict):
            val = task_obj.get("id") or task_obj.get("task_id")
            if isinstance(val, str) and val.strip():
                return val.strip()
    match = _MV_TASK_ID_TEXT_RE.search(raw_output or "")
    if match:
        return match.group(1).strip()
    return None


def _classify_async_phase(status: str, phase: str) -> str:
    """将 PikPak 任务 status/phase 归一为 'complete' | 'error' | 'pending'。"""
    s = (status or "").strip().upper()
    p = (phase or "").strip().upper()
    combined = f"{s} {p}".strip()
    if not combined:
        return "pending"
    if any(tok in combined for tok in ("ERROR", "FAIL", "CANCEL")):
        return "error"
    if ("COMPLETE" in combined and "INCOMPLETE" not in combined) or s in ("DONE", "SUCCESS", "SUCCEEDED"):
        return "complete"
    return "pending"


def _is_target_folder_missing_message(message: str) -> bool:
    lowered = (message or "").lower()
    if any(hint in lowered for hint in _TARGET_MISSING_HINTS):
        return True
    return ("folder" in lowered or "parent" in lowered or "目录" in lowered) and (
        "not exist" in lowered or "no longer exist" in lowered or "not found" in lowered or "不存在" in lowered
    )


def _build_mv_async_error(message: str, *, suspect_stale_target: bool = False) -> PikPakError:
    clean_msg = redact_text((message or "未知异步错误").strip())
    if _is_target_folder_missing_message(clean_msg):
        return PikPakArchiveTargetNotFoundError(f"PikPak 归档目标目录不存在或已失效: {clean_msg}")
    return PikPakArchiveMoveError(
        f"PikPak 归档移动异步任务失败: {clean_msg}",
        suspect_stale_target=suspect_stale_target,
    )


async def _poll_mv_task(task_id: str, *, deadline: float) -> bool:
    """有界轮询异步 mv 任务终态。返回 True=已确认完成, False=超时未终态, 确认失败直接上抛。"""
    for wait_s in (0.0, *_MV_TASK_POLL_INTERVALS_S):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        if wait_s > 0:
            await asyncio.sleep(min(wait_s, remaining))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
        task_info = await get_task_status(task_id, timeout_s=min(remaining, 15.0))
        state = _classify_async_phase(
            str(task_info.get("status") or ""),
            str(task_info.get("phase") or ""),
        )
        if state == "complete":
            return True
        if state == "error":
            detail = str(
                task_info.get("message")
                or task_info.get("error")
                or task_info.get("status")
                or task_info.get("phase")
                or "PHASE_TYPE_ERROR"
            )
            raise _build_mv_async_error(detail, suspect_stale_target=False)
    return False


async def _probe_unconfirmed_moved_files(
    unconfirmed: Sequence[str],
    target_id: str,
    *,
    deadline: float,
) -> tuple[list[str], bool]:
    """按剩余截止时间逐个探测未确认文件是否已落入 target_id，返回 (仍未确认 ID 列表, 预算是否耗尽)。"""
    still_pending: list[str] = []
    for idx, fid in enumerate(unconfirmed):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            still_pending.extend(unconfirmed[idx:])
            return still_pending, True
        try:
            info = await get_file_raw(fid, timeout_s=min(remaining, 10.0))
        except PikPakCliTimeoutError:
            still_pending.append(fid)
            continue
        if bool(info.get("trashed")):
            raise PikPakNotFoundError(f"PikPak 源文件已进入回收站，无法归档 ({redact_text(fid)})")
        if str(info.get("parent_id") or "") != target_id:
            still_pending.append(fid)
    return still_pending, False


async def _verify_files_moved(
    file_ids: Sequence[str],
    folder_id: str,
    *,
    deadline: float,
    task_id: str | None = None,
) -> int:
    """无 task_id 或异步轮询未见终态时，经 `get <file_id> --raw` 逐项核验全部文件是否已落地到目标目录。"""
    unconfirmed = list(dict.fromkeys(file_ids))
    target_id = str(folder_id or "")

    for wait_s in _MV_VERIFY_INTERVALS_S:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if wait_s > 0:
            await asyncio.sleep(min(wait_s, remaining))
            if deadline - time.monotonic() <= 0:
                break

        unconfirmed, budget_exhausted = await _probe_unconfirmed_moved_files(
            unconfirmed,
            target_id,
            deadline=deadline,
        )
        if not unconfirmed:
            return len(file_ids)
        if budget_exhausted:
            break

    if target_id:
        remaining = deadline - time.monotonic()
        if remaining > 0:
            try:
                folder_info = await get_file_raw(target_id, timeout_s=min(remaining, 10.0))
            except PikPakNotFoundError as exc:
                raise PikPakArchiveTargetNotFoundError("PikPak 归档目标目录不存在或已被删除") from exc
            except PikPakCliTimeoutError as exc:
                logger.debug("归档目标目录核验超时: %s", exc)
            else:
                if bool(folder_info.get("trashed")) or str(folder_info.get("kind") or "") != "drive#folder":
                    raise PikPakArchiveTargetNotFoundError("PikPak 归档目标目录已进入回收站或不再是有效目录")

    raise PikPakArchiveMoveError(
        "PikPak 归档移动未在核验窗口内确认",
        unconfirmed=True,
        folder_id=target_id,
        task_id=task_id,
    )


async def _raise_if_target_folder_missing(
    target_id: str,
    *,
    deadline: float,
    cause: Exception | None = None,
) -> None:
    if not target_id:
        return
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return
    try:
        folder_info = await get_file_raw(target_id, timeout_s=min(remaining, 10.0))
    except PikPakNotFoundError as nf_err:
        raise PikPakArchiveTargetNotFoundError("PikPak 归档目标目录不存在或已被删除") from (cause or nf_err)
    except PikPakError as check_err:
        logger.debug("校验归档目标目录存在性跳过: target=%s err=%s", redact_text(target_id), check_err)
        return
    if bool(folder_info.get("trashed")) or str(folder_info.get("kind") or "") != "drive#folder":
        raise PikPakArchiveTargetNotFoundError("PikPak 归档目标目录已进入回收站或不再是有效目录") from cause


def _raise_if_inline_mv_error(payload: dict[str, Any] | None) -> None:
    if not isinstance(payload, dict):
        return
    inline_state = _classify_async_phase(
        str(payload.get("status") or ""),
        str(payload.get("phase") or ""),
    )
    if inline_state == "error":
        detail = str(
            payload.get("message")
            or payload.get("error")
            or payload.get("status")
            or payload.get("phase")
            or "PHASE_TYPE_ERROR"
        )
        raise _build_mv_async_error(detail, suspect_stale_target=False)


async def _mv_and_verify(
    file_ids: Sequence[str],
    folder_id: str,
    *,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
    record_move: _RecordArchiveMove | None = None,
) -> int:
    """执行 `pikpak mv <ids...> <folder_id> -F json` 并核验服务端异步移动终态，杜绝退出码 0 假阳性。"""
    if not file_ids:
        return 0
    target_id = str(folder_id or "")
    if record_move is not None:
        await record_move(target_id, None)
    deadline = time.monotonic() + max(1.0, float(timeout_s))
    try:
        raw_output = await _with_auth_recovery(
            lambda: _run_cli(
                ["mv", *file_ids, target_id, "-F", "json"],
                json_mode=False,
                timeout_s=max(1.0, deadline - time.monotonic()),
            )
        )
    except (PikPakCliStartError, PikPakAuthError, PikPakQuotaError) as exc:
        # Only errors from the submission call can prove that the move was not accepted.
        raise PikPakArchiveMoveNotSubmittedError(str(exc)) from exc
    except PikPakCliStartCancelled as exc:
        raise PikPakArchiveMoveStartCancelled(*exc.args) from exc
    except PikPakNotFoundError as exc:
        if "INVALID_PARENT_ID" in str(exc).upper():
            raise PikPakArchiveTargetNotFoundError(str(exc)) from exc
        await _raise_if_target_folder_missing(target_id, deadline=deadline, cause=exc)
        raise

    payload = _parse_optional_json(raw_output)
    _raise_if_inline_mv_error(payload)

    task_id = _extract_mv_task_id(raw_output, payload)
    if task_id and record_move is not None:
        await record_move(target_id, task_id)
    try:
        return await _verify_submitted_move(file_ids, target_id, task_id=task_id, deadline=deadline)
    except (PikPakArchiveTargetNotFoundError, PikPakArchiveMoveError):
        raise
    except PikPakError as exc:
        # mv was accepted. A failed status/parent read cannot authorize a second move.
        raise PikPakArchiveMoveError(
            "PikPak 归档移动已提交，但读取核验结果失败", unconfirmed=True, folder_id=target_id, task_id=task_id
        ) from exc


async def _verify_submitted_move(
    file_ids: Sequence[str], target_id: str, *, task_id: str | None, deadline: float
) -> int:
    if task_id:
        try:
            if await _poll_mv_task(task_id, deadline=deadline):
                return len(file_ids)
        except (PikPakArchiveTargetNotFoundError, PikPakArchiveMoveError):
            raise
        except PikPakError as poll_err:
            logger.debug("PikPak mv 异步任务轮询降级为文件落地核验: task_id=%s err=%s", redact_text(task_id), poll_err)

    return await _verify_files_moved(file_ids, target_id, deadline=deadline, task_id=task_id)


async def reconcile_archive_move(
    file_id: str,
    *,
    folder_id: str,
    source_parent_id: str,
    task_id: str | None,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> None:
    """Verify a previously submitted archive move without issuing another mv."""
    deadline = time.monotonic() + max(1.0, float(timeout_s))
    await _verify_submitted_move([file_id], folder_id, task_id=task_id, deadline=deadline)
    invalidate_folder_cache(source_parent_id)
    invalidate_folder_cache(folder_id)


async def resolve_archive_folder(
    parent_id: str = "",
    name: str = ARCHIVE_FOLDER_NAME,
    *,
    use_cache: bool = True,
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> str:
    """mkdir 幂等: 逐页 ls 父目录找同名 drive#folder → 命中返回其 id (不 spawn mkdir);
    未命中 → `mkdir <name> [-p parent] -F json` 取新 folder_id (输出形状待校准, §9-8)。
    依赖 _archive_folder_lru (带 TTL) 避免重复查找; use_cache=False 时强制穿透缓存回源。"""
    if use_cache:
        cached_id = _archive_folder_lru.get((parent_id, name))
        if cached_id is not None:
            return cached_id

    next_page_token: str | None = None
    while True:
        items, next_page_token = await list_files_raw(
            parent_id,
            page_token=next_page_token,
            use_cache=use_cache,
            timeout_s=timeout_s,
        )
        for item in items:
            if item.is_dir and item.name == name:
                _archive_folder_lru.put((parent_id, name), item.file_id)
                return item.file_id
        if not next_page_token:
            break

    args = ["mkdir", name]
    if parent_id:
        args += ["-p", parent_id]
    data = await _with_auth_recovery(lambda: _run_cli(args, timeout_s=timeout_s))
    folder_id = data.get("id") if isinstance(data, dict) else None
    if not folder_id:
        raise PikPakCliError("mkdir 响应缺少 id 字段")
    _archive_folder_lru.put((parent_id, name), folder_id)
    _files_lru.remove_prefix(parent_id)
    return folder_id


async def archive_files(
    file_ids: Sequence[str],
    *,
    source_parent_id: str = "",
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
    record_move: _RecordArchiveMove | None = None,
) -> dict:
    """auto_cleanup 默认模式 = archive 归档: 建目录取 folder_id → `mv` + 异步终态核验
    → 命中陈旧目标目录时自动清缓存重建并重试一次 → 失效源目录与归档目录的 LRU。"""
    if not file_ids:
        return {"archive_folder_id": "", "moved": 0}

    folder_id = ""
    moved = 0
    for attempt in range(2):
        folder_id = await resolve_archive_folder(
            source_parent_id,
            use_cache=(attempt == 0),
            timeout_s=timeout_s,
        )
        try:
            moved = await _mv_and_verify(file_ids, folder_id, timeout_s=timeout_s, record_move=record_move)
            break
        except (PikPakArchiveTargetNotFoundError, PikPakArchiveMoveError) as exc:
            is_stale = isinstance(exc, PikPakArchiveTargetNotFoundError) or (
                exc.suspect_stale_target and not exc.unconfirmed
            )
            if attempt == 0 and is_stale:
                logger.warning(
                    "PikPak 平铺归档目标目录疑似失效，清除缓存重建并重试: target=%s err=%s",
                    redact_text(folder_id),
                    exc,
                )
                invalidate_archive_folder_cache(folder_id)
                invalidate_archive_folder_cache(parent_id=source_parent_id, name=ARCHIVE_FOLDER_NAME)
                continue
            raise

    invalidate_folder_cache(source_parent_id)
    invalidate_folder_cache(folder_id)
    logger.info("PikPak 归档完成: moved=%d", moved)  # 只记数量, 不记路径/直链
    return {"archive_folder_id": folder_id, "moved": moved}


async def archive_files_to_folder(
    file_ids: Sequence[str],
    *,
    folder_id: str,
    source_parent_id: str = "",
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
    record_move: _RecordArchiveMove | None = None,
) -> dict:
    """结构化归档 (包D): mv file_ids 到调用方已解析的归档子目录并核验终态;
    若确认目标目录陈旧/不存在，立即失效归档目录缓存并上抛供调用方重建目录树后重试。"""
    if not file_ids:
        return {"archive_folder_id": folder_id, "moved": 0}
    try:
        moved = await _mv_and_verify(file_ids, folder_id, timeout_s=timeout_s, record_move=record_move)
    except (PikPakArchiveTargetNotFoundError, PikPakArchiveMoveError) as exc:
        if isinstance(exc, PikPakArchiveTargetNotFoundError) or exc.suspect_stale_target:
            invalidate_archive_folder_cache(folder_id)
        raise
    invalidate_folder_cache(source_parent_id)
    invalidate_folder_cache(folder_id)
    logger.info("PikPak 结构化归档完成: moved=%d target=%s", moved, redact_text(folder_id))
    return {"archive_folder_id": folder_id, "moved": moved}


async def delete_files(
    file_ids: Sequence[str],
    *,
    parent_id: str = "",
    timeout_s: float = DEFAULT_CLI_TIMEOUT_S,
) -> None:
    """auto_cleanup 显式可选模式 = delete: `rm <ids...>` (进回收站; 不立即释放配额,
    §6.2 裁决) → 失效 parent LRU。"""
    if not file_ids:
        return
    await _with_auth_recovery(lambda: _run_cli(["rm", *file_ids], json_mode=False, timeout_s=timeout_s))
    # 无条件失效: root 的 parent_id="" 也是合法缓存键, truthiness 判断会
    # 漏掉根目录删除 → 根列表缓存 TTL 内陈旧; 对照 archive_* 两函数本就无条件调用
    invalidate_folder_cache(parent_id)
    logger.info("PikPak 删除完成: removed=%d", len(file_ids))
