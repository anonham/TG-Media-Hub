"""Fresh scratch only. Never discover a deployment, its lock, accounts or database."""

import os
import re
import shutil
import socket
import sqlite3
from contextlib import closing, contextmanager
from contextvars import ContextVar
from pathlib import Path
from unittest.mock import patch

from . import env_gate
from .db_readonly import connect_ro
from .evidence import check_file, open_private_input, private_dir

_leased: ContextVar[dict[Path, os.stat_result] | None] = ContextVar("leased_sessions", default=None)
DOCKER_PENDING = "docker_cleanup_pending"


@contextmanager
def _allow_session_copies(dest: Path, reader: Path):
    files = {p: p.lstat() for p in (dest / "userbot_session.session", reader)}
    token = _leased.set(files)
    try:
        yield dest
    finally:
        files.clear()  # Also revoke access in contexts copied by asyncio tasks.
        _leased.reset(token)


def reader_session(dest: Path) -> Path:
    """Resolve only the current lease's reader, which may live outside a Docker mount."""
    files = _leased.get() or {}
    if dest / "userbot_session.session" in files:
        for path in (dest / "reader.session", dest.parent / "reader.session"):
            if is_leased_session(path):
                return path
    raise RuntimeError("Missing leased reader session")


def is_leased_session(path: Path) -> bool:
    """Only the original two scratch files, while their owning context is alive."""
    files = _leased.get()
    if not files or path not in files:
        return False
    current = path.lstat()
    return current.st_nlink == 1 and os.path.samestat(files[path], current)


def ensure_no_real_server(host: str, port: int) -> None:
    """真实服务存活守卫: 默认端口可连接即视为真实服务在跑, 抛 RuntimeError 由夹具转 skip。"""
    address = env_gate.loopback_address(host)
    family = socket.AF_INET6 if address.version == 6 else socket.AF_INET
    with socket.socket(family, socket.SOCK_STREAM) as sock:
        sock.settimeout(1.0)
        if sock.connect_ex((str(address), port)) == 0:
            raise RuntimeError("Requested loopback port is occupied")


def check_empty(dest: Path) -> None:
    with closing(connect_ro(dest / "tg_service.db")) as db:
        if db.execute("SELECT 1 FROM task_queue LIMIT 1").fetchone():
            raise RuntimeError("Historical tasks in scratch")
        row = db.execute("SELECT value FROM system_settings WHERE key='auto_resume_tasks_on_startup'").fetchone()
        if row != ("false",):
            raise RuntimeError("Persistent auto-resume not disabled")


def new_database(dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=False, mode=0o700)
    _initialize_database(dest)


def _initialize_database(dest: Path) -> None:
    from app.config import settings
    from app.db.database import init_db

    db_path = dest / "tg_service.db"
    # Leave credential seeding to the isolated server.
    with patch.multiple(settings, API_ID=None, API_HASH=None, BOT_TOKENS=[], DEFAULT_TARGET_CHANNEL=""):
        init_db(str(db_path))
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute(
            "INSERT OR REPLACE INTO system_settings(key,value,updated_at) VALUES('auto_resume_tasks_on_startup','false',0)"
        )
    check_empty(dest)


def snapshot_session(file: Path, target: Path):
    if any(file.parent.glob(file.name + "-*")):
        raise RuntimeError("Session must be dedicated and closed")
    with (
        open_private_input(file) as source,
        os.fdopen(
            os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600), "wb"
        ) as output,
    ):
        check_file(target)
        shutil.copyfileobj(source, output, length=256 * 1024)
    with closing(connect_ro(target)) as db:
        rows = db.execute("SELECT auth_key FROM sessions").fetchall()
        if len(rows) != 1 or not rows[0][0]:
            raise RuntimeError("Missing session identity")
        return rows[0][0]


def _validated_seed_dir(dest: Path, target: str) -> Path:
    if not (env_gate.is_enabled() or env_gate.enabled("E2E_UI")):
        raise RuntimeError("Explicit test target required")
    target = env_gate.require_channel(target)
    peers = {target}
    for key in ("E2E_LIVE_FORWARD_TARGET", "E2E_STAGE_CHANNEL"):
        if raw := os.environ.get(key):
            peer = env_gate.require_channel(raw)
            if peer in peers:
                raise RuntimeError("Overlapping test channels")
            peers.add(peer)
    if any(os.environ.get(k) for k in ("E2E_LIVE_BASE_URL", "E2E_UI_BACKEND_URL", "E2E_UI_BASE_URL")):
        raise RuntimeError("Attach cannot prove session and ledger isolation")
    if not all(os.environ.get(k) for k in ("E2E_TG_API_ID", "E2E_TG_API_HASH", "E2E_TG_BOT_TOKENS", "E2E_SENDER")):
        raise RuntimeError("Explicit test credentials required")
    if not re.fullmatch("[1-9][0-9]{0,17}", os.environ["E2E_SENDER"]):
        raise RuntimeError("Invalid sender identity")
    tests = env_gate.REPO_ROOT / "tests"
    private = tests / "e2e_live/private"
    if (
        dest.resolve() in {tests / "tmp", tests / ".tmp"}
        or dest.resolve() != dest.absolute()
        or private.resolve() != private
        or not any(dest.resolve().is_relative_to(tests / name) for name in ("tmp", ".tmp"))
    ):
        raise ValueError("Unsafe test directory")
    return private


@contextmanager
def managed_scratch(dest: Path, target: str, *, seed_pikpak=False, separate_reader=False):
    """Legacy tests require two independently authorized, offline test seeds under one lease."""
    private = _validated_seed_dir(dest, target)
    lock = private / "sessions.lock"
    lock.touch(exist_ok=False)
    created = False
    try:
        dest.mkdir(parents=True, exist_ok=False, mode=0o700)
        created = True
        runtime = dest / "runtime" if separate_reader else dest
        reader = dest / "reader.session"
        try:
            if separate_reader:
                private_dir(dest)
                private_dir(runtime, exclusive=True)
            _prepare(runtime, private, reader)
            if seed_pikpak:
                _snapshot_private_pikpak(private, runtime)
        except BaseException:
            shutil.rmtree(dest)
            raise
        with _allow_session_copies(runtime, reader):
            yield runtime
        if separate_reader and (dest / DOCKER_PENDING).exists():
            raise RuntimeError("Container removal unconfirmed; retaining scratch and session lock")
        if not env_gate.keep_scratch() and not (runtime / "retain").exists():
            shutil.rmtree(dest)
    finally:
        if not (created and separate_reader and (dest / DOCKER_PENDING).exists()):
            lock.unlink()


def _snapshot_private_pikpak(private: Path, dest: Path) -> None:
    """Optionally copy dedicated test PikPak CLI credentials from private/pikpak (never ~/.pikpak)."""
    if os.environ.get("E2E_PIKPAK_TOKEN"):
        return
    pikpak_src = private / "pikpak"
    if not pikpak_src.is_dir():
        return
    private_dir(pikpak_src)
    pikpak_dst = dest / ".pikpak"
    pikpak_dst.mkdir(mode=0o700, parents=True, exist_ok=False)
    private_dir(pikpak_dst)
    for name in (".credentials.json", ".pat.json", ".device.json"):
        src_file = pikpak_src / name
        if not src_file.exists():
            continue
        dst_file = pikpak_dst / name
        with (
            open_private_input(src_file) as source,
            os.fdopen(
                os.open(dst_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600), "wb"
            ) as output,
        ):
            check_file(dst_file)
            shutil.copyfileobj(source, output, length=64 * 1024)


def _prepare(dest: Path, private: Path, reader_copy: Path):
    private_dir(dest)
    _initialize_database(dest)
    sender, reader = private / "sender.session", private / "reader.session"
    sender_key = snapshot_session(sender, dest / "userbot_session.session")
    if sender_key == snapshot_session(reader, reader_copy):
        raise RuntimeError("Reader and sender must not share authorization")
    check_empty(dest)


def verified_account(db_path: Path) -> int:
    with closing(connect_ro(db_path)) as db:
        rows = db.execute("SELECT id,user_id FROM tg_accounts WHERE is_active=1 AND is_default=1").fetchall()
    if len(rows) != 1 or str(rows[0][1]) != os.environ.get("E2E_SENDER") or not rows[0][1]:
        raise RuntimeError("Unexpected test sender")
    return rows[0][0]
