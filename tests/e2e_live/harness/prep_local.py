"""Local-only preparation. No client imports, deployment discovery or implicit dotenv loading."""

import os
import re
import sqlite3
import stat
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from . import env_gate
from .evidence import check_directory, check_file, open_private_input, read_private_input, sync_dir


class PrepError(Exception):
    """Only fixed, credential-free diagnostics may be printed by the CLI."""


def safe_path(path: Path, *, directory=False) -> Path:
    path = path.absolute()
    if path.drive.startswith("\\\\") or ".." in path.parts or path.resolve() != path or path.is_symlink():
        raise PrepError("Refusing an alias or traversal")
    if path.exists():
        info = path.lstat()
        if directory and not stat.S_ISDIR(info.st_mode):
            raise PrepError("Expected a dedicated directory")
        if not directory and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1):
            raise PrepError("Expected a single regular file")
    return path


def test_root(path: Path) -> Path:
    root = safe_path(path, directory=True)
    if root != env_gate.REPO_ROOT / "tests/e2e_live" or not root.is_dir():
        raise PrepError("Specify this checkout's tests/e2e_live directory")
    return root


def restrict(path: Path):
    if os.name == "nt":
        from .windows_acl import restrict_acl

        restrict_acl(path)
    else:
        path.chmod(0o700 if path.is_dir() else 0o600)


def directories(root):
    return root / "private", root.parent / "tmp", root.parent / ".tmp"


def sessions(root):
    return tuple(root / "private" / f"{name}.session" for name in ("sender", "reader"))


def check_lease(root):
    if os.path.lexists(root / "private/sessions.lock"):
        raise PrepError("Session lease present. Check ownership before proceeding")


@contextmanager
def lease(root):
    lock = root / "private/sessions.lock"
    lock.touch(mode=0o600, exist_ok=False)
    try:
        yield
    finally:
        lock.unlink()


def fix_acl(root, *, apply):
    dirs = directories(root)
    for folder in dirs:
        safe_path(folder, directory=True)
    check_lease(root)
    files = [safe_path(p) for p in (*sessions(root), root / ".env")]
    if apply:
        for folder in dirs:
            created = not folder.exists()
            folder.mkdir(mode=0o700, exist_ok=True)
            restrict(folder)
            check_directory(folder)
            if created:
                sync_dir(folder.parent)
        for path in files:
            if path.exists():
                restrict(path)
                check_file(path)
    return {"directories": len(dirs), "existing_files": sum(p.exists() for p in files), "applied": apply}


def read_config(path):
    return env_gate.parse_config(read_private_input(safe_path(path)).decode("utf-8"))


def channels(config):
    target = env_gate.require_channel(config.get("E2E_LIVE_TARGET_CHAT", ""))
    peers = [target]
    peers.extend(
        env_gate.require_channel(config[key])
        for key in ("E2E_STAGE_CHANNEL", "E2E_LIVE_FORWARD_TARGET")
        if config.get(key)
    )
    if len(peers) != len(set(peers)):
        raise PrepError("Overlapping test channels")
    if any(config.get(k) for k in ("E2E_LIVE_BASE_URL", "E2E_UI_BASE_URL", "E2E_UI_BACKEND_URL", "E2E_SCENARIO")):
        raise PrepError("Attach and offline scenario files are not live configurations")
    return peers[:2] if config.get("E2E_STAGE_CHANNEL") else peers[:1]


def remote_parts(path: str) -> list[str]:
    parts = path.split("/")
    if (
        parts[0]
        or len(parts) < 2
        or any(not part.strip() or part in {".", ".."} or "\\" in part or not part.isprintable() for part in parts[1:])
    ):
        raise PrepError("Use an absolute, dedicated non-root remote directory")
    return parts[1:]


def _session(path: Path, phone: str = ""):
    safe_path(path)
    if any(os.path.lexists(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal")):
        raise PrepError("Session has SQLite sidecars. Close its owner first")
    if os.name == "nt":
        from .windows_acl import check_closed

        check_closed(path)
    # SQLite's immutable reader cannot create journals or SHM files. Never migrate a live session.
    with open_private_input(path) as stream:
        if os.name != "nt":
            import fcntl

            fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.lockf(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            rows = db.execute("SELECT auth_key FROM sessions LIMIT 2").fetchall()
            if len(rows) != 1 or not isinstance(rows[0][0], bytes) or not rows[0][0]:
                raise PrepError("Missing or ambiguous session authorization")
            sender = None
            if phone:
                matches = db.execute(
                    "SELECT id FROM entities WHERE phone=? AND id>0 LIMIT 2", (phone.lstrip("+"),)
                ).fetchall()
                if len(matches) != 1:
                    raise PrepError("No unique cached phone match. Supply the verified sender ID")
                sender = str(matches[0][0])
            if not os.path.samestat(path.lstat(), os.fstat(stream.fileno())):
                raise PrepError("Session changed")
            return rows[0][0], sender


def check_sessions(paths, phone=""):
    sender, reader = paths
    first, identity = _session(sender, phone)
    if first == _session(reader)[0]:
        raise PrepError("Sender and reader share authorization")
    return identity


def doctor(root):
    for folder in directories(root):
        check_directory(safe_path(folder, directory=True))
    check_lease(root)
    config = read_config(root / ".env")
    channels(config)
    if not all(re.fullmatch("[1-9][0-9]{0,17}", config.get(k, "")) for k in ("E2E_SENDER", "E2E_TG_API_ID")) or not all(
        config.get(k) for k in ("E2E_TG_API_HASH", "E2E_TG_BOT_TOKENS")
    ):
        raise PrepError("Missing dedicated sender, API credentials or bot pool")
    if remote := config.get("E2E_LIVE_PIKPAK_REMOTE_DIR"):
        remote_parts(remote)
    check_sessions(sessions(root))
    check_lease(root)
    return config


def _new_file(path, content):
    # Write only inside the already-private directory. Hard-link publication is
    # atomic and, unlike replace(), cannot overwrite a concurrently created .env.
    published = False
    try:
        with tempfile.TemporaryDirectory(dir=path.parent / "private") as tmp:
            stage = Path(tmp) / "config"
            stage.touch(mode=0o600, exist_ok=False)
            check_file(stage)
            with stage.open("wb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            os.link(stage, path)
            published = True
        sync_dir(path.parent)
        check_file(path)
    except BaseException:
        if published:
            path.unlink(missing_ok=True)
        raise


def init_env(root, args):
    private = root / "private"
    safe_path(private, directory=True)
    check_lease(root)
    config_path = root / ".env"
    destinations = sessions(root)
    if any(os.path.lexists(p) for p in (*destinations, config_path)):
        raise PrepError("Refusing to overwrite existing test inputs")
    sources = []
    for source in (args.sender_session, args.reader_session):
        path = source.absolute()
        if (
            path.suffix != ".session"
            or "data" in (part.lower() for part in path.parts)
            or (path.is_relative_to(env_gate.REPO_ROOT) and not path.is_relative_to(private))
        ):
            raise PrepError("Use explicit, closed test sessions outside the checkout or in private/")
        sources.append(safe_path(path))
    text, cached = _render_env(args, private, sources)
    if args.apply:
        created = not private.exists()
        if created:
            private.mkdir(mode=0o700)
            restrict(private)
        check_directory(private)
        if created:
            sync_dir(root)
        with lease(root):
            _install(sources, destinations, config_path, text)
    return {"applied": args.apply, "sender_from_cache": bool(cached), "credentials_supplied": bool(args.settings)}


def _render_env(args, private, sources):
    config = {}
    if args.settings:
        if args.settings.absolute().parent != private or args.settings.suffix != ".env":
            raise PrepError("Only an explicit private/*.env bootstrap file is accepted")
        config = read_config(args.settings)
        if set(config) - {
            "E2E_TG_API_ID",
            "E2E_TG_API_HASH",
            "E2E_TG_BOT_TOKENS",
            "E2E_TG_DEFAULT_PHONE",
            "E2E_PIKPAK_TOKEN",
        }:
            raise PrepError("Bootstrap settings may only supply test credentials")
    phone = config.get("E2E_TG_DEFAULT_PHONE", "") if not args.sender else ""
    if not (phone or args.sender):
        raise PrepError("Supply --sender or a test phone for offline cache lookup")
    cached = check_sessions(sources, phone)
    sender = args.sender or cached
    if not re.fullmatch("[1-9][0-9]{0,17}", sender or ""):
        raise PrepError("Invalid sender")
    config.update(E2E_SENDER=sender, E2E_LIVE_TARGET_CHAT=env_gate.require_channel(args.target))
    if args.stage:
        config["E2E_STAGE_CHANNEL"] = env_gate.require_channel(args.stage)
    if args.remote_dir:
        remote_parts(args.remote_dir)
        config["E2E_LIVE_PIKPAK_REMOTE_DIR"] = args.remote_dir
    channels(config)
    text = "".join(f"{k}='{v}'\n" for k, v in config.items())
    text += "".join(
        f"{key}=\n"
        for key in ("E2E_TG_API_ID", "E2E_TG_API_HASH", "E2E_TG_DEFAULT_PHONE", "E2E_TG_BOT_TOKENS", "E2E_PIKPAK_TOKEN")
        if key not in config
    )
    if env_gate.parse_config(text) != config:
        raise PrepError("Settings do not round-trip")
    return text, cached


def _install(sources, destinations, config_path, text):
    # Same filesystem only. Link before unlink to avoid replacing existing inputs.
    linked = []
    try:
        for src, dst in zip(sources, destinations, strict=True):
            os.link(src, dst)
            linked.append(dst)
        sync_dir(destinations[0].parent)
        _new_file(config_path, text.encode())
    except BaseException:
        for dst in linked:
            dst.unlink(missing_ok=True)
        raise
    for src, dst in zip(sources, destinations, strict=True):
        if not src.samefile(dst):
            raise PrepError("Session changed during move")
        src.unlink()
        sync_dir(src.parent)
        check_file(dst)
