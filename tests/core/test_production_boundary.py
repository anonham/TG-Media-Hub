"""Ordinary CI never needs a Telegram session or a container daemon."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from e2e_live.harness import env_gate, server_proc

ROOT = Path(__file__).resolve().parents[2]


def test_build_context_and_runtime_allowlist():
    docker = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    context = (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
    assert context[1] == "**"
    assert {
        "!app/**/*.py",
        "!app/assets/placeholder_poster.jpg",
        "app/core/e2e_compare.py",
        "**/__tests__/**",
        "**/.env*",
    } <= set(context)
    assert not any(line.startswith(("!scripts", "!tests", "!private")) for line in context)
    copies = [line for line in docker.splitlines() if line.startswith("COPY ") and "--from" not in line]
    assert copies == [
        "COPY frontend/package.json frontend/pnpm-lock.yaml frontend/pnpm-workspace.yaml ./",
        "COPY frontend/index.html frontend/vite.config.js frontend/tsconfig.json ./",
        "COPY frontend/public/manifest.webmanifest ./public/",
        "COPY frontend/src/ ./src/",
        "COPY pyproject.toml uv.lock ./",
        "COPY run.py LICENSE /app/",
        "COPY app/ /app/app/",
    ]
    for required in (
        "uv export --frozen --no-dev",
        "/out/bin/ffmpeg /out/bin/ffprobe",
        "/usr/local/bin/pikpak",
        "/build/static /app/static",
        "USER 65532:65532",
        "--chown=65532:65532 /runtime-dirs /app",
    ):
        assert required in docker


def test_conflicting_configuration_isolated_before_import(tmp_path, monkeypatch):
    app = tmp_path / "app"
    app.mkdir()
    (app / "config.py").write_bytes((ROOT / "app/config.py").read_bytes())
    (tmp_path / ".env").write_text(
        "TG_API_ID=999\nTEST_CHANNEL_LINK=business\nTEST_SAMPLE_FOLDER=private\n", encoding="utf-8"
    )
    template = tmp_path / "tests/e2e_live/.env"
    template.parent.mkdir(parents=True)
    template.write_text("E2E_TG_API_ID=2\nTEST_SAMPLE_FOLDER=test\n", encoding="utf-8")
    monkeypatch.setenv("TG_API_HASH", "business-secret")
    monkeypatch.setenv("PIKPAK_TOKEN", "business-token")
    for key, value in env_gate.load_config(template).items():
        monkeypatch.setenv(key, value)
    assert not env_gate.target_chat()
    assert env_gate.sample_dir() == Path("test")
    assert not env_gate.is_enabled()
    child = server_proc.child_env(tmp_path / "scratch", 1234, "127.0.0.1")
    assert not child["DEFAULT_TARGET_CHANNEL"]
    assert not child["TG_API_HASH"] and not child["PIKPAK_TOKEN"]
    probe = "from app.config import settings as s; import os; print(s.API_ID, os.getenv('TEST_CHANNEL_LINK'))"
    for env, expected in [(env_gate.isolated_env(), "999 business"), (child, "2 None")]:
        assert (
            subprocess.check_output([sys.executable, "-c", probe], cwd=tmp_path, env=env, text=True).strip() == expected
        )
    assert not os.environ.get("TEST_CHANNEL_LINK")


@pytest.mark.parametrize(
    "line", ["TG_API_ID=1", "E2E_LIVE=1", "E2E_MAX_BYTES=-1", "TEST_CHANNEL_LINK=a\nTEST_CHANNEL_LINK=b"]
)
def test_reject_bad_test_config(tmp_path, line):
    config = tmp_path / ".env"
    config.write_text(line, encoding="utf-8")
    with pytest.raises(ValueError, match=r"required|Select|limits|Unknown|E2E_MAX_BYTES"):
        env_gate.load_config(config)


def test_persistent_resume_and_history_rejected_before_spawn(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing
    from unittest.mock import Mock

    from e2e_live.harness import scratch_env

    dest = tmp_path / "scratch"
    scratch_env.new_database(dest)
    start = Mock()
    monkeypatch.setattr(subprocess, "Popen", start)
    server = server_proc.LiveServer(dest, 8500, "127.0.0.1")
    with closing(sqlite3.connect(dest / "tg_service.db")) as db:
        db.execute("UPDATE system_settings SET value='true' WHERE key='auto_resume_tasks_on_startup'")
        db.executemany(
            "INSERT INTO task_queue(id,status,task_type,created_at,updated_at) VALUES(?,?,'publish',0,0)",
            [(state, state) for state in ("queued", "pending", "running")],
        )
        db.commit()
        with pytest.raises(RuntimeError, match="Historical"):
            server.start()
        db.execute("DELETE FROM task_queue")
        db.commit()
        with pytest.raises(RuntimeError, match="auto-resume"):
            server.start()
    start.assert_not_called()


def test_layer_inventory_rejects_private_and_offline_files():
    from scripts.check_production import _allowed

    assert _allowed("app/app/core/e2e_capture.py")
    assert _allowed("app/app/assets/placeholder_poster.jpg")
    for path in (
        "app/scripts/benchmarks/bench_upload_speed.py",
        "app/scripts/e2e_compare.py",
        "app/app/core/e2e_compare.py",
        "app/app/core/__pycache__/e2e_compare.cpython-312.pyc",
        "app/tests/control.py",
        "app/data/a.session",
        "app/.env",
        "app/pyproject.toml",
    ):
        assert not _allowed(path)


def test_exclusive_test_seeds_and_no_attach(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing

    from e2e_live.harness import scratch_env

    monkeypatch.setattr(env_gate, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    dest = tmp_path / "tests/tmp/isolated"
    target = "-1001234567890"
    monkeypatch.setenv("E2E_LIVE_BASE_URL", "http://127.0.0.1")
    with pytest.raises(RuntimeError, match="Attach"), scratch_env.managed_scratch(dest, target):
        pytest.fail("unexpected attach")
    monkeypatch.delenv("E2E_LIVE_BASE_URL")
    with pytest.raises(RuntimeError, match="credentials"), scratch_env.managed_scratch(dest, target):
        pytest.fail("unexpected seed access")
    for key in ("E2E_TG_API_ID", "E2E_TG_API_HASH", "E2E_TG_BOT_TOKENS", "E2E_SENDER"):
        monkeypatch.setenv(key, "1")
    private = tmp_path / "tests/e2e_live/private"
    private.mkdir(parents=True, mode=0o700)
    for name in ("sender", "reader"):
        (private / f"{name}.session").touch(mode=0o600)
        with closing(sqlite3.connect(private / f"{name}.session")) as db, db:
            db.execute("CREATE TABLE sessions(auth_key BLOB)")
            db.execute("INSERT INTO sessions VALUES(?)", (name.encode(),))
    with scratch_env.managed_scratch(dest, target):
        scratch_env.check_empty(dest)
        with pytest.raises(FileExistsError), scratch_env.managed_scratch(dest.parent / "second", target):
            pytest.fail("lease already in use")
    assert not dest.exists()
    assert not (private / "sessions.lock").exists()
    original_copy = scratch_env.snapshot_session

    def fail_reader(source, output):
        if source.name == "reader.session":
            raise OSError("Reader copy failed")
        return original_copy(source, output)

    monkeypatch.setattr(scratch_env, "snapshot_session", fail_reader)
    with pytest.raises(OSError, match="Reader copy"), scratch_env.managed_scratch(dest, target):
        pytest.fail("unexpected successful setup")
    assert not dest.exists() and not (private / "sessions.lock").exists()
    assert (private / "sender.session").exists()
    monkeypatch.setenv("E2E_LIVE_FORWARD_TARGET", "https://t.me/c/1234567890/1")
    with pytest.raises(RuntimeError, match="Overlapping"), scratch_env.managed_scratch(dest, target):
        pytest.fail("overlapping channels")


def test_isolated_runtime_never_adopts_hardens_or_deletes_legacy_sessions(tmp_path, monkeypatch):
    from app import main
    from app.config import settings
    from app.core.client_manager import _remove_session_files_sync, _resolve_session_target_sync

    monkeypatch.setattr(settings, "BASE_DIR", str(tmp_path))
    legacy = tmp_path / "synthetic.session"
    legacy.write_bytes(b"fixture")
    secured = []
    monkeypatch.setattr(main, "secure_file_permissions", secured.append)
    main._harden_session_permissions_sync()
    assert str(legacy) not in secured
    assert _resolve_session_target_sync("synthetic.session") == str(Path(settings.DATA_DIR) / "synthetic")
    for relative in ("sub/synthetic.session", r"sub\synthetic.session", "../synthetic"):
        assert _resolve_session_target_sync(relative) == str(Path(settings.DATA_DIR) / "synthetic")
    _remove_session_files_sync(1, "synthetic.session")
    assert legacy.read_bytes() == b"fixture"
    monkeypatch.setattr(settings, "TG_RUNTIME_DIR", "")
    assert _resolve_session_target_sync("synthetic.session") == str(tmp_path / "synthetic")


@pytest.mark.parametrize(
    "target", ["@username", "https://example.org/t.me/c/1234567890", "-1000000000000", "-1009000000010", "1"]
)
def test_channel_scope(target):
    assert env_gate.require_channel("https://t.me/c/1234567890/3") == "-1001234567890"
    with pytest.raises(RuntimeError, match="target"):
        env_gate.require_channel(target)


def test_runtime_aliases_and_container_defaults(tmp_path):
    app = tmp_path / "app"
    app.mkdir()
    (app / "config.py").write_bytes((ROOT / "app/config.py").read_bytes())
    data = tmp_path / "data"
    data.mkdir()
    for name in ("tg_service.lock", "tg_service.db", "userbot_session.session"):
        (data / name).write_bytes(b"decoy")
    env = dict(env_gate.isolated_env(), PIKPAK_DIR="/app/data/.pikpak", PIKPAK_META_DIR="/app/data/upload_meta")
    for value in (".", "data", "scratch/../data/sub", "downloads", "static/runtime"):
        result = subprocess.run(
            [sys.executable, "-c", "import app.config"],
            cwd=tmp_path,
            env=dict(env, TG_RUNTIME_DIR=value),
            capture_output=True,
        )
        assert result.returncode and b"overlaps deployment" in result.stderr
    probe = """
from app.config import settings as s
from pathlib import Path
import os
dest = Path.cwd() / "scratch"
assert Path(s.LOCK_PATH).parent == Path(s.DB_PATH).parent == dest
assert Path(os.environ["PIKPAK_DIR"]) == dest / ".pikpak"
assert Path(s.PIKPAK_META_DIR) == dest / "upload_meta"
"""
    subprocess.run([sys.executable, "-c", probe], cwd=tmp_path, env=dict(env, TG_RUNTIME_DIR="scratch"), check=True)
    assert [path.read_bytes() for path in data.iterdir()] == [b"decoy"] * 3


def test_loader_probe_rejects_other_commands_and_network(tmp_path):
    from scripts.check_production import PROBE

    guard = PROBE.split("sys.addaudithook(offline)")[0]
    checks = """
sys.platform = 'linux'
offline('subprocess.Popen', ('/sbin/ldconfig', ['/sbin/ldconfig', '-p']))
for event,args in [
    ('subprocess.Popen', ('/sbin/ldconfig', ['/sbin/ldconfig'])),
    ('subprocess.Popen', ('/other', ['/sbin/ldconfig', '-p'])),
    ('socket.connect', (None, ('192.0.2.1', 443))),
    ('socket.getaddrinfo', ('example.invalid',))
]:
    try:
        offline(event, args)
    except RuntimeError:
        continue
    raise AssertionError(event)
"""
    subprocess.run([sys.executable, "-I", "-c", guard + checks], cwd=tmp_path, check=True)


def test_inventory_rejects_shared_files(tmp_path):
    from e2e_live.harness.receipts import Inventory

    path = tmp_path / "private" / "inventory.jsonl"
    Inventory().save(path)
    if os.name != "nt":
        assert path.parent.stat().st_mode & 0o077 == path.stat().st_mode & 0o077 == 0
        path.chmod(0o644)
        with pytest.raises(ValueError, match="Unsafe"):
            Inventory().save(path)
        path.chmod(0o600)
    os.link(path, tmp_path / "alias")
    with pytest.raises(ValueError, match="Unsafe"):
        Inventory().save(path)


@pytest.mark.parametrize(
    ("flag", "expected"), [("false", "0"), ("no", "0"), ("0", "0"), ("YES", "1"), ("true", "1"), ("1", "1")]
)
def test_test_config_comments_and_switches(tmp_path, flag, expected):
    cfg = tmp_path / ".env"
    cfg.write_text(
        f"E2E_UI_HEADLESS={flag} # browser\nE2E_MAX_BYTES=100 # limit\nTEST_SAMPLE_FOLDER='a # b' # comment\nE2E_TG_API_HASH=\"synthetic#hash\"\n",
        encoding="utf-8",
    )
    assert env_gate.load_config(cfg) == dict(
        E2E_UI_HEADLESS=expected, E2E_MAX_BYTES="100", TEST_SAMPLE_FOLDER="a # b", E2E_TG_API_HASH="synthetic#hash"
    )
    cfg.write_text("E2E_UI_HEADLESS='false' trailing", encoding="utf-8")
    with pytest.raises(ValueError, match="quoted"):
        env_gate.load_config(cfg)


@pytest.mark.parametrize("link", [b"0", b"1", b"2"])
def test_layer_rejects_links_even_after_valid_file(tmp_path, link):
    import io
    import json
    import tarfile

    from scripts.check_production import check_image

    def put(archive, name, data):
        file = tarfile.TarInfo(name)
        file.size = len(data)
        archive.addfile(file, io.BytesIO(data))

    layer = io.BytesIO()
    with tarfile.open(fileobj=layer, mode="w") as tar:
        put(tar, "app/run.py", b"")
        alias = tarfile.TarInfo("app" if link == b"0" else "app/run.py")
        alias.type = link
        alias.linkname = "other.py"
        tar.addfile(alias)
    path = tmp_path / "image.tar"
    with tarfile.open(path, "w") as archive:
        put(archive, "manifest.json", json.dumps([dict(Config="config", Layers=["layer.tar"])]).encode())
        put(archive, "config", json.dumps(dict(config=dict(User="65532:65532", Cmd=["python", "run.py"]))).encode())
        put(archive, "layer.tar", layer.getvalue())
    with pytest.raises(ValueError, match="Non-regular"):
        check_image(path)


@pytest.mark.parametrize(
    "name",
    [
        "downloads",
        "logs",
        "e2e_capture",
        "tg_service.db",
        "userbot_session.session",
        "tg_service.lock",
        "logs/app.log",
        ".pikpak/sub/token.bin",
        "upload_meta/task.meta",
        "e2e_capture/task/manifest.json",
        "logs/nested",
    ],
)
def test_runtime_child_alias(tmp_path, name):
    app = tmp_path / "app"
    app.mkdir()
    (app / "config.py").write_bytes((ROOT / "app/config.py").read_bytes())
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    target = tmp_path / "decoy"
    link = scratch / name
    link.parent.mkdir(parents=True, exist_ok=True)
    if "." in link.name:
        target.write_bytes(b"fixture")
        os.link(target, link)
    else:
        target.mkdir()
        if os.name == "nt":
            subprocess.run(
                [
                    "powershell.exe",
                    "-NoProfile",
                    "-Command",
                    "New-Item -ItemType Junction -Path scratch/"
                    + name
                    + " -Target (Resolve-Path decoy).Path | Out-Null",
                ],
                cwd=tmp_path,
                check=True,
            )
        else:
            link.symlink_to(target, target_is_directory=True)
    result = subprocess.run(
        [sys.executable, "-c", "import app.config"],
        cwd=tmp_path,
        env=dict(env_gate.isolated_env(), TG_RUNTIME_DIR="scratch"),
        capture_output=True,
    )
    assert result.returncode and b"Unsafe runtime" in result.stderr


def test_literal_windows_folder(tmp_path):
    cfg = tmp_path / "cfg"
    cfg.write_text("TEST_SAMPLE_FOLDER='C:\\Samples\\' # literal", encoding="utf-8")
    assert env_gate.load_config(cfg)["TEST_SAMPLE_FOLDER"] == "C:\\Samples\\"


def test_sync_new_evidence_parent(tmp_path, monkeypatch):
    from e2e_live.harness import evidence

    calls = []
    monkeypatch.setattr(evidence, "sync_dir", calls.append)
    path = tmp_path / "new" / "private" / "record"
    evidence.replace_record(path, {"test": True})
    assert calls == [path.parent.parent, tmp_path, path.parent]


@pytest.mark.skipif(os.name != "nt", reason="Windows ACL")
def test_shared_acl_rejected(tmp_path):
    from e2e_live.harness import evidence

    root = tmp_path / "private"
    evidence.private_dir(root)
    path = root / "ledger"
    evidence.append_record(path, {"test": 1})
    for entry in (path, root):
        subprocess.run(["icacls", str(entry), "/grant", "*S-1-1-0:R"], check=True, capture_output=True)
        with pytest.raises(ValueError, match="Unsafe"):
            evidence.append_record(path, {"test": 2})
    assert len(path.read_text().splitlines()) == 1


def test_runtime_restart_capture_override_and_lazy_download_checks(tmp_path):
    import runpy

    config = tmp_path / "app/config.py"
    config.parent.mkdir()
    config.write_bytes((ROOT / "app/config.py").read_bytes())
    from unittest.mock import patch

    override = tmp_path / "override"
    runtime = tmp_path / "runtime"
    with patch.dict(os.environ, env_gate.isolated_env() | {"E2E_CAPTURE_DIR": str(override)}, clear=True):
        normal = runpy.run_path(str(config))["settings"]
        assert str(override) == normal.E2E_CAPTURE_DIR
        os.environ["TG_RUNTIME_DIR"] = str(runtime)
        runpy.run_path(str(config))
        (runtime / "logs/app.log").write_text("fixture", encoding="utf8")
        target = runtime / "downloads/alias"
        decoy = tmp_path / "decoy"
        decoy.write_bytes(b"fixture")
        os.link(decoy, target)
        namespace = runpy.run_path(str(config))
        isolated = namespace["settings"]
        assert str(runtime / "e2e_capture") == isolated.E2E_CAPTURE_DIR
        with pytest.raises(ValueError, match="Unsafe runtime"):
            namespace["check_download_entry"](target)
        assert (runtime / "logs/app.log").read_text(encoding="utf8") == "fixture"


@pytest.mark.skipif(os.name == "nt", reason="POSIX FIFO")
def test_runtime_rejects_special_file(tmp_path):
    from app.config import _check_runtime_tree

    os.mkfifo(tmp_path / "pipe")
    with pytest.raises(ValueError, match="Unsafe runtime"):
        _check_runtime_tree(tmp_path)


def test_alias_rejected_before_download_and_storage_access(tmp_path, monkeypatch):
    from fastapi import HTTPException

    from app.config import settings
    from app.core.fast_telethon.download_engine import _prepare_download
    from app.services.storage_service import StorageService, validate_safe_path

    root = tmp_path / "downloads"
    root.mkdir()
    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(root))
    output = root / "file"
    external = tmp_path / "outside"
    external.write_bytes(b"untouched")
    os.link(external, root / "file.part")
    with pytest.raises(ValueError, match="Unsafe runtime"):
        _prepare_download(str(output))
    with pytest.raises(HTTPException) as exc:
        validate_safe_path("file.part")
    assert exc.value.status_code == 403
    (root / "file.meta").write_bytes(b"meta")
    assert StorageService.delete_files(["file.meta"])["skipped"]
    assert (root / "file.meta").exists() and external.read_bytes() == b"untouched"


def test_private_inputs_unchanged_when_rejected(tmp_path):
    from e2e_live.harness.evidence import private_dir, read_private_input
    from e2e_live.harness.scratch_env import snapshot_session

    root = tmp_path / "inputs"
    private_dir(root)
    for name, check in [
        (".env", read_private_input),
        ("sender.session", lambda source: snapshot_session(source, root / "copy")),
    ]:
        path = root / name
        path.touch(mode=0o600)
        read_private_input(path)
        if os.name == "nt":
            subprocess.run(["icacls", str(path), "/grant", "*S-1-1-0:R"], check=True, capture_output=True)
        else:
            path.chmod(0o644)
        for _ in range(2):
            with pytest.raises(ValueError, match="Unsafe"):
                check(path)


def test_replaced_private_input_rejected(tmp_path, monkeypatch):
    from e2e_live.harness import evidence

    path = tmp_path / "config"
    replacement = tmp_path / "other"
    for p in (path, replacement):
        p.touch(mode=0o600)
    original = evidence.check_file

    def swap(p):
        original(p)
        replacement.replace(p)

    monkeypatch.setattr(evidence, "check_file", swap)
    with pytest.raises(ValueError, match="replacement"):
        evidence.read_private_input(path)


@pytest.mark.parametrize("unsafe", ["part", "meta"])
def test_unsafe_sibling_never_authorizes_cleanup(tmp_path, monkeypatch, unsafe):
    from app.config import settings
    from app.services.storage_service import StorageService

    root = tmp_path / "downloads"
    root.mkdir()
    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(root))
    external = tmp_path / "other"
    external.write_bytes(b"keep")
    for suffix in ("part", "meta"):
        p = root / ("file." + suffix)
        if suffix == unsafe:
            os.link(external, p)
        else:
            p.write_bytes(b"keep")
    StorageService.scan_and_register()
    assert not StorageService.get_breakpoints()["items"]
    StorageService.clean_orphans()
    assert len(list(root.iterdir())) == 2


def test_checkpoint_parent_swap_during_save(tmp_path, monkeypatch):
    from app.config import settings
    from app.core import checkpoint_io

    directory = tmp_path / "downloads"
    directory.mkdir()
    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(directory))
    external = tmp_path / "outside"
    external.mkdir()
    moved = tmp_path / "moved"
    original = checkpoint_io.json.dump
    calls = []

    def swap(*args):
        calls.append(True)
        if os.name == "nt":
            with pytest.raises(PermissionError):
                directory.rename(moved)
        else:
            directory.rename(moved)
            directory.symlink_to(external, target_is_directory=True)
        return original(*args)

    monkeypatch.setattr(checkpoint_io.json, "dump", swap)
    checkpoint_io.save(directory / "file.meta", {"ok": True}, True)
    assert calls and not list(external.iterdir())
    actual = directory if os.name == "nt" else moved
    assert (actual / "file.meta").read_text() == '{"ok": true}'


def test_checkpoint_failure_retains_previous_metadata(tmp_path, monkeypatch):
    from app.config import settings
    from app.core import checkpoint_io

    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(tmp_path))
    meta = tmp_path / "file.meta"
    meta.write_bytes(b"previous")
    with pytest.raises(TypeError):
        checkpoint_io.save(meta, {"invalid": object()}, True)
    assert list(tmp_path.iterdir()) == [meta]
    assert meta.read_bytes() == b"previous"


def test_scan_uses_nofollow_snapshot(tmp_path, monkeypatch):
    from app.config import settings
    from app.services.storage_service import StorageService

    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(tmp_path))
    part = tmp_path / "file.part"
    part.write_bytes(b"part")
    from app.core import checkpoint_io

    original = checkpoint_io.os.stat
    calls = []

    def guarded(path, *args, **kwargs):
        if not isinstance(path, int) and Path(path).name == part.name:
            calls.append(kwargs.get("follow_symlinks", True))
        return original(path, *args, **kwargs)

    monkeypatch.setattr(checkpoint_io.os, "stat", guarded)
    assert StorageService.get_breakpoints()["items"][0]["part_size_bytes"] == 4

    assert calls == [False]


def test_private_config_limits(tmp_path):
    from e2e_live.harness.evidence import read_private_input

    config = tmp_path / "config"
    with pytest.raises(ValueError, match="Missing private test input"):
        read_private_input(config)
    config.touch(mode=0o600)
    config.write_bytes(b"x" * (1024 * 1024 + 1))
    with pytest.raises(ValueError, match="too large"):
        read_private_input(config)


def test_relative_publish_and_non_directory(tmp_path, monkeypatch):
    from app.config import check_download_entry, settings
    from app.core.fast_telethon.breakpoints import _finalize_download_files_sync

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(tmp_path))
    part = tmp_path / "video.part"
    part.write_bytes(b"video")
    _finalize_download_files_sync("video", str(part), None)
    assert (tmp_path / "video").read_bytes() == b"video"
    check_download_entry(tmp_path / "video/child")


@pytest.mark.parametrize("sync", [True, False])
def test_checkpoint_sync_order(tmp_path, monkeypatch, sync):
    import stat

    from app.config import settings
    from app.core import checkpoint_io

    monkeypatch.setattr(settings, "DOWNLOAD_DIR", str(tmp_path))
    events = []
    replace = os.replace

    def publish(*args, **kwargs):
        replace(*args, **kwargs)
        events.append("rename")

    def flush(fd):
        events.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")

    monkeypatch.setattr(os, "replace", publish)
    monkeypatch.setattr(os, "fsync", flush)
    checkpoint_io.save(tmp_path / "a.meta", {}, sync)
    expected = ["file", "rename"] if sync else ["rename"]
    if sync and os.name != "nt":
        expected.append("directory")
    assert events == expected
