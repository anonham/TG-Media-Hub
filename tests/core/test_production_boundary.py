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
    private.mkdir(parents=True)
    for name in ("sender", "reader"):
        with closing(sqlite3.connect(private / f"{name}.session")) as db, db:
            db.execute("CREATE TABLE sessions(auth_key BLOB)")
            db.execute("INSERT INTO sessions VALUES(?)", (name.encode(),))
    with scratch_env.managed_scratch(dest, target):
        scratch_env.check_empty(dest)
        with pytest.raises(FileExistsError), scratch_env.managed_scratch(dest.parent / "second", target):
            pytest.fail("lease already in use")
    assert not dest.exists()
    assert not (private / "sessions.lock").exists()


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
    _remove_session_files_sync(1, "synthetic.session")
    assert legacy.read_bytes() == b"fixture"
    monkeypatch.setattr(settings, "TG_RUNTIME_DIR", "")
    assert _resolve_session_target_sync("synthetic.session") == str(tmp_path / "synthetic")
