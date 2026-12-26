"""Formal batch artifact contracts using a fake Docker daemon and synthetic leases."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from e2e_live.harness import env_gate, formal_artifact, scratch_env

from scripts import check_production

IMAGE = "sha256:" + "a" * 64
CONTAINER = "b" * 64
TAG = "tg-hub:testing"
TARGET = "-1001234567890"


def test_every_nodev_run_syncs_only_the_designated_environment(tmp_path, monkeypatch):
    venv = tmp_path / "nodev"
    python = formal_artifact.venv_python_path(venv)
    python.parent.mkdir(parents=True)
    python.touch()
    monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", "other")
    monkeypatch.setenv("UV_INEXACT", "1")
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.setenv("UV_CACHE_DIR", str(tmp_path / "cache"))
    sync = Mock()
    probe = Mock(return_value="3.12")
    monkeypatch.setattr(subprocess, "run", sync)
    monkeypatch.setattr(formal_artifact, "verify_nodev_python", probe)
    assert formal_artifact.prepare_nodev_venv(venv, repo_root=tmp_path) == (python, "3.12")
    cmd = sync.call_args.args[0]
    assert cmd[:2] == ["uv", "sync"] and {"--frozen", "--no-dev"} <= set(cmd)
    env = sync.call_args.kwargs["env"]
    assert env["UV_PROJECT_ENVIRONMENT"] == str(venv) and "UV_INEXACT" not in env
    assert env["UV_OFFLINE"] == "1"
    assert env["UV_CACHE_DIR"] == str(tmp_path / "cache")
    sync.side_effect = subprocess.CalledProcessError(1, cmd)
    with pytest.raises(subprocess.CalledProcessError):
        formal_artifact.prepare_nodev_venv(venv, repo_root=tmp_path)
    probe.assert_called_once_with(python)


class FakeDaemon:
    def __init__(self):
        self.calls = []
        self.faults = set()
        self.exists = False
        self.stdout = b"fMP4 part=1 result=ok source_B=10 sent_B=20 thumb_B=1\n"
        self.env = {}

    def __call__(self, cmd, **kwargs):
        assert cmd[0] == "docker"
        self.calls.append(cmd)
        op = cmd[1]
        if op == "create":
            self.exists = "delayed" not in self.faults
            self.env = kwargs["env"]
        if op == "logs":
            assert kwargs["stderr"] == subprocess.STDOUT
        if op == "stop":
            assert self.exists
        if op in self.faults:
            raise subprocess.TimeoutExpired(cmd, 1)
        if op == "rm":
            assert cmd[-1] == CONTAINER
            self.exists = False
        out = {
            "image": json.dumps(IMAGE),
            "create": CONTAINER,
            "start": CONTAINER,
            "stats": "10MiB / 5GiB",
            "logs": self.stdout,
            "ps": CONTAINER if self.exists else "",
            "save": "",
            "stop": "",
            "rm": "",
        }[op]
        return subprocess.CompletedProcess(cmd, 0, out, b"")


@pytest.fixture
def daemon(monkeypatch):
    fake = FakeDaemon()
    monkeypatch.setattr(subprocess, "run", fake)
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("DOCKER_HOST", "unix:///fake.sock")
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.setenv("E2E_BATCH_APPROVED", "1")
    monkeypatch.setenv("E2E_SENDER", "72")
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", TARGET)
    monkeypatch.setenv("E2E_TG_API_ID", "1")
    monkeypatch.setenv("E2E_TG_API_HASH", "synthetic-api-hash")
    monkeypatch.setenv("E2E_TG_BOT_TOKENS", "1:synthetic-bot")
    monkeypatch.setattr(formal_artifact, "_prepare_mount", lambda *_args: None)
    return fake


@pytest.fixture
def server(tmp_path, daemon):
    scratch = tmp_path / "isolated" / "runtime"
    scratch.parent.mkdir(mode=0o700)
    scratch_env.new_database(scratch)
    return formal_artifact.DockerCandidateServer(
        TAG, IMAGE, scratch, 18888, "127.0.0.1", feature_flags={"PIKPAK_FMP4_SPLIT_FANOUT": "3"}
    )


def test_local_image_id_is_both_audited_and_started_without_credentials_in_argv(tmp_path, server, daemon, monkeypatch):
    check = Mock()
    monkeypatch.setattr(check_production, "check_image", check)
    archive = tmp_path / "image.tar"
    assert formal_artifact.verify_docker_image_archive(TAG, archive) == IMAGE
    check.assert_called_once_with(archive)
    server.start()
    server.refresh_logs()
    assert server.log_path.read_bytes().count(daemon.stdout) == 1
    server.refresh_logs()
    assert server.log_path.read_bytes().count(daemon.stdout) == 1
    server.stop()
    server.stop()
    by_op = {cmd[1]: cmd for cmd in daemon.calls}
    assert by_op["save"][-1] == by_op["create"][-1] == IMAGE
    assert by_op["start"][-1] == by_op["stop"][-1] == by_op["rm"][-1] == CONTAINER
    assert "--user" not in by_op["create"]
    assert by_op["create"][by_op["create"].index("--mount") + 1] == f"type=bind,src={server.data_dir},dst=/app/data"
    assert "TG_API_HASH" in by_op["create"] and daemon.env["TG_API_HASH"] == "synthetic-api-hash"
    for key in ("TG_API_HASH", "TG_BOT_TOKENS", "API_KEY", "SECRET_KEY"):
        assert daemon.env[key] not in str(daemon.calls)
    assert not daemon.exists
    assert not (server.data_dir.parent / scratch_env.DOCKER_PENDING).exists()


def test_reject_remote_daemon_before_supplying_credentials(monkeypatch, server, daemon):
    monkeypatch.setenv("DOCKER_HOST", "tcp://example.invalid:2376")
    with pytest.raises(RuntimeError, match="local"):
        server.start()
    assert not daemon.calls


def test_selected_docker_context_pins_local_endpoint(monkeypatch):
    monkeypatch.setenv("DOCKER_HOST", "unix:///unused.sock")
    monkeypatch.setenv("DOCKER_CONTEXT", "desktop-linux")
    host = "npipe:////./pipe/dockerDesktopLinuxEngine"
    inspect = Mock(return_value=subprocess.CompletedProcess([], 0, host + "\n"))
    monkeypatch.setattr(subprocess, "run", inspect)
    env = formal_artifact._local_docker_env()
    assert env["DOCKER_HOST"] == host and "DOCKER_CONTEXT" not in env
    assert inspect.call_args.args[0][:3] == ["docker", "context", "inspect"]
    inspect.return_value.stdout = "ssh://example.invalid"
    with pytest.raises(RuntimeError, match="local"):
        formal_artifact._local_docker_env()


@pytest.mark.parametrize("op", ["create", "start"])
def test_unacknowledged_creation_or_start_removes_only_owned_container(server, daemon, op):
    daemon.faults.add(op)
    with pytest.raises(subprocess.TimeoutExpired):
        server.start()
    create = daemon.calls[0]
    label = create[create.index("--label") + 1]
    assert not daemon.exists
    assert daemon.calls[-2] == ["docker", "rm", "-f", CONTAINER]
    assert daemon.calls[-1][-1] == f"label={label}"


def test_create_timeout_keeps_lease_until_late_container_is_removed(server, daemon):
    daemon.faults.update({"create", "delayed"})
    marker = server.data_dir.parent / scratch_env.DOCKER_PENDING
    with pytest.raises(RuntimeError, match="creation unconfirmed"):
        server.start()
    assert marker.exists() and not any(cmd[1] == "rm" for cmd in daemon.calls)
    daemon.exists = True
    server.stop()
    assert not marker.exists() and not daemon.exists


@pytest.mark.parametrize("op", ["stats", "logs", "stop"])
def test_shutdown_diagnostics_cannot_prevent_removal(server, daemon, op):
    server.start()
    daemon.faults.add(op)
    if op == "stats":
        server.stop()
        assert any(cmd[1] == "stop" for cmd in daemon.calls)
    else:
        with pytest.raises(subprocess.TimeoutExpired):
            server.stop()
    assert not daemon.exists
    assert daemon.calls[-1][1] == "ps"


@pytest.mark.parametrize("op", ["rm", "ps"])
def test_daemon_must_confirm_removal_before_releasing_lease(server, daemon, op):
    server.start()
    daemon.faults.add(op)
    with pytest.raises((RuntimeError, subprocess.TimeoutExpired)):
        server.stop()
    marker = server.data_dir.parent / scratch_env.DOCKER_PENDING
    assert marker.exists()
    daemon.faults.clear()
    server.stop()
    assert not marker.exists() and not daemon.exists


def test_linux_runtime_acl_does_not_grant_group_or_world_access(tmp_path, monkeypatch):
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)
    session = runtime / "userbot_session.session"
    session.touch(mode=0o600)
    acl = Mock()
    monkeypatch.setattr(subprocess, "run", acl)
    formal_artifact._grant_runtime_access(runtime, 1000)
    specs = {Path(c.args[0][-1]): c.args[0][2] for c in acl.call_args_list}
    assert set(specs) == {runtime, session}
    assert "d:u:1000:rwx" in specs[runtime] and "d:u:65532:rwx" in specs[runtime]
    assert "u:65532:rw-" in specs[session]
    assert all("g::---" in spec and "o::---" in spec for spec in specs.values())
    acl.side_effect = FileNotFoundError
    with pytest.raises(RuntimeError, match="setfacl"):
        formal_artifact._grant_runtime_access(runtime, 1000)


@pytest.mark.parametrize("mapping", ["rootless", "userns"])
def test_mount_rejects_reader_or_unmapped_uid_before_changing_permissions(tmp_path, monkeypatch, mapping):
    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o700)
    reader = runtime / "reader.session-wal"
    reader.touch(mode=0o600)
    query = Mock(return_value=subprocess.CompletedProcess([], 0, json.dumps([f"name={mapping}"])))
    access = Mock()
    monkeypatch.setattr(formal_artifact, "_grant_runtime_access", access)
    monkeypatch.setattr(subprocess, "run", query)
    monkeypatch.setattr(formal_artifact, "os", SimpleNamespace(name="posix", geteuid=lambda: 1000))
    monkeypatch.setattr(formal_artifact, "sys", SimpleNamespace(platform="linux"))
    with pytest.raises(RuntimeError, match="without the reader"):
        formal_artifact._prepare_mount(runtime, {})
    query.assert_not_called()
    reader.unlink()
    with pytest.raises(RuntimeError, match="UID mapping"):
        formal_artifact._prepare_mount(runtime, {})
    access.assert_not_called()
    query.return_value.stdout = '["name=seccomp"]'
    formal_artifact._prepare_mount(runtime, {})
    access.assert_called_once_with(runtime, 1000)


@pytest.mark.parametrize("unconfirmed", [False, True])
def test_docker_reader_and_session_lease_stay_outside_bind_mount(tmp_path, monkeypatch, daemon, unconfirmed):
    monkeypatch.setattr(env_gate, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(env_gate, "keep_scratch", lambda: False)
    private = tmp_path / "tests/e2e_live/private"
    private.mkdir(mode=0o700, parents=True)
    for name in ("reader", "sender"):
        seed = private / f"{name}.session"
        seed.touch(mode=0o600)
        with closing(sqlite3.connect(seed)) as db, db:
            db.execute("CREATE TABLE sessions(auth_key BLOB)")
            db.execute("INSERT INTO sessions VALUES(?)", (name.encode(),))
    dest = tmp_path / "tests/tmp/docker"

    def use_lease():
        with scratch_env.managed_scratch(dest, TARGET, separate_reader=True) as runtime:
            assert runtime == dest / "runtime" and not (runtime / "reader.session").exists()
            assert scratch_env.reader_session(runtime) == dest / "reader.session"
            assert scratch_env.is_leased_session(runtime / "userbot_session.session")
            if unconfirmed:
                (dest / scratch_env.DOCKER_PENDING).touch()

    if unconfirmed:
        with pytest.raises(RuntimeError, match="removal unconfirmed"):
            use_lease()
    else:
        use_lease()
    assert not scratch_env.is_leased_session(dest / "reader.session")
    assert (private / "sessions.lock").exists() == dest.exists() == unconfirmed
