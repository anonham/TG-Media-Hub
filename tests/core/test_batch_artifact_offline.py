"""Formal batch artifact contracts using a fake Docker daemon and synthetic leases."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from e2e_live.harness import db_readonly, env_gate, formal_artifact, publish_submission, scratch_env, service_arm
from e2e_live.harness.delivery_journal import Trials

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
        self.daemon_id = "daemon-1"
        self.database = None
        self.run_local = subprocess.run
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
            if "disconnected" in self.faults:
                raise subprocess.CalledProcessError(1, cmd)
        if op == "logs":
            assert kwargs["stderr"] == subprocess.STDOUT
        if op == "stop":
            assert self.exists
        if op in self.faults:
            raise subprocess.TimeoutExpired(cmd, 1)
        if op == "exec":
            assert cmd[2:8] == ["-i", CONTAINER, "python", "-I", "-B", "-c"]
            assert kwargs["env"]["DOCKER_HOST"] == "unix:///fake.sock"
            assert "TG_API_HASH" not in kwargs["env"]
            assert self.database is not None and self.exists
            # Run just the isolated query against a synthetic SQLite WAL. No Docker subprocess.
            script = cmd[-1].replace("file:/app/data/tg_service.db", self.database.as_uri())
            return self.run_local([sys.executable, *cmd[5:-1], script], **{**kwargs, "env": env_gate.isolated_env()})
        if op == "rm":
            assert cmd[-1] == CONTAINER
            self.exists = False
        out = {
            "info": self.daemon_id,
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
    create = next(cmd for cmd in daemon.calls if cmd[1] == "create")
    label = create[create.index("--label") + 1]
    assert not daemon.exists
    assert daemon.calls[-3] == ["docker", "rm", "-f", CONTAINER]
    assert daemon.calls[-2][-1] == f"label={label}"


@pytest.mark.parametrize("failure", ["create", "disconnected"])
def test_create_lost_response_keeps_lease_until_late_container_is_removed(server, daemon, failure):
    daemon.faults.update({failure, "delayed"})
    marker = server.data_dir.parent / scratch_env.DOCKER_PENDING
    with pytest.raises(RuntimeError, match="creation unconfirmed"):
        server.start()
    assert marker.exists() and not any(cmd[1] == "rm" for cmd in daemon.calls)
    pending = json.loads(marker.read_text())
    assert pending["endpoint"] == "unix:///fake.sock" and pending["daemon_id"] == "daemon-1"
    assert pending["phase"] == "creating" and pending["container_id"] is None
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
    assert [cmd[1] for cmd in daemon.calls[-2:]] == ["ps", "info"]


@pytest.mark.parametrize("op", ["rm", "ps"])
def test_daemon_must_confirm_removal_before_releasing_lease(server, daemon, op):
    server.start()
    daemon.faults.add(op)
    with pytest.raises((RuntimeError, subprocess.TimeoutExpired)):
        server.stop()
    marker = server.data_dir.parent / scratch_env.DOCKER_PENDING
    assert marker.exists()
    pending = json.loads(marker.read_text())
    assert pending["phase"] == "removing" and pending["container_id"] == CONTAINER
    daemon.faults.clear()
    server.stop()
    assert not marker.exists() and not daemon.exists


def test_private_marker_pins_daemon_before_create_and_id_before_start(server, daemon, monkeypatch):
    recorded = []
    write = formal_artifact.evidence.replace_record

    def observe(path, record):
        write(path, record)
        recorded.append((json.loads(path.read_text()), [cmd[1] for cmd in daemon.calls]))

    monkeypatch.setattr(formal_artifact.evidence, "replace_record", observe)
    server.start()
    creating, created, running = recorded
    assert "create" not in creating[1] and creating[0]["container_id"] is None
    assert "create" in created[1] and "start" not in created[1] and created[0]["phase"] == "created"
    assert created[0]["container_id"] == CONTAINER
    assert running[0] == dict(
        endpoint="unix:///fake.sock",
        daemon_id="daemon-1",
        name=server.container_name,
        label=server._owner,
        phase="running",
        container_id=CONTAINER,
    )
    assert "synthetic-api-hash" not in str(recorded)
    daemon.daemon_id = "different-daemon"
    with pytest.raises(RuntimeError, match="daemon changed"):
        server.stop()
    assert not any(cmd[1] in ("stop", "rm") for cmd in daemon.calls)
    assert server._marker.exists()
    daemon.daemon_id = "daemon-1"
    server.stop()
    assert not server._marker.exists()


def test_empty_listing_on_replaced_daemon_cannot_release_lease(server, daemon, monkeypatch):
    server.start()
    query = server._owned_container

    def switch_after_listing():
        result = query()
        daemon.daemon_id = "different-daemon"
        return result

    monkeypatch.setattr(server, "_owned_container", switch_after_listing)
    with pytest.raises(RuntimeError, match="daemon changed"):
        server.stop()
    assert not daemon.exists and server._marker.exists()
    monkeypatch.setattr(server, "_owned_container", query)
    daemon.daemon_id = "daemon-1"
    server.stop()
    assert not server._marker.exists()


def test_running_docker_reads_own_wal_for_readiness_budget_and_binding(tmp_path, server, daemon, monkeypatch):
    daemon.database = tmp_path / "container.db"
    host_db = server.data_dir / "tg_service.db"
    server.start()
    monkeypatch.setattr(formal_artifact.server_proc, "_probe_ready", lambda *_args, **_kwargs: True)
    monkeypatch.setattr(db_readonly, "connect_ro", Mock(side_effect=PermissionError("no host WAL access")))
    sample = dict(file_id="sample", name="video.mp4", size_bytes=100)
    payload = dict(account_id=1, remote_files=[sample], target_channel=TARGET)
    with closing(sqlite3.connect(daemon.database)) as db:
        db.executescript(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
            "CREATE TABLE tg_accounts(id,user_id,is_premium,is_default,is_active);"
            "CREATE TABLE task_queue(id,params_json,task_type,account_id);"
            "INSERT INTO tg_accounts VALUES(1,72,1,1,1);"
        )
        assert daemon.database.with_suffix(".db-wal").exists()
        server.wait_ready()
        account = scratch_env.verified_account(host_db, read_rows=server.read_rows)
        cfg = SimpleNamespace(budget=Mock())
        flags = {"PIKPAK_FMP4_SPLIT_FANOUT": "3", "PIKPAK_FMP4_STAGING": "false"}
        limit, _ = service_arm._reserve_batch_sources(
            cfg, server, host_db, account, [sample], flags, read_rows=server.read_rows
        )
        assert limit == int(server.child_env_snapshot["PREMIUM_MAX_FILE_SIZE_MB"])

        def post(*args, **kwargs):
            db.execute("INSERT INTO task_queue VALUES('task',?,'pikpak_publish',1)", (json.dumps(payload),))
            db.commit()
            return Mock(json=lambda: {"task_id": "task"})

        trials = Trials(tmp_path, host_db, TARGET, 72)
        trial = publish_submission.submit(
            SimpleNamespace(post=post),
            server,
            trials,
            100,
            payload,
            SimpleNamespace(remaining=lambda: 10),
            read_rows=server.read_rows,
        )
        assert trial.scope.task == "task" and trial.db == host_db
        with pytest.raises(ValueError, match="SELECT"):
            server.read_rows(host_db, "DELETE FROM task_queue")
        with pytest.raises(RuntimeError, match="active Docker"):
            server.read_rows(daemon.database, "SELECT 1")
        assert server.read_rows(host_db, "SELECT * FROM pragma_query_only") == [(1,)]
        monkeypatch.setenv("E2E_SENDER", "73")
        with pytest.raises(RuntimeError, match="Unexpected test sender"):
            server.wait_ready()
    server.stop()
    with pytest.raises(RuntimeError, match="active Docker"):
        server.read_rows(host_db, "SELECT 1")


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
