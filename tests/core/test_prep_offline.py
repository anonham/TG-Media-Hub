"""All inputs, including session databases and remote responses, are synthetic."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import pytest
from e2e_live import prep
from e2e_live.harness import env_gate, prep_local, prep_probes, synthetic_media
from e2e_live.harness.evidence import check_directory, check_file

TARGET = "-1001234567890"
STAGE = "-1001234567891"


@pytest.fixture
def root(tmp_path, monkeypatch):
    checkout = tmp_path / "checkout"
    path = checkout / "tests/e2e_live"
    path.mkdir(parents=True)
    monkeypatch.setattr(env_gate, "REPO_ROOT", checkout)
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: pytest.fail("unexpected subprocess"))
    return path


def cli(root, cmd, *args):
    return prep.main([cmd, "--root", str(root), *map(str, args)])


def seed(path, key):
    path.touch(mode=0o600)
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(
            "CREATE TABLE sessions(auth_key BLOB); CREATE TABLE entities(id INTEGER,phone INTEGER); INSERT INTO entities VALUES(72,123456);"
        )
        db.execute("INSERT INTO sessions VALUES(?)", (key,))


def bootstrap(root):
    assert cli(root, "fix-acl", "--apply") == 0
    private = root / "private"
    sender, reader = private / "first.session", private / "second.session"
    seed(sender, b"first")
    seed(reader, b"second")
    settings = private / "seed.env"
    settings.touch(mode=0o600)
    settings.write_text(
        "E2E_TG_API_ID=1\nE2E_TG_API_HASH='synthetic#hash'\nE2E_TG_DEFAULT_PHONE=+123456\nE2E_TG_BOT_TOKENS=1:dummy\nE2E_PIKPAK_TOKEN=fake\n",
        encoding="utf8",
    )
    return [
        "--settings",
        settings,
        "--target",
        TARGET,
        "--stage",
        STAGE,
        "--sender-session",
        sender,
        "--reader-session",
        reader,
        "--remote-dir",
        "/synthetic",
    ]


def test_local_prep_round_trip_no_overwrite_or_secret_output(root, capsys):
    assert cli(root, "fix-acl") == 0 and not list(root.iterdir())
    args = bootstrap(root)
    assert cli(root, "init-env", *args) == 0
    assert not (root / ".env").exists() and args[7].exists()
    assert cli(root, "init-env", *args, "--apply") == 0
    assert not args[7].exists() and not args[9].exists()
    assert prep_local.read_config(root / ".env")["E2E_SENDER"] == "72"
    files = [root / ".env", *prep_local.sessions(root)]
    before = [p.read_bytes() for p in files]
    assert cli(root, "doctor") == 0
    assert cli(root, "init-env", *args, "--apply") == 2
    assert [p.read_bytes() for p in files] == before
    out, err = capsys.readouterr()
    assert all(s not in out + err for s in (TARGET, STAGE, "synthetic#hash", "123456", "1:dummy", str(root)))


@pytest.mark.parametrize(
    "obstacle", ["-wal", "-shm", "-journal", "shared", "overlap", "lock", "duplicate", "malformed"]
)
def test_doctor_closed_seeds_only(root, obstacle):
    assert cli(root, "init-env", *bootstrap(root), "--apply") == 0
    sender, reader = prep_local.sessions(root)
    env = root / ".env"
    if obstacle.startswith("-"):
        Path(str(sender) + obstacle).touch()
    elif obstacle == "shared":
        reader.write_bytes(sender.read_bytes())
    elif obstacle == "lock":
        (root / "private/sessions.lock").touch()
    elif obstacle == "overlap":
        env.write_text(env.read_text().replace(STAGE, "https://t.me/c/1234567890/3"))
    else:
        with env.open("a") as stream:
            stream.write("E2E_SENDER=72\n" if obstacle == "duplicate" else "E2E_LIVE=1\n")
    assert cli(root, "doctor") == 2


def test_reject_foreign_paths_and_hardlinks(root, tmp_path):
    args = bootstrap(root)
    outside = tmp_path / "decoy"
    outside.write_text("leave unchanged")
    os.link(outside, root / ".env")
    assert cli(root, "fix-acl", "--apply") == 2
    assert cli(tmp_path, "fix-acl", "--apply") == 2
    assert cli(root, "doctor") == 2
    (root / ".env").unlink()
    args[7] = root.parents[1] / "data/sender.session"
    assert cli(root, "init-env", *args, "--apply") == 2
    assert outside.read_text() == "leave unchanged"
    assert not (root / ".env").exists()


def test_repair_permissions_and_recheck(root):
    assert cli(root, "init-env", *bootstrap(root), "--apply") == 0
    path = root / ".env"
    if os.name == "nt":
        with subprocess.Popen(["icacls", str(path), "/grant", "*S-1-1-0:R"], stdout=subprocess.DEVNULL) as proc:
            assert proc.wait() == 0
    else:
        path.chmod(0o644)
    assert cli(root, "doctor") == 2
    assert cli(root, "fix-acl", "--apply") == 0
    check_file(path)
    for folder in prep_local.directories(root):
        check_directory(folder)
    assert cli(root, "doctor") == 0


@pytest.mark.parametrize("blocker", ["CI", "PYTEST_XDIST_WORKER", "E2E_LIVE", "E2E_PREP_DOCTOR_APPROVED"])
def test_online_requires_process_approval_before_read(root, monkeypatch, blocker):
    for k in ("CI", "PYTEST_XDIST_WORKER"):
        monkeypatch.delenv(k, raising=False)
    for k in ("E2E_LIVE", "E2E_PREP_DOCTOR_APPROVED"):
        monkeypatch.setenv(k, "1")
    monkeypatch.setenv(blocker, "1" if blocker in ("CI", "PYTEST_XDIST_WORKER") else "")
    monkeypatch.setattr(prep_local, "doctor", lambda _: pytest.fail("unexpected config read"))
    assert cli(root, "doctor", "--online", "--sample", "x.mp4") == 2
    assert (
        cli(root, "make-sample", "--profile", "recovery", "--output-dir", root.parent / "tmp", "--apply", "--upload")
        == 2
    )


def test_doctor_probes_use_only_copies_and_isolated_cli(root, monkeypatch, capsys):
    import telethon

    args = bootstrap(root)
    assert cli(root, "init-env", *args, "--apply") == 0
    for k in ("CI", "PYTEST_XDIST_WORKER"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("E2E_LIVE", "1")
    monkeypatch.setenv("E2E_PREP_DOCTOR_APPROVED", "1")
    monkeypatch.setenv("PIKPAK_CREDENTIALS", "forbidden")
    clients = []

    def client(path, *a, **kw):
        assert Path(path) not in prep_local.sessions(root)
        assert not clients or clients[-1].disconnect.await_count == 1
        obj = AsyncMock()
        obj.get_me.return_value = NS(id=72)
        obj.get_entity.side_effect = lambda peer: NS(
            id=int(str(peer)[4:]), broadcast=True, username=None, noforwards=False
        )
        obj.get_permissions.return_value = NS(post_messages=True, edit_messages=True, delete_messages=True)
        clients.append(obj)
        return obj

    monkeypatch.setattr(telethon, "TelegramClient", client)
    dirs = []

    def fake_cli(env, *args, **kwargs):
        assert env["PIKPAK_TOKEN"] == "fake" and "PIKPAK_CREDENTIALS" not in env
        dirs.append(Path(env["PIKPAK_DIR"]))
        if args[0] == "auth":
            return dict(logged_in=True, user_id="synthetic")
        assert args[0] == "ls"
        if "-p" not in args:
            return dict(files=[dict(name="synthetic", kind="drive#folder", id="folder")])
        return dict(files=[dict(name="x.mp4", kind="drive#file", phase="PHASE_TYPE_COMPLETE")])

    monkeypatch.setattr(prep_probes, "_cli", fake_cli)
    assert cli(root, "doctor", "--online", "--sample", "x.mp4") == 0
    assert len(clients) == 2 and all(
        c.get_permissions.await_count == 2 and c.disconnect.await_count == 1 for c in clients
    )
    assert len(dirs) == 3 and not dirs[0].exists()
    assert not (root / "private/sessions.lock").exists()
    assert "synthetic#hash" not in str(capsys.readouterr())


@pytest.mark.parametrize("failure", ["scope", "phase", "ambiguous", "wrong-folder", "ok"])
def test_upload_and_status_fail_closed(root, monkeypatch, failure):
    assert cli(root, "fix-acl", "--apply") == 0
    path = root.parent / "tmp/x.mp4"
    path.touch(mode=0o600)
    path.write_bytes(b"fake")
    config = dict(E2E_LIVE_PIKPAK_REMOTE_DIR="/synthetic", E2E_PIKPAK_TOKEN="test")
    uploads = []

    def fake_cli(env, *cmd, **kw):
        if cmd[0] == "auth":
            return {"logged_in": True, "user_id": "" if failure == "scope" else "fixture"}
        if cmd[0] == "upload":
            uploads.append(cmd)
            return dict(phase="PHASE_TYPE_COMPLETE")
        if "-p" not in cmd:
            return dict(
                files=[dict(name="synthetic", kind="drive#folder", id="folder")] * (2 if failure == "ambiguous" else 1)
            )
        return dict(files=[dict(name="x.mp4", kind="drive#file", phase="pending")] if failure == "phase" else [])

    monkeypatch.setattr(prep_probes, "_cli", fake_cli)
    kwargs = (
        {}
        if failure == "phase"
        else dict(
            upload=path,
            folder_id="other" if failure == "wrong-folder" else "folder",
            sha256=hashlib.sha256(b"fake").hexdigest(),
        )
    )
    if failure == "ok":
        prep_probes.check_pikpak(root, config, path.name, **kwargs)
        assert len(uploads) == 1 and uploads[0][2:4] == ("-p", "folder")
    else:
        with pytest.raises(prep_local.PrepError):
            prep_probes.check_pikpak(root, config, path.name, **kwargs)
        assert not uploads


@pytest.mark.skipif(not shutil.which("ffmpeg") or not shutil.which("ffprobe"), reason="media tools required")
@pytest.mark.parametrize("profile", ["recovery", "volumes", "volumes-audio"])
def test_sample_is_explicit_idempotent_and_planned(tmp_path, monkeypatch, profile):
    monkeypatch.setattr(env_gate, "REPO_ROOT", tmp_path)
    folder = tmp_path / "tests/tmp"
    assert not synthetic_media.make_sample(folder, profile, 8, apply=False)["applied"]
    assert not folder.exists()
    with pytest.raises(prep_local.PrepError):
        synthetic_media.make_sample(tmp_path, profile, 8, apply=True)
    report = synthetic_media.make_sample(folder, profile, 8, apply=True)
    assert report["volume_count"] == (2 if profile == "recovery" else 4)
    path = folder / report["name"]
    assert report["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()
    streams = json.loads(
        subprocess.check_output(["ffprobe", "-v", "error", "-show_streams", "-of", "json", str(path)])
    )["streams"]
    assert [s["codec_name"] for s in streams] == (["h264"] if profile == "volumes" else ["h264", "aac"])
    if profile == "volumes-audio":
        assert streams[0]["has_b_frames"] > 0
    monkeypatch.setattr(
        synthetic_media, "generate_synthetic_video", lambda *a, **kw: pytest.fail("unexpected regeneration")
    )
    assert synthetic_media.make_sample(folder, profile, 8, apply=True) == report
    path.write_bytes(b"tampered")
    with pytest.raises(prep_local.PrepError):
        synthetic_media.make_sample(folder, profile, 8, apply=True)


def test_failed_install_keeps_both_explicit_sources(root, monkeypatch):
    args = bootstrap(root)
    before = [args[i].read_bytes() for i in (7, 9)]

    def interrupt(*_):
        raise OSError("partial installation")

    monkeypatch.setattr(prep_local, "_new_file", interrupt)
    assert cli(root, "init-env", *args, "--apply") == 2
    assert before == [args[i].read_bytes() for i in (7, 9)]
    assert all(not p.exists() for p in prep_local.sessions(root))
    assert not (root / "private/sessions.lock").exists()


def test_new_file_rolls_back_config_after_post_link_failure_without_touching_existing(root, monkeypatch):
    args = bootstrap(root)
    before = [args[i].read_bytes() for i in (7, 9)]
    real_check = prep_local.check_file

    def fail_on_env(path):
        if path == root / ".env":
            raise ValueError("Unsafe evidence file")
        real_check(path)

    monkeypatch.setattr(prep_local, "check_file", fail_on_env)
    assert cli(root, "init-env", *args, "--apply") == 2
    assert not (root / ".env").exists()
    assert all(not p.exists() for p in prep_local.sessions(root))
    assert before == [args[i].read_bytes() for i in (7, 9)]

    # Pre-existing .env must never be unlinked if os.link fails with FileExistsError.
    monkeypatch.setattr(prep_local, "check_file", real_check)
    existing = root / ".env"
    existing.write_bytes(b"keep=1\n")
    with pytest.raises(FileExistsError):
        prep_local._new_file(existing, b"new=1\n")
    assert existing.read_bytes() == b"keep=1\n"
    existing.unlink()
    assert cli(root, "init-env", *args, "--apply") == 0


def test_directory_creation_syncs_parent_directories(root, monkeypatch):
    synced = []
    monkeypatch.setattr(prep_local, "sync_dir", synced.append)
    assert cli(root, "fix-acl", "--apply") == 0
    assert synced == [root, root.parent, root.parent]

    synced.clear()
    # Remove private/ to exercise init-env creating private/ and syncing root.
    shutil.rmtree(root / "private")
    outside = root.parents[2] / "outside"
    outside.mkdir(mode=0o700)
    sender, reader = outside / "s.session", outside / "r.session"
    seed(sender, b"first")
    seed(reader, b"second")
    assert (
        cli(
            root,
            "init-env",
            "--sender",
            "72",
            "--target",
            TARGET,
            "--sender-session",
            sender,
            "--reader-session",
            reader,
            "--apply",
        )
        == 0
    )
    assert root in synced


def test_busy_seed_is_not_usable(root):
    assert cli(root, "init-env", *bootstrap(root), "--apply") == 0
    with prep_local.sessions(root)[0].open("rb") as busy:
        if os.name != "nt":
            import fcntl

            fcntl.flock(busy, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert cli(root, "doctor") == 2
    assert cli(root, "doctor") == 0


def test_upload_requires_independent_approval_size_and_digest(root, monkeypatch):
    assert cli(root, "init-env", *bootstrap(root), "--apply") == 0
    for key in ("CI", "PYTEST_XDIST_WORKER", "E2E_PREP_UPLOAD_APPROVED"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("E2E_LIVE", "1")
    monkeypatch.setenv("E2E_PREP_DOCTOR_APPROVED", "1")
    calls = []
    monkeypatch.setattr(prep_probes, "check_pikpak", lambda *a, **kwargs: calls.append(kwargs))
    monkeypatch.setattr(
        synthetic_media, "make_sample", lambda *a, **kw: dict(name="volumes.ts", sha256="a" * 64, size_bytes=8)
    )
    args = ["--profile", "volumes", "--output-dir", root.parent / "tmp", "--apply", "--upload", "--folder-id", "folder"]
    assert cli(root, "make-sample", *args, "--max-bytes", "8", "--sha256", "a" * 64) == 2
    monkeypatch.setenv("E2E_PREP_UPLOAD_APPROVED", "1")
    assert cli(root, "make-sample", *args, "--max-bytes", "7", "--sha256", "a" * 64) == 2
    assert cli(root, "make-sample", *args, "--max-bytes", "8", "--sha256", "b" * 64) == 2
    assert not calls
    assert cli(root, "make-sample", *args, "--max-bytes", "8", "--sha256", "a" * 64) == 0
    assert len(calls) == 1


def test_entrypoint_dry_run_never_imports_application_or_clients(tmp_path):
    import sys

    script = Path(prep.__file__).resolve()
    probe = """
import runpy,sys
from pathlib import Path
sys.path.insert(0,str(Path(sys.argv[1]).parent))
def guard(event,args):
    if event in ("socket.connect","socket.getaddrinfo","subprocess.Popen"):
        raise AssertionError(event)
    if event=="open" and isinstance(args[0],str) and Path(args[0]).name.endswith((".env",".session")):
        raise AssertionError("credential read")
sys.addaudithook(guard)
ns=runpy.run_path(sys.argv[1])
assert ns["main"](["make-sample","--profile","recovery","--output-dir",sys.argv[2]])==0
assert not {"app","telethon","pytest"}.intersection(sys.modules)
"""
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", probe, str(script), str(script.parents[1] / "tmp/dry-run")],
        cwd=tmp_path,
        env=env_gate.isolated_env(),
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(result.stdout)["applied"] is False
