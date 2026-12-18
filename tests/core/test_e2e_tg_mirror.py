"""E2E mirror 编排脚本单测 (fake client, 对应 scripts/e2e_tg_mirror.py)。"""

import hashlib
import importlib.util
import json
import os
import types
from pathlib import Path

import pytest

from app.config import settings
from tests._safeio import safe_write_bytes


def _load_mirror_module():
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(repo_root, "scripts", "e2e_tg_mirror.py")
    spec = importlib.util.spec_from_file_location("e2e_tg_mirror", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeMessage:
    def __init__(self, payload: bytes, doc_size: int):
        self.media = object()
        self.document = types.SimpleNamespace(size=doc_size)
        self._payload = payload

    async def download_media(self, file=None):
        return safe_write_bytes(file, self._payload)


class _FakeClient:
    def __init__(self, messages: dict):
        self._messages = messages

    async def get_messages(self, chat_id, ids):
        return self._messages.get(ids)


def _write_manifest(root: str, manifest: dict) -> str:
    path = os.path.join(root, "manifest.json")
    safe_write_bytes(path, json.dumps(manifest, ensure_ascii=False).encode())
    return path


@pytest.mark.asyncio
async def test_mirror_ok_missing_and_skipped_parts():
    mod = _load_mirror_module()
    payload = os.urandom(150_000)
    manifest = {
        "task_id": "t",
        "item_id": "i",
        "target_chat_id": -1009000000010,
        "rolled_back": False,
        "parts": [
            {"part_name": "a.part001.mp4", "msg_id": 11, "status": "sent"},
            {"part_name": "a.part002.mp4", "msg_id": 22, "status": "failed"},
            {"part_name": "a.part003.mp4", "msg_id": 33, "status": "sent"},
        ],
        "tg_mirror": [],
    }
    root = os.path.join(settings.E2E_CAPTURE_DIR, "task_m", "item_m")
    manifest_path = _write_manifest(root, manifest)
    client = _FakeClient({11: _FakeMessage(payload, len(payload))})  # 22 无需, 33 缺消息

    await mod.mirror_manifest(manifest_path, client)

    with open(manifest_path, encoding="utf-8") as f:
        reloaded = json.load(f)
    entries = {m["part_name"]: m for m in reloaded["tg_mirror"]}
    ok_entry = entries["a.part001.mp4"]
    assert ok_entry["status"] == "ok"
    assert ok_entry["sha256"] == hashlib.sha256(payload).hexdigest()
    assert ok_entry["document_size"] == len(payload)
    assert Path(ok_entry["path"]).name == "a.part001.mp4"
    with open(os.path.join(root, ok_entry["path"]), "rb") as f:
        assert f.read() == payload
    assert entries["a.part002.mp4"]["status"] == "pending"  # 非 sent 不回下载
    missing = entries["a.part003.mp4"]
    assert missing["status"] == "failed"
    assert "suspected rollback" in missing["error"]  # E3: 单独归因, 与普通失败区分


@pytest.mark.asyncio
async def test_mirror_rolled_back_marks_skipped():
    mod = _load_mirror_module()
    manifest = {
        "task_id": "t",
        "item_id": "i",
        "target_chat_id": -1009000000010,
        "rolled_back": True,
        "parts": [{"part_name": "a.part001.mp4", "msg_id": 11, "status": "sent"}],
        "tg_mirror": [],
    }
    root = os.path.join(settings.E2E_CAPTURE_DIR, "task_rb", "item_rb")
    manifest_path = _write_manifest(root, manifest)
    client = _FakeClient({11: _FakeMessage(b"never downloaded", 15)})

    await mod.mirror_manifest(manifest_path, client)

    with open(manifest_path, encoding="utf-8") as f:
        reloaded = json.load(f)
    entry = reloaded["tg_mirror"][0]
    assert entry["status"] == "skipped"
    assert "rolled_back" in entry["error"]
    assert not list(Path(root).glob("tg_mirror/**/*.mp4"))


@pytest.mark.asyncio
async def test_mirror_uses_download_media_returned_path_and_handles_none(tmp_path):
    """验证 mirror_manifest 尊重 download_media 返回路径，并在返回 None 且无文件时记为 failed"""
    mod = _load_mirror_module()
    payload = b"telethon-renamed-video"

    class _RenamedMessage:
        def __init__(self):
            self.media = object()
            self.document = types.SimpleNamespace(size=len(payload))

        async def download_media(self, file=None):
            renamed = f"{file}.mp4"
            safe_write_bytes(renamed, payload)
            return renamed

    class _NoneMessage:
        media = object()
        document = types.SimpleNamespace(size=10)

        async def download_media(self, file=None):
            return None

    manifest = {
        "task_id": "t_dl",
        "item_id": "i_dl",
        "target_chat_id": -1009000000010,
        "rolled_back": False,
        "parts": [
            {"part_name": "noext", "msg_id": 11, "status": "sent"},
            {"part_name": "missing.mp4", "msg_id": 22, "status": "sent"},
        ],
        "tg_mirror": [],
    }
    manifest_path = _write_manifest(str(tmp_path), manifest)
    safe_write_bytes(str(tmp_path / "tg_mirror" / "missing.mp4"), b"old download")
    client = _FakeClient({11: _RenamedMessage(), 22: _NoneMessage()})

    await mod.mirror_manifest(manifest_path, client)
    entries = {m["part_name"]: m for m in json.loads((tmp_path / "manifest.json").read_text())["tg_mirror"]}
    assert entries["noext"]["status"] == "ok"
    assert Path(entries["noext"]["path"]).name == "noext.mp4"
    assert entries["noext"]["sha256"] == hashlib.sha256(payload).hexdigest()
    assert entries["missing.mp4"]["status"] == "failed"
    assert "None" in entries["missing.mp4"]["error"]


@pytest.mark.parametrize("name", ["../outside.mp4", "/outside.mp4", r"C:\outside.mp4", ".."])
async def test_mirror_rejects_nonlocal_part_names(tmp_path, name):
    mod = _load_mirror_module()
    path = _write_manifest(str(tmp_path), {"parts": [{"part_name": name, "status": "sent", "msg_id": 1}]})
    result = await mod.mirror_manifest(path, _FakeClient({1: _FakeMessage(b"new", 3)}))
    assert result["tg_mirror"][0]["status"] == "failed"
    assert not (tmp_path / "outside.mp4").exists()


@pytest.mark.asyncio
async def test_mirror_disambiguates_paths_and_preserves_verified_evidence_on_failed_refresh(tmp_path):
    mod = _load_mirror_module()
    manifest = {
        "target_chat_id": -1009000000010,
        "parts": [
            {"part_name": name, "msg_id": msg_id, "status": "sent"}
            for msg_id, name in ((11, "noext"), (22, "noext.mp4"))
        ],
    }
    manifest_path = _write_manifest(str(tmp_path), manifest)

    class _ExtensionlessMessage(_FakeMessage):
        async def download_media(self, file=None):
            return await super().download_media(file + ".mp4")

    client = _FakeClient({11: _ExtensionlessMessage(b"first", 5), 22: _FakeMessage(b"second", 6)})
    first, second = (await mod.mirror_manifest(manifest_path, client))["tg_mirror"]
    assert first["path"] != second["path"]
    assert (tmp_path / first["path"]).read_bytes() == b"first"
    assert (tmp_path / second["path"]).read_bytes() == b"second"

    client = _FakeClient({11: _ExtensionlessMessage(b"short", 10), 22: _FakeMessage(b"second", 6)})
    first_after, _ = (await mod.mirror_manifest(manifest_path, client))["tg_mirror"]
    assert "size mismatch" in first_after.pop("last_attempt_error")
    assert first_after == first
    assert (tmp_path / first["path"]).read_bytes() == b"first"

    client = _FakeClient({11: _ExtensionlessMessage(b"replacement", 11), 22: _FakeMessage(b"second", 6)})
    replaced, _ = (await mod.mirror_manifest(manifest_path, client))["tg_mirror"]
    assert replaced["path"] == first["path"]
    assert replaced["status"] == "ok"
    assert "last_attempt_error" not in replaced
    assert (tmp_path / replaced["path"]).read_bytes() == b"replacement"


@pytest.mark.parametrize("api_id", ["invalid", "0", "-1"])
async def test_invalid_api_id_returns_usage_error(api_id, monkeypatch):
    monkeypatch.setenv("E2E_TG_API_ID", api_id)
    args = types.SimpleNamespace(api_id=None, api_hash="dummy")
    assert await _load_mirror_module()._amain(args) == 2


@pytest.mark.parametrize("name", ["userbot_session.session", "reader.session"])
async def test_mirror_denies_arbitrary_private_session(tmp_path, monkeypatch, name):
    import telethon

    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setattr(telethon, "TelegramClient", lambda *args: pytest.fail("unexpected client"))
    session = tmp_path / name
    session.touch(mode=0o600)
    args = types.SimpleNamespace(api_id=1, api_hash="dummy", session=str(session))
    assert await _load_mirror_module()._amain(args) == 2


@pytest.mark.parametrize("failure", ["none", "connect", "cancel"])
async def test_mirror_uses_dedicated_snapshot(tmp_path, monkeypatch, failure):
    import asyncio
    import sqlite3
    from contextlib import closing

    import telethon

    mod = _load_mirror_module()
    monkeypatch.setattr(mod, "__file__", str(tmp_path / "scripts/mirror.py"))
    session = tmp_path / "tests/e2e_live/private/reader.session"
    session.parent.mkdir(parents=True, mode=0o700)
    session.touch(mode=0o600)
    with closing(sqlite3.connect(session)) as db, db:
        db.execute("CREATE TABLE sessions(auth_key BLOB)")
        db.execute("INSERT INTO sessions VALUES(?)", (b"fixture",))
    lock = session.with_name("sessions.lock")
    events = []

    class Client:
        def __init__(self, path, *args):
            self.copy = Path(path)
            assert self.copy.read_bytes() == session.read_bytes() and not self.copy.samefile(session)

        async def connect(self):
            assert lock.exists()
            with pytest.raises(FileExistsError), mod._snapshot_reader(session):
                pytest.fail("lease acquired twice")
            if failure == "connect":
                raise ConnectionError("mock")
            if failure == "cancel":
                raise asyncio.CancelledError

        async def is_user_authorized(self):
            return True

        async def disconnect(self):
            assert lock.exists() and self.copy.exists()
            events.append(self.copy)

    monkeypatch.setattr(telethon, "TelegramClient", Client)
    monkeypatch.delenv("CI", raising=False)
    args = types.SimpleNamespace(
        api_id=1,
        api_hash="dummy",
        session=str(session),
        manifest=_write_manifest(str(tmp_path), dict(parts=[], target_chat_id=1)),
    )
    if failure == "none":
        assert await mod._amain(args) == 0
    else:
        with pytest.raises(ConnectionError if failure == "connect" else asyncio.CancelledError):
            await mod._amain(args)
    assert len(events) == 1 and not events[0].exists() and not lock.exists()


async def test_capture_reuses_leased_reader(tmp_path):
    import asyncio

    from e2e_live.harness.tg_reader import TgReader

    reader = TgReader(tmp_path / "reader.session", 1, "dummy")
    reader._client = _FakeClient({11: _FakeMessage(b"test", 4)})
    manifest = Path(
        _write_manifest(
            str(tmp_path),
            dict(target_chat_id=-1009000000010, parts=[dict(part_name="video.mp4", msg_id=11, status="sent")]),
        )
    )
    await reader.mirror_capture(manifest)
    entry = json.loads(await asyncio.to_thread(manifest.read_text, encoding="utf8"))["tg_mirror"][0]
    assert await asyncio.to_thread((tmp_path / entry["path"]).read_bytes) == b"test"
