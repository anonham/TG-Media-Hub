#!/usr/bin/env python3
"""
scripts/e2e_tg_mirror.py — E2E 捕获证据 E3 回下载 CLI (计划 D4/E3/E9)

从发布群组按 manifest 逐卷 msg_id 回下载到 tg_mirror/, 流式 sha256 回写 manifest。

用法:
    uv run python scripts/e2e_tg_mirror.py --manifest <manifest.json> --session tests/e2e_live/private/reader.session
    uv run python scripts/e2e_tg_mirror.py --task <task_id> --session tests/e2e_live/private/reader.session  # 需设置 E2E_CAPTURE_DIR
    --session 必须显式指定专用测试会话，凭据取 E2E_TG_API_ID / E2E_TG_API_HASH 或显式参数。

语义:
- 仅回下载 status=sent 的卷 (failed/discarded 无消息可回);
- manifest.rolled_back=True → 全部标 skipped (消息已被物理回滚, E3);
- 消息不存在 → 标 failed 并注明"疑似回滚"(与普通失败区分);
- FloodWait 指数退避重试; 其他异常记 failed 不中断后续卷 (人工驱动流程)。
"""

import asyncio
import hashlib
import json
import os
import sys
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path, PureWindowsPath

_HASH_CHUNK = 1024 * 1024
_ERROR_MAX_LEN = 500


def _sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(_HASH_CHUNK)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def _load_manifest_sync(manifest_path: str) -> tuple[dict, str]:
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)
    return manifest, os.path.dirname(os.path.abspath(manifest_path))


def _save_manifest_atomic_sync(manifest_path: str, manifest: dict) -> None:
    tmp = manifest_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    os.replace(tmp, manifest_path)


def _mirror_directory(root: str, name: str) -> Path:
    if (
        name in ("", ".", "..")
        or PureWindowsPath(name).name != name
        or ":" in name
        or PureWindowsPath(name).is_reserved()
    ):
        raise ValueError("invalid mirror filename")
    mirror_root = Path(root).resolve() / "tg_mirror"
    part_key = hashlib.sha256(name.encode("utf-8")).hexdigest()
    out_dir = mirror_root / part_key
    if out_dir.resolve() != out_dir:
        raise ValueError("mirror directory escapes capture root")
    out_dir.mkdir(parents=True, exist_ok=True)
    return out_dir


def _publish_download(downloaded, staging: str, out_dir: Path, document_size: int) -> tuple[Path, int, str]:
    actual = Path(downloaded)
    if actual.resolve().parent != Path(staging).resolve() or actual.is_symlink():
        raise ValueError("unexpected download destination")
    size = actual.stat().st_size
    if not size:
        raise ValueError("downloaded file empty")
    if document_size and size != document_size:
        raise ValueError(f"download size mismatch: expected {document_size}, got {size}")
    digest = _sha256_file(str(actual))
    target = out_dir / actual.name
    os.replace(actual, target)
    return target, size, digest


async def _download_part(msg, root: str, name: str, document_size: int) -> tuple[str, int, str]:
    out_dir = await asyncio.to_thread(_mirror_directory, root, name)
    with tempfile.TemporaryDirectory(dir=out_dir) as staging:
        downloaded = await msg.download_media(file=os.path.join(staging, name))
        if downloaded is None:
            raise ValueError("download_media returned None")
        path, size, digest = await asyncio.to_thread(_publish_download, downloaded, staging, out_dir, document_size)
        return path.relative_to(out_dir.parents[1]).as_posix(), size, digest


def _record_download_failure(entry: dict, root: str, msg_id: int, error: str) -> None:
    error = error[:_ERROR_MAX_LEN]
    if entry.get("status") == "ok" and entry.get("msg_id") == msg_id and entry.get("path") and entry.get("sha256"):
        try:
            mirror_root = Path(root).resolve() / "tg_mirror"
            path = (Path(root) / entry["path"]).resolve()
            if path.is_relative_to(mirror_root) and _sha256_file(str(path)) == entry["sha256"]:
                entry["last_attempt_error"] = error
                return
        except (OSError, RuntimeError, ValueError):
            # 缺失或无法校验的旧证据不能沿用。
            pass
    entry.pop("last_attempt_error", None)
    entry.update(msg_id=msg_id, path="", size_bytes=0, document_size=0, sha256="", status="failed", error=error)


async def mirror_manifest(manifest_path: str, client, max_flood_retries: int = 3) -> dict:
    """单 item manifest 回下载编排 (纯 client 注入, 可用 fake client 单测)。"""
    manifest, root = _load_manifest_sync(manifest_path)
    chat_id = manifest.get("target_chat_id")
    rolled_back = bool(manifest.get("rolled_back"))
    manifest.setdefault("tg_mirror", [])
    existing = {m.get("part_name"): m for m in manifest["tg_mirror"]}

    for part in manifest.get("parts", []):
        name = part.get("part_name") or "?"
        msg_id = part.get("msg_id") or 0
        entry = existing.get(name)
        if entry is None:
            entry = {
                "part_name": name,
                "msg_id": msg_id,
                "path": "",
                "size_bytes": 0,
                "document_size": 0,
                "sha256": "",
                "status": "pending",
                "error": "",
            }
            manifest["tg_mirror"].append(entry)
            existing[name] = entry

        if part.get("status") != "sent" or not msg_id:
            continue  # failed/discarded 无对应消息
        if rolled_back:
            entry.pop("last_attempt_error", None)
            entry.update(status="skipped", error="rolled_back: message physically deleted (E3)")
            continue

        for attempt in range(max_flood_retries):
            try:
                msg = await client.get_messages(chat_id, ids=msg_id)
                if msg is None or getattr(msg, "media", None) is None:
                    await asyncio.to_thread(
                        _record_download_failure, entry, root, msg_id, "message missing (suspected rollback, E3)"
                    )
                    break
                document = getattr(msg, "document", None)
                doc_size = int(getattr(document, "size", 0) or 0)
                relative_path, size, digest = await _download_part(msg, root, name, doc_size)
                entry.pop("last_attempt_error", None)
                entry.update(
                    msg_id=msg_id,
                    path=relative_path,
                    size_bytes=size,
                    document_size=doc_size,
                    sha256=digest,
                    status="ok",
                    error="",
                )
                print(f"  ✅ {name}: {size} bytes sha256={entry['sha256'][:16]}… doc_size={doc_size}")
                break
            except Exception as e:
                from telethon.errors import FloodWaitError

                if isinstance(e, FloodWaitError) and attempt < max_flood_retries - 1:
                    wait_sec = max(int(getattr(e, "seconds", 5) or 5), 1)
                    print(f"  ⏳ FloodWait {wait_sec}s, 重试 {attempt + 1}/{max_flood_retries}")
                    await asyncio.sleep(wait_sec + 1)
                    continue
                await asyncio.to_thread(_record_download_failure, entry, root, msg_id, str(e))
                print(f"  ❌ {name}: {e}")
                break

    _save_manifest_atomic_sync(manifest_path, manifest)
    return manifest


def mirror_failed(manifest):
    return any(
        entry.get("status") == "failed" or "last_attempt_error" in entry for entry in manifest.get("tg_mirror", [])
    )


def _collect_manifest_paths(args) -> list:
    if args.manifest:
        return [args.manifest]
    root = os.path.join(os.environ["E2E_CAPTURE_DIR"], str(args.task))
    if not os.path.isdir(root):
        print(f"[e2e-mirror] 任务目录不存在: {root}")
        sys.exit(2)
    found = []
    for entry in sorted(os.listdir(root)):
        m = os.path.join(root, entry, "manifest.json")
        if os.path.isfile(m):
            found.append(m)
    if not found:
        print(f"[e2e-mirror] 任务目录下无 manifest: {root}")
        sys.exit(2)
    return found


@contextmanager
def _snapshot_reader(path: Path):
    expected = Path(__file__).resolve().parents[1] / "tests/e2e_live/private/reader.session"
    if path.absolute() != expected or ".." in path.parts:
        raise ValueError("Dedicated test reader required")
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
    try:
        from e2e_live.harness.evidence import private_dir
        from e2e_live.harness.scratch_env import snapshot_session
    finally:
        sys.path.pop(0)
    if expected.parent.resolve() != expected.parent:
        raise ValueError("Unsafe reader directory")
    lock = expected.with_name("sessions.lock")
    lock.touch(exist_ok=False)
    try:
        with tempfile.TemporaryDirectory(dir=expected.parent) as directory:
            dest = Path(directory)
            private_dir(dest)
            snapshot = dest / "reader.session"
            snapshot_session(expected, snapshot)
            yield snapshot
    finally:
        lock.unlink()


async def _amain(args) -> int:
    import sqlite3

    try:
        api_id = args.api_id if args.api_id is not None else int(os.environ.get("E2E_TG_API_ID") or "0")
    except ValueError:
        print("[e2e-mirror] Invalid E2E_TG_API_ID")
        return 2
    api_hash = args.api_hash or os.environ.get("E2E_TG_API_HASH")
    if api_id <= 0 or not api_hash:
        print("[e2e-mirror] 缺少 E2E_TG_API_ID/E2E_TG_API_HASH (env 或 --api-id/--api-hash)")
        return 2
    if not args.session or os.environ.get("CI"):
        return 2
    with ExitStack() as stack:
        try:
            snapshot = stack.enter_context(_snapshot_reader(Path(args.session)))
        except (OSError, ValueError, RuntimeError, sqlite3.Error):
            print("[e2e-mirror] Missing or unsafe private test session")
            return 2
        return await _run_mirror(args, str(snapshot), api_id, api_hash)


async def _run_mirror(args, session, api_id, api_hash):
    from telethon import TelegramClient

    any_fail = False
    client = TelegramClient(session, api_id, api_hash)
    try:
        await client.connect()
        if not await client.is_user_authorized():
            return 2
        for manifest_path in _collect_manifest_paths(args):
            print(f"\n[e2e-mirror] 回下载: {manifest_path}")
            try:
                manifest = await mirror_manifest(manifest_path, client)
            except (OSError, ValueError, KeyError) as exc:
                print(f"  ❌ manifest 读取/回下载异常 ({manifest_path}): {exc}")
                any_fail = True
                continue
            any_fail = any_fail or mirror_failed(manifest)
    finally:
        await client.disconnect()
    return 1 if any_fail else 0


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="E2E 捕获证据 E3 回下载")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--manifest", help="单 item manifest.json 路径")
    group.add_argument("--task", help="task_id (扫描 E2E_CAPTURE_DIR/<task_id>/*/manifest.json)")
    parser.add_argument("--session", required=True, help="独占测试 session 文件路径")
    parser.add_argument("--api-id", type=int, default=None, help="专用测试 API ID (默认 E2E_TG_API_ID)")
    parser.add_argument("--api-hash", default=None, help="专用测试 API Hash (默认 E2E_TG_API_HASH)")
    args = parser.parse_args()
    if args.task and not os.environ.get("E2E_CAPTURE_DIR"):
        parser.error("--task requires explicit E2E_CAPTURE_DIR")
    sys.exit(asyncio.run(_amain(args)))


if __name__ == "__main__":
    main()
