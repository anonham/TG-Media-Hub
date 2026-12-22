"""Separately authorized probes. Use disposable copies and suppress raw client output."""

import asyncio
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

from .env_gate import isolated_env
from .evidence import open_private_input, private_dir
from .prep_local import PrepError, channels, check_sessions, lease, remote_parts, sessions


def require_online(action):
    if (
        os.environ.get("E2E_LIVE") != "1"
        or os.environ.get(f"E2E_PREP_{action}_APPROVED") != "1"
        or os.environ.get("CI")
        or os.environ.get("PYTEST_XDIST_WORKER")
    ):
        raise PrepError("Explicit process approval required outside CI and xdist")


async def check_telegram(root, config):
    from telethon import TelegramClient

    from .tg_reader import bounded_close

    peers = channels(config)
    with lease(root), tempfile.TemporaryDirectory(dir=root / "private") as tmp:
        private_dir(Path(tmp))
        check_sessions(sessions(root))
        for index, source in enumerate(sessions(root)):
            copy = Path(tmp) / source.name
            with open_private_input(source) as stream, copy.open("xb") as dest:
                shutil.copyfileobj(stream, dest)
            client = TelegramClient(
                str(copy),
                int(config["E2E_TG_API_ID"]),
                config["E2E_TG_API_HASH"],
                receive_updates=False,
                connection_retries=0,
                request_retries=0,
                flood_sleep_threshold=0,
            )
            try:
                async with asyncio.timeout(60):
                    await client.connect()
                    me = await client.get_me()
                    if not me or (index == 0 and str(me.id) != config["E2E_SENDER"]):
                        raise PrepError("Unexpected or unauthorized Telegram identity")
                    for peer in peers:
                        entity = await client.get_entity(int(peer))
                        if (
                            str(entity.id) != peer[4:]
                            or not entity.broadcast
                            or entity.username
                            or entity.noforwards
                            or any(
                                getattr(entity, flag, False)
                                for flag in ("has_link", "usernames", "min", "left", "restricted", "megagroup")
                            )
                        ):
                            raise PrepError("Expected an independent private broadcast channel")
                        rights = await client.get_permissions(entity, me)
                        if not (rights.post_messages and rights.edit_messages and rights.delete_messages):
                            raise PrepError("Missing channel permissions")
            finally:
                await bounded_close(client.disconnect)


def _cli(env, *args, timeout=30):
    result = subprocess.run(
        ["pikpak", *args],
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        timeout=timeout,
        cwd=env["PIKPAK_DIR"],
    )
    if result.returncode:
        raise PrepError("PikPak command failed. Check test token and account scope")
    return json.loads(result.stdout)


def _listing(env, folder):
    token = ""
    seen = set()
    while token not in seen and len(seen) < 100:
        seen.add(token)
        args = ["ls", "--raw"]
        if folder:
            args.extend(["-p", folder])
        if token:
            args.extend(["-t", token])
        page = _cli(env, *args)
        yield from page["files"]
        token = page.get("next_page_token")
        if not token:
            return
    raise PrepError("Incomplete remote listing")


def check_pikpak(root, config, name, *, upload=None, folder_id=None, sha256=None):
    parts = remote_parts(config.get("E2E_LIVE_PIKPAK_REMOTE_DIR", ""))
    token = config.get("E2E_PIKPAK_TOKEN")
    if not token or not name or "/" in name or "\\" in name:
        raise PrepError("An explicit test token and sample basename are required")
    with tempfile.TemporaryDirectory(dir=root.parent / "tmp") as tmp:
        private_dir(Path(tmp))
        env = dict(
            isolated_env(),
            PIKPAK_DIR=tmp,
            PIKPAK_TOKEN=token,
            PIKPAK_NO_LOG="1",
            PIKPAK_NO_UPDATE_NOTIFIER="1",
            PIKPAK_NO_SKILL_SYNC="1",
            HOME=tmp,
            USERPROFILE=tmp,
            TEMP=tmp,
            TMP=tmp,
            TMPDIR=tmp,
        )
        auth = _cli(env, "auth", "status", "-F", "json")
        if auth.get("logged_in") is not True or not auth.get("user_id"):
            raise PrepError("Missing PikPak account information. Check account scope")
        folder = ""
        for part in parts:
            hits = [f for f in _listing(env, folder) if f.get("name") == part and f.get("kind") == "drive#folder"]
            if len(hits) != 1 or not re.fullmatch("[a-zA-Z0-9_][a-zA-Z0-9_-]*", hits[0].get("id", "")):
                raise PrepError("Missing or ambiguous remote directory")
            folder = hits[0]["id"]
        samples = [f for f in _listing(env, folder) if f.get("name") == name]
        if upload is None:
            if (
                len(samples) != 1
                or samples[0].get("kind") != "drive#file"
                or samples[0].get("phase") != "PHASE_TYPE_COMPLETE"
            ):
                raise PrepError("Expected one complete remote sample")
            return
        if samples or folder != folder_id:
            raise PrepError("Sample already exists or upload target differs")
        # Upload only a checked snapshot. Do not retry after an ambiguous response.
        copy = Path(tmp) / name
        with open_private_input(upload) as stream, copy.open("xb") as dest:
            shutil.copyfileobj(stream, dest)
        with copy.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != sha256:
                raise PrepError("Sample changed before upload")
        result = _cli(env, "upload", str(copy), "-p", folder, "-w", "-F", "json", timeout=600)
        if result.get("phase") != "PHASE_TYPE_COMPLETE":
            raise PrepError("Upload unconfirmed. Reconcile before retrying")
