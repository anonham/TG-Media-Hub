"""Explicit per-domain approval, leased clients and bounded scenario groups."""

from __future__ import annotations

import asyncio
import math
import os
import re
import secrets
import time
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

import pytest
from telethon import TelegramClient

from app.config import settings
from app.db.database import close_all_thread_connections, init_db

from . import env_gate, scratch_env
from . import tg_reader as tg_reader_mod
from .delivery_journal import Trials
from .evidence import private_dir
from .reporting import write_sanitized_report
from .round_budget import RoundBudget


class RoundConfig:
    """Opaque config holder whose repr never prints credentials or real channel IDs."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data
        self.stopped = False
        self.root = _evidence_root(data["domain"])
        self.budget = RoundBudget(self.root)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __repr__(self) -> str:
        return "<RoundConfig redacted>"


def require_approval(domain: str) -> RoundConfig:
    if domain not in {"recovery", "staging", "volumes", "batch"}:
        raise ValueError("Unknown acceptance domain")
    if not env_gate.is_enabled():
        pytest.skip("E2E_LIVE not enabled")
    if os.environ.get(f"E2E_{domain.upper()}_APPROVED", "").strip() != "1":
        pytest.skip(f"Require explicit E2E_{domain.upper()}_APPROVED=1 authorization")
    if os.environ.get("PYTEST_XDIST_WORKER") or os.environ.get("CI"):
        pytest.skip("Live experiments are serial and excluded from CI")
    target = env_gate.require_channel(env_gate.target_chat() or "")
    sender_raw = os.environ.get("E2E_SENDER", "").strip()
    api_id = os.environ.get("E2E_TG_API_ID", "").strip()
    api_hash = os.environ.get("E2E_TG_API_HASH", "").strip()
    if not (re.fullmatch("[1-9][0-9]{0,17}", sender_raw) and re.fullmatch("[1-9][0-9]{0,17}", api_id) and api_hash):
        pytest.skip("Explicit E2E_SENDER, E2E_TG_API_ID, and E2E_TG_API_HASH required")
    stage = env_gate.chat_ref_from_link(os.environ.get("E2E_STAGE_CHANNEL", ""))
    if stage == target or (domain in ("staging", "batch") and not stage):
        raise ValueError("Distinct staging channel required")
    raw = os.environ.get("E2E_ASSEMBLY_DELAY_TIERS_S", "0") if domain == "recovery" else "0"
    delay_tiers = [float(x) for x in raw.split(",") if x.strip()]

    if not delay_tiers or any(not math.isfinite(sec) or sec < 0 for sec in delay_tiers):
        raise ValueError("Invalid assembly delays")
    return RoundConfig(
        {
            "target": target,
            "domain": domain,
            "stage": stage,
            "delay_tiers": delay_tiers,
            "peer_id": int(target),
            "sender": int(sender_raw),
            "api_id": int(api_id),
            "api_hash": api_hash,
            "pikpak_dir": env_gate.pikpak_remote_dir(),
        }
    )


def _evidence_root(domain) -> Path:
    label = os.environ.get("E2E_EVIDENCE_DIR", "").strip() or f"{domain}_{int(time.time())}"
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}", label):
        raise ValueError("Invalid evidence label")
    parent = env_gate.REPO_ROOT / "tests" / "tmp" / label
    private_dir(parent)
    root = parent / secrets.token_hex(12)
    private_dir(root, exclusive=True)
    return root


def forbidden_secrets(cfg: Any) -> list[str]:
    vals = [
        cfg["target"],
        str(cfg["sender"]),
        cfg["api_hash"],
        os.environ.get("E2E_STAGE_CHANNEL", ""),
        os.environ.get("E2E_PIKPAK_TOKEN", ""),
        *os.environ.get("E2E_TG_BOT_TOKENS", "").split(","),
        os.environ.get("E2E_TG_DEFAULT_PHONE", ""),
    ]
    return [v.strip() for v in vals if v.strip()]


@contextmanager
def guard(cfg):
    if cfg.stopped:
        pytest.skip("Round stopped after a failed scenario")
    try:
        with cfg.budget:
            cfg.budget.reserve()
            yield
            cfg.budget.reserve()
    except BaseException:
        cfg.stopped = True
        raise


async def open_sender(scratch_dir: Path, cfg: Any, *, model: str = "tg-hub-acceptance-sender") -> TelegramClient:
    sender_client = TelegramClient(
        str(scratch_dir / "userbot_session.session"),
        cfg["api_id"],
        cfg["api_hash"],
        device_model=model,
    )
    async with AsyncExitStack() as stack:
        stack.push_async_callback(tg_reader_mod.bounded_close, sender_client.disconnect)
        await sender_client.connect()
        if not await sender_client.is_user_authorized():
            raise RuntimeError("Dedicated sender session is not authorized")
        me = await sender_client.get_me()
        if int(me.id) != cfg["sender"]:
            raise RuntimeError("Dedicated sender session identity does not match E2E_SENDER")
        stack.pop_all()
    return sender_client


async def open_isolated_clients(scratch_dir: Path, cfg: Any) -> tuple[TelegramClient, tg_reader_mod.TgReader, Any, int]:
    """Open dedicated sender and reader clients from the leased scratch directory."""
    async with AsyncExitStack() as stack:
        sender_client = await open_sender(scratch_dir, cfg)
        stack.push_async_callback(tg_reader_mod.bounded_close, sender_client.disconnect)
        reader = tg_reader_mod.TgReader(scratch_dir / "reader.session", cfg["api_id"], cfg["api_hash"])
        stack.push_async_callback(tg_reader_mod.bounded_close, reader.aclose)
        await reader.connect()
        await reader.resolve_chat(cfg["target"])
        peer = await sender_client.get_input_entity(cfg["peer_id"])
        watermark = await reader.max_message_id(cfg["peer_id"])
        stack.pop_all()
    return sender_client, reader, peer, watermark


@asynccontextmanager
async def fault_group(cfg, monkeypatch, label, group):
    # This private database must survive tmp_dir/session teardown after a crash.
    root = cfg.root
    records = []
    with guard(cfg), scratch_env.managed_scratch(root / f"scratch_{label}", cfg["target"]) as scratch:
        db = _bind_isolated_db(scratch, monkeypatch)
        trials = Trials(root, db, cfg["target"], cfg["sender"])
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(asyncio.timeout(cfg.budget.remaining()))
            stack.callback(
                write_sanitized_report,
                root / f"{label}.json",
                {"group": group, "records": records},
                forbidden_secrets(cfg),
            )
            stack.callback(close_all_thread_connections)
            sender, reader, peer, _ = await open_isolated_clients(scratch, cfg)
            stack.push_async_callback(tg_reader_mod.bounded_close, reader.aclose)
            async with AsyncExitStack() as senders:
                senders.push_async_callback(tg_reader_mod.bounded_close, sender.disconnect)
                cfg.budget.reserve()
                yield scratch, sender, reader, peer, trials, records, senders
            close_all_thread_connections()
            cfg.budget.reserve()
            cfg.budget.phase = "cleanup"
            await trials.cleanup(reader, keep=env_gate.keep_messages())
            cfg.budget.phase = "scenario"


def _bind_isolated_db(scratch_dir: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    db_path = scratch_dir / "tg_service.db"
    monkeypatch.setattr(settings, "DATA_DIR", str(scratch_dir))
    monkeypatch.setattr(settings, "DB_PATH", str(db_path))
    monkeypatch.setattr(settings, "PIKPAK_FMP4_STAGING", False)
    init_db(str(db_path))
    return db_path
