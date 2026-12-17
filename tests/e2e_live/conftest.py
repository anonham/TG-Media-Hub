"""live harness 会话夹具 : 门控 skip + 独立 scratch + 服务器生命周期 +
只读三通道 (REST / DB / Telethon) + 清理账本。

门控: E2E_LIVE 未设置时本目录用例收集即 skip; xdist worker 内一律 skip
。手动触发流程见 tests/e2e_live/README.md。
"""

import asyncio
import os
import sqlite3
from collections.abc import Iterator
from pathlib import Path

import pytest

from e2e_live.harness import api_client, cleanup, db_readonly, env_gate, scratch_env, server_proc
from e2e_live.harness import tg_reader as tg_reader_mod

_PACKAGE_DIR = Path(__file__).resolve().parent


def pytest_collection_modifyitems(config, items):
    """门控: E2E_LIVE 未设置 → 本目录全部用例收集即 skip; xdist worker 内一律 skip。"""
    skip_mark = pytest.mark.skip(reason="E2E live 需要 E2E_LIVE=1 且禁用 xdist; 触发流程见 tests/e2e_live/README.md")
    for item in items:
        if Path(str(item.fspath)).is_relative_to(_PACKAGE_DIR):
            if not env_gate.is_enabled() or os.environ.get("PYTEST_XDIST_WORKER"):
                item.add_marker(skip_mark)
            elif env_gate.base_url() and "managed_live_server" in item.fixturenames:
                item.add_marker(pytest.mark.skip(reason="此用例需要测试自己启动的服务器和匹配的 scratch 数据库"))


@pytest.fixture(scope="session")
def live_gate() -> Iterator[None]:
    """双重门禁兜底: 即使绕过收集钩子强制执行, 夹具仍拒绝启动。"""
    if not env_gate.is_enabled():
        pytest.skip("E2E_LIVE 未设置 (默认 skip)")
    if os.environ.get("PYTEST_XDIST_WORKER"):
        pytest.skip("live 套件禁止 xdist")
    yield


@pytest.fixture(scope="session")
def scratch_data_dir(live_gate) -> Iterator[Path]:
    with scratch_env.managed_scratch(
        env_gate.resolve_scratch_dir(), env_gate.chat_ref_from_link(env_gate.target_chat() or "")
    ) as dest:
        yield dest


@pytest.fixture(scope="session")
def live_server(live_gate, scratch_data_dir) -> Iterator[server_proc.LiveServer | server_proc.ExternalServer]:
    """真服务器进程: 冲突守卫 → 自起 → 就绪探测 → 关停; attach 形态见 env_gate.base_url。"""
    host = env_gate.server_host()
    server = server_proc.LiveServer(scratch_data_dir, server_proc.find_free_port(host), host)
    server.start()
    try:
        server.wait_ready()
        yield server
    finally:
        server.stop()


@pytest.fixture(scope="session")
def live_api(live_server) -> Iterator[api_client.LiveApiClient]:
    client = api_client.LiveApiClient(live_server.base_url)
    yield client
    client.close()


@pytest.fixture(scope="session")
def managed_live_server(live_server) -> server_proc.LiveServer:
    if not isinstance(live_server, server_proc.LiveServer):
        pytest.skip("此用例仅适用于本轮测试启动的服务器")
    return live_server


@pytest.fixture(scope="session")
def live_db(managed_live_server) -> Iterator[sqlite3.Connection]:
    """仅打开本轮服务实际使用的 scratch 数据库。"""
    conn = db_readonly.connect_ro(managed_live_server.data_dir / "tg_service.db")
    yield conn
    conn.close()


@pytest.fixture
def cleanup_ledger() -> Iterator[cleanup.CleanupLedger]:
    """函数级清理账本 : 目录清理由本夹具兜底; 消息/任务删除由异步用例
    在 finally 中 `await ledger.flush_async(api, reader)` 承担 (断言失败也执行)。"""
    ledger = cleanup.CleanupLedger(keep_messages=env_gate.keep_messages(), keep_dirs=env_gate.keep_scratch())
    yield ledger
    ledger.flush_sync()


def _reader_creds() -> tuple[int, str] | None:
    api_id = os.environ.get("E2E_TG_API_ID")
    api_hash = os.environ.get("E2E_TG_API_HASH")
    if not api_id or not api_hash:
        return None
    return int(api_id), api_hash


@pytest.fixture(scope="session")
def target_chat(live_gate) -> str:
    """测试频道引用 (chat_ref): E2E_LIVE_TARGET_CHAT 优先, 使用独立测试模板。"""
    chat_ref = env_gate.chat_ref_from_link(env_gate.target_chat() or "")
    if not chat_ref:
        pytest.skip("未配置测试频道 (E2E_LIVE_TARGET_CHAT 或测试模板 TEST_CHANNEL_LINK)")
    return chat_ref


@pytest.fixture
async def tg_reader(live_gate, scratch_data_dir):
    """Use only the dedicated reader, never a copy of a running server session."""
    creds = _reader_creds()
    if creds is None:
        pytest.skip("TG_API_ID/TG_API_HASH 缺失, Telethon 只读端不可用")
    reader = tg_reader_mod.TgReader(scratch_data_dir / "reader.session", *creds)
    yield reader
    await reader.aclose()


@pytest.fixture(scope="session")
def live_cleanup(live_gate, live_api, live_server, scratch_data_dir, target_chat) -> Iterator[cleanup.CleanupLedger]:
    """会话级清理账本: setup 消息与各用例产物统一登记, 会话结束时一次性回收
    (消息 → 任务, §3.2 清理口径; scratch 目录由 scratch_data_dir 夹具负责)。"""
    db_path = live_server.data_dir / "tg_service.db" if isinstance(live_server, server_proc.LiveServer) else None
    ledger = cleanup.CleanupLedger(env_gate.keep_messages(), env_gate.keep_scratch(), db_path)
    yield ledger

    async def _flush() -> None:
        reader = None
        try:
            if not env_gate.keep_messages():
                creds = _reader_creds()
                if creds:
                    reader = tg_reader_mod.TgReader(scratch_data_dir / "reader.session", *creds)
        finally:
            try:
                await ledger.flush_async(api=live_api, reader=reader)
                ledger.check_finished()
            finally:
                if reader is not None:
                    await reader.aclose()

    try:
        asyncio.run(_flush())
    except BaseException:
        (scratch_data_dir / "retain").touch()
        raise


@pytest.fixture(scope="session")
def channel_stage(live_gate, scratch_data_dir, target_chat, live_cleanup) -> dict:
    """频道搭台 (session 级, D3 最小发送量): 独立 reader 实例投放 2 个样本媒体 +
    1 条非媒体消息, 供 download_link / download_range / forward 三用例共用;
    消息 id 登记进会话清理账本, 会话结束统一删除。"""
    from e2e_live.harness import samples

    creds = _reader_creds()
    if creds is None:
        pytest.skip("TG_API_ID/TG_API_HASH 缺失 (频道搭台需要真实凭据)")
    stage_dir = scratch_data_dir / "stage"
    size1 = samples.write_sample_jpeg(stage_dir / "e2e_live_sample_a.jpg")
    samples.write_sample_jpeg(stage_dir / "e2e_live_sample_b.jpg")

    async def _stage(session_copy: Path) -> dict:
        reader = tg_reader_mod.TgReader(session_copy, *creds)
        try:
            await reader.connect()
            chat = await reader.resolve_chat(target_chat)
            media1 = await reader.send_media(chat, stage_dir / "e2e_live_sample_a.jpg")
            live_cleanup.register_message(target_chat, int(media1.id))
            media2 = await reader.send_media(chat, stage_dir / "e2e_live_sample_b.jpg")
            live_cleanup.register_message(target_chat, int(media2.id))
            note = await reader.send_text(chat, "E2E-LIVE 非媒体消息 (range 跳过计数锚点)")
            live_cleanup.register_message(target_chat, int(note.id))
            return {
                "chat_ref": target_chat,
                "media1_id": int(media1.id),
                "media2_id": int(media2.id),
                "text_id": int(note.id),
                "media_size": size1,
            }
        finally:
            await reader.aclose()

    return asyncio.run(_stage(scratch_data_dir / "reader.session"))
