"""API Layer: 短时效媒体 ticket 契约测试

覆盖范围:
- POST /api/auth/media-ticket 签发: 双凭证鉴权 (缺 Key 401 / 缺 2FA 403) + 成功签发
- TTL 语义: 有效期内可重复消费 (兼容 <video> 同 URL 206 Range 分段请求), 过期即失效 (惰性剔除)
- 签发并发安全: 惰性清扫不误伤活票
"""

from fastapi.testclient import TestClient

from app.api.auth import (
    MEDIA_TICKET_TTL_SECONDS,
    _media_tickets,
    consume_media_ticket,
    issue_2fa_token,
    issue_media_ticket,
)
from app.config import settings
from app.main import app

client = TestClient(app, client=("127.0.0.1", 50000), base_url="http://127.0.0.1")


def _dual_auth_headers(api_key: str) -> dict[str, str]:
    return {"X-API-Key": api_key, "X-2FA-Token": issue_2fa_token()}


def test_issue_media_ticket_requires_api_key(monkeypatch):
    """缺 API Key -> 401 (媒体 ticket 签发挂双层鉴权)"""
    monkeypatch.setattr(settings, "API_KEY", "ticket_issue_secret_0123456789abcdef")
    resp = client.post("/api/auth/media-ticket")
    assert resp.status_code == 401


def test_issue_media_ticket_requires_2fa_session(monkeypatch):
    """有 Key 但缺/错 2FA 会话 -> 403 (detail 以 2FA 开头, 前端据此引导重验)"""
    monkeypatch.setattr(settings, "API_KEY", "ticket_issue_secret_0123456789abcdef")
    resp = client.post("/api/auth/media-ticket", headers={"X-API-Key": "ticket_issue_secret_0123456789abcdef"})
    assert resp.status_code == 403
    assert resp.json()["detail"].startswith("2FA")


def test_issue_media_ticket_success(monkeypatch):
    """双凭证齐备 -> 200: 返回非空 ticket 与规范 TTL"""
    monkeypatch.setattr(settings, "API_KEY", "ticket_issue_secret_0123456789abcdef")
    resp = client.post(
        "/api/auth/media-ticket",
        json={"purpose": "media", "file_path": "sample.mp4"},
        headers=_dual_auth_headers("ticket_issue_secret_0123456789abcdef"),
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["ticket"]
    assert body["expires_in"] == MEDIA_TICKET_TTL_SECONDS
    assert consume_media_ticket(body["ticket"], file_path="sample.mp4") is True


def test_ticket_repeatable_within_ttl():
    """核心设计约束: ticket 为 TTL 内可重复消费 —— <video> 以同一 URL 发起多次
    206 Range 分段请求, 一次性消费会直接破坏播放与进度条拖动, 严禁做成单次有效"""
    ticket = issue_media_ticket(file_path="sample.mp4")
    assert consume_media_ticket(ticket, file_path="sample.mp4") is True
    assert consume_media_ticket(ticket, file_path="sample.mp4") is True
    assert consume_media_ticket(ticket, file_path="sample.mp4") is True
    assert ticket in _media_tickets


def test_ticket_expired_is_rejected_and_pruned():
    """过期 ticket 立即失效并遭惰性剔除"""
    ticket = issue_media_ticket(file_path="sample.mp4")
    _media_tickets[ticket] = _media_tickets[ticket]._replace(expires_at=0)
    assert consume_media_ticket(ticket, file_path="sample.mp4") is False
    assert ticket not in _media_tickets


def test_issue_prunes_expired_tickets_without_touching_live_ones():
    """签发时的惰性清扫只移除过期票据, 不误伤活票"""
    live = issue_media_ticket(file_path="sample.mp4")
    expired = issue_media_ticket(file_path="sample.mp4")
    _media_tickets[expired] = _media_tickets[expired]._replace(expires_at=0)
    stale = "stale_ticket_no_longer_registered"
    _media_tickets[stale] = _media_tickets[expired]

    fresh = issue_media_ticket(file_path="sample.mp4")

    assert expired not in _media_tickets
    assert stale not in _media_tickets
    assert consume_media_ticket(live, file_path="sample.mp4") is True
    assert consume_media_ticket(fresh, file_path="sample.mp4") is True


def test_tickets_bind_resource_and_purpose(monkeypatch):
    key = "ticket_issue_secret_0123456789abcdef"
    monkeypatch.setattr(settings, "API_KEY", key)
    headers = _dual_auth_headers(key)
    for invalid in ({}, {"purpose": "media"}, {"purpose": "websocket", "file_path": "sample.mp4"}):
        assert client.post("/api/auth/media-ticket", json=invalid, headers=headers).status_code == 422

    media = issue_media_ticket(file_path="folder/sample.mp4")
    assert not consume_media_ticket(media, file_path=None)
    assert not consume_media_ticket(media, file_path="other/sample.mp4")
    assert consume_media_ticket(media, file_path="folder/sample.mp4")

    result = client.post("/api/auth/media-ticket", json={"purpose": "websocket"}, headers=headers)
    assert result.status_code == 200
    assert result.headers["Cache-Control"] == "no-store"
    ws = result.json()["ticket"]
    assert not consume_media_ticket(ws, file_path="folder/sample.mp4")
    assert consume_media_ticket(ws, file_path=None)
    assert not consume_media_ticket(ws, file_path=None)


def test_uvicorn_http_and_ws_logs_omit_media_ticket_and_redactor_handles_long_input():
    """P2 日志脱敏 + CodeQL #2: Uvicorn HTTP/WS 日志不落票据查询串（含 absolute-form），且脱敏正则正常处理超长输入。"""
    import logging

    from app.core.log_setup import configure_logging
    from app.core.redact import redact_text

    configure_logging()
    secret_ticket = "ticket-" + "a" * 16

    for logger_name, msg, args in (
        (
            "uvicorn.access",
            '%s - "%s %s HTTP/%s" %d',
            ("127.0.0.1:51234", "GET", f"/api/storage/preview/sample.mp4?ticket={secret_ticket}", "1.1", 206),
        ),
        (
            "uvicorn.access",
            '%s - "%s %s HTTP/%s" %d',
            (
                "127.0.0.1:51234",
                "GET",
                f"http://127.0.0.1:8500/api/storage/preview/sample.mp4?ticket={secret_ticket}",
                "1.1",
                206,
            ),
        ),
        (
            "uvicorn.error",
            "('%s', %d) - \"WebSocket %s\" [accepted]",
            ("127.0.0.1", 51235, f"/ws/progress?ticket={secret_ticket}"),
        ),
    ):
        uv_logger = logging.getLogger(logger_name)
        record = uv_logger.makeRecord(logger_name, logging.INFO, __file__, 1, msg, args, None)
        assert uv_logger.filter(record)
        formatted = record.getMessage()
        assert secret_ticket not in formatted
        assert "?ticket=" not in formatted

    # CodeQL #2: ticket 参数脱敏与超长重复字符输入
    assert secret_ticket not in redact_text(f"GET https://hub.example/api/storage/preview/a.mp4?ticket={secret_ticket}")
    adversarial = "a" * 50_000 + "://user:pass@host"
    redacted = redact_text(adversarial)
    assert "user:pass" not in redacted
    assert "://***:***@host" in redacted
