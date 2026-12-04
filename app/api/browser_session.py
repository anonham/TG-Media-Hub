"""Bounded, process-local browser sessions. The cookie is the only bearer credential."""

import secrets
import threading
import time
from dataclasses import dataclass

from fastapi import HTTPException, Request, Response

from app.api.access import browser_request_origin_allowed
from app.config import settings

COOKIE_NAME = "tg_console_session"
SESSION_TTL = 24 * 60 * 60
_MAX_SESSIONS = 1024


@dataclass(frozen=True)
class BrowserSession:
    revision: str  # Public correlation value for stale UI requests; never accepted as a credential.
    key_verified: bool
    two_fa_verified: bool
    remember: bool
    expires: float


_sessions: dict[str, BrowserSession] = {}
_lock = threading.RLock()
_config_state: list[tuple[str, str] | None] = [None]


def is_browser_request(request: Request) -> bool:
    # Browsers require a successful CORS preflight for this custom header,
    # and we additionally enforce same-origin or explicit non-wildcard CORS_ORIGINS
    # on all browser-session requests (including GETs).
    return request.headers.get("x-console-request") == "1" and browser_request_origin_allowed(request)


def lookup(request: Request) -> BrowserSession | None:
    if not is_browser_request(request):
        return None
    with _lock:
        current = (settings.API_KEY, settings.SECRET_KEY)
        if current != _config_state[0]:
            _sessions.clear()
            _config_state[0] = current
        cookie = request.cookies.get(COOKIE_NAME, "")
        session = _sessions.get(cookie)
        if session and session.expires <= time.monotonic():
            _sessions.pop(cookie)
            return None
        return session


def grant(
    request: Request, response: Response, *, key: bool = False, two_fa: bool = False, remember: bool | None = None
) -> BrowserSession:
    if not is_browser_request(request):
        raise HTTPException(403, "浏览器会话需要 X-Console-Request 请求头")
    with _lock:
        previous = lookup(request)
        now = time.monotonic()
        if len(_sessions) >= _MAX_SESSIONS:
            for cookie, entry in list(_sessions.items()):
                if entry.expires <= now:
                    _sessions.pop(cookie)
            if len(_sessions) >= _MAX_SESSIONS and previous is None:
                raise HTTPException(429, "浏览器会话已满，请稍后重试")
        # Rotate the bearer on either privilege change. Carrying forward a factor
        # must never extend its lifetime, even when the other factor is re-entered.
        session = BrowserSession(
            revision=secrets.token_hex(16),
            key_verified=key or bool(previous and previous.key_verified),
            two_fa_verified=two_fa or bool(previous and previous.two_fa_verified),
            remember=remember if remember is not None else bool(previous and previous.remember),
            expires=previous.expires if previous else now + SESSION_TTL,
        )
        _sessions.pop(request.cookies.get(COOKIE_NAME, ""), None)
        bearer = secrets.token_urlsafe(32)
        _sessions[bearer] = session
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(
        COOKIE_NAME,
        bearer,
        path="/api",
        httponly=True,
        secure=request.url.scheme == "https",
        samesite="strict",
        max_age=max(1, int(session.expires - now)) if session.remember else None,
    )
    return session


def revoke(request: Request, response: Response) -> None:
    if not is_browser_request(request):
        raise HTTPException(403, "浏览器会话需要 X-Console-Request 请求头")
    with _lock:
        _sessions.pop(request.cookies.get(COOKIE_NAME, ""), None)
    response.headers["Cache-Control"] = "no-store"
    response.delete_cookie(
        COOKIE_NAME, path="/api", httponly=True, samesite="strict", secure=request.url.scheme == "https"
    )


def clear_for_tests() -> None:
    with _lock:
        _sessions.clear()
