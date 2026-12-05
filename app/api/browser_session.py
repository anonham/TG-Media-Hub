"""Bounded, process-local browser sessions. The cookie is the only bearer credential."""

import secrets
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from fastapi import HTTPException, Request, Response

from app.api.access import browser_request_origin_allowed
from app.config import settings

COOKIE_NAME = "tg_console_session"
SESSION_TTL = 24 * 60 * 60
_MAX_SESSIONS = 1024


@dataclass(frozen=True)
class BrowserSession:
    bearer: str
    revision: str  # Public correlation value for stale UI requests; never accepted as a credential.
    key_verified: bool
    two_fa_verified: bool
    remember: bool
    expires: float


_sessions: dict[str, BrowserSession] = {}
_reservations: set[object] = set()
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
        family = cookie.partition(".")[0]
        session = _sessions.get(family)
        if session and session.expires <= time.monotonic():
            _sessions.pop(family)
            return None
        return session if session and session.bearer == cookie else None


def _check_capacity() -> None:
    if len(_sessions) + len(_reservations) < _MAX_SESSIONS:
        return
    now = time.monotonic()
    for family, entry in list(_sessions.items()):
        if entry.expires <= now:
            del _sessions[family]
    if len(_sessions) + len(_reservations) >= _MAX_SESSIONS:
        raise HTTPException(429, "浏览器会话已满，请稍后重试")


@contextmanager
def reserve_native_grant(request: Request) -> Iterator[None]:
    """Hold capacity across Telegram completion without holding the lock across an await."""
    if not settings.API_KEY or not is_browser_request(request):
        yield
        return
    slot = object()
    with _lock:
        previous = lookup(request)
        request.state.native_previous = previous
        if previous is None:
            _check_capacity()
            _reservations.add(slot)
            request.state.native_slot = slot
    try:
        yield
    finally:
        with _lock:
            _reservations.discard(slot)


def grant(
    request: Request,
    response: Response,
    *,
    key: bool = False,
    two_fa: bool = False,
    remember: bool | None = None,
    expected_revision: str | None = None,
) -> BrowserSession:
    if not is_browser_request(request):
        raise HTTPException(403, "浏览器会话需要 X-Console-Request 请求头")
    with _lock:
        previous = lookup(request)
        now = time.monotonic()
        if expected_revision is not None and (previous is None or previous.revision != expected_revision):
            raise HTTPException(409, "浏览器会话已更改，请重新登录")
        slot = getattr(request.state, "native_slot", None)
        if slot in _reservations:
            _reservations.remove(slot)
        elif previous is None:
            _check_capacity()
        family = previous.bearer.partition(".")[0] if previous else secrets.token_urlsafe(32)
        bearer = f"{family}.{secrets.token_urlsafe(32)}"
        # Rotate the bearer on either privilege change. Carrying forward a factor
        # must never extend its lifetime, even when the other factor is re-entered.
        session = BrowserSession(
            bearer=bearer,
            revision=secrets.token_hex(16),
            key_verified=key or bool(previous and previous.key_verified),
            two_fa_verified=two_fa or bool(previous and previous.two_fa_verified),
            remember=remember if remember is not None else bool(previous and previous.remember),
            expires=previous.expires if previous else now + SESSION_TTL,
        )
        _sessions[family] = session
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


def revoke(request: Request, response: Response, *, expected_revision: str | None = None) -> None:
    if not is_browser_request(request):
        raise HTTPException(403, "浏览器会话需要 X-Console-Request 请求头")
    should_delete_cookie = expected_revision is None
    with _lock:
        cookie = request.cookies.get(COOKIE_NAME, "")
        family = cookie.partition(".")[0]
        if expected_revision is None:
            # All rotations carry this unguessable revocation handle. Authentication still requires the full current bearer.
            _sessions.pop(family, None)
        else:
            target_family = next(
                (fam for fam, entry in _sessions.items() if entry.revision == expected_revision),
                None,
            )
            if target_family is not None:
                entry = _sessions.pop(target_family)
                should_delete_cookie = target_family == family and entry.bearer == cookie
    response.headers["Cache-Control"] = "no-store"
    if should_delete_cookie:
        response.delete_cookie(
            COOKIE_NAME, path="/api", httponly=True, samesite="strict", secure=request.url.scheme == "https"
        )


def clear_for_tests() -> None:
    with _lock:
        _sessions.clear()


def grant_native_if_current(request: Request, response: Response) -> None:
    with _lock:
        if lookup(request) == request.state.native_previous:
            grant(request, response, two_fa=True)
