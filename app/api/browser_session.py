"""Bounded, process-local browser sessions. The cookie is the only bearer credential."""

import secrets
import threading
import time
from collections.abc import Callable, Iterator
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
_native_sessions: dict[object, BrowserSession] = {}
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
    occupied = len(_sessions) + len(_reservations)
    if occupied < _MAX_SESSIONS:
        return
    if occupied == _MAX_SESSIONS:
        # Insertion order gives priority to the oldest unconfirmed session.
        # A native login already using that session must be allowed to finish.
        native_sessions = set(_native_sessions.values())
        for family, entry in _sessions.items():
            if not entry.key_verified and not entry.two_fa_verified and entry not in native_sessions:
                del _sessions[family]
                return
    raise HTTPException(429, "浏览器会话已满，请稍后重试")


@contextmanager
def native_grant_reservation(request: Request) -> Iterator[Callable[[], None]]:
    """Snapshot the browser session now and reserve capacity only after challenge validation."""
    if not settings.API_KEY or not is_browser_request(request):
        yield lambda: None
        return
    slot = object()
    previous = lookup(request)
    request.state.native_previous = previous

    def reserve() -> None:
        with _lock:
            # Stop login completion if logout or rotation invalidated the session.
            if lookup(request) != previous:
                raise HTTPException(409, "浏览器会话已更改，请重新登录")
            if previous is None:
                _check_capacity()
                _reservations.add(slot)
                request.state.native_slot = slot
            else:
                _native_sessions[slot] = previous
            request.state.native_grant_reserved = True

    try:
        yield reserve
    finally:
        with _lock:
            _reservations.discard(slot)
            _native_sessions.pop(slot, None)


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
    with _lock:
        if expected_revision is None:
            # All rotations carry this unguessable revocation handle. Authentication still requires the full current bearer.
            family = request.cookies.get(COOKIE_NAME, "").partition(".")[0]
            _sessions.pop(family, None)
        else:
            target_family = next(
                (fam for fam, entry in _sessions.items() if entry.revision == expected_revision),
                None,
            )
            if target_family is not None:
                _sessions.pop(target_family, None)
    response.headers["Cache-Control"] = "no-store"
    # Revision-targeted cleanup only revokes the server entry so a delayed response cannot clear a newer login cookie.
    if expected_revision is None:
        response.delete_cookie(
            COOKIE_NAME, path="/api", httponly=True, samesite="strict", secure=request.url.scheme == "https"
        )


def clear_for_tests() -> None:
    with _lock:
        _sessions.clear()


def grant_native_if_current(request: Request, response: Response) -> None:
    with _lock:
        if getattr(request.state, "native_grant_reserved", False) and lookup(request) == request.state.native_previous:
            grant(request, response, two_fa=True)
