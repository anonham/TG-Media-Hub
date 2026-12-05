"""本机访问豁免仅用于回环直连部署，公网反代必须显式禁用豁免。"""

import ipaddress

from fastapi import Request, WebSocket

from app.config import settings

# 转发头是额外的拒绝信号，公网部署的边界由 CONSOLE_REQUIRE_API_KEY 确立。
_PROXY_MARKING_HEADERS = ("x-forwarded-for", "x-forwarded-proto", "x-real-ip", "forwarded")


def bind_is_loopback() -> bool:
    """进程配置的绑定地址是否为回环入口。"""
    host = (settings.HOST or "").strip().lower()
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _unwrap_client_ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """解析对端 IP; IPv4-mapped IPv6 (::ffff:a.b.c.d, uvicorn 双栈 bind 的回环形态) 解包为 IPv4。"""
    try:
        ip = ipaddress.ip_address(host.strip())
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def is_local_request(request: Request | WebSocket) -> bool:
    """HTTP 和 WS 共用本机豁免规则，未知来源按公网规则处理。"""
    if settings.CONSOLE_REQUIRE_API_KEY or not bind_is_loopback():
        return False
    if any(name in request.headers for name in _PROXY_MARKING_HEADERS):
        return False
    client = request.client
    host = client.host if client is not None else None
    ip = _unwrap_client_ip(host) if isinstance(host, str) else None
    if ip is None or not ip.is_loopback:
        return False

    # Host comes from the browser's URL. Compare it with local names at the actual listener port.
    server = request.scope.get("server")
    if not server or not server[1]:
        return False
    port = server[1]
    names = {"localhost", "127.0.0.1", "[::1]"}
    bound_ip = _unwrap_client_ip(settings.HOST)
    if bound_ip is not None and bound_ip.is_loopback:
        names.add(f"[{bound_ip}]" if bound_ip.version == 6 else str(bound_ip))
    authorities = {f"{name}:{port}" for name in names}
    default_port = 443 if request.scope.get("scheme") in ("https", "wss") else 80
    if port == default_port:
        authorities.update(names)
    hosts = request.headers.getlist("host")
    return len(hosts) == 1 and hosts[0].lower() in authorities


def browser_request_origin_allowed(request: Request) -> bool:
    """Validate browser Origin / Sec-Fetch-Site against same-origin or explicit non-wildcard CORS_ORIGINS."""
    origins = request.headers.getlist("origin")
    if not origins:
        # Native HTTP clients omit browser metadata. Browsers may omit Origin on some navigations.
        fetch_sites = [v.strip().lower() for v in request.headers.getlist("sec-fetch-site")]
        return not fetch_sites or fetch_sites == ["same-origin"]
    if len(origins) != 1:
        return False
    origin = origins[0].strip().lower()
    if not origin.startswith(("http://", "https://")):
        return False
    hosts = request.headers.getlist("host")
    if len(hosts) != 1:
        return False
    scheme = (request.scope.get("scheme") or "http").lower()
    allowed_cors = {o.strip().lower() for o in settings.CORS_ORIGINS if o.strip() and o.strip() != "*"}
    return origin == f"{scheme}://{hosts[0].strip().lower()}" or origin in allowed_cors


def browser_write_origin_allowed(request: Request) -> bool:
    """Reject cross-origin browser writes before dispatch, including simple HTML form submissions."""
    if request.method in {"GET", "HEAD", "OPTIONS"}:
        return True
    return browser_request_origin_allowed(request)


def console_locked_for_request(request: Request | WebSocket) -> bool:
    """公网入口未配置 API_KEY 时的控制台锁定判定 (提示部署者完成配置)。"""
    return not settings.API_KEY and not is_local_request(request)
