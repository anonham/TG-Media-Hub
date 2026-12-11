"""Offline cover selection and FFmpeg regressions."""

import asyncio
import io
import shutil
import subprocess
import time
from contextlib import nullcontext
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from PIL import Image, PngImagePlugin

from app.core import thumbnail_image
from app.core.pikpak import thumbnail
from app.core.pikpak.expander import ParsedFileItem


def _item(*, thumbnail_link=None, duration_s="1"):
    return ParsedFileItem(
        file_id="cover-file",
        name="clip.mp4",
        is_dir=False,
        size_bytes=123,
        audit={},
        thumbnail_link=thumbnail_link,
        duration_s=duration_s,
        width=None,
        height=None,
        parent_id=None,
    )


def _image_bytes(color, image_format="JPEG"):
    buf = io.BytesIO()
    Image.new("RGB", (640, 360), color).save(buf, format=image_format)
    return buf.getvalue()


def _assert_jpeg(data):
    assert data and len(data) < 200_000
    with Image.open(io.BytesIO(data)) as image:
        assert image.format == "JPEG"
        image.load()
        assert max(image.size) <= 320
        return image.copy()


def test_cover_rejects_excess_pixels_before_decoding(monkeypatch):
    buf = io.BytesIO()
    Image.new("1", (4096, 2049)).save(buf, format="PNG")
    decode = Mock(side_effect=AssertionError("oversized cover decoded"))
    monkeypatch.setattr(PngImagePlugin.PngImageFile, "load", decode)

    assert thumbnail_image.normalize_thumbnail_bytes(buf.getvalue()) is None
    decode.assert_not_called()


def test_cover_checks_multidimensional_view_byte_count(cover_jpeg):
    view = memoryview(cover_jpeg).cast("B", shape=(1, len(cover_jpeg)))

    assert thumbnail_image.normalize_thumbnail_bytes(view, max_input_bytes=view.nbytes - 1) is None
    assert thumbnail_image.normalize_thumbnail_bytes(view, max_input_bytes=view.nbytes) == cover_jpeg


def test_cover_rgba_resizes_before_compositing(monkeypatch):
    image = Image.new("RGBA", (640, 360))
    image.paste((255, 0, 0, 128), (0, 0, 320, 360))
    buf = io.BytesIO()
    image.save(buf, format="PNG")
    to_rgb = Mock(wraps=thumbnail_image._to_rgb)
    monkeypatch.setattr(thumbnail_image, "_to_rgb", to_rgb)

    result = _assert_jpeg(thumbnail_image.normalize_thumbnail_bytes(buf.getvalue()))

    assert to_rgb.call_args.args[0].size == (320, 180)
    red, green, blue = result.getpixel((80, 90))
    assert 115 <= red <= 140 and green < 10 and blue < 10
    assert max(result.getpixel((240, 90))) < 10


@pytest.mark.parametrize(
    ("mode", "transparent", "opaque", "expected"),
    [
        ("RGB", (255, 0, 0), (0, 255, 0), (0, 255, 0)),
        ("L", 200, 100, (100, 100, 100)),
        ("I;16", 1000, 2000, (255, 255, 255)),
        ("P", 1, 2, (0, 255, 0)),
    ],
)
def test_cover_resamples_png_with_color_key_transparency(monkeypatch, mode, transparent, opaque, expected):
    image = Image.new(mode, (640, 360), opaque)
    if mode == "P":
        image.putpalette([0, 0, 0, 255, 0, 0, 0, 255, 0])
    image.paste(Image.new(mode, (320, 360), transparent), (0, 0))
    buf = io.BytesIO()
    image.save(buf, format="PNG", transparency=transparent)
    encode = Mock(wraps=thumbnail_image._encode_jpeg_under_limit)
    monkeypatch.setattr(thumbnail_image, "_encode_jpeg_under_limit", encode)

    result = _assert_jpeg(thumbnail_image.normalize_thumbnail_bytes(buf.getvalue()))

    assert result.size == (320, 180)
    assert max(result.getpixel((80, 90))) < 10
    assert all(abs(a - b) <= 10 for a, b in zip(result.getpixel((240, 90)), expected, strict=True))
    # Inspect the resampled border before JPEG chroma subsampling adds its own color bleed.
    if mode in ("RGB", "P"):
        assert encode.call_args.args[0].crop((152, 80, 168, 100)).getchannel("R").getextrema() == (0, 0)


def test_cover_normalizes_16_bit_grayscale_png():
    buf = io.BytesIO()
    Image.new("I;16", (640, 360), 110).save(buf, format="PNG")

    result = _assert_jpeg(thumbnail_image.normalize_thumbnail_bytes(buf.getvalue()))

    assert result.size == (320, 180)
    assert all(100 <= channel <= 120 for channel in result.getpixel((160, 90)))


def test_cover_resizes_before_exif_orientation(monkeypatch):
    image = Image.new("RGB", (640, 360), "blue")
    image.paste("red", (0, 0, 320, 360))
    image.getexif()[274] = 6  # 90 degrees clockwise
    buf = io.BytesIO()
    image.save(buf, format="JPEG", exif=image.getexif())
    transpose = Mock(wraps=thumbnail_image.ImageOps.exif_transpose)
    monkeypatch.setattr(thumbnail_image.ImageOps, "exif_transpose", transpose)

    result = _assert_jpeg(thumbnail_image.normalize_thumbnail_bytes(buf.getvalue()))

    assert transpose.call_args.args[0].size == (320, 180)
    assert result.size == (180, 320)
    assert result.getpixel((90, 80))[0] > 190
    assert result.getpixel((90, 240))[2] > 190
    assert result.getexif().get(274, 1) == 1


async def test_local_cover_file_check_timeout_returns_none_without_ffmpeg(monkeypatch, caplog):
    async def stalled_check(*_args):
        await asyncio.Future()

    extract = AsyncMock()
    monkeypatch.setattr(thumbnail.asyncio, "to_thread", stalled_check)
    monkeypatch.setattr(thumbnail, "_extract_ffmpeg_with_fallback", extract)

    with caplog.at_level("WARNING", logger="app.core.pikpak.thumbnail"):
        async with asyncio.timeout(2):
            result = await thumbnail.get_local_thumbnail("clip.mp4", deadline_s=0.1)

    assert result is None
    extract.assert_not_called()
    assert any("file_check_timeout" in r.message for r in caplog.records)


async def test_local_cover_file_check_propagates_cancellation(monkeypatch):
    check_started = asyncio.Event()

    async def stalled_check(*_args):
        check_started.set()
        await asyncio.Future()

    extract = AsyncMock()
    monkeypatch.setattr(thumbnail.asyncio, "to_thread", stalled_check)
    monkeypatch.setattr(thumbnail, "_extract_ffmpeg_with_fallback", extract)

    async with asyncio.timeout(2):
        task = asyncio.create_task(thumbnail.get_local_thumbnail("clip.mp4"))
        await check_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    extract.assert_not_called()


@pytest.mark.parametrize("listed", ["missing", "expired", "slow"])
async def test_official_cover_fallback_before_ffmpeg(monkeypatch, listed, allow_thumbnail_test_server):
    release = asyncio.Event()
    requests = []

    async def handle(request):
        requests.append(request.path)
        if request.path == "/listed":
            if listed == "slow":
                await release.wait()
            return web.Response(status=403)
        return web.Response(body=_image_bytes("green", "PNG"), content_type="image/png")

    app = web.Application()
    app.router.add_get("/{name}", handle)
    monkeypatch.setattr(thumbnail, "LIST_IMAGE_STAGE_BUDGET_S", 0.25)
    async with TestServer(app) as server:
        allow_thumbnail_test_server(server)
        lookup = AsyncMock(return_value=str(server.make_url("/refreshed")))
        data_url = AsyncMock()
        link = str(server.make_url("/listed")) if listed != "missing" else None
        provider = thumbnail.make_thumb_provider(
            _item(thumbnail_link=link), url_provider=data_url, thumbnail_link_provider=lookup
        )
        try:
            data = await provider()
            assert await provider() == data
            assert _assert_jpeg(data).size == (320, 180)
            lookup.assert_awaited_once_with("cover-file")
            data_url.assert_not_called()
            assert requests == (["/listed", "/refreshed"] if link else ["/refreshed"])
        finally:
            release.set()


async def test_valid_bytes_short_circuit_and_missing_video_returns_none(caplog):
    lookup = AsyncMock(return_value=None)
    supplied = _image_bytes("orange")
    provider = thumbnail.make_thumb_provider(_item(), thumbnail_link_provider=lookup, provided_bytes=supplied)
    assert _assert_jpeg(await provider()).getpixel((100, 75))[0] > 200
    lookup.assert_not_called()

    with caplog.at_level("WARNING", logger="app.core.pikpak.thumbnail"):
        provider = thumbnail.make_thumb_provider(_item(), thumbnail_link_provider=lookup, provided_bytes=b"broken")
        assert await provider() is None
    lookup.assert_awaited_once_with("cover-file")
    assert any("file_id=cover-file" in r.message and "stages=[" in r.message for r in caplog.records)


@pytest.mark.parametrize("name", ["notes.txt", "slides.PPTX", "book.epub"])
async def test_document_without_official_cover_skips_frame_extraction(name):
    lookup = AsyncMock(return_value=None)
    data_url = AsyncMock()
    provider = thumbnail.make_thumb_provider(
        replace(_item(duration_s=None), name=name), url_provider=data_url, thumbnail_link_provider=lookup
    )
    assert await provider() is None
    lookup.assert_awaited_once_with("cover-file")
    data_url.assert_not_awaited()


async def test_slow_cli_cleanup_does_not_block_ffmpeg_or_release_its_slot(monkeypatch, cover_jpeg):
    cleaning = asyncio.Event()
    release = asyncio.Event()
    semaphore = asyncio.Semaphore(2)

    async def stalled_lookup(_file_id):
        try:
            await asyncio.Future()
        finally:
            cleaning.set()
            await release.wait()

    async def extract(*_args, **_kwargs):
        await cleaning.wait()
        # One of the two slots remains held by the cancelled CLI's cleanup.
        async with semaphore:
            assert semaphore.locked()
        return cover_jpeg

    monkeypatch.setattr(thumbnail, "LOOKUP_STAGE_BUDGET_S", 0.1)
    monkeypatch.setattr(thumbnail, "_get_remote_semaphore", lambda: semaphore)
    monkeypatch.setattr(thumbnail, "extract_frame_ffmpeg", extract)
    provider = thumbnail.make_thumb_provider(
        _item(), url_provider=lambda: "https://cdn.example.test/clip.mp4", thumbnail_link_provider=stalled_lookup
    )
    try:
        assert await asyncio.wait_for(provider(), timeout=2) == cover_jpeg
    finally:
        release.set()
        await asyncio.sleep(0)
    async with asyncio.timeout(2), semaphore, semaphore:
        assert semaphore.locked()


def _ffmpeg(*args):
    return subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", *args], capture_output=True, timeout=20
    )


@pytest.mark.parametrize(("duration_s", "alternate"), [(20, 7.0), (None, 0.5), (1.5, 0.375)])
async def test_failed_seek_then_black_start_tries_unused_alternate(monkeypatch, cover_jpeg, duration_s, alternate):
    frame = AsyncMock(side_effect=[None, _image_bytes("black"), cover_jpeg])
    monkeypatch.setattr(thumbnail, "_run_ffmpeg_once", frame)
    primary = thumbnail.compute_thumb_seek_sec(duration_s)
    deadline = time.monotonic() + 12

    result = await thumbnail._extract_ffmpeg_with_fallback(
        "clip.mp4", "clip", seek_sec=primary, duration_s=duration_s, deadline=deadline
    )

    assert result == cover_jpeg
    assert [call.args[2] for call in frame.await_args_list] == [primary, 0.0, alternate]
    deadlines = [call.kwargs["deadline"] for call in frame.await_args_list]
    assert deadlines[0] < deadline
    assert deadlines[1:] == [deadline, deadline]


async def test_failed_seek_then_black_start_skips_alternate_without_budget(monkeypatch):
    frame = AsyncMock(side_effect=[None, _image_bytes("black")])
    monkeypatch.setattr(thumbnail, "_run_ffmpeg_once", frame)
    monkeypatch.setattr(thumbnail, "_remaining_time", lambda _deadline: 1.0 if frame.await_count < 2 else 0.4)

    result = await thumbnail._extract_ffmpeg_with_fallback(
        "clip.mp4", "clip", seek_sec=5.0, duration_s=None, deadline=time.monotonic() + 12
    )

    assert result is None
    assert [call.args[2] for call in frame.await_args_list] == [5.0, 0.0]


async def test_unknown_short_clip_with_black_opening_gets_cover(tmp_path):
    if shutil.which("ffmpeg") is None:
        pytest.skip("FFmpeg is not installed")
    path = tmp_path / "short-black-intro.mp4"
    result = _ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "color=black:size=320x180:rate=25:duration=0.8,drawbox=0:0:320:180:orange:t=fill:enable='gte(t,0.2)'",
        "-c:v",
        "libx264",
        "-threads",
        "1",
        str(path),
    )
    assert result.returncode == 0, result.stderr

    image = _assert_jpeg(await thumbnail.get_local_thumbnail(path))
    assert image.getpixel((160, 90))[0] > 200


@pytest.fixture(scope="module")
def portrait_clips(tmp_path_factory):
    if shutil.which("ffmpeg") is None:
        pytest.skip("FFmpeg is not installed")
    temp = tmp_path_factory.mktemp("cover-portrait")
    native = temp / "native.mp4"
    landscape = temp / "landscape.mp4"
    rotated = temp / "rotated.mp4"
    for path, spec in [
        (native, "color=blue:size=360x640:rate=25:duration=0.8,drawbox=0:320:360:320:red:t=fill"),
        (landscape, "color=blue:size=640x360:rate=25:duration=0.8,drawbox=0:0:320:360:red:t=fill"),
    ]:
        result = _ffmpeg("-f", "lavfi", "-i", spec, "-c:v", "libx264", "-threads", "1", str(path))
        assert result.returncode == 0, result.stderr
    result = _ffmpeg("-display_rotation", "90", "-i", str(landscape), "-c", "copy", str(rotated))
    if result.returncode:
        result = _ffmpeg("-y", "-i", str(landscape), "-c", "copy", "-metadata:s:v:0", "rotate=90", str(rotated))
    assert result.returncode == 0, result.stderr
    return {"native": native, "rotated": rotated}


@pytest.mark.parametrize("variant", ["native", "rotated"])
@pytest.mark.parametrize("remote", [False, True])
async def test_short_portrait_cover_orientation_and_tail_moov(
    monkeypatch, portrait_clips, variant, remote, allow_thumbnail_test_server
):
    path = portrait_clips[variant]
    if remote:
        payload = path.read_bytes()
        assert 0 < payload.find(b"mdat") < payload.find(b"moov")
        ranges = []
        cover_requested = asyncio.Event()
        release = asyncio.Event()

        async def slow_cover(_request):
            cover_requested.set()
            await release.wait()
            return web.Response()

        async def handle(request):
            ranges.append(request.headers.get("Range"))
            return web.FileResponse(path)

        app = web.Application()
        app.router.add_get("/clip.mp4", handle)
        app.router.add_get("/slow-cover", slow_cover)
        monkeypatch.setattr(thumbnail, "LIST_IMAGE_STAGE_BUDGET_S", 0.25)
        async with TestServer(app) as server:
            allow_thumbnail_test_server(server)
            lookup = AsyncMock(return_value=None)
            provider = thumbnail.make_thumb_provider(
                _item(thumbnail_link=str(server.make_url("/slow-cover")), duration_s=None),
                url_provider=lambda: str(server.make_url("/clip.mp4")),
                thumbnail_link_provider=lookup,
            )
            try:
                data = await provider()
                assert cover_requested.is_set()
                lookup.assert_awaited_once_with("cover-file")
            finally:
                release.set()
        assert any(value and value.startswith("bytes=") for value in ranges)
    else:
        data = await thumbnail.get_local_thumbnail(path, duration_s=0.8)

    image = _assert_jpeg(data)
    assert image.size == (180, 320)
    r, _, b = image.getpixel((90, 80))
    assert b > 190 and r < 40
    r, _, b = image.getpixel((90, 240))
    assert r > 190 and b < 40


async def test_black_intro_retries_within_remaining_budget(tmp_path):
    if shutil.which("ffmpeg") is None:
        pytest.skip("FFmpeg is not installed")
    path = tmp_path / "black-intro.mp4"
    result = _ffmpeg(
        "-f",
        "lavfi",
        "-i",
        "color=black:size=320x180:rate=10:duration=9,drawbox=0:0:320:180:orange:t=fill:enable='gte(t,5)'",
        "-c:v",
        "libx264",
        "-threads",
        "1",
        str(path),
    )
    assert result.returncode == 0, result.stderr
    image = _assert_jpeg(await thumbnail.get_local_thumbnail(path, duration_s=9))
    assert image.getpixel((160, 80))[0] > 200


async def test_ffmpeg_queue_expiry_leaves_slots_and_skips_spawn(monkeypatch, caplog):
    semaphore = asyncio.Semaphore(0)
    monkeypatch.setattr(thumbnail, "_get_ffmpeg_semaphore", lambda: semaphore)
    spawn = AsyncMock()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    secret_url = "https://cdn.example.test/clip.mp4?token=secret-should-never-log"
    provider = thumbnail.make_thumb_provider(_item(), url_provider=lambda: secret_url, deadline_s=0.1)
    with caplog.at_level("WARNING", logger="app.core.pikpak.thumbnail"):
        assert await provider() is None
    spawn.assert_not_called()
    assert semaphore.locked()
    assert any("file_id=cover-file" in r.message for r in caplog.records)
    assert all("secret-should-never-log" not in r.message and "https://" not in r.message for r in caplog.records)


async def test_url_provider_uses_dedicated_budget_independent_of_lookup_budget(monkeypatch, cover_jpeg):
    """直链 url_provider 走独立 URL_PROVIDER_STAGE_BUDGET_S，不受 LOOKUP_STAGE_BUDGET_S 限制。"""
    monkeypatch.setattr(thumbnail, "LOOKUP_STAGE_BUDGET_S", 0.05)
    monkeypatch.setattr(thumbnail, "URL_PROVIDER_STAGE_BUDGET_S", 0.5)

    async def slow_url_provider():
        await asyncio.sleep(0.15)
        return "https://cdn.example.test/clip.mp4"

    extract = AsyncMock(return_value=cover_jpeg)
    monkeypatch.setattr(thumbnail, "extract_frame_ffmpeg", extract)

    provider = thumbnail.make_thumb_provider(
        _item(),
        url_provider=slow_url_provider,
        thumbnail_link_provider=AsyncMock(return_value=None),
        deadline_s=2.0,
    )
    assert await provider() == cover_jpeg
    extract.assert_awaited_once()


async def test_primary_ffmpeg_timeout_still_falls_back_to_start_frame(monkeypatch, cover_jpeg):
    """主 seek 用完自己的预算后，片头回退仍可使用剩余时间。"""
    now = 100.0
    total_deadline = 110.0
    seen_attempts: list[tuple[float, float]] = []

    async def fake_run_once(_src, _label, seek_sec, *, deadline):
        nonlocal now
        seen_attempts.append((seek_sec, deadline))
        if seek_sec > 0.25:
            now = deadline
            return None
        return cover_jpeg

    monkeypatch.setattr(thumbnail, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(thumbnail, "_run_ffmpeg_once", fake_run_once)

    result = await thumbnail._extract_ffmpeg_with_fallback(
        "https://cdn.example.test/clip.mp4",
        "cover-file",
        seek_sec=5.0,
        duration_s=None,
        deadline=total_deadline,
    )
    assert result == cover_jpeg
    assert seen_attempts == [(5.0, 106.0), (0.0, total_deadline)]


@pytest.mark.parametrize(("deadline", "expected_deadline"), [(None, 124.0), (128.0, 124.0), (112.0, 112.0)])
async def test_ffmpeg_stage_respects_both_deadlines(monkeypatch, deadline, expected_deadline):
    monkeypatch.setattr(thumbnail, "time", SimpleNamespace(monotonic=lambda: 100.0))
    extract = AsyncMock(return_value=None)
    monkeypatch.setattr(thumbnail, "_extract_ffmpeg_with_fallback", extract)

    await thumbnail.extract_frame_ffmpeg("https://cdn.example.test/clip.mp4", "cover-file", deadline=deadline)

    extract.assert_awaited_once_with(
        "https://cdn.example.test/clip.mp4", "cover-file", seek_sec=5.0, duration_s=None, deadline=expected_deadline
    )


@pytest.mark.parametrize("cancel", [False, True])
async def test_ffmpeg_stalled_http_process_reaped(monkeypatch, cancel):
    if shutil.which("ffmpeg") is None:
        pytest.skip("FFmpeg is not installed")
    spawned = []
    requested = asyncio.Event()
    release = asyncio.Event()
    create_proc = asyncio.create_subprocess_exec

    async def track_proc(*args, **kwargs):
        proc = await create_proc(*args, **kwargs)
        spawned.append(proc)
        return proc

    async def stall(_request):
        requested.set()
        await release.wait()
        return web.Response()

    app = web.Application()
    app.router.add_get("/clip.mp4", stall)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", track_proc)
    monkeypatch.setattr(thumbnail, "FFMPEG_THUMB_TIMEOUT_S", 1.5)
    async with TestServer(app) as server:
        task = asyncio.create_task(
            thumbnail.extract_frame_ffmpeg(str(server.make_url("/clip.mp4")), "stalled", seek_sec=0)
        )
        try:
            await asyncio.wait_for(requested.wait(), timeout=4)
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                assert await task is None
            assert len(spawned) == 1 and spawned[0].returncode is not None
        finally:
            release.set()


@pytest.mark.asyncio
async def test_thumbnail_ssrf_blocks_private_targets_and_untrusted_redirects(monkeypatch):
    """P2 SSRF 防线: 内网/回环/元数据/非标准端口/凭据 URL 及跳往内网的重定向绝不发起真实请求。"""
    import socket

    requested_urls: list[str] = []
    valid_jpeg = _image_bytes("blue", "JPEG")

    class FakeContent:
        def __init__(self, body: bytes):
            self._body = body

        async def iter_chunked(self, _size: int):
            if self._body:
                yield self._body

    class FakeResp:
        def __init__(self, status: int, headers: dict[str, str], body: bytes = b""):
            self.status = status
            self.headers = headers
            self.content = FakeContent(body)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class FakeSession:
        def get(self, url: str, **_kwargs):
            requested_urls.append(url)
            if url == "https://cdn.example.com/redir-internal.jpg":
                return FakeResp(302, {"Location": "http://169.254.169.254/latest/meta-data/"})
            if url == "https://cdn.example.com/redir-public.jpg":
                return FakeResp(302, {"Location": "https://cdn2.example.com/final.jpg"})
            if url == "https://cdn2.example.com/final.jpg":
                return FakeResp(200, {"Content-Type": "image/jpeg"}, valid_jpeg)
            raise AssertionError(f"Unexpected HTTP request to {url}")

    async def fake_getaddrinfo(host, port, **_kwargs):
        dns_map = {
            "cdn.example.com": "93.184.216.34",
            "cdn2.example.com": "93.184.216.35",
            "rebind.example.com": "127.0.0.1",
        }
        if host not in dns_map:
            raise socket.gaierror("unknown host")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (dns_map[host], port))]

    monkeypatch.setattr(thumbnail, "_build_pinned_thumbnail_session", lambda _hosts: nullcontext(FakeSession()))
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", fake_getaddrinfo)

    # 1. 直接拒绝回环、私网、云元数据、DNS 解析到回环、非 80/443 端口、含凭据 URL
    for bad_url in (
        "http://127.0.0.1/secret.jpg",
        "http://localhost/secret.jpg",
        "http://[::1]/secret.jpg",
        "http://[::ffff:127.0.0.1]/secret.jpg",
        "http://10.0.0.1/secret.jpg",
        "http://192.168.1.10/secret.jpg",
        "http://169.254.169.254/latest/meta-data/",
        "http://168.63.129.16/machine/?comp=goalstate",
        "https://rebind.example.com/secret.jpg",
        "https://cdn.example.com:8443/secret.jpg",
        "https://user:pass@cdn.example.com/secret.jpg",
        "file:///etc/passwd",
    ):
        assert (
            await thumbnail._fetch_thumbnail_url(bad_url, "f_bad", deadline=time.monotonic() + 5, stage_budget_s=5)
            is None
        )
    assert requested_urls == []

    # 2. 重定向到云元数据地址: 仅请求首跳，绝不请求重定向目标
    assert (
        await thumbnail._fetch_thumbnail_url(
            "https://cdn.example.com/redir-internal.jpg",
            "f_redir_bad",
            deadline=time.monotonic() + 5,
            stage_budget_s=5,
        )
        is None
    )
    assert requested_urls == ["https://cdn.example.com/redir-internal.jpg"]

    # 3. 公网地址及安全公网重定向放行
    requested_urls.clear()
    result = await thumbnail._fetch_thumbnail_url(
        "https://cdn.example.com/redir-public.jpg",
        "f_redir_ok",
        deadline=time.monotonic() + 5,
        stage_budget_s=5,
    )
    assert _assert_jpeg(result).size == (320, 180)
    assert requested_urls == ["https://cdn.example.com/redir-public.jpg", "https://cdn2.example.com/final.jpg"]


@pytest.mark.asyncio
async def test_legacy_queued_snapshot_thumbnail_link_is_ignored_and_resolved_by_file_id(monkeypatch):
    """P2 SSRF 防线: 数据库历史队列快照中携带的客户端 thumbnail_link 不会被请求，改按 file_id 查官方封面。"""
    from app.core.pikpak.expander import items_from_snapshot
    from app.core.pipeline.engines.pikpak.engine import PikPakStreamTransportEngine
    from app.core.pipeline.models import PublishItem

    legacy_raw = [
        {
            "file_id": "fid_legacy_1",
            "name": "movie.mp4",
            "is_dir": False,
            "size_bytes": 1024,
            "thumbnail_link": "http://169.254.169.254/latest/meta-data/",
            "duration_s": "12",
        }
    ]
    parsed = items_from_snapshot(legacy_raw)
    assert len(parsed) == 1
    assert parsed[0].thumbnail_link is None

    # 即使 PublishItem 携带字符串 thumbnail_data，引擎也忽略该字符串并仅调用 thumbnail_link_provider(file_id)
    fetched_urls: list[str] = []

    async def fake_fetch(url: str, file_id: str, **_kwargs):
        fetched_urls.append(url)
        return _image_bytes("green", "JPEG")

    lookup = AsyncMock(return_value="https://cdn.example.com/official_thumb.jpg")
    monkeypatch.setattr(thumbnail, "_fetch_thumbnail_url", fake_fetch)

    engine = PikPakStreamTransportEngine(
        link_provider=AsyncMock(return_value=[]),
        thumbnail_link_provider=lookup,
    )
    item = PublishItem(
        item_id="fid_legacy_1",
        name="movie.mp4",
        size_bytes=1024,
        source_type="pikpak",
        thumbnail_data="http://127.0.0.1:8500/internal.png",
        duration_s=12.0,
    )
    provider = engine._make_thumb_provider(item)
    data = await provider()
    assert data is not None
    lookup.assert_awaited_once_with("fid_legacy_1")
    assert fetched_urls == ["https://cdn.example.com/official_thumb.jpg"]


@pytest.mark.asyncio
async def test_thumbnail_dns_rebinding_pinned_to_validated_ip(monkeypatch):
    """P1 SSRF 防线: 验证后 DNS 若切换为回环地址，钉住解析器仍仅返回首轮已校验公网 IP，绝不重查或连接私网。"""
    import socket

    calls = 0

    async def rebinding_getaddrinfo(host, port, *args, **kwargs):
        nonlocal calls
        calls += 1
        ip = "93.184.216.34" if calls == 1 else "127.0.0.1"
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", rebinding_getaddrinfo)

    resolved = await thumbnail._resolve_global_thumbnail_addresses("https://rebind-pin.example.com/cover.jpg")
    assert resolved is not None
    host_key, addrs = resolved
    pinned_hosts = {host_key: addrs}
    session = thumbnail._build_pinned_thumbnail_session(pinned_hosts)
    try:
        resolver = session.connector._resolver
        pinned = await resolver.resolve("rebind-pin.example.com", 443)
        assert [item["host"] for item in pinned] == ["93.184.216.34"]
        assert calls == 1
        with pytest.raises(OSError, match="Unpinned thumbnail host rejected"):
            await resolver.resolve("unpinned.example.com", 443)
    finally:
        await session.close()


@pytest.mark.asyncio
async def test_non_video_item_preserves_official_cover_lookup_by_file_id(monkeypatch):
    """非视频媒体 (如音频 .mp3) 仍可通过 file_id 走官方封面回查，同时忽略客户端快照 URL 字符串。"""
    from app.core.pipeline.engines.pikpak.engine import PikPakStreamTransportEngine
    from app.core.pipeline.models import PublishItem

    fetched_urls: list[str] = []

    async def fake_fetch(url: str, file_id: str, **_kwargs):
        fetched_urls.append(url)
        return _image_bytes("blue", "JPEG")

    lookup = AsyncMock(return_value="https://cdn.example.com/audio_cover.jpg")
    monkeypatch.setattr(thumbnail, "_fetch_thumbnail_url", fake_fetch)

    engine = PikPakStreamTransportEngine(
        link_provider=AsyncMock(return_value=[]),
        thumbnail_link_provider=lookup,
    )
    item = PublishItem(
        item_id="fid_audio_1",
        name="song.mp3",
        size_bytes=4096,
        source_type="pikpak",
        thumbnail_data="http://127.0.0.1:8500/untrusted.jpg",
    )
    provider = engine._make_thumb_provider(item)
    data = await provider()
    assert data is not None
    lookup.assert_awaited_once_with("fid_audio_1")
    assert fetched_urls == ["https://cdn.example.com/audio_cover.jpg"]


@pytest.mark.parametrize("proxy", [None, "http://proxy.invalid"])
async def test_thumbnail_skips_unpinnable_destination(monkeypatch, proxy):
    monkeypatch.setattr("app.core.cdn_transport._get_effective_proxy_url", lambda: proxy)
    resolve = AsyncMock(return_value=None)
    connect = Mock()
    monkeypatch.setattr(thumbnail, "_resolve_global_thumbnail_addresses", resolve)
    monkeypatch.setattr(thumbnail, "_build_pinned_thumbnail_session", connect)
    result = await thumbnail._fetch_thumbnail_url(
        "https://cover.example/image", "item", deadline=time.monotonic() + 5, stage_budget_s=5
    )
    assert result is None
    assert resolve.await_count == (0 if proxy else 1)
    connect.assert_not_called()
