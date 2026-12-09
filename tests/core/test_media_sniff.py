"""MPEG-TS 与 TypeScript 代码媒体特征嗅探单元测试。"""

import struct
import subprocess

import pytest

from app.core.media_sniff import (
    is_plain_utf8_text,
    is_supported_local_media,
    is_valid_mpeg_ts_buffer,
    is_valid_mpeg_ts_file,
    sniff_media_extension,
)


def _make_synthetic_ts(packet_size: int = 188, num_packets: int = 5, start_offset: int = 0) -> bytes:
    """生成带有周期同步字 0x47 的模拟 TS 数据包。"""
    buf = bytearray(b"\x00" * start_offset)
    for i in range(num_packets):
        packet = bytearray(packet_size)
        # MPEG-TS 同步字节恒为 0x47
        packet[0] = 0x47
        # 携带包含 \x00 的典型 PID/头数据
        packet[1] = 0x00
        packet[2] = 0x11
        packet[3] = 0x10 + (i % 16)
        buf.extend(packet)
    return bytes(buf)


def test_is_plain_utf8_text_accepts_ascii_and_truncated_multibyte_tail():
    # 完整合法 UTF-8 (纯 ASCII 与含多字节注释)
    assert is_plain_utf8_text(b"const x = 1;\n" * 20)
    assert is_plain_utf8_text("/* Café */ const x = 1;\n".encode())
    # 固定长度读取恰好在合法多字节字符中间截断：允许 1-3 字节的不完整序列前缀
    assert is_plain_utf8_text(b"a" * 2046 + "你".encode()[:2])
    assert is_plain_utf8_text(b"a" * 10 + bytes.fromhex("f09f9880")[:3])  # 4 字节 emoji 截断于 3 字节
    assert is_plain_utf8_text(b"a" * 2047 + b"\xe4")


def test_is_plain_utf8_text_rejects_invalid_trailing_bytes():
    # (6006788077)：本质无效的字节不是截断序列，裁剪不得将其抹掉
    assert not is_plain_utf8_text(b"a" * 2047 + b"\xff")
    # 孤立续字节
    assert not is_plain_utf8_text(b"a" * 2047 + b"\x80")
    # overlong 3 字节前缀 (即使补全也非法)
    assert not is_plain_utf8_text(b"a" * 2047 + b"\xe0\x80")
    # 超出 U+10FFFF 的 4 字节前缀 (0xF4 0x90)
    assert not is_plain_utf8_text(b"a" * 2047 + b"\xf4\x90")
    # 控制符 / NUL 在解码前即被拒绝
    assert not is_plain_utf8_text(b"a" * 100 + b"\x00" + b"a" * 100)
    assert not is_plain_utf8_text(b"a" * 100 + b"\x01" + b"a" * 100)


def test_is_plain_utf8_text_rejects_prefix_only_buffer():
    # 仅含不完整前缀的极短缓冲不构成文本证据
    assert not is_plain_utf8_text(b"\xe4\xb8")


def test_is_valid_mpeg_ts_buffer_188():
    data = _make_synthetic_ts(188, 5)
    assert is_valid_mpeg_ts_buffer(data) is True


def test_is_valid_mpeg_ts_buffer_192():
    data = _make_synthetic_ts(192, 5)
    assert is_valid_mpeg_ts_buffer(data) is True


def test_is_valid_mpeg_ts_buffer_204():
    data = _make_synthetic_ts(204, 5)
    assert is_valid_mpeg_ts_buffer(data) is True


def test_is_valid_mpeg_ts_buffer_with_lead_offset():
    # 前置 12 字节的垃圾对齐数据
    data = _make_synthetic_ts(188, 5, start_offset=12)
    assert is_valid_mpeg_ts_buffer(data) is True


def test_is_valid_mpeg_ts_buffer_rejects_typescript_code():
    code = (
        b"import { ref, computed } from 'vue';\n\n"
        b"export interface UserInfo {\n"
        b"  id: number;\n"
        b"  name: string;\n"
        b"}\n\n"
        b"export function useUser() {\n"
        b"  const user = ref<UserInfo | null>(null);\n"
        b"  return { user };\n"
        b"}\n"
    )
    assert is_valid_mpeg_ts_buffer(code) is False


def test_is_valid_mpeg_ts_buffer_rejects_qt_xml():
    xml = (
        b'<?xml version="1.0" encoding="utf-8"?>\n'
        b"<!DOCTYPE TS>\n"
        b'<TS version="2.1" language="zh_CN">\n'
        b"<context>\n"
        b"    <name>MainWindow</name>\n"
        b"    <message>\n"
        b"        <source>Hello</source>\n"
        b"        <translation>\xe4\xbd\xa0\xe5\xa5\xbd</translation>\n"
        b"    </message>\n"
        b"</context>\n"
        b"</TS>\n"
    )
    assert is_valid_mpeg_ts_buffer(xml) is False


def test_is_valid_mpeg_ts_buffer_rejects_random_binary():
    # 包含 \x00 但没有规律 0x47 步进的随机二进制数据
    import random

    rng = random.Random(42)
    data = bytes(rng.getrandbits(8) for _ in range(1024))
    assert is_valid_mpeg_ts_buffer(data) is False


def test_is_valid_mpeg_ts_buffer_short():
    # 不足 4 个包长
    short_data = b"\x47\x00\x00\x10" * 10
    assert is_valid_mpeg_ts_buffer(short_data) is False


def test_is_valid_mpeg_ts_file(tmp_path):
    ts_video = tmp_path / "movie.ts"
    ts_video.write_bytes(_make_synthetic_ts(188, 6))
    assert is_valid_mpeg_ts_file(str(ts_video)) is True

    ts_code = tmp_path / "index.ts"
    ts_code.write_text("console.log('hello');", encoding="utf-8")
    assert is_valid_mpeg_ts_file(str(ts_code)) is False

    d_ts = tmp_path / "index.d.ts"
    d_ts.write_bytes(_make_synthetic_ts(188, 6))  # 即使二进制内容，后缀是 .d.ts 也拒绝
    assert is_valid_mpeg_ts_file(str(d_ts)) is False


def test_is_supported_local_media(tmp_path):
    # 1. 普通 MP4 视频
    mp4_file = tmp_path / "sample.mp4"
    mp4_file.write_bytes(b"dummy mp4")
    is_media, reason = is_supported_local_media(str(mp4_file))
    assert is_media is True
    assert reason is None

    # 2. 合法 TS 视频
    ts_file = tmp_path / "sample.ts"
    ts_file.write_bytes(_make_synthetic_ts(188, 6))
    is_media, reason = is_supported_local_media(str(ts_file))
    assert is_media is True
    assert reason is None

    # 3. TypeScript 源码文件
    code_file = tmp_path / "app.ts"
    code_file.write_text("export const x = 1;", encoding="utf-8")
    is_media, reason = is_supported_local_media(str(code_file))
    assert is_media is False
    assert "疑似文本源码" in str(reason)

    # 4. .d.ts 声明文件
    decl_file = tmp_path / "env.d.ts"
    decl_file.write_text("declare module '*.vue';", encoding="utf-8")
    is_media, reason = is_supported_local_media(str(decl_file))
    assert is_media is False
    assert ".d.ts" in str(reason)

    # 5. 非媒体文件 (.exe, .py)
    py_file = tmp_path / "main.py"
    py_file.write_text("print('hi')", encoding="utf-8")
    is_media, reason = is_supported_local_media(str(py_file))
    assert is_media is False
    assert "非有效媒体格式" in str(reason)


@pytest.mark.parametrize("extension", ["ts", "m2ts", "mts"])
def test_null_packets_before_video_are_accepted(tmp_dir, extension):
    from pathlib import Path

    from app.core.pipeline.utils import scan_folder_grouped
    from app.services.publisher_service import PublisherService

    # Three legal null packets occupy the first 564 bytes without any zero bytes.
    null_packet = b"\x47\x1f\xff\x10" + b"\xff" * 184
    recording = null_packet * 3 + _make_synthetic_ts()
    assert b"\x00" not in recording[:512]
    folder = Path(tmp_dir) / "recordings"
    folder.mkdir()
    path = folder / f"recording.{extension}"
    path.write_bytes(recording)

    assert is_valid_mpeg_ts_buffer(recording)
    assert is_supported_local_media(str(path)) == (True, None)
    assert scan_folder_grouped(str(folder)) == {str(folder): [str(path)]}
    report = PublisherService.inspect_folder(str(folder))
    assert report["videos"]["count"] == 1
    assert report["ignored_files"] == []


def test_mpeg_ts_without_any_zero_bytes():
    null_packet = b"\x47\x1f\xff\x10" + b"\xff" * 184
    assert is_valid_mpeg_ts_buffer(null_packet * 5)


def test_mpeg_ts_rejects_reserved_packet_header():
    invalid_packet = b"\x47\x1f\xff\x00" + b"\xff" * 184
    assert not is_valid_mpeg_ts_buffer(invalid_packet * 5)


def test_mpeg_ts_rejects_truncated_last_header():
    data = b"\xff" * 187 + _make_synthetic_ts(num_packets=4)
    assert not is_valid_mpeg_ts_buffer(data[: 188 * 4])


@pytest.mark.parametrize("stride", [188, 192, 204])
@pytest.mark.parametrize("prefix", [b"\xff" * 600, b"\x47\x1f\xff\x00" + b"\xff" * 596], ids=["junk", "invalid-header"])
def test_mpeg_ts_finds_later_valid_sequence(stride, prefix):
    assert is_valid_mpeg_ts_buffer(prefix + _make_synthetic_ts(stride, 4))


@pytest.mark.parametrize("stride", [188, 192, 204])
def test_mpeg_ts_skips_damaged_packet(stride):
    data = bytearray(_make_synthetic_ts(stride, 6))
    data[stride + 3] = 0  # The second packet has a reserved header.
    assert is_valid_mpeg_ts_buffer(bytes(data))


@pytest.mark.parametrize("stride", [188, 192, 204])
def test_aligned_typescript_is_rejected(tmp_path, stride):
    line = b"Global.foo(); //".ljust(stride - 1, b"x") + b"\n"
    source = line * 6
    assert not is_valid_mpeg_ts_buffer(source)
    path = tmp_path / "source.ts"
    path.write_bytes(source)
    is_media, reason = is_supported_local_media(str(path))
    assert not is_media
    assert "疑似文本源码" in reason


def test_binary_mpeg_ts_with_text_payload_is_accepted():
    packet = b"\x47\x1f\xff\x10" + b"Global.foo(); //".ljust(184, b"x")
    assert is_valid_mpeg_ts_buffer(packet * 5)


@pytest.mark.parametrize("stride", [188, 192, 204])
def test_aligned_typescript_with_utf8_comment_is_rejected(tmp_path, stride):
    line = b"/* Caf\xc3\xa9 */ Globa".ljust(stride - 1, b"x") + b"\n"
    source = line * 6
    assert not is_valid_mpeg_ts_buffer(source)
    path = tmp_path / "comment_utf8.ts"
    path.write_bytes(source)
    is_media, reason = is_supported_local_media(str(path))
    assert not is_media
    assert "疑似文本源码" in str(reason)


@pytest.mark.parametrize(
    ("head", "extension"),
    [
        (b"\0\0\0\x18ftypisom", ".mp4"),
        (b"\0\0\0\x14ftypqt  ", ".mov"),
        (b"\x1a\x45\xdf\xa3", ".mkv"),
        (b"\x1a\x45\xdf\xa3\x42\x82\x84webm", ".webm"),
        (_make_synthetic_ts(), ".ts"),
        (b"FLV\x01", ".flv"),
        (b"RIFF\0\0\0\0AVI ", ".avi"),
        (b"\xff\xd8\xff\xe0", ".jpg"),
        (b"\x89PNG\r\n\x1a\n", ".png"),
        (b"RIFF\0\0\0\0WEBP", ".webp"),
        (b"GIF87a", ".gif"),
        (b"GIF89a", ".gif"),
        (b"ID3", ".mp3"),
        (b"\xff\xfb\x90\x64", ".mp3"),
        (b"\xff\xfb\x00\x64", None),
        (b"fLaC", ".flac"),
        (b"OggS", ".ogg"),
        (b"RIFF\0\0\0\0WAVE", ".wav"),
        (b"\xff\xf1\x50\x80", None),
        (b"\0\0\0\x18ftypavif", None),
        (b"", None),
        (b"hello world", None),
        (b"\xff" * 2048, None),
        (b"RIFF", None),
        (b"PK\x03\x04", None),
    ],
)
def test_sniff_media_extension(head, extension):
    assert sniff_media_extension(head) == extension


@pytest.mark.parametrize(
    "title",
    [
        "【1歳の娘がいるママが久しぶりに旦...   雄 -YUU-",
        "2026.12.06 婚礼现场",
        "2026.12",
        "Ep.01",
        "Vol.1 完整版",
        "Show.S01.E02",
        "Show.part.E02",
        "Title.Vol.II",
        "movie.mp",
    ],
)
def test_dotted_title_without_real_suffix_falls_through_to_sniff(tmp_path, title):
    from app.core.media_sniff import (
        UNKNOWN_MEDIA_REASON,
        local_media_extension,
        media_suffix_rejection,
        normalized_file_extension,
    )

    assert normalized_file_extension(title) == ""
    assert media_suffix_rejection(title) is None

    mp4_path = tmp_path / title
    mp4_path.write_bytes(b"\0\0\0\x18ftypisom" + b"\0" * 64)
    assert local_media_extension(str(mp4_path)) == (".mp4", None)

    mp4_path.write_bytes(b"just plain text")
    assert local_media_extension(str(mp4_path)) == (None, UNKNOWN_MEDIA_REASON)


@pytest.mark.parametrize(
    "name",
    [
        "notes.txt",
        "draft.rtf",
        "slides.PPTX",
        "sheet.xlsx",
        "index.nfo",
        "sub.srt",
        "bluray.sup",
        "paper.PDF",
        "book.epub",
        "book.mobi",
        "book.azw3",
        "archive.zip",
        "archive.RAR",
        "pack.7z",
        "bundle.tar.gz",
        "bundle.tgz",
        "installer.ISO",
        "macos.dmg",
        "app.apk",
        "app.ipa",
        "setup.msi",
        "types.d.ts",
        "metadata.JSON",
        "index.html",
        "legacy.htm",
        "feed.xml",
        "dump.sql",
        "main.cpp",
        "manifest.csv",
        "player.JS",
        "poster.psd",
        "vector.ai",
        "blueprint.dwg",
        "promo.url",
        "shortcut.lnk",
        "playlist.m3u8",
        "movie.mp4.part",
        "movie.mp4.crdownload",
        "movie.mp4.aria2",
        "movie.mp4.!qb",
        "movie.mp4.bc!",
        "movie.mp4.tmp",
    ],
)
def test_real_nonmedia_suffixes_are_still_rejected(name):
    from app.core.media_sniff import media_suffix_rejection

    assert media_suffix_rejection(name) is not None


def test_non_media_extensions_disjoint_from_valid_media_extensions():
    from app.config import settings
    from app.core.media_sniff import _NON_MEDIA_EXTENSIONS

    assert _NON_MEDIA_EXTENSIONS.isdisjoint(settings.VALID_MEDIA_EXTENSIONS)
    assert all(ext.startswith(".") and ext == ext.lower() for ext in _NON_MEDIA_EXTENSIONS)


@pytest.mark.parametrize("name", ["movie.mp4.part", "movie.mp4.crdownload", "movie.mp4.!qb", "movie.mp4.tmp"])
def test_incomplete_download_with_mp4_header_is_rejected_before_sniff(tmp_path, name):
    from app.core.media_sniff import local_media_extension

    path = tmp_path / name
    path.write_bytes(b"\0\0\0\x18ftypisom" + b"\0" * 64)
    ext, reason = local_media_extension(str(path))
    assert ext is None
    assert reason is not None
    assert "非有效媒体格式" in reason


_ASF_HEADER_GUID = b"\x30\x26\xb2\x75\x8e\x66\xcf\x11\xa6\xd9\x00\xaa\x00\x62\xce\x6c"
_ASF_FILE_PROPS_GUID = b"\xa1\xdc\xab\x8c\x47\xa9\xcf\x11\x8e\xe4\x00\xc0\x0c\x20\x53\x65"
_ASF_STREAM_PROPS_GUID = b"\x91\x07\xdc\xb7\xb7\xa9\xcf\x11\x8e\xe6\x00\xc0\x0c\x20\x53\x65"
_ASF_VIDEO_MEDIA_GUID = b"\xc0\xef\x19\xbc\x4d\x5b\xcf\x11\xa8\xfd\x00\x80\x5f\x5c\x44\x2b"
_ASF_AUDIO_MEDIA_GUID = b"\x40\x9e\x69\xf8\x4d\x5b\xcf\x11\xa8\xfd\x00\x80\x5f\x5c\x44\x2b"
_ASF_CONTENT_DESC_GUID = b"\x33\x26\xb2\x75\x8e\x66\xcf\x11\xa6\xd9\x00\xaa\x00\x62\xce\x6c"


def _asf_obj(guid: bytes, payload: bytes, *, declared_size: int | None = None) -> bytes:
    size = (24 + len(payload)) if declared_size is None else declared_size
    return guid + struct.pack("<Q", size) + payload


def _asf_stream_props(
    stream_type_guid: bytes,
    *,
    type_data: bytes = b"",
    ec_data: bytes = b"",
    declared_type_len: int | None = None,
    declared_ec_len: int | None = None,
    declared_size: int | None = None,
) -> bytes:
    td_len = len(type_data) if declared_type_len is None else declared_type_len
    ec_len = len(ec_data) if declared_ec_len is None else declared_ec_len
    payload = (
        stream_type_guid
        + (b"\x00" * 16)  # error correction type GUID
        + struct.pack("<QIIHI", 0, td_len, ec_len, 1, 0)
        + type_data
        + ec_data
    )
    return _asf_obj(_ASF_STREAM_PROPS_GUID, payload, declared_size=declared_size)


def _asf_header(
    *children: bytes,
    header_size: int | None = None,
    num_objects: int | None = None,
    reserved1: int = 0x01,
    reserved2: int = 0x02,
) -> bytes:
    body = b"".join(children)
    total = (30 + len(body)) if header_size is None else header_size
    count = len(children) if num_objects is None else num_objects
    return _ASF_HEADER_GUID + struct.pack("<QIBB", total, count, reserved1, reserved2) + body


def test_sniff_asf_wmv_video_headers():
    # Single video stream
    wmv_single = _asf_header(_asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 16))
    assert sniff_media_extension(wmv_single) == ".wmv"

    # File Properties + Audio stream + Video stream
    wmv_multi = _asf_header(
        _asf_obj(_ASF_FILE_PROPS_GUID, b"\x00" * 80),
        _asf_stream_props(_ASF_AUDIO_MEDIA_GUID, type_data=b"\x00" * 28),
        _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 55),
    )
    assert sniff_media_extension(wmv_multi) == ".wmv"

    # Large ASF Header (> 2048 B) where Video Stream Properties fits inside the first 2048 bytes
    video_obj = _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 32)
    big_meta = _asf_obj(_ASF_CONTENT_DESC_GUID, b"\x00" * 3000)
    large_wmv = _asf_header(video_obj, big_meta)
    assert len(large_wmv) > 2048
    assert sniff_media_extension(large_wmv) == ".wmv"
    assert sniff_media_extension(large_wmv, file_size=len(large_wmv)) == ".wmv"

    # Large ASF Header with a 3rd child starting past the 2048 B probe window (early break on object header)
    large_wmv_with_later_child = _asf_header(
        video_obj,
        big_meta,
        _asf_stream_props(_ASF_AUDIO_MEDIA_GUID, type_data=b"\x00" * 28),
    )
    assert sniff_media_extension(large_wmv_with_later_child) == ".wmv"
    assert sniff_media_extension(large_wmv_with_later_child, file_size=len(large_wmv_with_later_child)) == ".wmv"


def test_sniff_asf_rejects_audio_only_wma_and_non_stream_guid_spoof():
    wma_only = _asf_header(
        _asf_obj(_ASF_FILE_PROPS_GUID, b"\x00" * 80),
        _asf_stream_props(_ASF_AUDIO_MEDIA_GUID, type_data=b"\x00" * 28),
    )
    assert sniff_media_extension(wma_only) is None

    # Video GUID placed inside a non-Stream-Properties object must not trigger .wmv
    spoofed_wma = _asf_header(
        _asf_obj(_ASF_CONTENT_DESC_GUID, _ASF_VIDEO_MEDIA_GUID * 2),
        _asf_stream_props(_ASF_AUDIO_MEDIA_GUID, type_data=b"\x00" * 28),
    )
    assert sniff_media_extension(spoofed_wma) is None


@pytest.mark.parametrize(
    "head",
    [
        pytest.param(_ASF_HEADER_GUID, id="guid-only"),
        pytest.param(_ASF_HEADER_GUID + b"\x00" * 13, id="incomplete-header-prefix"),
        pytest.param(_asf_header(header_size=29, num_objects=0), id="header-size-too-small"),
        pytest.param(
            _asf_header(_asf_stream_props(_ASF_VIDEO_MEDIA_GUID), reserved2=0x00),
            id="bad-reserved2",
        ),
        pytest.param(_asf_header(num_objects=0), id="zero-objects"),
        pytest.param(
            _asf_header(_asf_stream_props(_ASF_VIDEO_MEDIA_GUID))[:-1],
            id="truncated-header-short-buffer",
        ),
        pytest.param(
            _asf_header(_asf_stream_props(_ASF_VIDEO_MEDIA_GUID))[: 30 + 40],
            id="truncated-after-video-guid",
        ),
        pytest.param(
            _asf_header(
                _asf_obj(_ASF_CONTENT_DESC_GUID, b"\x00" * (2048 - 30 - 24 - 50)),
                _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 32),
            )[:2048],
            id="video-stream-fixed-header-cut-at-2048",
        ),
        pytest.param(
            _asf_header(_asf_obj(_ASF_FILE_PROPS_GUID, b"", declared_size=0), _asf_stream_props(_ASF_VIDEO_MEDIA_GUID)),
            id="child-size-zero",
        ),
        pytest.param(
            _asf_header(
                _asf_stream_props(_ASF_VIDEO_MEDIA_GUID),
                header_size=30 + 78 - 1,
            ),
            id="child-exceeds-header-size",
        ),
        pytest.param(
            _asf_header(_asf_stream_props(_ASF_VIDEO_MEDIA_GUID), num_objects=2),
            id="num-objects-overflows-header-size",
        ),
        pytest.param(
            _asf_header(
                _asf_obj(_ASF_STREAM_PROPS_GUID, _ASF_VIDEO_MEDIA_GUID + b"\x00" * 20),
            ),
            id="stream-props-shorter-than-78",
        ),
        pytest.param(
            _asf_header(
                _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 16, declared_type_len=32),
            ),
            id="stream-props-data-lengths-overflow-object",
        ),
        pytest.param(
            _asf_header(
                _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 16),
                header_size=30 + 78 + 16 + 16,
            )
            + b"\x00" * 16,
            id="trailing-bytes-inside-full-header",
        ),
        pytest.param(
            (
                _asf_header(
                    _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 16),
                    header_size=3000,
                )
            ).ljust(2048, b"\x00"),
            id="trailing-bytes-inside-large-header",
        ),
        pytest.param(
            _asf_header(
                _asf_stream_props(
                    _ASF_VIDEO_MEDIA_GUID,
                    type_data=b"\x00" * 2900,
                    declared_size=3000,
                ),
                header_size=3030,
            )[:2048],
            id="video-stream-object-truncated-at-2048",
        ),
    ],
)
def test_sniff_asf_rejects_truncated_and_malformed_headers(head):
    assert sniff_media_extension(head) is None


def test_sniff_asf_rejects_exact_2048_byte_truncated_file_with_known_file_size(tmp_path):
    from app.core.media_sniff import UNKNOWN_MEDIA_REASON, local_media_extension

    video_obj = _asf_stream_props(_ASF_VIDEO_MEDIA_GUID, type_data=b"\x00" * 32)
    big_meta = _asf_obj(_ASF_CONTENT_DESC_GUID, b"\x00" * 3000)
    large_wmv = _asf_header(video_obj, big_meta)
    truncated_2048 = large_wmv[:2048]
    assert len(truncated_2048) == 2048

    assert sniff_media_extension(truncated_2048, file_size=len(large_wmv)) == ".wmv"
    assert sniff_media_extension(truncated_2048, file_size=2048) is None

    truncated_file = tmp_path / "truncated_asf"
    truncated_file.write_bytes(truncated_2048)
    assert local_media_extension(str(truncated_file)) == (None, UNKNOWN_MEDIA_REASON)

    valid_file = tmp_path / "valid_large_asf"
    valid_file.write_bytes(large_wmv)
    assert local_media_extension(str(valid_file)) == (".wmv", None)


def test_sniff_real_ffmpeg_wmv_and_wma_extensionless_files(tmp_path):
    from app.core.media_sniff import UNKNOWN_MEDIA_REASON, local_media_extension

    wmv_src = tmp_path / "sample.wmv"
    wma_src = tmp_path / "sample.wma"
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x120:rate=10:duration=1",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:v",
            "wmv2",
            "-c:a",
            "wmav2",
            str(wmv_src),
        ],
        check=True,
    )
    subprocess.run(
        [
            "ffmpeg",
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-c:a",
            "wmav2",
            str(wma_src),
        ],
        check=True,
    )

    wmv_no_ext = tmp_path / "extensionless_wmv"
    wma_no_ext = tmp_path / "extensionless_wma"
    wmv_no_ext.write_bytes(wmv_src.read_bytes())
    wma_no_ext.write_bytes(wma_src.read_bytes())

    assert local_media_extension(str(wmv_no_ext)) == (".wmv", None)
    assert local_media_extension(str(wma_no_ext)) == (None, UNKNOWN_MEDIA_REASON)
