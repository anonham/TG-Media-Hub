"""媒体文件格式深度特征嗅探与防误判校验模块。

提供针对复合后缀 (如 .ts 兼属 MPEG Transport Stream 视频与 TypeScript 源码)
的微秒级无依赖二义性消除判定。
"""

import codecs
import os
import struct

from app.config import settings

TS_AMBIGUOUS_EXTENSIONS: tuple[str, ...] = (".ts", ".m2ts", ".mts")
MEDIA_HEAD_BYTES = 2048
UNKNOWN_MEDIA_REASON = "文件名无可识别后缀，文件头也未匹配受支持的媒体格式，已自动过滤"
DOCUMENT_EXTENSIONS = frozenset(
    {
        # 文档与办公
        ".chm",
        ".csv",
        ".doc",
        ".docx",
        ".md",
        ".pdf",
        ".ppt",
        ".pptx",
        ".rtf",
        ".txt",
        ".wps",
        ".xls",
        ".xlsx",
        # 电子书
        ".azw3",
        ".epub",
        ".mobi",
    }
)
_NON_MEDIA_EXTENSIONS = DOCUMENT_EXTENSIONS | frozenset(
    {
        # 压缩与镜像
        ".7z",
        ".bz2",
        ".dmg",
        ".gz",
        ".iso",
        ".rar",
        ".tar",
        ".tgz",
        ".xz",
        ".zip",
        # 软件与安装包
        ".apk",
        ".bat",
        ".dll",
        ".exe",
        ".ipa",
        ".msi",
        ".sh",
        # 网页、配置与代码
        ".c",
        ".cfg",
        ".cpp",
        ".css",
        ".htm",
        ".html",
        ".ini",
        ".java",
        ".js",
        ".json",
        ".jsx",
        ".log",
        ".py",
        ".sql",
        ".toml",
        ".tsx",
        ".xml",
        ".yaml",
        ".yml",
        # 专业设计工程
        ".ai",
        ".cdr",
        ".dwg",
        ".dxf",
        ".psd",
        # 字幕、播放列表、校验与网盘附属文件
        ".ass",
        ".cue",
        ".idx",
        ".lnk",
        ".lrc",
        ".m3u",
        ".m3u8",
        ".md5",
        ".nfo",
        ".par2",
        ".sfv",
        ".sha1",
        ".sha256",
        ".srt",
        ".ssa",
        ".sub",
        ".sup",
        ".torrent",
        ".url",
        ".vtt",
        ".webloc",
        # 下载未完成临时文件 (文件头常含真实媒体魔数，必须在嗅探前拦截)
        ".!qb",
        ".aria2",
        ".bc!",
        ".crdownload",
        ".downloading",
        ".part",
        ".partial",
        ".tmp",
    }
)
_MPEG_TS_PACKET_SIZES = (188, 192, 204)
_MPEG_TS_MIN_SYNC_PACKETS = 4
MPEG_TS_MIN_PROBE_BYTES = min(_MPEG_TS_PACKET_SIZES) * _MPEG_TS_MIN_SYNC_PACKETS
MPEG_TS_MIN_REJECTION_BYTES = max(_MPEG_TS_PACKET_SIZES) * _MPEG_TS_MIN_SYNC_PACKETS
_UTF8_INCREMENTAL_DECODER = codecs.getincrementaldecoder("utf-8")

# ASF GUIDs in little-endian wire order (Microsoft mixed-endian GUID / UUID.bytes_le)
# 75B22630-668E-11CF-A6D9-00AA0062CE6C (ASF_Header_Object)
_ASF_HEADER_OBJECT_GUID = b"\x30\x26\xb2\x75\x8e\x66\xcf\x11\xa6\xd9\x00\xaa\x00\x62\xce\x6c"
# B7DC0791-A9B7-11CF-8EE6-00C00C205365 (ASF_Stream_Properties_Object)
_ASF_STREAM_PROPERTIES_GUID = b"\x91\x07\xdc\xb7\xb7\xa9\xcf\x11\x8e\xe6\x00\xc0\x0c\x20\x53\x65"
# BC19EFC0-5B4D-11CF-A8FD-00805F5C442B (ASF_Video_Media)
_ASF_VIDEO_MEDIA_GUID = b"\xc0\xef\x19\xbc\x4d\x5b\xcf\x11\xa8\xfd\x00\x80\x5f\x5c\x44\x2b"
_ASF_HEADER_MIN_SIZE = 30
_ASF_OBJECT_HEADER_SIZE = 24
_ASF_STREAM_PROPERTIES_MIN_SIZE = 78


def is_plain_utf8_text(head: bytes) -> bool:
    """判断缓冲区是否为纯 UTF-8 文本源码 (含注释内多字节字符，不含控制符与 NUL)。"""
    if any((byte < 32 and byte not in (9, 10, 13)) or byte == 127 for byte in head):
        return False
    # 固定长度读取 (例如 2048 B) 可能在末尾截断多字节 UTF-8 字符：final=False 仅缓存末尾
    # 合法的不完整序列前缀，其余无效字节 (0xff、孤立续字节、overlong 前缀等) 直接判非文本
    try:
        text = _UTF8_INCREMENTAL_DECODER("strict").decode(head, final=False)
    except UnicodeDecodeError:
        return False
    return bool(text)


def is_valid_mpeg_ts_buffer(head: bytes, min_sync_packets: int = _MPEG_TS_MIN_SYNC_PACKETS) -> bool:
    """快速判定二进制头部是否符合 MPEG-TS (188/192/204 字节步进) 结构。

    - 周期同步字节校验：标准 MPEG-TS 封包长 188 字节，BDAV (M2TS) 长 192 字节，DVB/FEC 长 204 字节，
      每个封包首字节（或 M2TS 首包偏移后）严格以 0x47 (ASCII 'G') 同步字对齐。
    """
    if len(head) < min(_MPEG_TS_PACKET_SIZES) * min_sync_packets:
        return False

    # 拒绝纯 ASCII 与含多字节 UTF-8 注释的文本源码 (如 .ts TypeScript 注释中对齐的 'G')
    if is_plain_utf8_text(head):
        return False

    for stride in _MPEG_TS_PACKET_SIZES:
        needed = stride * min_sync_packets
        if len(head) < needed:
            continue
        max_start = len(head) - stride * (min_sync_packets - 1) - 3
        for start in range(max_start):
            # adaptation_field_control=0 is reserved, not a valid packet header.
            if all(
                head[start + i * stride] == 0x47 and head[start + i * stride + 3] & 0x30
                for i in range(min_sync_packets)
            ):
                return True
    return False


def _inspect_asf_stream_properties(head: bytes, offset: int, obj_size: int, buf_end: int) -> str:
    """Classify an ASF Stream Properties Object at `offset` within `head[:buf_end]`."""
    if obj_size < _ASF_STREAM_PROPERTIES_MIN_SIZE:
        return "invalid"
    if offset + _ASF_STREAM_PROPERTIES_MIN_SIZE > buf_end:
        return "truncated"
    type_data_len, ec_data_len = struct.unpack_from("<II", head, offset + 64)
    if _ASF_STREAM_PROPERTIES_MIN_SIZE + type_data_len + ec_data_len > obj_size:
        return "invalid"
    if offset + obj_size > buf_end:
        return "truncated"
    return "video" if head[offset + 24 : offset + 40] == _ASF_VIDEO_MEDIA_GUID else "other"


def _is_asf_video_header(head: bytes, *, file_size: int | None = None) -> bool:
    """Inspect an ASF Header Object within the bounded head buffer for a video stream."""
    if len(head) < _ASF_HEADER_MIN_SIZE or not head.startswith(_ASF_HEADER_OBJECT_GUID):
        return False
    header_size, num_objects, _reserved1, reserved2 = struct.unpack_from("<QIBB", head, 16)
    # When total file size is known (or the probe buffer is shorter than MEDIA_HEAD_BYTES,
    # meaning EOF was reached before the read budget), a declared header larger than the
    # available file length is truncated.
    known_eof_size = file_size if file_size is not None else (len(head) if len(head) < MEDIA_HEAD_BYTES else None)
    if (
        header_size < _ASF_HEADER_MIN_SIZE
        or reserved2 != 0x02
        or (known_eof_size is not None and header_size > known_eof_size)
    ):
        return False

    buf_end = min(len(head), header_size)
    offset = _ASF_HEADER_MIN_SIZE
    has_video = False
    for _ in range(num_objects):
        if offset + _ASF_OBJECT_HEADER_SIZE > header_size:
            return False
        if offset + _ASF_OBJECT_HEADER_SIZE > buf_end:
            break
        obj_guid = head[offset : offset + 16]
        obj_size = struct.unpack_from("<Q", head, offset + 16)[0]
        if obj_size < _ASF_OBJECT_HEADER_SIZE or offset + obj_size > header_size:
            return False
        if obj_guid == _ASF_STREAM_PROPERTIES_GUID:
            status = _inspect_asf_stream_properties(head, offset, obj_size, buf_end)
            if status == "invalid":
                return False
            if status == "truncated":
                break
            if status == "video":
                has_video = True
        offset += obj_size
    else:
        has_video = has_video and offset == header_size
    return has_video


def _is_mpeg_audio_frame(head: bytes) -> bool:
    # MPEG audio sync, non-reserved version, Layer III, non-free/non-bad bitrate and valid sample rate.
    return (
        len(head) >= 4
        and head[0] == 0xFF
        and head[1] & 0xE6 == 0xE2
        and head[1] & 0x18 != 0x08
        and head[2] >> 4 not in (0, 15)
        and head[2] & 0x0C != 0x0C
    )


def sniff_media_extension(head: bytes, *, file_size: int | None = None) -> str | None:
    """Return the logical media suffix for a bounded file prefix."""
    head = head[:MEDIA_HEAD_BYTES]
    if len(head) >= 12 and head[4:8] == b"ftyp":
        brand = head[8:12]
        # Only the supported MP4/QuickTime family. Other ftyp brands include still images.
        if brand.startswith(b"iso") or brand in (b"mp41", b"mp42", b"avc1", b"dash", b"MSNV"):
            brand = b"mp4 "
        return {b"qt  ": ".mov", b"M4A ": ".m4a", b"M4V ": ".m4v", b"mp4 ": ".mp4"}.get(brand)
    if head.startswith(_ASF_HEADER_OBJECT_GUID):
        return ".wmv" if _is_asf_video_header(head, file_size=file_size) else None
    if head.startswith(b"\x1a\x45\xdf\xa3"):
        return ".webm" if b"\x42\x82\x84webm" in head else ".mkv"
    if head.startswith(b"RIFF"):
        return {b"AVI ": ".avi", b"WEBP": ".webp", b"WAVE": ".wav"}.get(head[8:12])
    for signature, ext in (
        (b"FLV", ".flv"),
        (b"\xff\xd8\xff", ".jpg"),
        (b"\x89PNG\r\n\x1a\n", ".png"),
        (b"GIF87a", ".gif"),
        (b"GIF89a", ".gif"),
        (b"ID3", ".mp3"),
        (b"fLaC", ".flac"),
        (b"OggS", ".ogg"),
    ):
        if head.startswith(signature):
            return ext
    return ".mp3" if _is_mpeg_audio_frame(head) else (".ts" if is_valid_mpeg_ts_buffer(head) else None)


def normalized_file_extension(name: str) -> str:
    """Return a recognized media or non-media suffix, or '' when the file needs sniffing."""
    name = name.lower()
    if name.endswith(".d.ts"):
        return ".d.ts"
    ext = os.path.splitext(name)[1]
    if ext in settings.VALID_MEDIA_EXTENSIONS or ext in _NON_MEDIA_EXTENSIONS:
        return ext
    return ""


def media_suffix_rejection(name: str, *, allow_documents: bool = False) -> str | None:
    ext = normalized_file_extension(name)
    if allow_documents and ext in DOCUMENT_EXTENSIONS:
        return None
    if ext == ".d.ts":
        return "TypeScript 类型声明文件 (.d.ts)，已自动过滤"
    if ext and ext not in settings.VALID_MEDIA_EXTENSIONS:
        return f"非有效媒体格式 ({ext})，已自动过滤"
    return None


def is_valid_mpeg_ts_file(file_path: str) -> bool:
    """校验本地文件是否为合法的 MPEG-TS 视频文件。"""
    fname = os.path.basename(file_path).lower()
    if fname.endswith(".d.ts"):
        return False
    try:
        with open(file_path, "rb") as f:
            head = f.read(MEDIA_HEAD_BYTES)
        return is_valid_mpeg_ts_buffer(head)
    except OSError:
        return False


def local_media_extension(file_path: str) -> tuple[str | None, str | None]:
    """Resolve the media suffix once during scanning, or explain why the file was skipped."""
    name = os.path.basename(file_path)
    if reason := media_suffix_rejection(name):
        return None, reason
    ext = normalized_file_extension(name)
    if ext:
        if ext in TS_AMBIGUOUS_EXTENSIONS and not is_valid_mpeg_ts_file(file_path):
            return None, f"非有效 MPEG-TS 视频格式 ({ext} 疑似文本源码或不合规封包)，已自动过滤"
        return ext, None
    try:
        with open(file_path, "rb") as f:
            head = f.read(MEDIA_HEAD_BYTES)
            file_size = os.fstat(f.fileno()).st_size
        detected = sniff_media_extension(head, file_size=file_size)
    except OSError as exc:
        return None, f"无法读取文件头 ({exc.strerror})"
    return (detected, None) if detected else (None, UNKNOWN_MEDIA_REASON)


def is_supported_local_media(file_path: str) -> tuple[bool, str | None]:
    ext, reason = local_media_extension(file_path)
    return bool(ext), reason
