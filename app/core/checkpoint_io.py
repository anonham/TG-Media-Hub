"""Directory-bound I/O for isolated download checkpoints."""

import json
import os
import secrets
import stat
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, suppress
from pathlib import Path
from typing import Any, BinaryIO

from app.config import settings

if sys.platform == "win32":

    def _pin_windows(directory: Path, stack: ExitStack) -> None:
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        create = kernel.CreateFileW
        create.argtypes = (
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        )
        create.restype = wintypes.HANDLE
        close = kernel.CloseHandle
        close.argtypes = (wintypes.HANDLE,)
        # OPEN_EXISTING, BACKUP_SEMANTICS | OPEN_REPARSE_POINT. No FILE_SHARE_DELETE.
        handle = create(str(directory), 0, 3, None, 3, 0x02200000, None)
        if handle == ctypes.c_void_p(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        stack.callback(close, handle)
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("Unsafe checkpoint directory")


@contextmanager
def parent(path: Path) -> Iterator[tuple[int | None, str]]:
    target = path.absolute()
    root = Path(settings.DOWNLOAD_DIR).absolute()
    if ".." in target.parts or not target.parent.is_relative_to(root):
        raise ValueError("Unsafe checkpoint location")
    with ExitStack() as stack:
        directory = Path(target.anchor)
        fd = None
        for component in target.parent.parts[1:]:
            directory /= component
            if sys.platform == "win32":
                _pin_windows(directory, stack)
            else:
                fd = os.open(
                    directory if fd is None else component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd
                )
                stack.callback(os.close, fd)
        yield fd, str(target) if fd is None else target.name


def _regular(info: os.stat_result) -> os.stat_result:
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise ValueError("Unsafe checkpoint file")
    return info


def inspect_file(path: Path) -> os.stat_result:
    with parent(path) as (fd, name):
        return _regular(os.stat(name, dir_fd=fd, follow_symlinks=False))


def _check_existing(fd: int | None, name: str) -> None:
    with suppress(FileNotFoundError):
        _regular(os.stat(name, dir_fd=fd, follow_symlinks=False))


def open_part(path: Path, *, create: bool = False, readonly: bool = False) -> BinaryIO:
    with parent(path) as (fd, name):
        _check_existing(fd, name)
        flags = os.O_RDONLY if readonly else os.O_RDWR
        if create:
            flags |= os.O_CREAT
        flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
        stream = os.fdopen(os.open(name, flags, 0o600, dir_fd=fd), "rb" if readonly else "rb+")
        try:
            info = _regular(os.fstat(stream.fileno()))
            if not os.path.samestat(info, _regular(os.stat(name, dir_fd=fd, follow_symlinks=False))):
                raise ValueError("Checkpoint changed")
            return stream
        except BaseException:
            stream.close()
            raise


def unlink(path: Path) -> None:
    with parent(path) as (fd, name), suppress(FileNotFoundError):
        _check_existing(fd, name)
        os.unlink(name, dir_fd=fd)


def publish(part: Path, target: Path) -> None:
    part, target = part.absolute(), target.absolute()
    if part.parent != target.parent:
        raise ValueError("Checkpoint directory changed")
    with parent(target) as (fd, name):
        source = part.name if fd is not None else str(part.absolute())
        _regular(os.stat(source, dir_fd=fd, follow_symlinks=False))
        _check_existing(fd, name)
        os.replace(source, name, src_dir_fd=fd, dst_dir_fd=fd)


def save(path: Path, data: dict[str, Any], sync: bool) -> None:
    with parent(path) as (fd, name):
        _check_existing(fd, name)
        tmp = str(Path(name).with_name(".checkpoint-" + secrets.token_hex(12) + ".tmp"))
        handle = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=fd)
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as stream:
                identity = os.fstat(handle)
                json.dump(data, stream)
                if sync:
                    stream.flush()
                    os.fsync(handle)
            if not os.path.samestat(identity, _regular(os.stat(tmp, dir_fd=fd, follow_symlinks=False))):
                raise ValueError("Checkpoint changed")
            _check_existing(fd, name)
            os.replace(tmp, name, src_dir_fd=fd, dst_dir_fd=fd)
            # POSIX rename durability requires syncing the pinned parent as well.
            if sync and fd is not None:
                os.fsync(fd)
        except BaseException:
            with suppress(OSError):
                os.unlink(tmp, dir_fd=fd)
            raise
