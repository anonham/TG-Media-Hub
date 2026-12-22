"""Private evidence and crash-safe journal replacement."""

import json
import os
import stat
import tempfile
from contextlib import contextmanager
from pathlib import Path


def sync_dir(path: Path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def private_dir(path: Path, *, exclusive: bool = False):
    missing = []
    for entry in (path, *path.parents):
        if entry.exists():
            break
        missing.append(entry)
    path.mkdir(mode=0o700, parents=True, exist_ok=not exclusive)
    check_directory(path)
    for entry in missing:
        sync_dir(entry.parent)


def check_directory(path: Path):
    if not path.is_dir() or path.resolve() != path.absolute() or (os.name != "nt" and path.stat().st_mode & 0o077):
        raise ValueError("Unsafe evidence directory")
    if os.name == "nt":
        from .windows_acl import check_acl

        check_acl(path)


def evidence_dir(db: Path) -> Path:
    return db.parent.with_name(db.parent.name + ".evidence")


def check_file(path: Path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or (os.name != "nt" and info.st_mode & 0o077):
        raise ValueError("Unsafe evidence file")
    if os.name == "nt":
        from .windows_acl import check_acl

        check_acl(path)


@contextmanager
def open_private_input(path: Path):
    """Read only from the checked file, even if its directory entry is replaced."""
    if path.parent.resolve() != path.parent.absolute():
        raise ValueError("Unsafe private input directory")
    try:
        before = path.lstat()
    except FileNotFoundError as exc:
        raise ValueError("Missing private test input") from exc
    check_file(path)
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        opened = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_nlink != 1
            or not os.path.samestat(before, opened)
            or not os.path.samestat(opened, path.lstat())
            or path.parent.resolve() != path.parent.absolute()
        ):
            raise ValueError("Unsafe private input replacement")
        check_file(path)
        yield stream


def read_private_input(path: Path) -> bytes:
    """Bound the legacy dotenv input to 1 MiB."""
    limit = 1024 * 1024
    with open_private_input(path) as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Private configuration too large")
    return data


def append_record(path: Path, record: dict):
    private_dir(path.parent)
    check_file(path)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "a", encoding="utf-8") as stream:
        check_file(path)
        if not os.path.samestat(path.lstat(), os.fstat(fd)):
            raise ValueError("Evidence file changed")
        stream.write(json.dumps(record) + "\n")
        stream.flush()
        os.fsync(fd)
    sync_dir(path.parent)


def replace_record(path: Path, record: dict, *, indent: int | None = None):
    private_dir(path.parent)
    check_file(path)
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            check_file(Path(tmp))
            json.dump(record, stream, indent=indent)
            stream.write("\n")
            stream.flush()
            os.fsync(fd)
        os.replace(tmp, path)
        sync_dir(path.parent)
    finally:
        Path(tmp).unlink(missing_ok=True)
