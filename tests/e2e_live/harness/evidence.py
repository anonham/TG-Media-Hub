"""Private evidence and crash-safe journal replacement."""

import json
import os
import stat
import tempfile
from pathlib import Path


def sync_dir(path: Path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def private_dir(path: Path):
    missing = []
    for entry in (path, *path.parents):
        if entry.exists():
            break
        missing.append(entry)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.resolve() != path.absolute() or (os.name != "nt" and path.stat().st_mode & 0o077):
        raise ValueError("Unsafe evidence directory")
    if os.name == "nt":
        from .windows_acl import check_acl

        check_acl(path)
    for entry in missing:
        sync_dir(entry.parent)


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


def check_private_input(path: Path):
    """Check an existing input before reading it. Never repair user-owned permissions."""
    if path.parent.resolve() != path.parent.absolute():
        raise ValueError("Unsafe private input directory")
    check_file(path)
    if not path.is_file():
        raise ValueError("Missing private test input")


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
