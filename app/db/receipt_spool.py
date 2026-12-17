"""Private, database-local retry journal. A replay is idempotent in record_update."""

import sqlite3
from collections.abc import Iterable, Iterator
from contextlib import closing, contextmanager
from pathlib import Path

from app.config import secure_file_permissions, settings
from app.db.database import db_cursor
from app.db.volume_receipts import intent_key

BATCH = 64
HIGH_WATER = 2048


def path() -> Path:
    return Path(f"{settings.DB_PATH}.receipts.sqlite3")


@contextmanager
def _open() -> Iterator[sqlite3.Connection]:
    file = path()
    with closing(sqlite3.connect(file)) as db, db:
        secure_file_permissions(str(file))
        db.execute(
            "CREATE TABLE IF NOT EXISTS receipts (sender INTEGER, scope TEXT, rid INTEGER, mid INTEGER,"
            " PRIMARY KEY(sender, scope, rid, mid)) WITHOUT ROWID"
        )
        yield db


@contextmanager
def _open_existing() -> Iterator[sqlite3.Connection | None]:
    file = path()
    if not file.exists():
        yield None
        return
    # Use mode=rw (not ro) so a mid-write crash's hot rollback journal can recover,
    # without creating missing files, re-running DDL, or re-applying permissions.
    uri = f"{file.resolve().as_uri()}?mode=rw"
    try:
        conn = sqlite3.connect(uri, uri=True)
    except sqlite3.OperationalError:
        if not file.exists():
            yield None
            return
        raise
    with closing(conn) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='receipts'").fetchone() is None:
            yield None
            return
        yield db


def save(sender: int, scope: str, pairs: tuple[tuple[int, int], ...]) -> None:
    with _open() as db:
        db.executemany("INSERT OR IGNORE INTO receipts VALUES (?,?,?,?)", ((sender, scope, r, m) for r, m in pairs))


def promote(sender: int, scope: str) -> None:
    # Only a verified session may release its quarantined observations.
    if scope and scope not in ("unknown", "manual") and not scope.endswith(":manual") and path().exists():
        with _open() as db:
            db.execute("UPDATE OR REPLACE receipts SET scope='' WHERE sender=? AND scope=?", (sender, scope))


def _query_candidates(db: sqlite3.Connection, sender: int, account: int, rid: int) -> list[tuple[str, int]]:
    return db.execute(
        "SELECT scope,mid FROM receipts WHERE sender=? AND rid=? "
        "AND (scope GLOB ? OR scope IN ('unknown','manual')) ORDER BY scope,mid",
        (sender, rid, f"{account}:*"),
    ).fetchall()


def review_candidates(sender: int, account: int, rid: int) -> list[tuple[str, int]]:
    """Hints only. Never promote a different credential on the strength of a sender ID."""
    with _open_existing() as db:
        if db is None:
            return []
        return _query_candidates(db, sender, account, rid)


def review_candidates_map(keys: Iterable[tuple[int, int, int]]) -> dict[tuple[int, int, int], list[tuple[str, int]]]:
    """Batch hint lookup over a single connection."""
    unique = set(keys)
    if not unique:
        return {}
    with _open_existing() as db:
        if db is None:
            return {}
        result: dict[tuple[int, int, int], list[tuple[str, int]]] = {}
        for sender, account, rid in unique:
            if hints := _query_candidates(db, sender, account, rid):
                result[(sender, account, rid)] = hints
        return result


def reviewed(sender: int, rid: int, hints: list[tuple[str, int]]) -> None:
    # The main journal commits first. A crash can require another review, never lose evidence.
    if hints:
        with _open() as db:
            db.executemany(
                "DELETE FROM receipts WHERE sender=? AND scope=? AND rid=? AND mid=?",
                ((sender, scope, rid, mid) for scope, mid in hints),
            )


def batch(sender: int) -> list[tuple[int, int]]:
    with _open_existing() as db:
        if db is None:
            return []
        return db.execute(
            "SELECT rid,mid FROM receipts WHERE sender=? AND scope='' LIMIT ?", (sender, BATCH)
        ).fetchall()


def acknowledge(sender: int, pairs: list[tuple[int, int]]) -> None:
    with _open() as db:
        db.executemany(
            "DELETE FROM receipts WHERE sender=? AND scope='' AND rid=? AND mid=?", ((sender, r, m) for r, m in pairs)
        )


def full(sender: int) -> bool:
    with _open_existing() as db:
        if db is None:
            return False
        return (
            db.execute(
                "SELECT 1 FROM receipts WHERE sender=? AND scope='' LIMIT 1 OFFSET ?", (sender, HIGH_WATER - 1)
            ).fetchone()
            is not None
        )


def unresolved(sender: int) -> bool:
    if not path().exists():
        return False
    # Unverified observations cannot establish a mapping. Discard only exact
    # rows with no corresponding intent, never a concurrently arrived batch.
    with _open() as db, db_cursor() as cursor:
        rows = db.execute("SELECT scope,rid,mid FROM receipts WHERE sender=? LIMIT ?", (sender, BATCH)).fetchall()
        for scope, rid, mid in rows:
            if (
                not scope
                or cursor.execute("SELECT 1 FROM system_settings WHERE key=?", (intent_key(sender, rid),)).fetchone()
            ):
                return True
            db.execute("DELETE FROM receipts WHERE sender=? AND scope=? AND rid=? AND mid=?", (sender, scope, rid, mid))
        return db.execute("SELECT 1 FROM receipts WHERE sender=? LIMIT 1", (sender,)).fetchone() is not None
