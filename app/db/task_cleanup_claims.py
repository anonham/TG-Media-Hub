"""Coordinate cleanup retries with task deletion in the API process."""

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from threading import Lock

_lock = Lock()
_claims: set[str] = set()


@contextmanager
def claim_idle_tasks(task_ids: Iterable[str]) -> Iterator[list[str]]:
    with _lock:
        claimed = [task_id for task_id in dict.fromkeys(task_ids) if task_id not in _claims]
        _claims.update(claimed)
    try:
        yield claimed
    finally:
        with _lock:
            _claims.difference_update(claimed)
