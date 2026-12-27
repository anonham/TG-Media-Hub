"""Temporary directory cleanup shared by the per-test and per-worker sandboxes."""

import errno
import gc
import shutil
import time
from pathlib import Path


def remove_test_tree(path: str | Path) -> None:
    """Retry transient open-handle failures without scanning the heap on every test."""
    for attempt in range(3):
        try:
            shutil.rmtree(path)
            return
        except FileNotFoundError:
            if Path(path).exists():
                raise
            return
        except OSError as exc:
            if attempt == 2 or exc.errno not in (errno.EACCES, errno.EPERM, errno.EBUSY, errno.ENOTEMPTY):
                raise
            if attempt == 0:
                gc.collect()
            time.sleep(0.05)
