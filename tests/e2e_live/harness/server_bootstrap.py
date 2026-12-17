"""Check scratch isolation before entering the unmodified production launcher."""

import os
import runpy
import sys
from pathlib import Path

# 以脚本方式启动时 sys.path[0] 是本文件目录, 仓库根不在其上——显式补入,
# 否则 from app import config 直接 ModuleNotFoundError
_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit("用法: server_bootstrap.py <scratch_dir>")
    scratch = Path(sys.argv[1]).resolve()
    if os.environ.get("TG_RUNTIME_DIR") != str(scratch):
        raise SystemExit("Missing isolated runtime")
    sys.path.insert(0, str(_REPO_ROOT / "tests"))
    from e2e_live.harness.scratch_env import check_empty

    check_empty(scratch)
    import sqlite3
    import time
    from contextlib import closing

    from app.config import settings

    if (
        Path(settings.DATA_DIR) != scratch
        or Path(settings.LOCK_PATH).resolve() != scratch / "tg_service.lock"
        or Path(settings.DB_PATH).resolve() != scratch / "tg_service.db"
        or settings.AUTO_RESUME_TASKS_ON_STARTUP
    ):
        raise SystemExit("Unexpected runtime configuration")
    with closing(sqlite3.connect(settings.DB_PATH)) as db, db:
        db.execute(
            "UPDATE system_settings SET value=?,updated_at=? WHERE key='default_target_channel'",
            (settings.DEFAULT_TARGET_CHANNEL, int(time.time())),
        )
    run_py = Path(__file__).resolve().parents[3] / "run.py"
    sys.argv = [str(run_py), *sys.argv[2:]]
    runpy.run_path(str(run_py), run_name="__main__")


if __name__ == "__main__":
    main()
