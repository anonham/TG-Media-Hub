"""Private source-arm intent and read-only recovery. No retries or deletion authority."""

import hashlib
import json
import secrets
from contextlib import closing

from .db_readonly import connect_ro
from .delivery_journal import Trial
from .evidence import private_dir, read_private_input, replace_record
from .round_cleanup import Scope


def _digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def prepare(trials, watermark, payload, *, stage_watermark=0):
    files = payload["remote_files"]
    ids = [f.get("file_id") for f in files]
    if (
        not ids
        or not all(ids)
        or len(set(ids)) != len(ids)
        or any(f.get("is_dir") for f in files)
        or payload["target_channel"] != trials.target
    ):
        raise ValueError("Invalid submission scope")
    root = trials.root / secrets.token_hex(12)
    private_dir(root, exclusive=True)
    with closing(connect_ro(trials.db)) as conn:
        before = [r[0] for r in conn.execute("SELECT id FROM task_queue")]
    replace_record(
        root / "submit_pending.json",
        dict(
            run=trials.root.name,
            db=str(trials.db),
            sender=trials.sender,
            target=trials.target,
            stage=trials.stage,
            watermark=watermark,
            stage_watermark=stage_watermark,
            before=before,
            payload=payload,
            digest=_digest(payload),
        ),
    )
    return root


def _matches(params, payload):
    files = params.get("remote_files", [])
    return (
        bool(files)
        and len(files) == len(payload["remote_files"])
        and all(
            all(got.get(k) == v for k, v in expected.items())
            for got, expected in zip(files, payload["remote_files"], strict=True)
        )
        and all(params.get(k) == v for k, v in payload.items() if k not in ("account_id", "remote_files"))
    )


def bind(root, trials, *, response_id=None, quiescent=False):
    """On unknown HTTP results call only after stopping the original writer."""
    data = json.loads(read_private_input(root / "submit_pending.json"))
    payload = data["payload"]
    if (
        (not quiescent and not response_id)
        or root.parent != trials.root
        or data["db"] != str(trials.db)
        or data["run"] != trials.root.name
        or data["sender"] != trials.sender
        or data.get("stage", "") != trials.stage
        or data["target"] != trials.target
        or payload["target_channel"] != trials.target
        or _digest(payload) != data["digest"]
        or (root / "scope.json").exists()
    ):
        raise ValueError("Invalid submission binding")
    account = payload["account_id"]
    with closing(connect_ro(trials.db)) as conn:
        owner = conn.execute("SELECT user_id FROM tg_accounts WHERE id=?", (account,)).fetchone()
        rows = conn.execute(
            "SELECT id,params_json FROM task_queue WHERE task_type='pikpak_publish' AND account_id=?", (account,)
        )
        ids = [tid for tid, raw in rows if tid not in data["before"] and _matches(json.loads(raw), payload)]
    if (
        not owner
        or str(owner[0]) != str(trials.sender)
        or len(ids) != 1
        or (response_id is not None and ids != [response_id])
    ):
        raise RuntimeError("No unique verified submission")
    scope = Scope(data["run"], ids[0], account, trials.sender, trials.target, trials.stage)
    trial = Trial(
        trials.root,
        trials.db,
        scope,
        data["watermark"],
        service=True,
        pending=root,
        stage_watermark=data.get("stage_watermark", 0),
    )
    trials.items.append(trial)
    return trial


def submit(api, server, trials, watermark, payload, budget, *, stage_watermark=0):
    root = prepare(trials, watermark, payload, stage_watermark=stage_watermark)
    try:
        response = api.post("/api/pikpak/publish", json=payload, timeout=min(60.0, budget.remaining()))
        response.raise_for_status()
        task = response.json()["task_id"]
        if not isinstance(task, str) or not task:
            raise ValueError("Missing task ID")
    except Exception as exc:
        server.stop()
        try:
            bind(root, trials, quiescent=True)
        except Exception as recovery:
            exc.add_note("Submission retained for manual reconciliation: " + type(recovery).__name__)
        raise
    return bind(root, trials, response_id=task)
