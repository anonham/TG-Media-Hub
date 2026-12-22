"""Private receipt inventory. Discovery never grants deletion authority."""

import json
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass, field
from pathlib import Path

from app.db.volume_receipts import PREFIX
from app.db.volume_staging import mapping_conflict, pending
from app.volume_plan import digest

from .db_readonly import connect_ro
from .evidence import append_record


@dataclass(frozen=True)
class Receipt:
    task: str
    peer: str
    mid: int
    kind: str
    sender: int = 0
    account: int = 0
    volume: str = ""
    media: int = 0
    run: str = ""
    file_id: str = ""


@dataclass
class Inventory:
    rows: list[Receipt] = field(default_factory=list)
    holds: set[str] = field(default_factory=set)
    status: str = "missing"
    account: int = 0
    stage_targets: set[str] = field(default_factory=set)
    task: str = ""

    def save(self, path: Path):
        record = dict(
            task=self.task,
            status=self.status,
            account=self.account,
            holds=sorted(self.holds),
            rows=[asdict(row) for row in self.rows],
        )
        append_record(path, record)

    def add_plan(self, task, plan, account, file_id=""):
        identity = plan["identity"]
        peer, sender = str(identity["peer"]), identity["sender"]
        self.holds.add("unsettled")
        for v in plan["volumes"]:
            for kind in ("message", "card"):
                if receipt := v.get(kind):
                    self.rows.append(
                        Receipt(
                            task,
                            peer,
                            receipt["id"],
                            kind,
                            sender,
                            identity.get("account") or account,
                            v["key"],
                            receipt["media_id"],
                            file_id=file_id,
                        )
                    )
            if op := v.get("pending"):
                self.rows.append(
                    Receipt(
                        task,
                        peer,
                        op.get("edit", 0),
                        "edit" if op.get("edit") else "unknown",
                        sender,
                        account,
                        v["key"],
                        op["media_id"],
                        file_id=file_id,
                    )
                )
            if stage := v.get("stage"):
                self.rows.append(
                    Receipt(
                        task,
                        str(stage["peer"]),
                        0,
                        "stage-intent",
                        stage["sender"],
                        stage["account"],
                        v["key"],
                        stage["media_id"],
                        file_id=file_id,
                    )
                )

    def add_index(self, task, state, sender):
        if state.get("task") == task:
            self.holds.add("unknown")
            self.rows.append(Receipt(task, str(state["peer"]), state["mid"], "unknown", sender))
        if "stage" not in state or not any(d["task"] == task for d in state["deps"]):
            return
        op = state["stage"]
        self.stage_targets.add(str(op["target"]))
        if state["seal"] != digest(op) or sender != op["sender"] or mapping_conflict(state):
            self.holds.add("conflict")
        if not pending(state) or any(d["task"] != task for d in state["deps"]):
            self.holds.add("dependency")
        phase = state["phase"]
        deleted = phase == "gone" and state.get("problem") == "deleted"
        if phase not in ("held", "archived", "gone") or (state.get("problem") and not deleted) or state.get("copies"):
            self.holds.add("unknown")
        if state["source"] <= 0 or set(state.get("observed", [])) - {state["source"]}:
            self.holds.add("conflict")
        kind = {"held": "stage", "gone": "gone-stage"}.get(phase, "retired-stage")
        for mid in {state["mid"], state["source"], *state.get("copies", []), *state.get("observed", [])} - {0}:
            self.rows.append(
                Receipt(task, str(op["peer"]), mid, kind, sender, op["account"], op["volume"], op["media_id"])
            )


def _read_task(db, task, inventory):
    row = db.execute("SELECT status,params_json,account_id FROM task_queue WHERE id=?", (task,)).fetchone()
    if not row:
        return
    inventory.status, raw, account = row
    inventory.account = account or 0
    params = json.loads(raw or "{}")
    if inventory.status not in ("completed", "failed", "cancelled", "canceled"):
        inventory.holds.add("active")
    if params.get("pending_cleanup_ids") or params.get("unconfirmed_parts"):
        inventory.holds.add("dependency")
    for cp in params.get("pikpak_part_checkpoints", {}).values():
        inventory.holds.add("checkpoint")
        for key, mid in cp.get("delivered", {}).items():
            inventory.rows.append(
                Receipt(
                    task, str(params.get("target_chat_id", "")), mid, "checkpoint", account=account or 0, volume=key
                )
            )
    for file_id, mapping in params.get("volume_history", {}).items():
        for key, volume in mapping["messages"].items():
            for kind, receipt in volume.items():
                inventory.rows.append(
                    Receipt(
                        task,
                        str(mapping["peer"]),
                        receipt["id"],
                        kind,
                        mapping["sender"],
                        account or 0,
                        key,
                        receipt["media_id"],
                        file_id=file_id,
                    )
                )
    for file_id, plan in params.get("volume_plans", {}).items():
        inventory.add_plan(task, plan, account or 0, file_id)


def inventory_for(path: Path, task: str) -> Inventory:
    result = Inventory(task=task)
    with closing(connect_ro(path)) as db:
        db.execute("BEGIN")
        _read_task(db, task, result)
        for peer, mid in db.execute(
            "SELECT target_chat_id,tg_message_id FROM publish_history WHERE task_id=?", (task,)
        ):
            result.rows.append(Receipt(task, peer, mid, "history"))
        for peer, old, new, account, state in db.execute(
            "SELECT target_chat_id,placeholder_msg_id,real_msg_id,sender_account_id,state FROM placeholder_slots WHERE task_id=?",
            (task,),
        ):
            if state in ("editing", "placeholder_sent"):
                result.holds.add("dependency")
            if old:
                result.rows.append(Receipt(task, peer, old, "edit" if old == new else "placeholder", account=account))
            if new and old != new:
                result.rows.append(Receipt(task, peer, new, "replacement", account=account))
        for key, value in db.execute("SELECT key,value FROM system_settings WHERE key GLOB ?", (PREFIX + "*",)):
            result.add_index(task, json.loads(value), int(key.split(":")[1]))
    spool = Path(str(path) + ".receipts.sqlite3")
    if spool.exists():
        # A hot rollback journal needs its database owner to recover it. This reader never writes.
        try:
            with closing(connect_ro(spool)) as db:
                if db.execute("SELECT 1 FROM receipts LIMIT 1").fetchone():
                    result.holds.add("late-update")
        except sqlite3.Error:
            result.holds.add("unreadable-spool")
    return result


def has_other_owner(path: Path, task: str, peer: str, mid: int) -> bool:
    with closing(connect_ro(path)) as db:
        others = db.execute(
            """
        SELECT id FROM task_queue WHERE id<>?
        UNION SELECT task_id FROM publish_history WHERE task_id<>? AND target_chat_id=? AND tg_message_id=?
        UNION SELECT task_id FROM placeholder_slots WHERE task_id<>? AND target_chat_id=? AND ? IN(placeholder_msg_id,real_msg_id)
        """,
            (task, task, peer, mid, task, peer, mid),
        ).fetchall()
    return any(
        any(row.peer == peer and row.mid == mid for row in inventory_for(path, other).rows) for (other,) in others
    )
