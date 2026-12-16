"""Compact intent index in the existing private key/value namespace.

The file journal owns the request. Only the mapping changes on raw updates.
An update without a registered (verified sender, random_id) cannot create a row.
"""

import json
import sqlite3
import time

from app.db.database import db_cursor, db_immediate_tx
from app.volume_plan import Record, digest

PREFIX = "_internal.volume_send:"
CONFLICT = -1
UNTRUSTED = -2


def intent_key(sender: int, rid: int) -> str:
    return f"{PREFIX}{sender}:{rid}"


def _intents(task_id: str, plan: Record) -> dict[str, Record]:
    result: dict[str, Record] = {}
    for v in plan.get("volumes", []):
        if (op := v.get("pending")) and op["random_id"]:
            key = intent_key(op["sender"], op["random_id"])
            if key in result:
                raise ValueError("分卷发送标识重复")
            result[key] = dict(
                task=task_id,
                peer=op["peer"],
                scope=digest([plan["token"], plan["identity"]["file"], v["key"], v["request"]]),
                mid=0,
            )
    return result


def sync_intents(cursor: sqlite3.Cursor, task_id: str, previous: Record, plan: Record) -> None:
    """Called inside the plan CAS. Confirmation and retiring its intent are atomic."""
    before = _intents(task_id, previous)
    after = _intents(task_id, plan)
    for key, intent in after.items():
        if key in before and before[key] != intent:
            raise ValueError("待确认的分卷请求不能改变作用域")
        if key not in before or previous.get("journal_version", 1) == 1:
            cursor.execute(
                "INSERT OR IGNORE INTO system_settings (key,value,category,updated_at) VALUES (?,?,'_internal',?)",
                (key, json.dumps(intent), time.time()),
            )
            saved = json.loads(cursor.execute("SELECT value FROM system_settings WHERE key=?", (key,)).fetchone()[0])
            if {**saved, "mid": 0} != intent:
                raise ValueError("发送标识已被占用")
    for v in previous.get("volumes", []):
        if not (op := v.get("pending")) or not op["random_id"]:
            continue
        key = intent_key(op["sender"], op["random_id"])
        if key in after:
            continue
        current = next(x for x in plan["volumes"] if x["key"] == v["key"])
        receipt = current.get("card" if op["kind"] == "card" else "message", {})
        row = cursor.execute("SELECT value FROM system_settings WHERE key=?", (key,)).fetchone()
        if not row:
            if previous.get("journal_version", 1) == 1:
                continue
            raise ValueError("分卷发送意图缺失")
        saved = json.loads(row[0])
        # Only the selection persisted before readback may retire conflicting evidence.
        selected = op.get("reviewed_id")
        reviewed = (
            type(selected) is int
            and selected > 0
            and receipt.get("id") == selected
            and receipt.get("random_id") == op["random_id"]
            and receipt.get("media_id") == op["media_id"]
            and receipt.get("caption") == op["caption"]
        )
        if {**saved, "mid": 0} != before[key] or (saved["mid"] not in (0, receipt.get("id")) and not reviewed):
            raise ValueError("分卷回执冲突，请人工核对")
        cursor.execute("DELETE FROM system_settings WHERE key=?", (key,))


def record_update(sender: int, rid: int, mid: int) -> None:
    if not rid or mid <= 0:
        return
    # Serialize raw updates with stage review, target confirmation and retirement.
    key = intent_key(sender, rid)
    with db_immediate_tx() as cursor:
        row = cursor.execute("SELECT value FROM system_settings WHERE key=?", (key,)).fetchone()
        if not row:
            return
        state = json.loads(row[0])
        previous = state["mid"]
        if "stage" in state:
            observed = state.setdefault("observed", [previous] if previous > 0 else [])
            if mid in observed:
                return
            observed.append(mid)
        elif previous in (mid, CONFLICT):
            return
        state["mid"] = mid if previous in (0, mid) else CONFLICT
        cursor.execute(
            "UPDATE system_settings SET value=?, updated_at=? WHERE key=?",
            (json.dumps(state), time.time(), key),
        )


def lookup(task_id: str, plan: Record, op: Record) -> int:
    key = intent_key(op["sender"], op["random_id"])
    with db_cursor() as cursor:
        row = cursor.execute("SELECT value FROM system_settings WHERE key=?", (key,)).fetchone()
    if not row:
        return 0 if plan.get("journal_version", 1) == 1 else UNTRUSTED
    saved = json.loads(row[0])
    if {**saved, "mid": 0} != _intents(task_id, plan)[key]:
        return UNTRUSTED
    return int(saved["mid"])
