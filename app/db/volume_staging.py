"""Private Telegram sources. One random-id mapping, potentially many leaf dependencies.

Only the plan CAS can acquire/release dependencies. The separate receipt survives
settlement. Once the last target is confirmed, admission closes permanently.
"""

import json
import sqlite3
import time
from typing import Any

from app.db.database import db_cursor, db_immediate_tx
from app.db.volume_receipts import PREFIX, intent_key
from app.volume_plan import Record, children_by_parent, digest, leaves


def key(op: Record) -> str:
    return intent_key(op["sender"], op["random_id"])


def _load(cursor: sqlite3.Cursor, op: Record) -> Record | None:
    row = cursor.execute("SELECT value FROM system_settings WHERE key=?", (key(op),)).fetchone()
    if not row:
        return None
    state: Record = json.loads(row[0])
    if state.get("stage") != op or state["seal"] != digest(op):
        raise ValueError("暂存身份冲突")
    return state


def _store(cursor: sqlite3.Cursor, state: Record) -> None:
    cursor.execute(
        "INSERT INTO system_settings (key,value,category,updated_at) VALUES (?,?,'_internal',?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
        (key(state["stage"]), json.dumps(state), time.time()),
    )


def _rows(cursor: sqlite3.Cursor) -> list[Record]:
    return [
        json.loads(row[0])
        for row in cursor.execute(
            "SELECT value FROM system_settings WHERE key GLOB ? AND json_type(value,'$.stage')='object'",
            (PREFIX + "*",),
        )
    ]


def records(task: str | None = None) -> list[Record]:
    with db_cursor() as cursor:
        return [s for s in _rows(cursor) if task is None or any(d["task"] == task for d in s["deps"])]


def protected_tasks(cursor: sqlite3.Cursor) -> set[str]:
    return {d["task"] for s in _rows(cursor) for d in s["deps"]}


def pending(state: Record) -> bool:
    return bool(state["deps"]) and all(d["confirmed"] for d in state["deps"])


def reusable(binding: str, peer: int) -> Record | None:
    for state in records():
        op: Record = state["stage"]
        if (
            op["binding"] == binding
            and op["peer"] == peer
            and state["phase"] == "held"
            and not state["problem"]
            and not pending(state)
        ):
            return op
    return None


def _attach(state: Record | None, op: Record, dep: Record, identity: Record, v: Record) -> Record:
    if (
        not v.get("waiting")
        or v.get("pending")
        or v.get("stage_retired")
        or v["media"].get("source")
        or v["media"].get("protected")
        or v.get("message")
        or op["binding"] != v["binding"]
        or op["media_id"] != v["media"]["id"]
        or op["sender"] != identity["sender"]
        or op["account"] != identity["account"]
        or op["target"] != identity["peer"]
        or op["peer"] == identity["peer"]
        or op["volume"] != v["key"]
    ):
        raise ValueError("暂存卷身份不匹配")
    if state is None:
        if op["origin"] != digest(dep):
            raise ValueError("共享暂存已回收")
        state = dict(
            stage=op,
            seal=digest(op),
            deps=[],
            phase="prepared",
            mid=0,
            source=0,
            problem="",
            rpc=0,
            refreshed=0,
        )
    elif state["phase"] != "held" or pending(state) or state["problem"]:
        raise ValueError("暂存来源不可共享")
    state["deps"].append(dep)
    return state


def sync(cursor: sqlite3.Cursor, task: str, previous: Record, plan: Record) -> None:
    old = {v["key"]: v for v in previous.get("volumes", [])}
    groups = children_by_parent(plan)
    identity = plan["identity"]
    for v in plan["volumes"]:
        prior = old.get(v["key"], {})
        op = v.get("stage")
        if prior.get("stage") and prior["stage"] != op:
            raise ValueError("禁止覆盖暂存记录")
        if not op:
            continue
        confirmed = all(x.get("message") for x in leaves(groups, v))
        if prior.get("stage") and not confirmed:
            continue
        state = _load(cursor, op)
        if prior.get("stage") and not state:
            # Already reclaimed. A live dependency cannot disappear before its target.
            before = children_by_parent(previous)
            if all(x.get("message") for x in leaves(before, prior)):
                continue
            raise ValueError("暂存回执缺失")
        dep = dict(task=task, token=plan["token"], volume=v["key"], confirmed=False)
        if not prior.get("stage"):
            state = _attach(state, op, dep, identity, v)
        elif state:
            if {**dep, "confirmed": True} in state["deps"]:
                continue
            index = state["deps"].index(dep)
            state["deps"][index]["confirmed"] = True
        if state:
            if pending(state) and state["phase"] in ("gone", "prepared", "rejected"):
                cursor.execute("DELETE FROM system_settings WHERE key=?", (key(op),))
            else:
                _store(cursor, state)


def read(op: Record) -> Record:
    with db_cursor() as cursor:
        state = _load(cursor, op)
        if not state:
            raise ValueError("暂存记录缺失")
        return state


def update(op: Record, *, expected: str = "", rpc: int = 0, refresh: bool = False, **changes: Any) -> Record:
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        if not state or (expected and state["phase"] != expected):
            raise ValueError("暂存状态已变化")
        if changes.get("source") and (
            state["mid"] not in (0, changes["source"]) or state["source"] not in (0, changes["source"])
        ):
            raise ValueError("暂存映射冲突")
        state.update(changes)
        state["rpc"] += rpc
        state["refreshed"] += int(refresh)
        _store(cursor, state)
        return state


def retire(op: Record) -> None:
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        if not state or not pending(state):
            raise ValueError("仍有卷依赖暂存")
        cursor.execute("DELETE FROM system_settings WHERE key=?", (key(op),))
