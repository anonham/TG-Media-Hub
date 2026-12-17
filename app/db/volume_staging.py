"""Private Telegram sources. One random-id mapping, potentially many leaf dependencies.

Only the plan CAS can acquire/release dependencies. The separate receipt survives
settlement. Once the last target is confirmed, admission closes permanently.
"""

import json
import sqlite3
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from app.db import receipt_spool
from app.db.database import db_cursor, db_immediate_tx
from app.db.volume_receipts import PREFIX, intent_key
from app.volume_plan import Record, children_by_parent, digest, discard_media, gaps, leaves, stage_repairable, validate


class StageConflict(ValueError):
    """The caller must reload the original source before acting on stale evidence."""


class StageAccountBusy(ValueError):
    """The local account is still responsible for a private source."""


_removing: set[int] = set()


def check_account_removal(cursor: sqlite3.Cursor, account: int) -> None:
    if any(s["stage"]["account"] == account and active(s) for s in _rows(cursor)):
        raise StageAccountBusy("该账号仍有私有暂存记录，请先在暂存管理中核对并回收。可暂时停用账号。")


@asynccontextmanager
async def reserve_removal(account: int) -> AsyncIterator[None]:
    # The client manager serializes removals. Exclude new attachments during disconnect.
    try:
        with db_immediate_tx() as cursor:
            check_account_removal(cursor, account)
            _removing.add(account)
        yield
    finally:
        _removing.discard(account)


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
        return [s for s in _rows(cursor) if active(s) and (task is None or any(d["task"] == task for d in s["deps"]))]


def _review_evidence(state: Record) -> Record:
    op = state["stage"]
    hints = receipt_spool.review_candidates(op["sender"], op["account"], op["random_id"])
    return {**state, "quarantine": hints} if hints else state


def _attach_review_evidence(rows: list[Record]) -> list[Record]:
    if not rows:
        return []
    hints_map = receipt_spool.review_candidates_map(
        (row["stage"]["sender"], row["stage"]["account"], row["stage"]["random_id"]) for row in rows
    )
    if not hints_map:
        return rows
    return [
        {**row, "quarantine": hints}
        if (hints := hints_map.get((row["stage"]["sender"], row["stage"]["account"], row["stage"]["random_id"])))
        else row
        for row in rows
    ]


def review_records(task: str | None = None) -> list[Record]:
    # Include archived intents with unresolved evidence without changing their persisted state.
    with db_cursor() as cursor:
        rows = [row for row in _rows(cursor) if task is None or any(d["task"] == task for d in row["deps"])]
    return [view for view in _attach_review_evidence(rows) if active(view)]


def review_record(record_id: str) -> Record | None:
    with db_cursor() as cursor:
        row = next((s for s in _rows(cursor) if s["seal"] == record_id), None)
    if not row:
        return None
    view = _review_evidence(row)
    return view if active(view) else None


def active(state: Record) -> bool:
    # Keep manually released intents indexed. A late raw update reopens reconciliation
    # even after file settlement and task deletion.
    if state.get("quarantine"):
        return True
    if state["phase"] == "archived":
        return mapping_conflict(state)
    return not (state["phase"] == "released" and not state["mid"] and pending(state))


def protected_tasks(cursor: sqlite3.Cursor) -> set[str]:
    rows = _rows(cursor)
    protected = {d["task"] for s in rows if active(s) for d in s["deps"]}
    inactive = [s for s in rows if not active(s) and any(d["task"] not in protected for d in s["deps"])]
    for view in _attach_review_evidence(inactive):
        if active(view):
            protected.update(d["task"] for d in view["deps"])
    return protected


def pending(state: Record) -> bool:
    return bool(state["deps"]) and all(d["confirmed"] for d in state["deps"])


def mapping_conflict(state: Record) -> bool:
    """Raw updates may change the mapping even after a source was verified absent."""
    if state.get("quarantine"):
        return True
    mid, source = state["mid"], state["source"]
    if state["phase"] == "archived":
        return mid not in (0, source)
    if state["phase"] in ("prepared", "rejected"):
        return bool(mid or source)
    if state["phase"] == "gone" and source <= 0:
        return True
    return mid < 0 or (source > 0 and mid not in (0, source))


def _can_retire(state: Record) -> bool:
    return pending(state) and state["phase"] in ("gone", "prepared", "rejected") and not mapping_conflict(state)


def _finish(cursor: sqlite3.Cursor, state: Record) -> None:
    # Never delete a second post implicitly. Each copy needs a separate verified cleanup.
    if state.get("copies"):
        source = state["copies"].pop(0)
        state.update(phase="held", source=source, mid=source if source in state["observed"] else 0, problem="")
    elif state.get("decisions") or (state["phase"] == "gone" and not state["mid"]):
        # Preserve the sender/random-id index without keeping a live task dependency.
        state.update(phase="archived", problem="")
    else:
        cursor.execute("DELETE FROM system_settings WHERE key=?", (key(state["stage"]),))
        return
    _store(cursor, state)


def candidates(state: Record) -> set[int]:
    return {mid for _, mid in state.get("quarantine", [])} | {
        mid for mid in [state["source"], state["mid"], *state.get("observed", []), *state.get("copies", [])] if mid > 0
    }


def evidence(state: Record) -> str:
    # Include dependencies and previous decisions, but ignore accounting-only writes.
    return digest({k: v for k, v in state.items() if k not in ("rpc", "refreshed")})


def reconcile(op: Record, version: str, selected: int | None, live: list[int], checked: list[int]) -> None:
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        if not state:
            raise StageConflict("暂存证据已变化")
        view = _review_evidence(state)
        if not mapping_conflict(view) or evidence(view) != version:
            raise StageConflict("暂存证据已变化")
        if not candidates(view).issubset(checked) or (selected not in live if selected else bool(live)):
            raise StageConflict("候选消息未核实")
        history = state.setdefault("decisions", [])
        history.append(
            dict(
                version=version, previous=state["source"], checked=checked, live=live, selected=selected, at=time.time()
            )
        )
        observed = state.setdefault("observed", [state["mid"]] if state["mid"] > 0 else [])
        state.update(
            phase="held" if selected else "released",
            source=selected or 0,
            mid=selected if selected in observed else 0,
            copies=[mid for mid in live if mid != selected],
            problem="",
        )
        _store(cursor, state)
    receipt_spool.reviewed(op["sender"], op["random_id"], view.get("quarantine", []))


def reusable(binding: str, peer: int) -> Record | None:
    for state in records():
        op: Record = state["stage"]
        if (
            op["binding"] == binding
            and op["peer"] == peer
            and state["phase"] == "held"
            and not state["problem"]
            and not mapping_conflict(_review_evidence(state))
            and not pending(state)
        ):
            return op
    return None


def _check_owner(cursor: sqlite3.Cursor, account: int) -> None:
    if account in _removing or not cursor.execute("SELECT 1 FROM tg_accounts WHERE id=?", (account,)).fetchone():
        raise StageConflict("暂存原账号已移除或正在移除")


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
    elif state["phase"] != "held" or pending(state) or state["problem"] or mapping_conflict(state):
        raise ValueError("暂存来源不可共享")
    state["deps"].append(dep)
    return state


def _advance(state: Record, dep: Record, v: Record, confirmed: bool) -> None:
    index = state["deps"].index(dep)
    # The source can be shared. A rejected target belongs to only one dependency.
    errors = state.setdefault("target_errors", {})
    if not confirmed and v.get("stage_rejected_ref"):
        errors[digest(dep)] = v["stage_rejected_ref"]
    else:
        errors.pop(digest(dep), None)
    state["deps"][index]["confirmed"] = confirmed


def target_problem(state: Record, task: str | None) -> str:
    errors = state.get("target_errors", {})
    return (
        "expired" if any(digest(dep) in errors for dep in state["deps"] if task is None or dep["task"] == task) else ""
    )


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
        if prior.get("stage") and not confirmed and prior.get("stage_rejected_ref") == v.get("stage_rejected_ref"):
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
            _check_owner(cursor, op["account"])
            state = _attach(state, op, dep, identity, v)
        elif state:
            if {**dep, "confirmed": True} in state["deps"]:
                continue
            _advance(state, dep, v, confirmed)
        if state:
            if _can_retire(_review_evidence(state)):
                _finish(cursor, state)
            else:
                _store(cursor, state)


def repair_source(state: Record, task: str, token: str, leaf: Record) -> bool:
    dep = dict(task=task, token=token, volume=leaf["key"], confirmed=False)
    return (
        stage_repairable(leaf)
        and dep in state["deps"]
        and state.get("target_errors", {}).get(digest(dep)) == leaf["stage_rejected_ref"]
        and state["phase"] == "held"
        and state["source"] > 0
        and not state["problem"]
        and not mapping_conflict(state)
    )


def mark_gap(task: str, file_id: str, volume: str, updated: float, verified: Record) -> None:
    """Retire one unusable reference without releasing its delivery obligation."""
    with db_immediate_tx() as cursor:
        row = cursor.execute(
            "SELECT params_json FROM task_queue WHERE id=? AND updated_at=? AND task_type='pikpak_publish' "
            "AND status IN ('failed','paused','cancelled')",
            (task, updated),
        ).fetchone()
        if not row:
            raise StageConflict("任务已变化")
        params = json.loads(row[0])
        plans = params["volume_plans"]
        plan = plans[file_id]
        validate(plan)
        v = next(v for v in plan["volumes"] if v["key"] == volume)
        state = _load(cursor, verified["stage"])
        if (
            not state
            or evidence(state) != evidence(verified)
            or not repair_source(state, task, plan["token"], v)
            or v["stage"] != state["stage"]
            or any(item.get("pending") for entry in plans.values() for item in entry["volumes"])
        ):
            raise StageConflict("暂存凭据或目标回执已变化")
        discard_media(v)
        v.update(gap="刷新后的引用仍被目标拒绝，等待手动补传", attempt=params.get("volume_repair_id", ""))
        plan["revision"] += 1
        validate(plan)
        params["volume_gaps"] = [gap for entry in plans.values() for gap in gaps(entry)]
        cursor.execute(
            "UPDATE task_queue SET params_json=?, updated_at=? WHERE id=?",
            (json.dumps(params, ensure_ascii=False), time.time(), task),
        )


def read(op: Record) -> Record:
    with db_cursor() as cursor:
        state = _load(cursor, op)
        if not state:
            raise ValueError("暂存记录缺失")
        return state


def release(op: Record) -> None:
    """Record a manual absence decision without discarding the send intent."""
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        if (
            not state
            or state["phase"] != "sending"
            or state["source"]
            or state["mid"]
            or len(state["deps"]) != 1
            or pending(state)
        ):
            raise StageConflict("暂存映射已变化")
        dep = state["deps"][0]
        row = cursor.execute(
            "SELECT params_json FROM task_queue WHERE id=? AND status IN ('failed','paused','cancelled')",
            (dep["task"],),
        ).fetchone()
        plans = json.loads(row[0]).get("volume_plans", {}) if row else {}
        leaf = next(
            (
                v
                for plan in plans.values()
                if plan["token"] == dep["token"]
                for v in plan["volumes"]
                if v["key"] == dep["volume"]
            ),
            None,
        )
        if (
            not leaf
            or leaf.get("stage") != op
            or leaf.get("binding") != op["binding"]
            or leaf.get("pending")
            or leaf.get("message")
            or leaf.get("stage_retired")
            or leaf["media"].get("protected")
        ):
            raise StageConflict("请先停止任务并核对目标回执")
        state.update(phase="released", problem="", released_at=time.time())
        _store(cursor, state)


def update(
    op: Record,
    *,
    expected: str = "",
    rpc: int = 0,
    refresh: bool = False,
    phase: str | None = None,
    source: int | None = None,
    problem: str | None = None,
) -> Record:
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        if not state or (expected and state["phase"] != expected):
            raise StageConflict("暂存状态已变化")
        if phase in ("prepared", "sending", "rejected") and (state["mid"] or state["source"]):
            raise StageConflict("暂存映射已变化")
        if source is not None:
            if source <= 0 or state["mid"] not in (0, source) or state["source"] not in (0, source):
                raise StageConflict("暂存映射冲突")
            state["source"] = source
        if phase is not None:
            if not expected or phase not in {"prepared", "sending", "rejected", "held", "gone"}:
                raise StageConflict("暂存状态转换无效")
            state["phase"] = phase
        if problem is not None:
            state["problem"] = problem
        state["rpc"] += rpc
        state["refreshed"] += int(refresh)
        _store(cursor, state)
        return state


def retire(op: Record) -> None:
    with db_immediate_tx() as cursor:
        state = _load(cursor, op)
        # Read and retire in the same write transaction. Never trust a pre-RPC snapshot.
        if not state or state["phase"] != "gone" or not _can_retire(_review_evidence(state)):
            raise StageConflict("暂存回收条件已变化")
        _finish(cursor, state)
