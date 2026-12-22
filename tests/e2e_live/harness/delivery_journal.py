"""Private delivery receipts. Channel discovery alone never authorizes removal."""

from __future__ import annotations

import hashlib
import json
import secrets
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from .evidence import append_record, private_dir, read_private_input, replace_record
from .receipts import Receipt, has_other_owner, inventory_for
from .round_budget import reserve_wire
from .round_cleanup import RoundLedger, Scope


def _fingerprint(msg: Any) -> str:
    return hashlib.sha256((msg.message or "").encode()).hexdigest()


def _matches(row: Receipt, msg: Any) -> bool:
    media = getattr(msg, "document", None) or getattr(msg, "photo", None)
    return (
        msg is not None
        and getattr(msg, "chat_id", None) == int(row.peer)
        and msg.id == row.mid
        and getattr(media, "id", None) == row.media
        and row.media > 0
    )


class Trial:
    """One private journal per scenario. Only audited sends can become cleanup candidates."""

    def __init__(self, root: Path, db: Path, scope: Scope, watermark: int, *, service=False, pending=None):
        self.scope, self.db, self.watermark = scope, db, watermark
        self.root = pending or root / secrets.token_hex(12)
        private_dir(self.root, exclusive=pending is None)
        self.observed: set[int] = set()
        self.approved: dict[Receipt, str] = {}
        self.ledger: RoundLedger | None = None
        self.done: set[int] = set()
        replace_record(
            self.root / "scope.json", dict(scope=asdict(scope), watermark=watermark, db=str(db), service=service)
        )

    @classmethod
    async def reconcile(
        cls, root: Path, db: Path, scope: Scope, approved: dict[Receipt, str], reader: Any, *, quiescent: bool
    ):
        """Reconstruct missing approval from settled history and independently verified caption hashes. Never delete."""
        binding, rows = _reconciliation_rows(root, db, scope, approved, quiescent)
        entity = await reader.resolve_chat(scope.target)
        msgs = await reader.get_messages(entity, [r.mid for r in rows])
        if len(msgs) != len(rows) or any(
            not _matches(r, m) or _fingerprint(m) != approved[replace(r, run=scope.run, kind="new")]
            for r, m in zip(rows, msgs, strict=True)
        ):
            raise RuntimeError("Independent readback mismatch")
        self = cls.__new__(cls)
        self.root, self.db, self.scope, self.watermark = root, db, scope, binding["watermark"]
        self.observed = set()
        sends = root / "sends.jsonl"
        if sends.exists():
            self.observed = {json.loads(line)["mid"] for line in read_private_input(sends).splitlines()}
        self.approved, self.done, self.ledger = {}, set(), None
        self.confirm(rows, msgs, service=binding.get("service") is True, reopening=True)
        return self

    @classmethod
    def resume(cls, root: Path, db: Path, scope: Scope, approved: set[Receipt]):
        """Reopen a failed cleanup only with the original database and independently approved receipts."""
        private_dir(root)
        binding = json.loads(read_private_input(root / "scope.json"))
        if binding["db"] != str(db) or not db.is_file() or binding["scope"] != asdict(scope):
            raise ValueError("Wrong cleanup scope")
        saved = json.loads(read_private_input(root / "approved.json"))
        self = cls.__new__(cls)
        self.root, self.db, self.scope, self.watermark = root, db, scope, binding["watermark"]
        self.approved = {Receipt(**item["receipt"]): item["caption_hash"] for item in saved["rows"]}
        if (
            not approved
            or set(self.approved) != approved
            or any(
                (r.run, r.task, r.peer, r.account, r.sender, r.kind)
                != (scope.run, scope.task, scope.target, scope.account, scope.sender, "new")
                or r.mid <= self.watermark
                for r in approved
            )
        ):
            raise ValueError("Wrong cleanup approval")
        self.observed = {r.mid for r in approved}
        self.done = set()
        self.ledger = None
        if saved["setup"]:
            sends = read_private_input(root / "sends.jsonl").splitlines()
            if {json.loads(line)["mid"] for line in sends} != self.observed:
                raise ValueError("Missing setup send")
            log = root / "cleanup.jsonl"
            if log.exists():
                self.done = {
                    v["done"] for line in read_private_input(log).splitlines() if "done" in (v := json.loads(line))
                }
        else:
            self.ledger = RoundLedger(root / "receipts", db, scope, resume=True)
        return self

    def received(self, mid: int) -> None:
        # Persist before the sender sees the result, even when a fault discards it.
        if mid not in self.observed:
            append_record(self.root / "sends.jsonl", {"mid": mid})
            self.observed.add(mid)

    def confirm(self, rows: list[Receipt], msgs: list[Any], *, service=False, setup=False, reopening=False) -> None:
        s = self.scope
        by_id = {m.id: m for m in msgs}
        ids = {r.mid for r in rows}
        if (
            not ids
            or ids != set(by_id)
            or len(ids) != len(rows)
            or len(ids) != len(msgs)
            or (not service and ids != self.observed)
        ):
            raise RuntimeError("Readback and confirmed sends differ")
        for row in rows:
            if (
                row.kind not in ("message", "card")
                or (row.task, row.peer, row.sender, row.account) != (s.task, s.target, s.sender, s.account)
                or row.mid <= self.watermark
                or not _matches(row, by_id[row.mid])
            ):
                raise RuntimeError("Unverified or foreign delivery")
        if not setup:
            self.ledger = RoundLedger(
                self.root / "receipts",
                self.db,
                s,
                resume=reopening and (self.root / "receipts").exists(),
                repair_init=reopening,
            )
            report = self.ledger.snapshot()
            if report.status != "completed" or report.holds:
                raise RuntimeError("Delivery is not settled")
        for row in rows:
            new = replace(row, run=s.run, kind="new")
            if self.ledger:
                self.ledger.observe(new)
            self.approved[new] = _fingerprint(by_id[row.mid])
        replace_record(
            self.root / "approved.json",
            {"setup": setup, "rows": [dict(receipt=asdict(r), caption_hash=d) for r, d in self.approved.items()]},
        )

    async def recover(self, reader: Any) -> None:
        """Run after writers stop. Read back every deletion, including lost responses."""
        entity = await reader.resolve_chat(self.scope.target)

        async def readback(row):
            messages = await reader.get_messages(entity, [row.mid])
            if len(messages) != 1:
                raise RuntimeError("Inconclusive cleanup readback")
            msg = messages[0]
            if msg is None:
                return "absent"
            if not _matches(row, msg) or _fingerprint(msg) != self.approved[row]:
                raise RuntimeError("Message changed after audit")
            return "match"

        async def delete(row):
            reserve_wire("checkpoint")
            append_record(self.root / "cleanup.jsonl", {"deleting": row.mid})
            try:
                await reader.delete_messages(entity, [row.mid])
            except Exception:
                if await readback(row) != "absent":
                    raise
                return True
            return await readback(row) == "absent"

        if self.ledger:
            await self.ledger.recover(
                set(self.approved), quiescent=True, readback=readback, delete=delete, retire_stage=None
            )
            return
        # B1/B16 create their own synthetic control posts outside file settlement.
        # They require both a direct send receipt and an exact independent readback.
        for row in self.approved:
            if row.mid in self.done:
                continue
            report = inventory_for(self.db, row.task)
            if (
                report.holds - {"active", "unsettled"}
                or any(
                    r.kind != "card" or (r.mid, r.peer, r.media, r.sender) != (row.mid, row.peer, row.media, row.sender)
                    for r in report.rows
                )
                or has_other_owner(self.db, row.task, row.peer, row.mid)
            ):
                raise RuntimeError("Conflicting setup receipt")
            if await readback(row) == "match" and not await delete(row):
                raise RuntimeError("Setup removal unconfirmed")
            append_record(self.root / "cleanup.jsonl", {"done": row.mid})
            self.done.add(row.mid)


class Trials:
    def __init__(self, root: Path, db: Path, target: str, sender: int, *, stage: str = ""):
        if stage == target:
            raise ValueError("Distinct staging channel required")
        self.stage = stage
        self.root, self.db, self.target, self.sender = root, db, target, sender
        self.items: list[Trial] = []

    def begin(self, watermark: int, task: str = "", account: int = 1, *, service=False) -> Trial:
        scope = Scope(
            self.root.name, task or "trial_" + secrets.token_hex(12), account, self.sender, self.target, self.stage
        )
        trial = Trial(self.root, self.db, scope, watermark, service=service)
        self.items.append(trial)
        return trial

    async def cleanup(self, reader: Any, *, keep: bool) -> None:
        if any(trial.observed and not trial.approved for trial in self.items):
            raise RuntimeError("Unverified send retained")
        if keep:
            (self.db.parent / "retain").touch()
            return
        for trial in self.items:
            if trial.approved:
                await trial.recover(reader)
            else:
                # Intentional holds (cancel, pause, manual release) remain available privately.
                (self.db.parent / "retain").touch()


def _reconciliation_rows(root, db, scope, approved, quiescent):
    private_dir(root)
    binding = json.loads(read_private_input(root / "scope.json"))
    if (
        not quiescent
        or not approved
        or not db.is_file()
        or binding["db"] != str(db)
        or binding["scope"] != asdict(scope)
        or (root / "approved.json").exists()
    ):
        raise ValueError("Invalid reconciliation scope or existing approval")
    report = inventory_for(db, scope.task)
    rows = [r for r in report.rows if r.kind in ("message", "card")]
    expected = {replace(r, run=scope.run, kind="new") for r in rows}
    if (
        report.status != "completed"
        or report.holds
        or expected != set(approved)
        or any(has_other_owner(db, scope.task, r.peer, r.mid) for r in rows)
    ):
        raise RuntimeError("Unsettled or conflicting receipts")
    return binding, rows
