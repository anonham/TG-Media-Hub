"""Quiescent, single-writer cleanup for #85. This controller has no publishing capability."""

import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path

from .receipts import Receipt, has_other_owner, inventory_for


@dataclass(frozen=True)
class Scope:
    run: str
    task: str
    account: int
    sender: int
    target: str
    stage: str = ""


class RoundLedger:
    """One private journal per authorized task. Resume requires the identical scope and scratch."""

    def __init__(self, root: Path, db: Path, scope: Scope, *, resume=False):
        if root.resolve().is_relative_to(db.parent.resolve()) or not db.is_file():
            raise ValueError("Evidence must survive scratch removal")
        if not all((scope.run, scope.task, scope.account, scope.sender, scope.target)) or scope.stage == scope.target:
            raise ValueError("Incomplete or overlapping scope")
        self.scope, self.db = scope, db
        self.journal = root / "ledger.json"
        self.snapshots = root / "inventory.jsonl"
        binding = dict(scope=asdict(scope), database=str(db.resolve()))
        if resume:
            self.data = json.loads(self.journal.read_text(encoding="utf-8"))
            if self.data["binding"] != binding:
                raise ValueError("Wrong round")
        else:
            root.mkdir(mode=0o700, parents=True, exist_ok=False)
            self.data = dict(binding=binding, observations={}, done=[], conflict=False)
            self.commit()

    def commit(self):
        tmp = self.journal.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as stream:
            json.dump(self.data, stream)
            stream.flush()
            os.fsync(stream.fileno())
        tmp.replace(self.journal)

    def observe(self, row: Receipt):
        """Supply direct RPC evidence, including edits and unknown outcomes. Never infer a send from a caption."""
        s = self.scope
        if (
            not row.peer
            or row.run != s.run
            or (row.task, row.sender, row.account) != (s.task, s.sender, s.account)
            or row.peer not in (s.target, s.stage)
        ):
            raise ValueError("Foreign receipt")
        key = f"{row.peer}/{row.mid}"
        before = self.data["observations"].get(key)
        if before and before != asdict(row):
            self.data["conflict"] = True
        self.data["observations"][key] = asdict(row)
        self.commit()

    def snapshot(self):
        report = inventory_for(self.db, self.scope.task)
        report.save(self.snapshots)
        return report

    def _eligible(self, row, report):
        s = self.scope
        stage = row.kind == "stage"
        if report.stage_targets - {s.target}:
            return False
        if row.mid <= 0 or row.peer != (s.stage if stage else s.target) or not row.peer:
            return False
        matches = [r for r in report.rows if (r.peer, r.mid) == (row.peer, row.mid)]
        if not matches or has_other_owner(self.db, s.task, row.peer, row.mid):
            return False
        allowed = {"stage"} if stage else {"message", "card", "history", "placeholder", "replacement"}
        return all(
            r.kind in allowed
            and r.sender in (0, s.sender)
            and r.account in (0, s.account)
            and (not r.media or r.media == row.media)
            and (not r.volume or r.volume == row.volume)
            for r in matches
        )

    def _confirm_ownership(self, row):
        report = self.snapshot()
        if report.holds or report.status == "missing" or not self._eligible(row, report):
            raise RuntimeError("Ownership conflict")

    async def recover(self, approved: set[Receipt], *, quiescent: bool, readback, delete, retire_stage, keep=False):
        """Caller must stop writers. Stage retirement always goes through the dependency-aware service."""
        report = self.snapshot()
        if not quiescent or report.status == "missing" or report.holds or self.data["conflict"]:
            raise RuntimeError("Unsettled evidence")
        if keep:
            return
        rows = [Receipt(**r) for r in self.data["observations"].values()]
        if any(r.kind == "unknown" for r in rows):
            raise RuntimeError("Unknown outcome")
        for row in rows:
            key = f"{row.peer}/{row.mid}"
            if row not in approved or row.kind not in ("new", "stage") or key in self.data["done"]:
                continue
            self._confirm_ownership(row)
            # A failed or timed-out delete may already have succeeded.
            state = await readback(row)
            if state == "match":
                self._confirm_ownership(row)
                operation = retire_stage if row.kind == "stage" else delete
                if await operation(row) is not True:
                    raise RuntimeError("Removal unconfirmed")
            elif state != "absent":
                raise RuntimeError("Readback inconclusive")
            self.data["done"].append(key)
            self.commit()
