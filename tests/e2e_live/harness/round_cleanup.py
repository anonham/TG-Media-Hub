"""Quiescent, single-writer cleanup for #85. This controller has no publishing capability."""

import json
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

from app.core.single_instance import SingleInstanceLock

from .evidence import check_file, private_dir, replace_record, sync_dir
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

    def __init__(self, root: Path, db: Path, scope: Scope, *, resume=False, repair_init=False):
        if root.resolve().is_relative_to(db.parent.resolve()) or not db.is_file():
            raise ValueError("Evidence must survive scratch removal")
        if not all((scope.run, scope.task, scope.account, scope.sender, scope.target)) or scope.stage == scope.target:
            raise ValueError("Incomplete or overlapping scope")
        self.scope, self.db = scope, db
        self.journal = root / "ledger.json"
        self.snapshots = root / "inventory.jsonl"
        self.binding = dict(scope=asdict(scope), database=str(db.resolve()))
        self.lock = root / "writer.lock"
        if not resume:
            root.mkdir(mode=0o700, parents=True, exist_ok=False)
            sync_dir(root.parent)
        elif not repair_init and not self.journal.is_file():
            raise ValueError("Missing journal")
        private_dir(root)
        with self._writer(initialize=not resume or repair_init):
            if resume and repair_init:
                if self.journal.is_file():
                    self._load()
                    return
                if any(p != self.lock for p in root.iterdir()):
                    raise ValueError("Unexpected evidence in incomplete ledger")
            if not resume or repair_init:
                self.data = dict(binding=self.binding, observations={}, done=[], conflict=False, retiring=[])
                self._commit()

    @contextmanager
    def _writer(self, *, initialize=False):
        private_dir(self.journal.parent)
        # The process lock owns its metadata file. Pre-create it with private permissions.
        if not self.lock.exists():
            self.lock.touch(mode=0o600, exist_ok=False)
        check_file(self.lock)
        with SingleInstanceLock(str(self.lock)):
            if not initialize:
                self._load()
            yield

    def _load(self):
        check_file(self.journal)
        self.data = json.loads(self.journal.read_text(encoding="utf-8"))
        if self.data["binding"] != self.binding:
            raise ValueError("Wrong round")

    def _commit(self):
        replace_record(self.journal, self.data)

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
        with self._writer():
            key = f"{row.peer}/{row.mid}"
            before = self.data["observations"].get(key)
            if before and before != asdict(row):
                self.data["conflict"] = True
            self.data["observations"][key] = asdict(row)
            self._commit()

    def snapshot(self):
        report = inventory_for(self.db, self.scope.task)
        report.save(self.snapshots)
        return report

    def _eligible(self, row, report, *, retiring=False):
        s = self.scope
        stage = row.kind == "stage"
        if report.account not in (0, s.account) or report.stage_targets - {s.target}:
            return False
        if row.mid <= 0 or row.peer != (s.stage if stage else s.target) or not row.peer:
            return False
        matches = [r for r in report.rows if (r.peer, r.mid) == (row.peer, row.mid)]
        if has_other_owner(self.db, s.task, row.peer, row.mid):
            return False
        if not matches:
            return stage and retiring
        allowed = (
            {"stage", "gone-stage", "retired-stage"}
            if stage
            else {"message", "card", "history", "placeholder", "replacement"}
        )
        return all(
            r.kind in allowed
            and r.sender in (0, s.sender)
            and r.account in (0, s.account)
            and (not r.media or r.media == row.media)
            and (not r.volume or r.volume == row.volume)
            and (not row.file_id or r.file_id == row.file_id or r.kind not in {"message", "card"})
            for r in matches
        )

    def _confirm_ownership(self, row, *, retiring=False):
        report = self.snapshot()
        if report.holds or report.status == "missing" or not self._eligible(row, report, retiring=retiring):
            raise RuntimeError("Ownership conflict")
        return [r.kind for r in report.rows if (r.peer, r.mid) == (row.peer, row.mid)]

    async def _reconcile_stage(self, row, key, state, retire_stage, confirm_retired):
        # The dependency-aware service can archive or remove its row before our next commit.
        started = key in self.data["retiring"]
        kinds = self._confirm_ownership(row, retiring=started)
        if not kinds or "retired-stage" in kinds:
            if state != "absent" or len(kinds) > 1 or (not kinds and not started):
                raise RuntimeError("Unconfirmed stage retirement")
            if not kinds and (confirm_retired is None or await confirm_retired(row) is not True):
                raise RuntimeError("Missing retirement proof")
            return
        if len(kinds) != 1 or (kinds == ["gone-stage"] and state != "absent"):
            raise RuntimeError("Conflicting stage evidence")
        if retire_stage is None:
            raise RuntimeError("Stage receipts require business retirement")
        if not started:
            self.data["retiring"].append(key)
            self._commit()
        # True must attest to committed business retirement, including the already-absent path.
        if await retire_stage(row, remote_absent=state == "absent") is not True:
            raise RuntimeError("Retirement unconfirmed")
        if self._confirm_ownership(row, retiring=True) not in ([], ["retired-stage"]):
            raise RuntimeError("Stage still active")

    async def recover(
        self,
        approved: set[Receipt],
        *,
        quiescent: bool,
        readback,
        delete,
        retire_stage,
        confirm_retired=None,
        keep=False,
    ):
        """Caller stops writers. Missing stage rows require independent durable proof of retirement."""
        with self._writer():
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
                self._confirm_ownership(row, retiring=key in self.data["retiring"])
                state = await readback(row)
                if state not in ("match", "absent"):
                    raise RuntimeError("Readback inconclusive")
                if row.kind == "stage":
                    await self._reconcile_stage(row, key, state, retire_stage, confirm_retired)
                elif state == "match":
                    self._confirm_ownership(row)
                    if await delete(row) is not True:
                        raise RuntimeError("Removal unconfirmed")
                self.data["done"].append(key)
                self._commit()
