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


def _send_ids(path: Path) -> set[int]:
    if not path.exists():
        return set()
    return {json.loads(line)["mid"] for line in read_private_input(path).splitlines()}


async def _verified_messages(reader, peer, rows, approved, run, kind):
    if not rows:
        return []
    entity = await reader.resolve_chat(peer)
    msgs = await reader.get_messages(entity, [r.mid for r in rows])
    if len(msgs) != len(rows) or any(
        not _matches(r, m) or _fingerprint(m) != approved[replace(r, run=run, kind=kind)]
        for r, m in zip(rows, msgs, strict=True)
    ):
        raise RuntimeError("Independent readback mismatch")
    return msgs


class Trial:
    """One private journal per scenario. Only audited sends can become cleanup candidates."""

    def __init__(
        self,
        root: Path,
        db: Path,
        scope: Scope,
        watermark: int,
        *,
        service=False,
        pending=None,
        stage_watermark: int = 0,
    ):
        self.scope, self.db, self.watermark = scope, db, watermark
        self.stage_watermark = stage_watermark
        self.root = pending or root / secrets.token_hex(12)
        private_dir(self.root, exclusive=pending is None)
        self.observed: set[int] = set()
        self.observed_stage: set[int] = set()
        self.approved: dict[Receipt, str] = {}
        self.approved_stage: dict[Receipt, str] = {}
        self.stage_reclaimed: bool = False
        self.reclaimed_ids: set[int] = set()
        self.ledger: RoundLedger | None = None
        self.done: set[int] = set()
        record: dict[str, Any] = dict(scope=asdict(scope), watermark=watermark, db=str(db), service=service)
        if stage_watermark:
            record["stage_watermark"] = stage_watermark
        replace_record(self.root / "scope.json", record)

    @classmethod
    async def reconcile(
        cls, root: Path, db: Path, scope: Scope, approved: dict[Receipt, str], reader: Any, *, quiescent: bool
    ):
        """Reconstruct missing approval from settled history and independently verified caption hashes. Never delete."""
        binding, rows, staged = _reconciliation_rows(root, db, scope, approved, quiescent)
        msgs = await _verified_messages(reader, scope.target, rows, approved, scope.run, "new")
        stage_msgs = await _verified_messages(reader, scope.stage, staged, approved, scope.run, "stage")
        self = cls.__new__(cls)
        self.root, self.db, self.scope, self.watermark = root, db, scope, binding["watermark"]
        self.stage_watermark = int(binding.get("stage_watermark", 0))
        self.observed = _send_ids(root / "sends.jsonl")
        self.observed_stage = _send_ids(root / "stage_sends.jsonl")
        self.approved, self.approved_stage, self.stage_reclaimed, self.done, self.ledger = {}, {}, False, set(), None
        self.confirm(
            rows, msgs, service=binding.get("service") is True, reopening=True, stage_rows=staged, stage_msgs=stage_msgs
        )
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
        self.stage_watermark = int(binding.get("stage_watermark", 0))
        self.approved = {Receipt(**item["receipt"]): item["caption_hash"] for item in saved["rows"]}
        self.approved_stage = {Receipt(**item["receipt"]): item["caption_hash"] for item in saved.get("stage_rows", [])}
        self.stage_reclaimed = bool(saved.get("stage_reclaimed", False))
        self.reclaimed_ids = set(saved.get("reclaimed_stage_ids", []))
        all_approved = set(self.approved) | set(self.approved_stage)
        if (
            not approved
            or all_approved != approved
            or (saved["setup"] and self.approved_stage)
            or any(
                (r.run, r.task, r.peer, r.account, r.sender, r.kind)
                != (scope.run, scope.task, scope.target, scope.account, scope.sender, "new")
                or r.mid <= self.watermark
                for r in self.approved
            )
            or any(
                (r.run, r.task, r.peer, r.account, r.sender, r.kind)
                != (scope.run, scope.task, scope.stage, scope.account, scope.sender, "stage")
                or not scope.stage
                or r.mid <= self.stage_watermark
                for r in self.approved_stage
            )
        ):
            raise ValueError("Wrong cleanup approval")
        self.observed = {r.mid for r in self.approved}
        self.observed_stage = {r.mid for r in self.approved_stage} if binding.get("service") else set()
        self._check_stage_evidence()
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

    def received_stage(self, mid: int) -> None:
        # Track staging-channel sends in a separate private log so target and stage stay segregated.
        if not self.scope.stage:
            raise ValueError("Stage channel not configured for trial")
        if mid not in self.observed_stage:
            append_record(self.root / "stage_sends.jsonl", {"mid": mid})
            self.observed_stage.add(mid)

    def received_peer(self, peer: int | str, mid: int) -> None:
        peer_str = str(peer)
        if peer_str == self.scope.target:
            self.received(mid)
            return
        if self.scope.stage and peer_str == self.scope.stage:
            self.received_stage(mid)
            return
        raise ValueError("Foreign send peer outside trial scope")

    def _validate_stage_confirm(
        self,
        s_rows: list[Receipt],
        s_msgs: list[Any],
        *,
        service: bool,
        setup: bool,
        reclaimed: bool,
        reclaimed_ids: set[int] | None = None,
    ) -> dict[int, Any]:
        s = self.scope
        # Each single-file fault scenario can reclaim one shared copy; multi-file batches
        # must pass the exact set of stage message IDs confirmed retired via review_stage.
        if reclaimed:
            if s_rows or s_msgs:
                raise RuntimeError("Ambiguous stage retirement")
            if reclaimed_ids is not None:
                expected = set(reclaimed_ids)
                if self.observed_stage != expected or any(mid <= self.stage_watermark for mid in expected):
                    raise RuntimeError("Ambiguous stage retirement")
            elif len(self.observed_stage) > 1:
                raise RuntimeError("Ambiguous stage retirement")
        if not s_rows:
            if s_msgs or (self.observed_stage and not reclaimed):
                raise RuntimeError("Unverified stage send retained")
            return {}
        s_by_id = {m.id: m for m in s_msgs}
        s_ids = {r.mid for r in s_rows}
        if (
            setup
            or not s.stage
            or s_ids != set(s_by_id)
            or len(s_ids) != len(s_rows)
            or len(s_ids) != len(s_msgs)
            or (not service and s_ids != self.observed_stage)
            or self.observed_stage - s_ids
        ):
            raise RuntimeError("Stage readback and confirmed stage sends differ")
        for row in s_rows:
            if (
                row.kind != "stage"
                or (row.task, row.peer, row.sender, row.account) != (s.task, s.stage, s.sender, s.account)
                or row.mid <= self.stage_watermark
                or not _matches(row, s_by_id[row.mid])
            ):
                raise RuntimeError("Unverified or foreign stage delivery")
        return s_by_id

    def confirm(
        self,
        rows: list[Receipt],
        msgs: list[Any],
        *,
        service=False,
        setup=False,
        reopening=False,
        stage_rows: list[Receipt] | None = None,
        stage_msgs: list[Any] | None = None,
        stage_reclaimed: bool = False,
        reclaimed_stage_ids: set[int] | None = None,
    ) -> None:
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
        s_rows = list(stage_rows or [])
        s_by_id = self._validate_stage_confirm(
            s_rows,
            list(stage_msgs or []),
            service=service,
            setup=setup,
            reclaimed=stage_reclaimed,
            reclaimed_ids=reclaimed_stage_ids,
        )
        if service:
            self.observed_stage.update(s_by_id)
        self.reclaimed_ids = self.observed_stage.copy() if stage_reclaimed else set()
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
            if {r for r in report.rows if r.kind == "stage"} != set(s_rows):
                raise RuntimeError("Unverified stage inventory retained")
        for row in rows:
            new = replace(row, run=s.run, kind="new")
            if self.ledger:
                self.ledger.observe(new)
            self.approved[new] = _fingerprint(by_id[row.mid])
        for row in s_rows:
            staged = replace(row, run=s.run, kind="stage")
            if self.ledger:
                self.ledger.observe(staged)
            self.approved_stage[staged] = _fingerprint(s_by_id[row.mid])
        self.stage_reclaimed = bool(stage_reclaimed)
        payload: dict[str, Any] = {
            "setup": setup,
            "rows": [dict(receipt=asdict(r), caption_hash=d) for r, d in self.approved.items()],
        }
        if self.approved_stage or self.stage_reclaimed:
            payload["stage_rows"] = [dict(receipt=asdict(r), caption_hash=d) for r, d in self.approved_stage.items()]
            payload["stage_reclaimed"] = self.stage_reclaimed
            payload["reclaimed_stage_ids"] = sorted(self.reclaimed_ids)
        replace_record(self.root / "approved.json", payload)

    def _check_stage_evidence(self) -> None:
        self.observed_stage.update(_send_ids(self.root / "stage_sends.jsonl"))
        approved_ids = {r.mid for r in self.approved_stage}
        if (
            (self.reclaimed_ids and not self.stage_reclaimed)
            or any(mid <= self.stage_watermark for mid in self.reclaimed_ids)
            or self.reclaimed_ids & approved_ids
            or self.observed_stage != approved_ids | self.reclaimed_ids
        ):
            raise RuntimeError("Unverified stage send retained for manual reconciliation")
        if self.scope.stage:
            inventory = inventory_for(self.db, self.scope.task)
            if any(
                replace(r, run=self.scope.run, kind="stage") not in self.approved_stage
                for r in inventory.rows
                if r.kind in ("stage", "gone-stage")
            ):
                raise RuntimeError("Unverified stage inventory retained")

    async def recover(self, reader: Any, *, retire_stage=None, confirm_retired=None) -> None:
        """Run after writers stop. Read back every deletion, including lost responses."""
        self._check_stage_evidence()
        target_entity = await reader.resolve_chat(self.scope.target)
        stage_entity = await reader.resolve_chat(self.scope.stage) if self.approved_stage and self.scope.stage else None

        async def readback(row):
            entity = stage_entity if row.kind == "stage" else target_entity
            expected_hash = self.approved_stage[row] if row.kind == "stage" else self.approved[row]
            messages = await reader.get_messages(entity, [row.mid])
            if len(messages) != 1:
                raise RuntimeError("Inconclusive cleanup readback")
            msg = messages[0]
            if msg is None:
                return "absent"
            if not _matches(row, msg) or _fingerprint(msg) != expected_hash:
                raise RuntimeError("Message changed after audit")
            return "match"

        async def delete(row):
            if row.kind == "stage":
                raise RuntimeError("Stage cleanup must use business retirement, never raw target delete")
            reserve_wire("checkpoint")
            append_record(self.root / "cleanup.jsonl", {"deleting": row.mid})
            try:
                await reader.delete_messages(target_entity, [row.mid])
            except Exception:
                if await readback(row) != "absent":
                    raise
                return True
            return await readback(row) == "absent"

        if self.ledger:
            # Finish business retirement (including proof after a lost response)
            # before allowing any target deletion for this trial.
            for batch in (self.approved_stage, self.approved):
                if batch:
                    await self.ledger.recover(
                        set(batch),
                        quiescent=True,
                        readback=readback,
                        delete=delete,
                        retire_stage=retire_stage,
                        confirm_retired=confirm_retired,
                    )
                    if any(f"{row.peer}/{row.mid}" not in self.ledger.data["done"] for row in batch):
                        raise RuntimeError("Approved receipt missing from recovery ledger")
            return
        await self._recover_setup(readback, delete)

    async def _recover_setup(self, readback, delete) -> None:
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

    def begin(
        self, watermark: int, task: str = "", account: int = 1, *, service=False, stage_watermark: int = 0
    ) -> Trial:
        scope = Scope(
            self.root.name, task or "trial_" + secrets.token_hex(12), account, self.sender, self.target, self.stage
        )
        trial = Trial(self.root, self.db, scope, watermark, service=service, stage_watermark=stage_watermark)
        self.items.append(trial)
        return trial

    async def cleanup(self, reader: Any, *, keep: bool, retire_stage=None, confirm_retired=None) -> None:
        if any(trial.observed and not trial.approved for trial in self.items):
            raise RuntimeError("Unverified send retained")
        for trial in self.items:
            trial._check_stage_evidence()
            if not keep and trial.approved_stage and retire_stage is None:
                raise RuntimeError("Stage receipts require business retirement")
        if keep:
            (self.db.parent / "retain").touch()
            return
        for trial in self.items:
            if trial.approved or trial.approved_stage:
                await trial.recover(reader, retire_stage=retire_stage, confirm_retired=confirm_retired)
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
    staged = [r for r in report.rows if r.kind == "stage"]
    if any(r.kind == "gone-stage" for r in report.rows) or _send_ids(root / "stage_sends.jsonl") - {
        r.mid for r in staged
    }:
        raise RuntimeError("Unverified stage send retained for manual reconciliation")
    if any(r.peer != scope.stage or r.mid <= binding.get("stage_watermark", 0) for r in staged):
        raise RuntimeError("Foreign stage receipt")
    expected = {replace(r, run=scope.run, kind="new") for r in rows}
    expected.update(replace(r, run=scope.run) for r in staged)
    if (
        report.status != "completed"
        or report.holds
        or expected != set(approved)
        or any(has_other_owner(db, scope.task, r.peer, r.mid) for r in rows + staged)
    ):
        raise RuntimeError("Unsettled or conflicting receipts")
    return binding, rows, staged
