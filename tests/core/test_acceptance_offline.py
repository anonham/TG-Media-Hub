"""Synthetic rounds only. No deployment files, clients or live fixtures."""

import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import pytest
from e2e_live.acceptance import Budget, FakeRPC, Meter, Stop, compare
from e2e_live.harness.cleanup import published_message_ids
from e2e_live.harness.receipts import Inventory, Receipt, inventory_for
from e2e_live.harness.round_cleanup import RoundLedger, Scope
from e2e_live.harness.volume_assertions import assert_delivery, assert_legacy

from app.config import settings
from app.db.database import db_cursor
from app.db.volume_receipts import intent_key
from app.volume_plan import digest

TARGET = "-1001234567890"
STAGE = "-1001234567891"
TOKEN = "0123456789ab"
SCOPE = Scope("round", "ours", 1, 72, TARGET, STAGE)
FIRST = Receipt("ours", TARGET, 101, "new", 72, 1, "1", 501, "round")
SECOND = replace(FIRST, mid=102, volume="2", media=502)
STAGED = replace(FIRST, peer=STAGE, kind="stage")
CONFIG = dict(
    E2E_SENDER="72",
    E2E_LIVE_TARGET_CHAT=TARGET,
    E2E_STAGE_CHANNEL=STAGE,
    E2E_LIVE_PIKPAK_REMOTE_DIR="/synthetic",
    E2E_MAX_BYTES="4096",
    E2E_MAX_SECONDS="15",
    E2E_MAX_MESSAGES="3",
    E2E_SCENARIO="recovery",
)


def insert_task(task, params, status="completed"):
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO task_queue(id,status,params_json,task_type,created_at,updated_at) VALUES(?,?,?,'publish',0,0)",
            (task, status, json.dumps(params)),
        )


def history():
    return dict(
        volume_history=dict(
            file=dict(
                peer=int(TARGET),
                sender=72,
                messages={r.volume: dict(message=dict(id=r.mid, media_id=r.media)) for r in (FIRST, SECOND)},
            )
        )
    )


@pytest.fixture
def settled(monkeypatch):
    monkeypatch.setenv("E2E_SENDER", "72")
    insert_task("ours", history())
    with db_cursor(commit=True) as cur:
        cur.execute("UPDATE tg_accounts SET user_id=72 WHERE is_default=1")
        cur.execute("UPDATE task_queue SET account_id=1 WHERE id='ours'")
        cur.execute(
            "INSERT INTO publish_history(task_id,target_chat_id,tg_message_id,file_path,file_size,published_at) VALUES('ours',?,102,'x',1,0)",
            (TARGET,),
        )
    return Path(settings.DB_PATH)


def stage(confirmed, phase="held"):
    op = dict(sender=72, peer=int(STAGE), account=1, volume="1", media_id=501, target=int(TARGET))
    state = dict(
        stage=op,
        mid=101,
        source=101,
        phase=phase,
        problem="deleted" if phase == "gone" else "",
        seal=digest(op),
        deps=[dict(task="ours", confirmed=confirmed)],
    )
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT OR REPLACE INTO system_settings(key,value,updated_at) VALUES(?,?,0)",
            (intent_key(72, 1), json.dumps(state)),
        )


async def archive_stage(row, *, remote_absent):
    assert row == STAGED
    stage(True, "archived")
    return True


def controller():
    return dict(
        readback=AsyncMock(return_value="match"),
        delete=AsyncMock(return_value=True),
        retire_stage=AsyncMock(side_effect=archive_stage),
        quiescent=True,
    )


async def test_two_volumes_and_shared_id_staging_restart_retry(tmp_path, settled):
    with db_cursor() as cur:
        assert [r[0] for r in cur.execute("SELECT tg_message_id FROM publish_history")] == [102]
    assert published_message_ids(settled, "ours", TARGET, 100) == [101, 102]
    root = tmp_path / "evidence"
    ledger = RoundLedger(root, settled, SCOPE)
    for row in (FIRST, SECOND, STAGED):
        ledger.observe(row)
    ops = controller()
    stage(False)
    approved = {FIRST, STAGED, SECOND}
    with pytest.raises(RuntimeError, match="Unsettled"):
        await ledger.recover(approved, **ops)
    ops["delete"].assert_not_awaited()
    stage(True)
    await ledger.recover(approved, keep=True, **ops)
    ops["delete"].assert_not_awaited()
    ops["delete"].side_effect = [True, TimeoutError()]
    with pytest.raises(TimeoutError):
        await ledger.recover(approved, **ops)
    assert (root / "inventory.jsonl").is_file()
    with pytest.raises(ValueError, match="Wrong round"):
        RoundLedger(root, settled, replace(SCOPE, run="other"), resume=True)
    ledger = RoundLedger(root, settled, SCOPE, resume=True)
    ops = controller()
    ops["readback"].side_effect = ["absent", "match"]
    await ledger.recover(approved, **ops)
    await ledger.recover(approved, **ops)
    ops["delete"].assert_not_awaited()
    ops["retire_stage"].assert_awaited_once_with(STAGED, remote_absent=False)


async def test_conflicts_edits_and_missing_permission(tmp_path, settled):
    ledger = RoundLedger(tmp_path / "proof", settled, SCOPE)
    with pytest.raises(ValueError, match="Foreign"):
        ledger.observe(replace(FIRST, sender=99))
    ledger.observe(replace(FIRST, kind="edit"))
    ledger.observe(SECOND)
    ops = controller()
    await ledger.recover({FIRST}, **ops)
    insert_task("another", history())
    with pytest.raises(RuntimeError, match="Ownership"):
        await ledger.recover({SECOND}, **ops)
    ops["delete"].assert_not_awaited()


def test_cancelled_partial_and_late_mapping(tmp_path):
    plan = dict(
        identity=dict(peer=int(TARGET), sender=72, account=1),
        volumes=[
            dict(key="1", message=dict(id=101, media_id=501)),
            dict(key="2", pending=dict(media_id=502)),
            dict(key="3", card=dict(id=103, media_id=503)),
        ],
    )
    insert_task("ours", dict(volume_plans=dict(file=plan)), "cancelled")
    db = Path(settings.DB_PATH)
    ledger = RoundLedger(tmp_path / "proof", db, SCOPE)
    assert [(r.kind, r.mid) for r in ledger.snapshot().rows] == [("message", 101), ("unknown", 0), ("card", 103)]
    with db_cursor(commit=True) as cur:
        cur.execute(
            "INSERT INTO system_settings(key,value,updated_at) VALUES(?,?,0)",
            (intent_key(72, 2), json.dumps(dict(task="ours", peer=int(TARGET), mid=102))),
        )
    report = ledger.snapshot()
    assert report.holds == {"unknown", "unsettled"}
    assert report.rows[-1].mid == 102
    with pytest.raises(RuntimeError, match="Unresolved"):
        published_message_ids(db, "ours", TARGET, 0)


def message(row, text):
    media = NS(id=row.media)
    return NS(id=row.mid, chat_id=int(row.peer), message=text, video=media, document=media, photo=None)


@pytest.mark.parametrize(
    "bad", ["duplicate", "missing", "order", "foreign", "media", "marker", "task", "unrelated", "sender"]
)
def test_message_identity_and_order(settled, bad):
    inventory = inventory_for(settled, "ours")
    msgs = [message(r, f"[0{r.volume}/02] sample.mkv\n#{TOKEN}_{r.volume}") for r in (FIRST, SECOND)]

    def check():
        assert_delivery(msgs, inventory, "ours", TARGET, 72, "sample.mkv", token=TOKEN)

    check()
    if bad == "duplicate":
        msgs[0] = msgs[1]
    elif bad == "missing":
        msgs.pop()
    elif bad == "order":
        msgs[0].message = msgs[0].message.replace("01/02", "02/02")
    elif bad == "foreign":
        msgs[0].chat_id = int(STAGE)
    elif bad == "media":
        msgs[0].document.id = 99
    elif bad == "marker":
        msgs[0].message = msgs[0].message.replace(TOKEN, "abcd12345678")
    elif bad == "task":
        inventory.rows[0] = replace(inventory.rows[0], task="other")
    elif bad == "sender":
        inventory.rows[0] = replace(inventory.rows[0], sender=99)
    else:
        msgs.append(message(replace(FIRST, mid=120), "unrelated"))
    with pytest.raises(AssertionError):
        check()


def test_children_edited_card_truncation_links_and_legacy():
    name = "x" * 400
    card = replace(FIRST, kind="card", mid=50)
    children = [replace(r, volume=f"1.{i}", kind="message") for i, r in enumerate((FIRST, SECOND), 1)]
    rows = Inventory([card, *children])
    links = [f"https://t.me/c/1234567890/{r.mid}" for r in children]
    text = f"📋 分卷目录 · 已补齐 2/2\n1.1 · {links[0]}\n1.2 · {links[1]}\n#{TOKEN}_1"
    msgs = [
        message(card, text),
        *(message(r, f"[01/01 · {i}/2] {name[:380]}\n#{TOKEN}_1_{i}") for i, r in enumerate(children, 1)),
    ]
    msgs[0].photo = NS(id=501)
    msgs[0].video = None
    assert_delivery(msgs, rows, "ours", TARGET, 72, name, edits={50})
    msgs[0].message = text.replace(links[1], links[0])
    with pytest.raises(AssertionError):
        assert_delivery(msgs, rows, "ours", TARGET, 72, name)
    legacy = [message(r, f"[{r.volume}/2] movie") for r in (FIRST, SECOND)]
    assert_legacy(legacy, "movie", peer=int(TARGET), video=True)
    for msg in legacy:
        msg.video = None
    assert_legacy(legacy, "movie", peer=int(TARGET), video=False)


@pytest.mark.parametrize("scenario", ["recovery", "staging", "volumes", "batch"])
@pytest.mark.parametrize("injection", ["none", "mock_ack"])
def test_public_examples(tmp_path, scenario, injection):
    before = FakeRPC.acknowledge
    root = tmp_path / "proof"
    assert compare(
        dict(CONFIG, E2E_SCENARIO=scenario, E2E_INJECTION=injection, E2E_TG_API_HASH="never-print"), root, "a" * 40
    )
    assert FakeRPC.acknowledge is before
    for arm in ("baseline", "candidate"):
        raw = (root / f"{arm}.json").read_text(encoding="utf-8")
        assert all(secret not in raw for secret in (TARGET, STAGE, "never-print", "/synthetic"))
        report = json.loads(raw)
        assert report["offline"] and report["triggered"] == (injection == "mock_ack")
        assert report["metrics"]["rpc"] == 4 + int(injection == "mock_ack") + int(
            scenario == "staging" and arm == "candidate"
        )
        assert report["metrics"]["wire_bytes"] is None
        assert report["metrics"]["upload_payload"] == (1024 if injection == "mock_ack" else 896)
        assert report["metrics"]["retransmit"] == (128 if injection == "mock_ack" else 0)
        assert report["metrics"]["confirmed_payload"] == 896
        assert report["metrics"]["verification_download"] == 896


@pytest.mark.parametrize(
    "key",
    [
        "E2E_LIVE_TARGET_CHAT",
        "E2E_STAGE_CHANNEL",
        "E2E_SENDER",
        "E2E_LIVE_PIKPAK_REMOTE_DIR",
        "E2E_MAX_BYTES",
        "E2E_SCENARIO",
    ],
)
def test_fail_closed(tmp_path, key):
    config = dict(CONFIG, E2E_SCENARIO="staging")
    del config[key]
    with pytest.raises(ValueError, match=r"required|Select|limits|Unknown|E2E_MAX_BYTES"):
        compare(config, tmp_path / "proof", "a" * 40)


def test_budget_stop_and_conflicting_targets(tmp_path):
    with pytest.raises(ValueError, match=r"required|Select|limits|Unknown|E2E_MAX_BYTES"):
        compare(dict(CONFIG, E2E_STAGE_CHANNEL=TARGET), tmp_path / "proof", "a" * 40)
    root = tmp_path / "run"
    assert not compare(dict(CONFIG, E2E_MAX_MESSAGES="1"), root, "a" * 40)
    assert json.loads((root / "baseline.json").read_text())["status"] == "stopped"
    assert not (root / "candidate.json").exists()
    meter = Meter(Budget(1, 1, 1), root)
    with pytest.raises(Stop):
        meter.reserve(read=2)
    (root / "STOP").touch()
    with pytest.raises(Stop):
        meter.reserve()
    meter = Meter(Budget(1, 1, 1), tmp_path, clock=iter([0, 2]).__next__)
    with pytest.raises(Stop):
        meter.reserve()


async def test_late_dependency_between_readback_and_cleanup(tmp_path, settled):
    ledger = RoundLedger(tmp_path / "proof", settled, SCOPE)
    with pytest.raises(ValueError, match="Foreign"):
        ledger.observe(replace(FIRST, run="old"))
    ledger.observe(FIRST)

    async def delayed(_):
        stage(False)
        return "match"

    ops = controller()
    ops["readback"] = delayed
    with pytest.raises(RuntimeError, match="Ownership"):
        await ledger.recover({FIRST}, **ops)
    ops["delete"].assert_not_awaited()


def test_existing_card_is_never_new(settled):
    with db_cursor(commit=True) as cur:
        cur.execute(
            """INSERT INTO placeholder_slots(task_id,target_chat_id,file_path,file_size,placeholder_msg_id,real_msg_id,state,created_at,updated_at)
        VALUES('ours',?,'card',1,101,101,'resolved',0,0)""",
            (TARGET,),
        )
    assert published_message_ids(settled, "ours", TARGET, 0) == [102]


def test_early_stop_retains_pending(tmp_path):
    def partial(meter, *_):
        meter.count.pending = 1
        raise KeyboardInterrupt

    root = tmp_path / "interrupted"
    assert not compare(CONFIG, root, "a" * 40, simulate=partial)
    assert json.loads((root / "baseline.json").read_text())["metrics"]["pending"] == 1
    assert not (root / "candidate.json").exists()


@pytest.mark.parametrize("phase", ["held", "gone"])
async def test_absent_stage_still_requires_dependency_retirement(tmp_path, settled, phase):
    stage(True, phase)
    ledger = RoundLedger(tmp_path / "evidence", settled, SCOPE)
    ledger.observe(STAGED)
    ops = controller()
    ops["readback"].return_value = "absent"
    ops["retire_stage"] = AsyncMock(return_value=True)
    with pytest.raises(RuntimeError, match="still active"):
        await ledger.recover({STAGED}, **ops)
    assert not ledger.data["done"]
    ops["retire_stage"] = AsyncMock(side_effect=archive_stage)
    await ledger.recover({STAGED}, **ops)
    ops["retire_stage"].assert_awaited_once_with(STAGED, remote_absent=True)
    ops["delete"].assert_not_awaited()


@pytest.mark.parametrize("removed", [True, False])
async def test_crash_after_stage_commit_before_journal(tmp_path, settled, removed):
    stage(True)
    root = tmp_path / "proof"
    ledger = RoundLedger(root, settled, SCOPE)
    ledger.observe(STAGED)
    ops = controller()

    async def lost_ack(row, *, remote_absent):
        if removed:
            with db_cursor(commit=True) as cur:
                cur.execute("DELETE FROM system_settings WHERE key=?", (intent_key(72, 1),))
        else:
            stage(True, "archived")
        raise TimeoutError

    ops["retire_stage"].side_effect = lost_ack
    with pytest.raises(TimeoutError):
        await ledger.recover({STAGED}, **ops)
    resumed = RoundLedger(root, settled, SCOPE, resume=True)
    ops["readback"].return_value = "absent"
    if removed:
        with pytest.raises(RuntimeError, match="proof"):
            await resumed.recover({STAGED}, **ops)
        ops["confirm_retired"] = AsyncMock(return_value=True)
    await resumed.recover({STAGED}, **ops)
    await resumed.recover({STAGED}, **ops)
    assert resumed.data["done"] == [f"{STAGE}/101"]
    ops["retire_stage"].assert_awaited_once()
    ops["delete"].assert_not_awaited()


async def test_stale_resume_reloads_and_excludes_parallel_writer(tmp_path, settled):
    root = tmp_path / "proof"
    ledger = RoundLedger(root, settled, SCOPE)
    stale = RoundLedger(root, settled, SCOPE, resume=True)
    ledger.observe(FIRST)
    stale.observe(SECOND)
    ops = controller()

    async def concurrent(row):
        with pytest.raises(RuntimeError):
            stale.observe(FIRST)
        return "match"

    ops["readback"].side_effect = concurrent
    await ledger.recover({FIRST, SECOND}, **ops)
    await stale.recover({FIRST, SECOND}, **ops)
    assert ops["delete"].await_count == 2


def test_unreadable_spool_retains_evidence(settled):
    spool = Path(str(settled) + ".receipts.sqlite3")
    spool.write_bytes(b"invalid fixture")
    assert "unreadable-spool" in inventory_for(settled, "ours").holds
    assert spool.read_bytes() == b"invalid fixture"


def test_legacy_sender_must_match(settled, monkeypatch):
    monkeypatch.setenv("E2E_SENDER", "73")
    with pytest.raises(RuntimeError, match="sender"):
        published_message_ids(settled, "ours", TARGET, 100)
    monkeypatch.setenv("E2E_SENDER", "72")
    with db_cursor(commit=True) as cur:
        cur.execute("UPDATE task_queue SET account_id=NULL WHERE id='ours'")
    with pytest.raises(RuntimeError, match="sender"):
        published_message_ids(settled, "ours", TARGET, 100)


@pytest.mark.parametrize(("budget", "reread", "retry"), [(1152, 0, 0), (1280, 128, 0), (1408, 128, 128)])
def test_budget_interruption_never_charges_unattempted_retry(tmp_path, budget, reread, retry):
    root = tmp_path / "proof"
    config = dict(CONFIG, E2E_MAX_BYTES=str(budget), E2E_INJECTION="mock_ack")
    assert not compare(config, root, "a" * 40)
    report = json.loads((root / "baseline.json").read_text())
    counts = report["metrics"]
    assert report["triggered"] and counts["dropped_acks"] == 1
    assert counts["repeated_read"] == reread
    assert counts["upload_payload"] == 128 + retry
    assert counts["retransmit"] == counts["confirmed_payload"] == retry
    assert counts["retries"] == int(bool(retry))


def test_nested_caption_golden_values():
    keys = ("1.1.1", "1.1.2", "1.2")
    rows = [replace(FIRST, kind="message", volume=k, mid=101 + i) for i, k in enumerate(keys)]
    texts = [
        f"[01/01 · 1/3 · 第 1.1.1 卷] movie\n#{TOKEN}_1_1_1",
        f"[01/01 · 2/3 · 第 1.1.2 卷] movie\n#{TOKEN}_1_1_2",
        f"[01/01 · 3/3 · 第 1.2 卷] movie\n#{TOKEN}_1_2",
    ]
    msgs = [message(r, t) for r, t in zip(rows, texts, strict=True)]
    assert_delivery(msgs, Inventory(rows), "ours", TARGET, 72, "movie")
    msgs[0].message = texts[0].replace("01/01", "1/1")
    with pytest.raises(AssertionError):
        assert_delivery(msgs, Inventory(rows), "ours", TARGET, 72, "movie")


async def test_already_archived_stage_requires_absence(tmp_path, settled):
    stage(True, "archived")
    ledger = RoundLedger(tmp_path / "proof", settled, SCOPE)
    ledger.observe(STAGED)
    ops = controller()
    with pytest.raises(RuntimeError, match="Unconfirmed"):
        await ledger.recover({STAGED}, **ops)
    ops["readback"].return_value = "absent"
    await ledger.recover({STAGED}, **ops)
    assert ledger.data["done"] == [f"{STAGE}/101"]
    ops["retire_stage"].assert_not_awaited()
    ops["delete"].assert_not_awaited()


def test_report_parent_sync_and_exclusive_creation(tmp_path, monkeypatch):
    from e2e_live.harness import evidence

    synced = []
    monkeypatch.setattr(evidence, "sync_dir", synced.append)
    root = tmp_path / "new" / "round"
    assert compare(CONFIG, root, "a" * 40)
    assert synced[:2] == [root.parent, tmp_path]
    with pytest.raises(FileExistsError):
        compare(CONFIG, root, "a" * 40)


@pytest.mark.parametrize("phase", ["before", "after", "twice"])
def test_report_write_interruption(tmp_path, monkeypatch, phase):
    from e2e_live import acceptance

    root = tmp_path / "run"
    original = acceptance.replace_record
    calls = []

    def interrupted(path, report, **kwargs):
        calls.append(path.name)
        if phase == "twice" or (phase == "before" and len(calls) == 1):
            raise KeyboardInterrupt
        original(path, report, **kwargs)
        if phase == "after":
            raise KeyboardInterrupt

    monkeypatch.setattr(acceptance, "replace_record", interrupted)
    if phase == "twice":
        with pytest.raises(RuntimeError, match="incomplete"):
            compare(CONFIG, root, "a" * 40)
        assert len(calls) == 2
    else:
        assert not compare(CONFIG, root, "a" * 40)
        result = json.loads((root / "baseline.json").read_text())
        assert result["status"] == ("complete" if phase == "after" else "stopped")
        assert not (root / "candidate.json").exists()
