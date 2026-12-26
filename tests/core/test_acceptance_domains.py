"""Cross-domain fixture contracts. No live switches, sessions or services."""

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace as NS

import pytest
from e2e_live.acceptance import Stop
from e2e_live.harness import env_gate, publish_submission, round_context, server_proc
from e2e_live.harness.delivery_journal import Trials
from e2e_live.harness.receipts import Inventory, Receipt, inventory_for
from e2e_live.harness.reporting import (
    assert_report_sanitized,
    compare_payloads,
    parse_fmp4_transfer_logs,
    transfer_totals,
)
from e2e_live.harness.round_budget import RoundBudget
from e2e_live.harness.round_cleanup import Scope
from e2e_live.harness.target_verify import ExpectedFile, verify_batch, verify_stage_messages

SCOPE = Scope("run", "task", 1, 72, "-1001234567890", "-1001234567891")


def test_recovery_approval_never_grants_other_domains(monkeypatch):
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    monkeypatch.setenv("E2E_RECOVERY_APPROVED", "1")
    for domain in ("staging", "batch", "volumes"):
        monkeypatch.delenv(f"E2E_{domain.upper()}_APPROVED", raising=False)
        with pytest.raises(pytest.skip.Exception, match="Require explicit"):
            round_context.require_approval(domain)
    with pytest.raises(ValueError, match="Unknown"):
        round_context.require_approval("arbitrary")


def test_domain_switches_only_reach_the_isolated_child(tmp_path, monkeypatch):
    flags = {"PIKPAK_FMP4_STAGING": "true"}
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", SCOPE.target)
    monkeypatch.setenv("E2E_SENDER", "72")
    monkeypatch.setenv("E2E_STAGE_CHANNEL", "https://t.me/c/1234567890/77")
    with pytest.raises(ValueError, match="distinct"):
        server_proc.feature_env("staging", flags)
    monkeypatch.setenv("E2E_STAGE_CHANNEL", SCOPE.stage)
    env = server_proc.child_env(tmp_path, 8500, "127.0.0.1", domain="staging", feature_flags=flags)
    assert env["PIKPAK_FMP4_STAGE_SENDER"] == "72" and env["PIKPAK_FMP4_STAGE_CHANNEL"] == SCOPE.stage
    # Staging target resolution must match require_approval/child_env fallback to TEST_CHANNEL_LINK.
    monkeypatch.delenv("E2E_LIVE_TARGET_CHAT", raising=False)
    monkeypatch.setenv("TEST_CHANNEL_LINK", SCOPE.target)
    fallback_env = server_proc.child_env(tmp_path, 8500, "127.0.0.1", domain="staging", feature_flags=flags)
    assert fallback_env["DEFAULT_TARGET_CHANNEL"] == SCOPE.target
    assert fallback_env["PIKPAK_FMP4_STAGE_CHANNEL"] == SCOPE.stage
    monkeypatch.setenv("TEST_CHANNEL_LINK", SCOPE.stage)
    with pytest.raises(ValueError, match="distinct"):
        server_proc.feature_env("staging", flags)
    monkeypatch.delenv("TEST_CHANNEL_LINK", raising=False)
    monkeypatch.setenv("E2E_LIVE_TARGET_CHAT", SCOPE.target)
    assert "PIKPAK_FMP4_STAGE_CHANNEL" not in server_proc.child_env(tmp_path, 8500, "127.0.0.1")
    volumes = dict(
        PIKPAK_FMP4_SPLIT_FANOUT="3",
        PIKPAK_FMP4_CONTINUOUS="true",
        PIKPAK_FMP4_EARLY_CLOSE="observe",
        PIKPAK_FMP4_SIZING="apply",
    )
    assert server_proc.feature_env("volumes", volumes) == volumes
    assert server_proc.feature_env("batch", flags | volumes)["PIKPAK_FMP4_STAGE_CHANNEL"] == SCOPE.stage
    for domain, bad in (
        ("recovery", volumes),
        ("volumes", flags),
        ("batch", dict(PIKPAK_FMP4_STAGE_SENDER="72")),
        ("staging", dict(PIKPAK_FMP4_SPLIT_FANOUT="1")),
        ("volumes", dict(PIKPAK_FMP4_SIZING="true")),
    ):
        with pytest.raises(ValueError, match="Disallowed"):
            server_proc.feature_env(domain, bad)


def message(row, caption=""):
    doc = NS(id=row.media)
    return NS(id=row.mid, chat_id=int(row.peer), document=doc, video=doc, message=caption)


def test_staging_readback_has_independent_watermark_and_zero_write_control():
    target = Receipt("task", SCOPE.target, 101, "message", 72, 1, "1", 501)
    stage = replace(target, kind="stage", peer=SCOPE.stage)
    inv = Inventory(rows=[target], task="task")

    def audit(messages, expected):
        return verify_stage_messages(messages, inv, SCOPE, watermark=100, expected_keys=expected)

    assert audit([], set())["visible"] == 0
    inv.rows.append(replace(stage, mid=0, kind="stage-intent"))
    with pytest.raises(AssertionError):
        audit([], set())
    inv.rows.append(stage)
    inv.holds.add("dependency")
    assert audit([message(stage)], {"1"})["dependency"]
    for messages in ([], [message(target)], [message(stage)] * 2, [message(replace(stage, media=502))]):
        with pytest.raises(AssertionError):
            audit(messages, {"1"})
    inv.holds.add("unknown")
    with pytest.raises(AssertionError):
        audit([message(stage)], {"1"})


def test_batch_repeat_volume_numbers_and_missing_middle_file(tmp_path):
    from e2e_live.harness.scratch_env import new_database

    scratch = tmp_path / "scratch"
    new_database(scratch)
    db = scratch / "tg_service.db"
    history = {}
    expected = {}
    msgs = []
    for i, fid in enumerate(("first", "middle", "later")):
        mapping = {}
        token = f"{i + 10:012x}"
        expected[fid] = ExpectedFile(fid + ".mp4", frozenset({"1", "2"}), token)
        for n in (1, 2):
            mid = 101 + i * 2 + n
            row = Receipt("task", SCOPE.target, mid, "message", 72, 1, str(n), mid + 500, file_id=fid)
            mapping[str(n)] = dict(message=dict(id=mid, media_id=row.media))
            msgs.append(message(row, f"[0{n}/02] {fid}.mp4\n#{token}_{n}"))
        history[fid] = dict(messages=mapping, peer=SCOPE.target, sender=72)
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute(
            "INSERT INTO task_queue(id,status,params_json,account_id,task_type,created_at,updated_at) VALUES('task','completed',?,1,'pikpak_publish',0,0)",
            (json.dumps({"volume_history": history}),),
        )
    inv = inventory_for(db, "task")
    audits = verify_batch(msgs, inv, SCOPE, expected, watermark=100)
    assert len(audits) == 3 and "middle" not in json.dumps(audits)
    for bad in (msgs[:2] + msgs[4:], [*msgs, msgs[0]], [*msgs[:2], msgs[0], *msgs[3:]]):
        with pytest.raises(AssertionError):
            verify_batch(bad, inv, SCOPE, expected, watermark=100)
    msgs[2].document.id += 1
    with pytest.raises(AssertionError):
        verify_batch(msgs, inv, SCOPE, expected, watermark=100)


def test_batch_singleton_file_validates_manifest_filename():
    token = f"{170:012x}"
    row = Receipt("task", SCOPE.target, 101, "message", 72, 1, "1", 601, file_id="solo")
    inv = Inventory(rows=[row], task="task", status="completed", account=1)
    expected = {"solo": ExpectedFile("solo.mp4", frozenset({"1"}), token)}
    ok_msg = message(row, f"[01/01] solo.mp4\n#{token}_1")
    assert len(verify_batch([ok_msg], inv, SCOPE, expected, watermark=100)) == 1
    wrong_name = message(row, f"[01/01] other.mp4\n#{token}_1")
    with pytest.raises(AssertionError, match="manifest"):
        verify_batch([wrong_name], inv, SCOPE, expected, watermark=100)
    wrong_key_row = replace(row, volume="2")
    wrong_key_inv = Inventory(rows=[wrong_key_row], task="task", status="completed", account=1)
    wrong_key_msg = message(wrong_key_row, f"[01/01] solo.mp4\n#{token}_2")
    with pytest.raises(AssertionError, match="manifest"):
        verify_batch(
            [wrong_key_msg],
            wrong_key_inv,
            SCOPE,
            {"solo": ExpectedFile("solo.mp4", frozenset({"2"}), token)},
            watermark=100,
        )


def test_pending_submission_binds_the_exact_ordered_batch(tmp_path):
    db = tmp_path / "scratch.db"
    files = [dict(file_id=i, name=i + ".mp4", size_bytes=100) for i in ("a", "b", "c")]
    payload = dict(account_id=1, remote_files=files, target_channel=SCOPE.target)
    trials = Trials(tmp_path, db, SCOPE.target, 72, stage=SCOPE.stage)
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript(
            "CREATE TABLE task_queue(id,task_type,account_id,params_json); CREATE TABLE tg_accounts(id,user_id); INSERT INTO tg_accounts VALUES(1,72);"
        )
        with pytest.raises(ValueError, match="Invalid submission scope"):
            publish_submission.prepare(trials, 100, dict(payload, remote_files=files * 2))
        root = publish_submission.prepare(trials, 100, payload, stage_watermark=205)
        for i, subset in enumerate((files[:1], files[::-1], [*files, dict(file_id="d")], files)):
            conn.execute(
                "INSERT INTO task_queue VALUES(?,'pikpak_publish',1,?)",
                (str(i), json.dumps(dict(payload, remote_files=subset))),
            )
        conn.commit()
        with pytest.raises(ValueError, match="Invalid submission binding"):
            publish_submission.bind(root, Trials(tmp_path, db, SCOPE.target, 72), quiescent=True)
        trial = publish_submission.bind(root, trials, quiescent=True)
        assert trial.scope.task == "3" and trial.scope.stage == SCOPE.stage
        assert trial.stage_watermark == json.loads((root / "scope.json").read_text())["stage_watermark"] == 205
        assert not trial.approved


def test_batch_allowance_and_latched_stop(tmp_path, monkeypatch):
    for k, v in dict(MAX_BYTES=600, MAX_SECONDS=15, MAX_MESSAGES=20, MAX_EDITS=2, SERVICE_ARM_BYTES=300).items():
        monkeypatch.setenv("E2E_" + k, str(v))
    budget = RoundBudget(tmp_path)
    files = [dict(file_id=i, name=i + ".ts", size_bytes=50) for i in ("alpha", "beta")]
    with budget:
        budget.reserve_batch(files, messages=6, edits=1)
        with pytest.raises(Stop):
            budget.reserve_batch(files[::-1], messages=6, edits=1)
        with pytest.raises(Stop):
            budget.reserve()
    assert budget.stopped and budget.meter.count.messages == 6 and budget.edits == 1


def test_comparisons_include_failures_never_double_count_acks_or_repairs():
    text = "auth_key=private fMP4 part=1 result={} source_B=20 sent_B=12 ack_B=9 repair_B=2 thumb_B=1 evicted_unused_B=3 url=https://example.invalid"
    logs = parse_fmp4_transfer_logs(text.format("failed") + "\n" + text.format("ok"))
    assert_report_sanitized({"logs": logs}, ["private"])
    totals = transfer_totals(logs)
    assert (totals["source_bytes"], totals["upload_bytes"], totals["failed_attempts"]) == (40, 26, 1)
    base = dict(mode="simulated", delivery_sha256="a" * 64, complete=True, metrics=totals)
    candidate = dict(base, metrics=transfer_totals(logs[1:], verification_bytes=14))
    delta = compare_payloads(base, candidate)
    assert delta["upload_bytes"]["fraction_saved"] == 0.5 and delta["source_bytes"]["saved"] == 20
    assert delta["verification_bytes"]["fraction_saved"] is None
    for change in (dict(mode="injected"), dict(complete=False), dict(delivery_sha256="b" * 64)):
        with pytest.raises(ValueError, match="Incomparable"):
            compare_payloads(base, dict(candidate, **change))
    with pytest.raises(ValueError, match="Incomplete"):
        transfer_totals([{}])


async def test_range_retries_account_for_overlap_and_ts_suffix(tmp_path):
    from aiohttp import ClientSession
    from e2e_live.harness.range_source import loopback_range_server

    path = tmp_path / "sample.ts"
    path.write_bytes(b"0123456789")
    async with loopback_range_server(path) as (url, stats), ClientSession(trust_env=False) as client:
        assert url.endswith(".ts")
        async with client.head(url) as head:
            assert head.content_length == 10 and head.content_type == "video/mp2t"
        for span, expected in [("0-4", b"01234"), ("-3", b"789"), ("3-8", b"345678"), ("0-", b"0123456789")]:
            async with client.get(url, headers={"Range": "bytes=" + span}) as response:
                assert response.status == 206 and await response.read() == expected
        for span in ("11-12", "x-4", "0-2,4-6"):
            async with client.get(url, headers={"Range": "bytes=" + span}) as response:
                assert response.status == 416
        assert stats["bytes_served"] == 24 and stats["repeated_bytes"] == 14


def test_dynamic_round_only_admits_two_leased_copies(tmp_path_factory, monkeypatch):
    from contextvars import copy_context

    from e2e_live.harness import scratch_env
    from telethon import TelegramClient
    from telethon.sessions import SQLiteSession

    # Unlike tmp_path, this directory is deliberately outside pytest's per-test roots.
    root = tmp_path_factory.mktemp("synthetic_round")
    private = root / "tests/e2e_live/private"
    private.mkdir(parents=True, mode=0o700)
    dest = root / "tests/tmp/round"
    monkeypatch.setattr(env_gate, "REPO_ROOT", root)
    monkeypatch.setattr(env_gate, "is_enabled", lambda: True)
    for key in ("E2E_TG_API_ID", "E2E_TG_API_HASH", "E2E_TG_BOT_TOKENS", "E2E_SENDER"):
        monkeypatch.setenv(key, "1")
    monkeypatch.setenv("E2E_LIVE_KEEP_SCRATCH", "1")

    def empty_sessions(folder, _private, reader_copy):
        for path in (folder / "userbot_session.session", reader_copy):
            SQLiteSession(str(path)).close()

    monkeypatch.setattr(scratch_env, "_prepare", empty_sessions)

    def open_local(path):
        TelegramClient(str(path), 1, "dummy").session.close()

    with scratch_env.managed_scratch(dest, SCOPE.target):
        ctx = copy_context()
        assert scratch_env.reader_session(dest) == dest / "reader.session"
        for name in ("userbot_session.session", "reader.session"):
            open_local(dest / name)
        for path in (dest / "other.session", private / "sender.session"):
            with pytest.raises(ValueError, match="outside test sandbox"):
                open_local(path)
        (dest / "reader.session").rename(dest / "prior")
        (dest / "reader.session").touch()
        with pytest.raises(ValueError, match="outside test sandbox"):
            open_local(dest / "reader.session")
        with pytest.raises(RuntimeError, match="Missing leased reader session"):
            scratch_env.reader_session(dest)
    for run in (ctx.run, copy_context().run):
        with pytest.raises(ValueError, match="outside test sandbox"):
            run(open_local, dest / "userbot_session.session")
