"""Independent coverage contracts and RPC counter regressions for the E1–E7 drills."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from e2e_live.harness.batch_delivery import e7_fingerprint, expected_batch, plan_scope
from e2e_live.harness.fake_telegram import FakeMtprotoSender, FakeMtprotoServer, FakeTelethonClient
from e2e_live.harness.mixed_batch_support import InjectedTelemetry
from e2e_live.harness.rpc_faults import FaultRule, RpcInterceptor
from e2e_live.harness.traffic_eval import DeliveryArmAccounting, compare_delivery_arms, compute_side_delta
from telethon.tl.functions.upload import SaveFilePartRequest

from app.core.fmp4_pipe_uploader import ZeroDiskFmp4StreamUploader


def test_fixture_contract_is_independent_of_task_receipts():
    files = {"file_ok": Path("ok.mp4"), "file_mid": Path("mid.mp4"), "file_later": Path("later.mp4")}
    assert expected_batch("E1", files)["file_mid"].keys == {"1", "2.1", "2.2"}
    del files["file_mid"]
    with pytest.raises(AssertionError, match="wrong source"):
        expected_batch("E1", files)


def test_e7_requires_all_confirmations_and_exact_spans():
    plans = {
        fid: {
            "volumes": [
                {
                    "key": str(i + 1),
                    "parent": None,
                    "message": {"id": i + 1},
                    "spec": {"start_sec": i * 4, "end_sec": i * 4 + 4},
                }
                for i in range(3)
            ]
        }
        for fid in ("file_mp4", "file_ts", "file_mkv")
    }
    shas = dict.fromkeys(plans, "a" * 64)
    scope = plan_scope("E7", plans)
    assert e7_fingerprint(shas, scope) != e7_fingerprint({**shas, "file_ts": "b" * 64}, scope)
    with pytest.raises(AssertionError, match="missing source"):
        e7_fingerprint({}, scope)
    leaves = plans["file_ts"]["volumes"]
    leaves[-1]["message"] = None
    with pytest.raises(AssertionError, match="unconfirmed"):
        plan_scope("E7", plans)
    leaves.pop()
    with pytest.raises(AssertionError, match="incomplete"):
        plan_scope("E7", plans)


async def test_small_video_and_repair_parts_are_not_thumbnails(monkeypatch):
    client = FakeTelethonClient(FakeMtprotoServer())
    video = SaveFilePartRequest(file_id=421, file_part=0, bytes=b"video")
    thumb = SaveFilePartRequest(file_id=422, file_part=0, bytes=b"img")

    async def repair(_self, _index, _parts):
        return await client(video)

    monkeypatch.setattr(ZeroDiskFmp4StreamUploader, "repair_prefix_part", repair)
    interceptor = RpcInterceptor(
        rules=[FaultRule(category="raw_part", action="return_false_before_send", match_calls=(1,))],
        client_cls=FakeTelethonClient,
        sender_cls=FakeMtprotoSender,
    )
    interceptor.media_parts[video.file_id] = []
    with interceptor:
        assert not await client(video)
        assert await client(video)
        assert await client(video)
        assert await client(thumb)
        assert await ZeroDiskFmp4StreamUploader.repair_prefix_part(SimpleNamespace(), 0, 1)
    counts = interceptor.summary()
    assert counts.raw_part_rpcs == 2 and counts.thumb_part_rpcs == counts.repair_part_rpcs == 1
    assert counts.upload_requested_bytes == 18
    assert counts.media_confirmed_bytes == 15 and counts.thumb_part_confirmed_bytes == 3
    assert counts.wire_retries == 1 and counts.upload_retransmit_bytes == 5
    assert all("file_id" not in event for event in interceptor.public_events())


def test_unmeasured_proxy_and_attempt_metrics_are_not_savings():
    files = {"a": Path("a.ts"), "b": Path("b.ts")}
    observed = InjectedTelemetry(proxy={"a": {"unused_B": 0}})
    assert observed.proxy_total("unused_B", files) is None
    observed.proxy["b"] = {"unused_B": 0}
    assert observed.proxy_total("unused_B", files) == 0
    arm = DeliveryArmAccounting("a", "offline_simulated", "commit", "artifact", {}, 2, True, "digest")
    delta = compare_delivery_arms(arm, replace(arm, arm="b", proxy_served_bytes=100, failed_attempts=1))
    assert delta["pikpak"]["proxy_served_bytes"] is None
    assert delta["operational"]["failed_attempts"] is None
    assert delta["accounting_invariants"]["failed_attempts_included"] is False
    assert delta["weighted_overall_benefit"] is None
    with pytest.raises(ValueError, match="finite"):
        compute_side_delta(0, float("nan"))
