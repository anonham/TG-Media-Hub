"""Short-lived upload metadata. No output bytes or monotonic instants survive a restart."""

import time
from typing import Any

from telethon.tl import types

from app.config import settings
from app.core.fmp4_pipe_uploader import PART_SIZE
from app.core.fmp4_transfer import RESERVE_S, RISK_S
from app.volume_plan import Record, input_binding

# The normal Telethon client allows five internal retries per invocation.
# Reserve a full invocation up front even if its first attempt succeeds.
MAX_ATTEMPTS = 12


def checkpoint_input(
    plan: Record, v: Record, file: Any, kwargs: Record, uploader: Any, started: float, duration: float
) -> None:
    now = time.time()
    age = time.monotonic() - started
    generation = v.get("generation", 0) + 1
    state = dict(
        generation=generation,
        phase="uploaded",
        file_id=getattr(file, "id", None),
        big=isinstance(file, types.InputFileBig) and file.id == uploader.file_id,
        parts=getattr(file, "parts", 0),
        name=getattr(file, "name", v["spec"]["part_name"]),
        size=uploader.total_emitted_bytes,
        attributes=[a.to_dict() for a in kwargs.get("attributes", [])],
        duration=duration,
        ranges=uploader.output_ranges,
        confirmed_at=now,
        updated_at=now,
        age_s=age,
        budget_s=RISK_S,
        reserved=0,
        attempts=0,
        recovered=False,
    )
    v.pop("gap", None)
    v.pop("card_due", None)
    v.update(assembly=state, generation=generation)
    v["input_binding"] = input_binding(plan, v)


def drop_input(v: Record) -> None:
    v.pop("assembly", None)
    v.pop("input_binding", None)


def _cost(client: Any) -> int:
    retries = getattr(client, "_request_retries", 5)
    return retries + 1 if type(retries) is int and retries >= 0 else MAX_ATTEMPTS + 1


def reserve(plan: Record, v: Record, client: Any, *, recovery: bool) -> bool:
    state = v["assembly"]
    now = time.time()
    if state.get("clock_rollback"):
        return False
    if not state["confirmed_at"] <= state["updated_at"] <= now:
        state["clock_rollback"] = True
        v["input_binding"] = input_binding(plan, v)
        return False
    cost = _cost(client)
    if state["reserved"] + cost > MAX_ATTEMPTS or state["attempts"] >= 2:
        return False
    elapsed = now - state["confirmed_at"]
    if recovery and (
        not settings.PIKPAK_FMP4_REUSE_INPUT
        or state["recovered"]
        or state["age_s"] < 0
        or state["age_s"] + elapsed >= min(state["budget_s"], RISK_S) - RESERVE_S
    ):
        return False
    state.update(
        phase="requested",
        updated_at=now,
        recovered=recovery,
        reserved=state["reserved"] + cost,
        attempts=state["attempts"] + 1,
    )
    v["input_binding"] = input_binding(plan, v)
    return True


def recover_input(v: Record) -> tuple[Any, Record] | None:
    state = v["assembly"]
    if (
        not state["big"]
        or type(state["file_id"]) is not int
        or not 0 < state["file_id"] < 2**63
        or state["name"] != v["spec"]["part_name"]
        or state["duration"] <= 0
        or state["size"] <= 0
        or state["parts"] != (state["size"] + PART_SIZE - 1) // PART_SIZE
    ):
        return None
    attributes = []
    for a in state["attributes"]:
        if a["_"] != "DocumentAttributeVideo":
            return None
        attributes.append(
            types.DocumentAttributeVideo(a["duration"], a["w"], a["h"], supports_streaming=a["supports_streaming"])
        )
    return types.InputFileBig(state["file_id"], state["parts"], state["name"]), {"attributes": attributes}
