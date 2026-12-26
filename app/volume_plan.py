"""Versioned fMP4 journal. Only the compact, public view survives file completion."""

import base64
import hashlib
import json
import math
from itertools import pairwise
from typing import Any

from app.volume_ranges import UnsafeCut, verify_join, verify_range

Record = dict[str, Any]

MAX_FANOUT = 4
MAX_DEPTH = 2
MAX_LEAVES = 8
MAX_VOLUMES = 1024  # includes retired nodes
MIN_SECONDS = 1.0


def children_by_parent(plan: Record) -> dict[str, list[Record]]:
    groups: dict[str, list[Record]] = {}
    for v in plan["volumes"]:
        groups.setdefault(v["parent"], []).append(v)
    return groups


def leaves(groups: dict[str, list[Record]], v: Record) -> list[Record]:
    if v["key"] not in groups:
        return [v]
    return [leaf for child in groups[v["key"]] for leaf in leaves(groups, child)]


def check_capacity(plan: Record, v: Record, count: int) -> None:
    if type(count) is not int or not 2 <= count <= MAX_FANOUT:
        raise ValueError("子卷数量越界")
    groups = children_by_parent(plan)
    if v["key"] in groups or any(v.get(k) for k in ("media", "assembly", "pending", "message")):
        raise ValueError("禁止重新切分已有成果")
    if not plan.get("fanout"):
        if count != 2 or v["parent"]:
            raise ValueError("旧计划仅允许主卷二分")
        return
    root = groups[""][v["spec"]["part_index"] - 1]
    if (
        v["key"].count(".") >= MAX_DEPTH
        or len(plan["volumes"]) + count > MAX_VOLUMES
        or len(leaves(groups, root)) + count - 1 > MAX_LEAVES
        or v["spec"]["duration_sec"] < count * MIN_SECONDS
    ):
        raise ValueError("已达切分层数、卷数或最小时长限制")


def replacement(plan: Record, v: Record, cuts: list[float]) -> list[Record]:
    """Build a local replacement without touching sibling identities or the journal."""
    check_capacity(plan, v, len(cuts) + 1)
    spec = v["spec"]
    points = [spec["start_sec"], *cuts, spec["end_sec"]]
    result = []
    for index, (a, b) in enumerate(pairwise(points), 1):
        if not math.isfinite(b) or b - a < MIN_SECONDS:
            raise ValueError("子卷切点不安全")
        child = dict(
            spec,
            start_sec=a,
            end_sec=b,
            duration_sec=b - a,
            is_blind=False,
            part_name=f"{spec['part_name'][:-4]}-{index:02}.mp4",
        )
        leaf: Record = dict(key=f"{v['key']}.{index}", parent=v["key"], spec=child)
        if proof := v.get("boundary"):
            leaf["boundary"] = proof if index == 1 else dict(proof, idr=None)
        result.append(leaf)
    return result


class RevisionConflict(ValueError):
    """Another writer advanced this file's journal."""


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    ).hexdigest()


def signature(plan: Record) -> str:
    structure = [(v["key"], v["parent"], _bound_spec(v) if "boundary" in v else v["spec"]) for v in plan["volumes"]]
    if "fanout" in plan:
        return digest([plan["layout_version"], plan["fanout"], plan["identity"], structure])
    return digest([plan["identity"], structure])


def legacy_tail(plan: Record, v: Record) -> bool:
    """Only a pre-precision journal's last child can inherit a rounded duration."""
    end = v["spec"]["end_sec"]
    return bool(
        v["parent"]
        and "timing_version" not in plan["identity"]
        and end == plan["identity"]["duration"] == round(end, 3)
    )


def _bound_spec(v: Record) -> Record:
    # Preserve original layout signatures and existing input/media digests.
    if "boundary" in v:
        return dict(v["spec"], boundary=v["boundary"])
    if "source_end" in v:
        return dict(v["spec"], source_end=v["source_end"])
    return v["spec"]


def input_binding(plan: Record, v: Record) -> str:
    return digest([plan["identity"], plan["token"], v["key"], _bound_spec(v), v["assembly"]])


def operation_binding(plan: Record, v: Record, op: Record) -> str:
    # Manual hints may change without changing the operation itself.
    request = {k: value for k, value in op.items() if k not in ("reviewed_id", "binding")}
    return digest([plan["identity"], plan["token"], v["key"], v["spec"], v.get("binding"), request])


def media_binding(plan: Record, volume: Record) -> str:
    return digest([plan["identity"], volume["key"], _bound_spec(volume), volume["media"]["id"], volume["ranges"]])


def card_binding(plan: Record, volume: Record, card: Record) -> str:
    return digest([plan["token"], volume["key"], card["id"], card["media_id"], card["caption"]])


def card_caption(plan: Record, v: Record, children: list[Record]) -> str:
    spec = v["spec"]
    header = f"{plan['identity']['name'][:180]}\n第 {v['key']} 卷 · {spec['start_sec']:.3f}–{spec['end_sec']:.3f} 秒"
    if children:
        done = sum(bool(x.get("message")) for x in children)
        lines = [f"📋 分卷目录 · 已补齐 {done}/{len(children)}", header]
        for x in children:
            receipt = x.get("message")
            status = "回执待核对" if x.get("pending") else "⏳ 待补传"
            if x.get("media") and not x.get("pending"):
                status = "已有媒体，等待验证" if x.get("waiting") else "已有媒体，待发送"
            if x.get("assembly"):
                status = "组装待处理"
            if receipt:
                status = receipt["link"] or f"消息 {receipt['id']}"
            lines.append(f"第 {x['key']} 卷 · {x['spec']['start_sec']:.3f}–{x['spec']['end_sec']:.3f} 秒 · {status}")
    else:
        lines = ["⏳ 分卷待补传", header, "后续将优先在此处补齐。"]
    marker = f"\n#{plan['token']}_{v['key'].replace('.', '_')}"
    text = "\n".join(lines) + marker
    if children and len(text.encode("utf-16-le")) > 2048:
        # Keep every stable key and target even with a long non-BMP filename.
        lines = [
            lines[0],
            *(f"{x['key']} · {line.rsplit(' · ', 1)[1]}" for x, line in zip(children, lines[2:], strict=True)),
        ]
        text = "\n".join(lines) + marker
    if len(text.encode("utf-16-le")) > 2048:
        raise ValueError("分卷目录超过说明长度限制")
    return text


def unfinished_directories(plan: Record) -> list[str]:
    """Derive outstanding final updates from confirmed child and card receipts."""
    groups = children_by_parent(plan)
    return [
        root["key"]
        for root in plan["volumes"]
        if root.get("directory")
        and not root.get("pending")
        and (children := leaves(groups, root))
        and all(v.get("message") for v in children)
        and root.get("card", {}).get("caption") != card_caption(plan, root, children)
    ]


def discard_media(volume: Record) -> None:
    if volume.get("stage"):
        # Keep the obligation until the replacement range is delivered.
        volume["stage_retired"] = True
    for key in ("media", "binding", "ranges", "waiting"):
        volume.pop(key, None)


def can_align_root(v: Record, *, splitting: bool = False) -> bool:
    """A split intent on the left is not an upload or a receipt. Keep it across the join CAS."""
    allowed = {"key", "parent", "spec", "cues", "cue"}
    if splitting and v.get("needs_cut") is True:
        allowed.add("needs_cut")
    return not v["parent"] and v.keys() <= allowed


def align_roots(left: Record, right: Record, cut: float) -> tuple[Record, Record]:
    """Move an estimated join once, before either root has any saved work."""
    a, b = left["spec"], right["spec"]
    if (
        not can_align_root(left, splitting=True)
        or not can_align_root(right)
        or not b["is_blind"]
        or a["part_index"] + 1 != b["part_index"]
        or a["end_sec"] != b["start_sec"]
        or not a["start_sec"] + MIN_SECONDS <= cut < a["end_sec"]
        or cut < a["end_sec"] - a["duration_sec"] / 4
    ):
        raise ValueError("无法调整已有分卷边界")
    return (
        dict(left, spec=dict(a, end_sec=cut, duration_sec=cut - a["start_sec"])),
        dict(right, spec=dict(b, start_sec=cut, duration_sec=b["end_sec"] - cut, is_blind=False)),
    )


def check_alignment(previous: Record, current: Record, updated: dict[str, Record]) -> set[str]:
    """Authorize only the exact two-root CAS. No other state may advance in this write."""
    identity = previous["identity"]
    if identity.get("continuous_version") != 1 and identity.get("timing_version") != 2:
        return set()
    old = previous["volumes"]
    changed = [v for v in old if v["spec"] != updated.get(v["key"], {}).get("spec")]
    if not changed:
        return set()
    left, right = changed
    a, b = align_roots(left, right, updated[left["key"]]["spec"]["end_sec"])
    replacements = {a["key"]: a, b["key"]: b}
    if current["volumes"] != [replacements.get(v["key"], v) for v in old]:
        raise ValueError("调整边界时禁止变更其他分卷状态")
    return set(replacements)


def check_transition(previous: Record, current: Record) -> None:
    """A CAS may advance an input or a request but cannot swap its identity."""
    if (
        previous["spec"] != current["spec"]
        or previous["parent"] != current["parent"]
        or previous.get("boundary") != current.get("boundary")
        or ("source_end" in previous and previous["source_end"] != current.get("source_end"))
        or (previous.get("message") and current.get("message") != previous["message"])
    ):
        raise ValueError("禁止覆盖已有分卷或回执")
    if (old := previous.get("pending")) and (op := current.get("pending")):
        fields = ("peer", "sender", "key", "kind", "media_id", "caption", "edit", "random_id")
        if any(old[k] != op[k] for k in fields):
            raise ValueError("禁止覆盖未决请求")
    if old := previous.get("assembly"):
        state = current.get("assembly")
        if not state:
            if not any(current.get(k) for k in ("media", "needs_cut", "gap")):
                raise ValueError("禁止丢弃未决组装")
            return
        mutable = {"phase", "reserved", "attempts", "updated_at", "recovered"}
        if (
            any(state[k] != value for k, value in old.items() if k not in mutable)
            or state["reserved"] < old["reserved"]
            or state["attempts"] < old["attempts"]
            or (old["recovered"] and not state["recovered"])
        ):
            raise ValueError("禁止覆盖原组装输入或重置预算")


def _check_boundary(plan: Record, volume: Record) -> None:
    if "boundary" in volume:
        proof = volume["boundary"]
        if (
            not volume["parent"]
            or not plan.get("fanout")
            or plan["identity"].get("early_version") != 1
            or not all(type(proof[k]) is int and proof[k] > 0 for k in ("tick", "scale"))
            or type(proof["delay"]) is not int
            or proof["delay"] < 0
            or not isinstance(proof["config"], str)
            or len(proof["config"]) != 64
            or not (
                (proof["idr"] is None and volume["key"].count(".") == 2)
                or (isinstance(proof["idr"], str) and len(proof["idr"]) == 64)
            )
        ):
            raise ValueError("提前收卷证据无效")


def _check_stage(plan: Record, volume: Record) -> None:
    if (stage := volume.get("stage")) and not volume.get("stage_retired"):
        if (
            stage["binding"] != volume.get("binding")
            or stage["media_id"] != volume["media"]["id"]
            or stage["volume"] != volume["key"]
            or stage["account"] != plan["identity"]["account"]
            or stage["target"] != plan["identity"]["peer"]
            or stage["sender"] != plan["identity"]["sender"]
            or stage["peer"] == stage["target"]
        ):
            raise ValueError("暂存与原卷身份冲突")


def _check_operation(plan: Record, volume: Record) -> None:
    _check_boundary(plan, volume)
    if "source_end" in volume:
        end = volume["source_end"]
        if (
            not legacy_tail(plan, volume)
            or not math.isfinite(end)
            or round(end, 3) != volume["spec"]["end_sec"]
            or end <= volume["spec"]["start_sec"]
        ):
            raise ValueError("旧计划末尾时长证据无效")
    if volume.get("waiting") and (
        not volume.get("media") or not volume["parent"] or volume.get("message") or volume.get("gap")
    ):
        raise ValueError("等待验证的子卷缺少媒体或状态冲突")
    _check_stage(plan, volume)
    if "assembly" in volume:
        state = volume["assembly"]
        if (
            plan.get("journal_version") != 2
            or state["phase"] not in ("uploaded", "requested", "repair")
            or state["generation"] != volume["generation"]
            or volume.get("input_binding") != input_binding(plan, volume)
            or any(k in volume for k in ("media", "pending", "message", "gap", "needs_cut"))
        ):
            raise ValueError("组装输入与原卷不匹配")
    if volume.get("media") and volume.get("binding") != media_binding(plan, volume):
        raise ValueError("分卷媒体与原计划不匹配")
    if not (op := volume.get("pending")):
        return
    identity = plan["identity"]
    ref = op["poster"] if op["kind"] == "card" else volume["media"]
    if (
        (
            ("binding" in op or plan.get("journal_version") == 2)
            and op.get("binding") != operation_binding(plan, volume, op)
        )
        or op["sender"] != identity["sender"]
        or op["peer"] != identity["peer"]
        or op["key"] != volume["key"]
        or op["kind"] not in ("card", "video")
        or op["media_id"] != ref["id"]
    ):
        raise ValueError("分卷请求作用域冲突")
    if op["edit"]:
        if op["random_id"] is not None or op["edit"] != volume["card"]["id"]:
            raise ValueError("分卷编辑目标冲突")
    else:
        scope = [op["kind"], op["caption"], ref["id"], identity["peer"], identity["sender"]]
        if not op["random_id"] or volume.get("request") != dict(scope=scope, id=op["random_id"]):
            raise ValueError("分卷发送标识冲突")


def _check_operations(plan: Record, volumes: list[Record]) -> set[int]:
    messages: set[int] = set()
    for volume in volumes:
        _check_operation(plan, volume)
        if card := volume.get("card"):
            if card.get("binding") != card_binding(plan, volume, card):
                raise ValueError("分卷占位消息与原计划不匹配")
            if card["id"] <= 0 or card["id"] in messages:
                raise ValueError("分卷占位消息冲突")
            messages.add(card["id"])
    return messages


def validate(plan: Record) -> None:
    if type(plan["revision"]) is not int or plan["revision"] < 0 or not plan["token"]:
        raise ValueError("分卷账本不完整")
    if (
        plan.get("journal_version", 1) not in (1, 2)
        or plan["identity"]["version"] != 1
        or type(plan["identity"].get("paged")) is not bool
        or signature(plan) != plan["signature"]
    ):
        raise ValueError("分卷计划签名冲突，请人工核对")
    volumes = plan["volumes"]
    groups = children_by_parent(plan)
    roots = groups.get("", [])
    modern = plan.get("layout_version", 1) == 2
    if (
        plan.get("layout_version", 1) not in (1, 2)
        or modern != ("fanout" in plan)
        or (
            modern
            and (
                type(plan["fanout"]) is not int
                or not 2 <= plan["fanout"] <= MAX_FANOUT
                or len(volumes) > MAX_VOLUMES
                or plan.get("journal_version") != 2
            )
        )
    ):
        raise ValueError("分卷布局版本或数量冲突")
    if not roots or len({v["key"] for v in volumes}) != len(volumes):
        raise ValueError("分卷计划不完整")
    messages = _check_operations(plan, volumes)
    visited: set[str] = set()
    expected = 0.0
    for i, root in enumerate(roots, 1):
        if root["key"] != str(i) or root["spec"]["start_sec"] != expected:
            raise ValueError("主卷边界冲突")
        _check_tree(root, groups, visited, messages, modern, i, len(roots))
        expected = root["spec"]["end_sec"]
        if modern and len(leaves(groups, root)) > MAX_LEAVES:
            raise ValueError("子卷过多")
    if len(visited) != len(volumes) or expected != plan["identity"]["duration"]:
        raise ValueError("分卷计划有缺失或孤立子卷")


def _check_tree(
    v: Record,
    groups: dict[str, list[Record]],
    visited: set[str],
    messages: set[int],
    modern: bool,
    index: int,
    total: int,
) -> None:
    key = v["key"]
    visited.add(key)
    spec = v["spec"]
    expected, end = spec["start_sec"], spec["end_sec"]
    if (
        not math.isfinite(end)
        or end <= expected
        or spec["part_index"] != index
        or spec["total_parts"] != total
        or not math.isfinite(spec["duration_sec"])
        or abs(spec["duration_sec"] - (end - expected)) > 1e-6
        or (modern and v["parent"] and end - expected < MIN_SECONDS)
    ):
        raise ValueError("子卷覆盖范围冲突")
    children = groups.get(key, [])
    if not children:
        if v.get("directory"):
            raise ValueError("孤立分卷目录")
        _check_receipt(v, messages)
        return
    if (
        not 2 <= len(children) <= (MAX_FANOUT if modern else 2)
        or key.count(".") >= (MAX_DEPTH if modern else 1)
        or any(v.get(k) for k in ("assembly", "message", "media", "gap", "needs_cut"))
        or v.get("pending", {}).get("kind") == "video"
        or (modern and not v["parent"] and not v.get("directory"))
        or (v["parent"] and (v.get("directory") or v.get("card") or v.get("pending")))
    ):
        raise ValueError("父卷替换关系冲突")
    if "boundary" in v or any("boundary" in child for child in children):
        proof = v.get("boundary", children[0].get("boundary"))
        if (
            not proof
            or len(children) != 2
            or children[0].get("boundary") != proof
            or (dict(children[1].get("boundary", {}), idr=None) != dict(proof, idr=None))
        ):
            raise ValueError("相邻子卷解码证据不一致")
    for number, child in enumerate(children, 1):
        if (
            child["key"] != f"{key}.{number}"
            or child["spec"]["start_sec"] != expected
            or (
                modern
                and (
                    child["spec"]["is_blind"]
                    or child["spec"]["part_name"] != f"{spec['part_name'][:-4]}-{number:02}.mp4"
                )
            )
        ):
            raise ValueError("子卷身份或边界冲突")
        _check_tree(child, groups, visited, messages, modern, index, total)
        expected = child["spec"]["end_sec"]
    if expected != end:
        raise ValueError("子卷未覆盖父卷")


def _check_receipt(leaf: Record, messages: set[int]) -> None:
    if msg := leaf.get("message"):
        if msg["id"] <= 0 or msg["id"] in messages or leaf.get("pending") or leaf.get("gap"):
            raise ValueError("分卷回执冲突")
        if msg["media_id"] != leaf["media"]["id"] or msg.get("binding") != leaf["binding"]:
            raise ValueError("分卷媒体身份冲突")
        messages.add(msg["id"])


def reference(media: Any, source: int = 0) -> Record:
    return dict(
        id=media.id, access_hash=media.access_hash, ref=base64.b64encode(media.file_reference).decode(), source=source
    )


def reference_digest(media: Record) -> str:
    return digest([media["id"], media["access_hash"], media["ref"]])


def stage_repairable(v: Record) -> bool:
    """Only a definitive rejection after a successful refresh can authorize manual repair."""
    return bool(
        v.get("stage_rejected_ref")
        and v.get("stage")
        and v.get("media")
        and v["stage_rejected_ref"] == reference_digest(v["media"])
        and not v["media"].get("protected")
        and not any(v.get(k) for k in ("stage_retired", "message", "pending", "assembly", "gap", "needs_cut"))
    )


def _reason(v: Record) -> str:
    if v.get("pending"):
        return "回执待核对"
    if state := v.get("assembly"):
        if state.get("clock_rollback"):
            return "检测到时钟回拨，原输入不可复用，尚未发帖"
        return {
            "uploaded": "视频块已确认，组装待处理，尚未发帖",
            "requested": "组装结果未知，尚未发帖",
            "repair": "分块缺失，组装待处理，尚未发帖",
        }[state["phase"]]
    if stage_repairable(v):
        return "目标拒绝刷新后的引用，可重试或手动转为缺卷"
    if v.get("waiting"):
        return "已有媒体，等待验证"
    return "目录待更新，请普通重试" if v.get("directory") else str(v["gap"])


def gaps(plan: Record) -> list[Record]:
    directories = unfinished_directories(plan)
    groups = children_by_parent(plan)
    progress = {}
    for root in groups[""]:
        if root["key"] in groups:
            group = leaves(groups, root)
            progress[root["key"]] = (sum(bool(c.get("message")) for c in group), len(group))
    return [
        dict(
            file_id=plan["identity"]["file"],
            name=plan["identity"]["name"],
            volume=v["key"],
            start=v["spec"]["start_sec"],
            end=v["spec"]["end_sec"],
            reason=_reason(v),
            waiting=bool((v.get("waiting") or stage_repairable(v)) and not v.get("pending")),
            **({"stage_expired": True} if stage_repairable(v) else {}),
            confirmed=progress.get(v["key"].split(".")[0], (0, 0))[0],
            total=progress.get(v["key"].split(".")[0], (0, 0))[1],
            directory=v["key"] in directories,
            assembly=bool(v.get("assembly")),
            pending=bool(v.get("pending")),
            card_id=v.get("card", {}).get("id"),
        )
        for v in plan["volumes"]
        if v.get("gap")
        or v.get("pending")
        or v.get("assembly")
        or v.get("waiting")
        or stage_repairable(v)
        or v["key"] in directories
    ]


def coverage_errors(plan: Record, group: list[Record]) -> dict[str, str]:
    """Attribute invalid spans first, so a single bad leaf cannot invalidate its neighbors."""
    errors: dict[str, str] = {}
    for v in group:
        spec = v["spec"]
        try:
            end = v.get("source_end", spec["end_sec"])
            verify_range(v.get("ranges", {}), spec["start_sec"], end, legacy="fanout" not in plan)
        except UnsafeCut as exc:
            errors[v["key"]] = str(exc)
    invalid = set(errors)
    for left, right in pairwise(group):
        if left["key"] in invalid or right["key"] in invalid:
            continue
        try:
            verify_join(left["ranges"], right["ranges"])
        except UnsafeCut as exc:
            # Neither endpoint can be trusted without independent evidence.
            errors[left["key"]] = errors[right["key"]] = str(exc)
    return errors


def completed_mapping(plan: Record) -> Record:
    validate(plan)
    parents = {v["parent"] for v in plan["volumes"]}
    if any(not g["directory"] for g in gaps(plan)) or any(
        v["key"] not in parents and not v.get("message") for v in plan["volumes"]
    ):
        raise ValueError("分卷尚未全部确认，禁止入账或清理")
    groups = children_by_parent(plan)
    for root in groups[""]:
        if root["key"] in groups and (errors := coverage_errors(plan, leaves(groups, root))):
            raise UnsafeCut(next(iter(errors.values())))
    if unfinished_directories(plan):
        raise ValueError("分卷目录尚未更新，禁止入账或清理")
    return dict(
        signature=plan["signature"],
        peer=plan["identity"]["peer"],
        sender=plan["identity"]["sender"],
        messages={
            v["key"]: {
                k: {field: v[k][field] for field in ("id", "media_id", "link")} for k in ("message", "card") if k in v
            }
            for v in plan["volumes"]
        },
    )
