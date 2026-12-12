"""Versioned fMP4 journal. Only the compact, public view survives file completion."""

import hashlib
import json
import math
from typing import Any

Record = dict[str, Any]


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    ).hexdigest()


def signature(plan: Record) -> str:
    return digest([plan["identity"], [(v["key"], v["parent"], v["spec"]) for v in plan["volumes"]]])


def media_binding(plan: Record, volume: Record) -> str:
    return digest([plan["identity"], volume["key"], volume["spec"], volume["media"]["id"], volume["ranges"]])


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
            if receipt:
                status = receipt["link"] or f"消息 {receipt['id']}"
            lines.append(f"第 {x['key']} 卷 · {x['spec']['start_sec']:.3f}–{x['spec']['end_sec']:.3f} 秒 · {status}")
    else:
        lines = ["⏳ 分卷待补传", header, "后续将优先在此处补齐。"]
    return "\n".join(lines) + f"\n#{plan['token']}_{v['key'].replace('.', '_')}"


def unfinished_directories(plan: Record) -> list[str]:
    """Derive outstanding final updates from confirmed child and card receipts."""
    children_by_parent: dict[str, list[Record]] = {}
    for v in plan["volumes"]:
        if v["parent"]:
            children_by_parent.setdefault(v["parent"], []).append(v)
    return [
        root["key"]
        for root in plan["volumes"]
        if root.get("directory")
        and not root.get("pending")
        and (children := children_by_parent.get(root["key"]))
        and all(v.get("message") for v in children)
        and root.get("card", {}).get("caption") != card_caption(plan, root, children)
    ]


def discard_media(volume: Record) -> None:
    for key in ("media", "binding", "ranges"):
        volume.pop(key, None)


def _check_operation(plan: Record, volume: Record) -> None:
    if volume.get("media") and volume.get("binding") != media_binding(plan, volume):
        raise ValueError("分卷媒体与原计划不匹配")
    if not (op := volume.get("pending")):
        return
    identity = plan["identity"]
    ref = op["poster"] if op["kind"] == "card" else volume["media"]
    if (
        op["sender"] != identity["sender"]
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
    if plan["identity"]["version"] != 1 or signature(plan) != plan["signature"]:
        raise ValueError("分卷计划签名冲突，请人工核对")
    volumes = plan["volumes"]
    roots = [v for v in volumes if not v["parent"]]
    if not roots or len({v["key"] for v in volumes}) != len(volumes):
        raise ValueError("分卷计划不完整")
    expected = 0.0
    keys = set()
    messages = _check_operations(plan, volumes)
    for i, root in enumerate(roots, 1):
        spec = root["spec"]
        if root["key"] != str(i) or spec["start_sec"] != expected:
            raise ValueError("主卷边界冲突")
        keys.add(root["key"])
        children = [v for v in volumes if v["parent"] == root["key"]]
        if children:
            if len(children) != 2 or root.get("message") or root.get("pending", {}).get("kind") == "video":
                raise ValueError("父卷替换关系冲突")
            if [v["key"] for v in children] != [f"{i}.1", f"{i}.2"]:
                raise ValueError("子卷身份冲突")
        for leaf in children or [root]:
            keys.add(leaf["key"])
            part = leaf["spec"]
            end = part["end_sec"]
            if (
                part["start_sec"] != expected
                or not math.isfinite(end)
                or end <= expected
                or part["part_index"] != i
                or part["total_parts"] != len(roots)
                or abs(part["duration_sec"] - (end - expected)) > 1e-6
            ):
                raise ValueError("子卷覆盖范围冲突")
            expected = end
            _check_receipt(leaf, messages)
        if expected != spec["end_sec"]:
            raise ValueError("子卷未覆盖父卷")
    if len(keys) != len(volumes) or expected != plan["identity"]["duration"]:
        raise ValueError("分卷计划有缺失或孤立子卷")


def _check_receipt(leaf: Record, messages: set[int]) -> None:
    if msg := leaf.get("message"):
        if msg["id"] <= 0 or msg["id"] in messages or leaf.get("pending") or leaf.get("gap"):
            raise ValueError("分卷回执冲突")
        if msg["media_id"] != leaf["media"]["id"] or msg.get("binding") != leaf["binding"]:
            raise ValueError("分卷媒体身份冲突")
        messages.add(msg["id"])


def gaps(plan: Record) -> list[Record]:
    return [
        dict(
            file_id=plan["identity"]["file"],
            name=plan["identity"]["name"],
            volume=v["key"],
            start=v["spec"]["start_sec"],
            end=v["spec"]["end_sec"],
            reason="回执待核对" if v.get("pending") else v["gap"],
            pending=bool(v.get("pending")),
            card_id=v.get("card", {}).get("id"),
        )
        for v in plan["volumes"]
        if v.get("gap") or v.get("pending")
    ]


def completed_mapping(plan: Record) -> Record:
    validate(plan)
    parents = {v["parent"] for v in plan["volumes"]}
    if gaps(plan) or any(v["key"] not in parents and not v.get("message") for v in plan["volumes"]):
        raise ValueError("分卷尚未全部确认，禁止入账或清理")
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
