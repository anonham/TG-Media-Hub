"""Check readbacks against an independent per-task inventory, including edited card positions."""

import re

from .receipts import Inventory
from .tg_reader import is_document_message, is_video_message


def _order(key):
    return tuple(map(int, key.split(".")))


def _check_card(msg, row, children, marker):
    assert msg.photo and msg.photo.id == row.media
    text = msg.message
    assert text.endswith(marker)
    if children:
        assert text.startswith(f"📋 分卷目录 · 已补齐 {len(children)}/{len(children)}\n")
        links = re.findall(r"https://t\.me/c/\d+/\d+", text)
        assert row.peer.startswith("-100")
        assert links == [f"https://t.me/c/{int(row.peer[4:])}/{child.mid}" for child in children]
        for line, child, url in zip(text.splitlines()[-len(children) - 1 : -1], children, links, strict=True):
            assert line.startswith((f"第 {child.volume} 卷 · ", f"{child.volume} · ")) and line.endswith(url)
    else:
        assert text.startswith("⏳ 分卷待补传\n")


def _check_volume(msg, row, children, total, name, marker):
    assert is_video_message(msg) and msg.document.id == row.media
    root = int(row.volume.split(".")[0])
    # Fixed public format. The publisher is deliberately not imported as the test oracle.
    label = f"{root:02d}/{total:02d}"
    if children:
        label += f" · {children.index(row) + 1}/{len(children)}"
        if any(len(_order(child.volume)) > 2 for child in children):
            label += f" · 第 {row.volume} 卷"
    assert msg.message == f"[{label}] {name[:380]}{marker}"


def _validate_children(videos):
    groups = {}
    for v in videos:
        key = _order(v.volume)
        if len(key) > 1:
            groups.setdefault(key[0], []).append(v)
    for root, group in groups.items():
        assert all(r.volume != str(root) for r in videos)
        keys = [_order(r.volume) for r in group]
        for prefix in {k[:i] for k in keys for i in range(1, len(k))}:
            parts = {k[len(prefix)] for k in keys if k[: len(prefix)] == prefix and len(k) > len(prefix)}
            assert prefix not in keys and parts == set(range(1, len(parts) + 1)) and len(parts) >= 2
    return groups


def assert_delivery(msgs, inventory: Inventory, task, peer, sender, name, *, token=None, edits=(), repaired=()):
    rows = [r for r in inventory.rows if r.kind in ("message", "card")]
    assert rows and not inventory.holds
    assert all((r.task, r.peer, r.sender) == (task, str(peer), sender) for r in rows)
    assert len({(r.kind, r.volume) for r in rows}) == len(rows)
    by_id = {m.id: m for m in msgs}
    assert len(rows) == len(msgs) == len(by_id)
    assert {r.mid for r in rows} == by_id.keys()
    videos = sorted((r for r in rows if r.kind == "message"), key=lambda r: _order(r.volume))
    roots = {_order(r.volume)[0] for r in videos}
    assert roots == set(range(1, len(roots) + 1)) and len(videos) >= 2
    out_of_order = set(edits) | set(repaired)
    assert [r.mid for r in videos if r.mid not in out_of_order] == sorted(
        r.mid for r in videos if r.mid not in out_of_order
    )
    assert all(r.mid > 0 and r.media > 0 for r in rows)
    children_by_root = _validate_children(videos)
    tokens = set()
    for row in rows:
        msg = by_id[row.mid]
        assert msg.chat_id == int(peer)
        match = re.search(r"\n#([a-f0-9]{12})_([0-9_]+)\Z", msg.message)
        assert match and match[2] == row.volume.replace(".", "_")
        tokens.add(match[1])
        children = children_by_root.get(_order(row.volume)[0], [])
        if row.kind == "card":
            _check_card(msg, row, children if len(_order(row.volume)) == 1 else [], match[0])
        else:
            _check_volume(msg, row, children, len(roots), name, match[0])
    assert len(tokens) == 1 and (token is None or tokens == {token})


def assert_legacy(msgs, name, *, peer, video, count=2):
    """Legacy raw/VSSE only persist the last ID. Shape checks confer no ownership."""
    assert len(msgs) == count == len({m.id for m in msgs})
    for i, msg in enumerate(sorted(msgs, key=lambda m: m.id), 1):
        assert msg.chat_id == peer
        assert is_video_message(msg) if video else is_document_message(msg)
        assert msg.message == (name if count == 1 else f"[{i}/{count}] {name}")
