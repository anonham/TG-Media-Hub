"""Reusable target-channel message and media verifier for #102 (Telegram recovery) and #103 (private staging).

Reads only independent channel readbacks and the read-only task receipt inventory.
Never sends, edits, or deletes messages, and never imports the publisher as an oracle.
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
import re
import subprocess
import tempfile
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any

from .receipts import Inventory, Receipt
from .round_budget import reserve_download
from .round_cleanup import Scope
from .tg_reader import is_photo_message, is_video_message
from .volume_assertions import assert_delivery

logger = logging.getLogger(__name__)

_MARKER_RE = re.compile(r"\n#([a-f0-9]{12})_([0-9_]+)\Z")
_FLOODWAIT_RETRIES = 3


@dataclass
class MediaIntegrity:
    """Verification outcome for one downloaded original Telegram Document."""

    volume: str
    size_bytes: int
    verification_download_bytes: int
    expected_sha256: str | None
    actual_sha256: str
    sha256_match: bool | None
    decodable: bool
    seekable: bool
    duration_s: float = 0.0
    video_codec: str = ""
    audio_codec: str = ""
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return (
            not self.errors
            and self.decodable
            and self.seekable
            and (self.sha256_match is not False)
            and self.size_bytes > 0
        )

    def to_public_dict(self) -> dict[str, Any]:
        return {**asdict(self), "ok": self.ok}


@dataclass
class TargetMessageAudit:
    """Sanitized target-channel verification result reusable across Telegram recovery and private staging."""

    ok: bool
    visible_messages: int
    expected_messages: int
    duplicate_count: int
    delivered_volumes: list[str] = field(default_factory=list)
    card_volumes: list[str] = field(default_factory=list)
    pending_volumes: list[str] = field(default_factory=list)
    edited_ids: list[int] = field(default_factory=list)
    untracked_ids: list[int] = field(default_factory=list)
    media_checks: list[MediaIntegrity] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_public_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "visible_messages": self.visible_messages,
            "expected_messages": self.expected_messages,
            "duplicate_count": self.duplicate_count,
            "delivered_volumes": list(self.delivered_volumes),
            "card_volumes": list(self.card_volumes),
            "pending_volumes": list(self.pending_volumes),
            "edited_count": len(self.edited_ids),
            "untracked_count": len(self.untracked_ids),
            "media_checks": [check.to_public_dict() for check in self.media_checks],
            "errors": list(self.errors),
        }


def _order(key: str) -> tuple[int, ...]:
    return tuple(int(part) for part in key.split("."))


def _extract_marker(text: str) -> tuple[str, str] | None:
    match = _MARKER_RE.search(text or "")
    return (match.group(1), match.group(2)) if match else None


def _check_single_row(
    msg: Any,
    row: Receipt,
    *,
    peer_id: int,
    expected_token: str | None,
    errors: list[str],
    expected_name: str | None = None,
) -> str | None:
    if getattr(msg, "chat_id", None) != peer_id:
        errors.append(f"volume {row.volume}: message chat_id mismatch")
    if row.media <= 0:
        errors.append(f"volume {row.volume}: missing media id")
    if row.kind == "card":
        if not is_photo_message(msg) or getattr(getattr(msg, "photo", None), "id", None) != row.media:
            errors.append(f"volume {row.volume}: card photo mismatch")
    elif not is_video_message(msg) or getattr(getattr(msg, "document", None), "id", None) != row.media:
        errors.append(f"volume {row.volume}: video document mismatch")
    text = getattr(msg, "message", "") or ""
    marker = _extract_marker(text)
    if marker is None:
        errors.append(f"volume {row.volume}: missing volume marker")
        return None
    token, suffix = marker
    if suffix != row.volume.replace(".", "_"):
        errors.append(f"volume {row.volume}: marker suffix mismatch ({suffix})")
    if expected_token is not None and token != expected_token:
        errors.append(f"volume {row.volume}: marker token mismatch")
    if expected_name is not None:
        if row.kind != "message" or row.volume != "1":
            errors.append(f"volume {row.volume}: unexpected singleton layout")
        elif text != f"[01/01] {expected_name[:380]}\n#{token}_1":
            errors.append(f"volume {row.volume}: caption mismatch")
    return token


def _scan_readback_anomalies(
    msgs: list[Any],
    rows: list[Receipt],
    *,
    watermark: int,
    allowed_extra: set[int],
    errors: list[str],
) -> tuple[dict[int, Any], list[int], int]:
    id_counts = Counter(int(getattr(m, "id", 0)) for m in msgs)
    dup_ids = [mid for mid, count in id_counts.items() if count > 1]
    if dup_ids:
        errors.append(f"duplicate message IDs in readback: {len(dup_ids)}")

    by_id = {int(m.id): m for m in msgs if getattr(m, "id", 0)}
    expected_ids = {r.mid for r in rows}
    untracked_ids = sorted(
        mid for mid in by_id if mid > watermark and mid not in expected_ids and mid not in allowed_extra
    )
    if untracked_ids:
        errors.append(f"untracked messages created after watermark: {len(untracked_ids)}")

    marker_hits: Counter[tuple[str, str, str]] = Counter()
    for mid, msg in by_id.items():
        if (mid > watermark or mid in expected_ids) and (parsed := _extract_marker(getattr(msg, "message", "") or "")):
            msg_kind = "card" if is_photo_message(msg) else "message"
            marker_hits[(msg_kind, *parsed)] += 1
    duplicate_markers = sum(count - 1 for count in marker_hits.values() if count > 1)
    if duplicate_markers:
        errors.append(f"duplicate volume markers observed in channel: {duplicate_markers}")

    row_keys = Counter((r.kind, r.volume) for r in rows)
    dup_rows = [k for k, c in row_keys.items() if c > 1]
    if dup_rows:
        errors.append(f"duplicate inventory rows: {dup_rows}")

    duplicate_count = (
        sum(c - 1 for c in id_counts.values() if c > 1)
        + duplicate_markers
        + sum(c - 1 for c in row_keys.values() if c > 1)
    )
    return by_id, untracked_ids, duplicate_count


def _validate_matched_rows(
    rows: list[Receipt],
    by_id: dict[int, Any],
    inventory: Inventory,
    *,
    task: str,
    peer_str: str,
    peer_id: int,
    sender: int,
    name: str,
    token: str | None,
    edit_set: set[int],
    repaired_set: set[int],
    allow_partial: bool,
    delivered_count: int,
    errors: list[str],
) -> None:
    expected_ids = {r.mid for r in rows}
    matched_msgs = [by_id[mid] for mid in sorted(expected_ids) if mid in by_id]
    if not allow_partial and not inventory.holds and delivered_count >= 2 and not errors:
        try:
            assert_delivery(
                matched_msgs,
                inventory,
                task,
                peer_str,
                sender,
                name,
                token=token,
                edits=edit_set,
                repaired=repaired_set,
            )
        except AssertionError as exc:
            errors.append(f"assert_delivery failed: {exc or 'delivery invariant mismatch'}")
        return

    if not allow_partial and inventory.holds:
        errors.append(f"inventory retains holds: {sorted(inventory.holds)}")
    singleton_name = name if (not allow_partial and delivered_count == 1) else None
    tokens = {
        tok
        for row in rows
        if (msg := by_id.get(row.mid)) is not None
        and (
            tok := _check_single_row(
                msg, row, peer_id=peer_id, expected_token=token, errors=errors, expected_name=singleton_name
            )
        )
    }
    if len(tokens) > 1:
        errors.append("multiple volume plan tokens observed in single-task verification")


def verify_target_messages(
    msgs: list[Any],
    inventory: Inventory,
    *,
    task: str,
    peer: str | int,
    sender: int,
    name: str,
    token: str | None = None,
    edits: set[int] | tuple[int, ...] = (),
    repaired: set[int] | tuple[int, ...] = (),
    watermark: int = 0,
    allow_partial: bool = False,
    expected_volumes: int | None = None,
    expected_keys: set[str] | None = None,
    allowed_extra_ids: set[int] | tuple[int, ...] = (),
) -> TargetMessageAudit:
    """Verify actual target-channel messages against read-only task inventory."""
    peer_str = str(peer)
    peer_id = int(peer_str)
    edit_set = set(edits)
    repaired_set = set(repaired)
    allowed_extra = set(allowed_extra_ids)
    errors: list[str] = []

    rows = [r for r in inventory.rows if r.kind in ("message", "card") and r.peer == peer_str]
    pending_vols = sorted(
        {r.volume for r in inventory.rows if r.kind in ("unknown", "edit") and r.peer == peer_str and r.volume},
        key=_order,
    )
    delivered_vols = sorted((r.volume for r in rows if r.kind == "message"), key=_order)
    card_vols = sorted((r.volume for r in rows if r.kind == "card"), key=_order)

    by_id, untracked_ids, duplicate_count = _scan_readback_anomalies(
        msgs, rows, watermark=watermark, allowed_extra=allowed_extra, errors=errors
    )
    expected_ids = {r.mid for r in rows}
    for row in rows:
        if (row.task, row.peer, row.sender) != (task, peer_str, sender):
            errors.append(f"volume {row.volume}: inventory ownership mismatch")
        if row.mid not in by_id:
            errors.append(f"volume {row.volume}: expected message missing from channel readback")

    if not allow_partial:
        if not delivered_vols:
            errors.append("full audit requires a delivered volume")
        if pending_vols:
            errors.append("full audit has unresolved operations")
        if expected_keys is not None and set(delivered_vols) != expected_keys:
            errors.append("delivered volumes do not match the expected plan")
        if expected_keys is None and expected_volumes is None:
            errors.append("full delivery requires independent expectations")
    if expected_volumes is not None and len(delivered_vols) != expected_volumes and not allow_partial:
        errors.append(f"expected {expected_volumes} delivered volumes, observed {len(delivered_vols)}")

    _validate_matched_rows(
        rows,
        by_id,
        inventory,
        task=task,
        peer_str=peer_str,
        peer_id=peer_id,
        sender=sender,
        name=name,
        token=token,
        edit_set=edit_set,
        repaired_set=repaired_set,
        allow_partial=allow_partial,
        delivered_count=len(delivered_vols),
        errors=errors,
    )
    visible_in_scope = sum(1 for mid in by_id if mid in expected_ids or (mid > watermark and mid not in allowed_extra))
    return TargetMessageAudit(
        ok=not errors,
        visible_messages=visible_in_scope,
        expected_messages=len(expected_ids),
        duplicate_count=duplicate_count,
        delivered_volumes=delivered_vols,
        card_volumes=card_vols,
        pending_volumes=pending_vols,
        edited_ids=sorted(edit_set & expected_ids),
        untracked_ids=untracked_ids,
        errors=errors,
    )


def verify_stage_messages(msgs, inventory: Inventory, scope: Scope, *, watermark: int, expected_keys: set[str]):
    """Audit a separate staging watermark, including zero-write controls. Never approve deletion."""
    if not scope.stage or scope.stage == scope.target or inventory.stage_targets - {scope.target}:
        raise ValueError("Invalid staging scope")
    rows = [r for r in inventory.rows if r.kind == "stage"]
    # A waiting plan retains its intent even after the separate index acquires
    # a source message. An intent alone never proves a successful post.
    bindings = {(r.task, r.peer, r.sender, r.account, r.volume, r.media) for r in rows}
    intents = {
        (r.task, r.peer, r.sender, r.account, r.volume, r.media) for r in inventory.rows if r.kind == "stage-intent"
    }
    recent = [m for m in msgs if m.id > watermark]
    by_id = {m.id: m for m in recent}
    if (
        inventory.holds & {"unknown", "conflict", "late-update", "unreadable-spool"}
        or inventory.task != scope.task
        or intents - bindings
        or len(by_id) != len(recent)
        or len(rows) != len(recent)
        or {r.mid for r in rows} != by_id.keys()
        or {r.volume for r in rows} != expected_keys
        or len(rows) != len(expected_keys)
    ):
        raise AssertionError("Unconfirmed staging inventory")
    for r in rows:
        m = by_id[r.mid]
        if (
            (r.task, r.sender, r.account, r.peer) != (scope.task, scope.sender, scope.account, scope.stage)
            or str(m.chat_id) != scope.stage
            or not r.media
            or getattr(getattr(m, "document", None), "id", None) != r.media
        ):
            raise AssertionError("Staged media or ownership mismatch")
    return {"visible": len(recent), "held": len(rows), "dependency": "dependency" in inventory.holds}


@dataclass(frozen=True)
class ExpectedFile:
    name: str
    keys: frozenset[str]
    token: str | None = None


def verify_batch(
    msgs,
    inventory: Inventory,
    scope: Scope,
    expected: dict[str, ExpectedFile],
    *,
    watermark: int,
    edits=(),
    repaired=(),
):
    """Bind repeated volume numbers to their file. Require an independent complete manifest."""
    rows = [r for r in inventory.rows if r.kind in {"message", "card"}]
    if (
        not expected
        or inventory.task != scope.task
        or inventory.status != "completed"
        or inventory.holds
        or {r.file_id for r in rows} != expected.keys()
        or any(
            r.account != scope.account or r.peer != scope.target or (r.mid <= watermark and r.mid not in edits)
            for r in rows
        )
    ):
        raise AssertionError("Incomplete or foreign batch")
    ids = {r.mid for r in rows}
    if len(ids) != len(rows) or len(msgs) != len(ids) or {m.id for m in msgs} != ids:
        raise AssertionError("Unexpected or duplicate batch messages")
    audits = []
    for file_id, spec in expected.items():
        own = [r for r in rows if r.file_id == file_id]
        own_ids = {r.mid for r in own}
        audit = verify_target_messages(
            [m for m in msgs if m.id in own_ids],
            replace(inventory, rows=own),
            task=scope.task,
            peer=scope.target,
            sender=scope.sender,
            name=spec.name,
            token=spec.token,
            expected_keys=set(spec.keys),
            watermark=watermark,
            edits=edits,
            repaired=repaired,
        )
        if not audit.ok:
            raise AssertionError("File delivery differs from manifest")
        audits.append(audit.to_public_dict())
    return audits


def _probe_media_file(sample: Path, errors: list[str]) -> tuple[float, str, str]:
    probe = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration:stream=codec_type,codec_name",
            "-of",
            "json",
            str(sample),
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if probe.returncode != 0:
        errors.append(f"ffprobe failed: {probe.stderr.strip()[:200]}")
        return 0.0, "", ""
    try:
        info = json.loads(probe.stdout or "{}")
    except (ValueError, TypeError) as exc:
        errors.append(f"ffprobe json parse failed: {exc}")
        return 0.0, "", ""
    raw_dur = (info.get("format") or {}).get("duration")
    duration_s = float(raw_dur) if raw_dur is not None else 0.0
    video_codec = next(
        (str(s.get("codec_name") or "") for s in info.get("streams") or [] if s.get("codec_type") == "video"), ""
    )
    audio_codec = next(
        (str(s.get("codec_name") or "") for s in info.get("streams") or [] if s.get("codec_type") == "audio"), ""
    )
    if not video_codec:
        errors.append("missing video stream in downloaded document")
    return duration_s, video_codec, audio_codec


def _check_decode_and_seek(sample: Path, duration_s: float, errors: list[str]) -> tuple[bool, bool]:
    decode = subprocess.run(
        ["ffmpeg", "-v", "error", "-xerror", "-i", str(sample), "-f", "null", "-"],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    decodable = decode.returncode == 0
    if not decodable:
        errors.append(f"ffmpeg decode failed: {decode.stderr.strip()[:200]}")
    seek_points = [round(duration_s * 0.5, 3), round(duration_s * 0.85, 3)] if duration_s >= 2.0 else [0.0]
    all_seeks_ok = True
    for point in seek_points:
        seek_res = subprocess.run(
            [
                "ffmpeg",
                "-v",
                "error",
                "-xerror",
                "-ss",
                f"{point:.3f}",
                "-i",
                str(sample),
                "-frames:v",
                "1",
                "-f",
                "null",
                "-",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if seek_res.returncode != 0:
            all_seeks_ok = False
            errors.append(f"ffmpeg seek({point:.3f}s) failed: {seek_res.stderr.strip()[:160]}")
    return decodable, all_seeks_ok and decodable


def verify_original_document_bytes(
    data: bytes,
    *,
    volume: str = "1",
    expected_sha256: str | None = None,
    check_ffmpeg: bool = True,
) -> MediaIntegrity:
    """Verify SHA-256, ffprobe metadata, full decoding, and random seeking on raw Document bytes."""
    actual_sha256 = hashlib.sha256(data).hexdigest()
    sha256_match = (actual_sha256 == expected_sha256) if expected_sha256 is not None else None
    errors: list[str] = []
    if not data:
        errors.append("empty document payload")
    if sha256_match is False:
        errors.append("sha256 mismatch against original uploader output")

    duration_s, video_codec, audio_codec = 0.0, "", ""
    decodable = seekable = bool(data and not check_ffmpeg)
    if check_ffmpeg and data:
        with tempfile.TemporaryDirectory(prefix="tg_verify_doc_") as tmp_dir:
            sample = Path(tmp_dir) / "original_document.mp4"
            sample.write_bytes(data)
            duration_s, video_codec, audio_codec = _probe_media_file(sample, errors)
            decodable, seekable = _check_decode_and_seek(sample, duration_s, errors)

    return MediaIntegrity(
        volume=volume,
        size_bytes=len(data),
        verification_download_bytes=len(data),
        expected_sha256=expected_sha256,
        actual_sha256=actual_sha256,
        sha256_match=sha256_match,
        decodable=decodable,
        seekable=seekable,
        duration_s=duration_s,
        video_codec=video_codec,
        audio_codec=audio_codec,
        errors=errors,
    )


async def download_original_document(client: Any, message: Any) -> bytes:
    """Download the raw original Document payload (never a preview thumbnail)."""
    from telethon import errors as tg_errors

    if getattr(message, "document", None) is None:
        raise ValueError("Target message does not contain a Document")

    for attempt in range(_FLOODWAIT_RETRIES + 1):
        reserve_download(message.document)
        buf = io.BytesIO()
        try:
            await client.download_media(message, file=buf, thumb=None)
            return buf.getvalue()
        except tg_errors.FloodWaitError as exc:
            if attempt >= _FLOODWAIT_RETRIES:
                raise
            logger.warning("Verification download FloodWait %ss (attempt %d)", exc.seconds, attempt + 1)
            await asyncio.sleep(exc.seconds + 1)
    raise RuntimeError("Verification download exhausted retries")
