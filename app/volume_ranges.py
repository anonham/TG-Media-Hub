"""Compact output timing evidence shared by delivery and atomic settlement."""

import math


class UnsafeCut(ValueError):
    pass


def verify_offset(key: str, delta: float, packet: float, scale: float, origin: float) -> None:
    """Check a tick offset before rebasing, and again from persisted absolute timestamps."""
    if key == "v0":
        valid = round(delta) == 0
    else:
        # A stored endpoint and its planned boundary can each lose precision at
        # large origins. Treat an indistinguishable full packet as missing.
        error = max(1e-7, 2 * math.ulp(origin) * scale)
        valid = error < 0.5 and -error <= delta < packet - error
    if not valid:
        raise UnsafeCut("子卷首尾采样偏离父卷范围")


def verify_range(ranges: dict[str, list[float]], start: float, end: float, *, legacy: bool) -> None:
    if "v0" not in ranges:
        raise UnsafeCut("缺少子卷视频轨道")
    for key, span in ranges.items():
        if len(span) not in (2, 4) or not all(math.isfinite(x) for x in span) or span[0] >= span[1]:
            raise UnsafeCut("子卷时间证据不完整")
        if len(span) == 2 and legacy:
            # Original journals already checked local packets before staging.
            slack = 0.001 if key == "v0" else 0.05
            if any(abs(actual - expected) > slack + 1e-9 for actual, expected in zip(span, (start, end), strict=True)):
                raise UnsafeCut("旧子卷证据超出范围")
            continue
        if len(span) != 4 or span[2] <= 0 or span[3] <= 0:
            raise UnsafeCut("缺少子卷时间基")
        scale, packet = span[2:]
        # At file origin (start == 0), MPEG-TS AAC priming can pull format.start_time
        # slightly ahead of video frame 0 while audio begins at 0.0.
        origin_audio_lead = (
            key == "v0"
            and start == 0.0
            and 0.0 < span[0] <= 0.1
            and any(k != "v0" and len(sp) >= 2 and sp[0] < span[0] for k, sp in ranges.items())
        )
        # Copied audio uses half-open packet selection. The first included
        # packet (and first excluded packet) must be less than one packet late.
        for edge, (actual, expected) in enumerate(zip(span[:2], (start, end), strict=True)):
            if edge == 0 and origin_audio_lead:
                continue
            verify_offset(key, (actual - expected) * scale, packet, scale, max(abs(actual), abs(expected)))


def verify_join(left: dict[str, list[float]], right: dict[str, list[float]]) -> None:
    if "v0" not in left or left.keys() != right.keys():
        raise UnsafeCut("子卷音视频轨道不匹配")
    for key, before in left.items():
        after = right[key]
        if len(before) == len(after) == 4:
            continuous = before[2] == after[2] and round((before[1] - after[0]) * before[2]) == 0
        else:
            continuous = math.isclose(before[1], after[0], rel_tol=0, abs_tol=0.0001)
        if not continuous:
            raise UnsafeCut("子卷音视频采样存在重叠或缺失")
