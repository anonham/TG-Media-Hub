"""Telethon RPC error classification shared by publishing and forwarding."""

import re


def is_telethon_retry_exhausted(exc: BaseException) -> bool:
    """Telethon 1.x reports exhausted RPC retries as a ValueError by default."""
    return isinstance(exc, ValueError) and re.fullmatch(r"Request was unsuccessful \d+ time\(s\)", str(exc)) is not None


def is_telethon_upload_part_rejected(exc: RuntimeError) -> bool:
    """Telethon 1.x raises this error when upload_file receives False for a part."""
    return re.fullmatch(r"Failed to upload file part \d+\.", str(exc)) is not None
