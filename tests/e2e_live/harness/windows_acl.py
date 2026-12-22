"""Inspect native Windows DACLs without invoking a shell or adding runtime dependencies."""

import ctypes
import re
from ctypes import byref, c_void_p, c_wchar_p, wintypes
from functools import cache
from pathlib import Path


def _sid_text(sid):
    text = c_wchar_p()
    if not ctypes.windll.advapi32.ConvertSidToStringSidW(sid, byref(text)):
        raise ctypes.WinError()
    try:
        return text.value
    finally:
        ctypes.windll.kernel32.LocalFree(text)


@cache
def _user_sid():
    adv = ctypes.windll.advapi32
    token = wintypes.HANDLE()
    if not adv.OpenProcessToken(wintypes.HANDLE(-1), 8, byref(token)):  # TOKEN_QUERY
        raise ctypes.WinError()
    try:
        buf = ctypes.create_string_buffer(256)
        size = wintypes.DWORD()
        if not adv.GetTokenInformation(token, 1, buf, len(buf), byref(size)):  # TokenUser
            raise ctypes.WinError()
        return _sid_text(c_void_p.from_buffer(buf))
    finally:
        ctypes.windll.kernel32.CloseHandle(token)


def check_acl(path: Path):
    adv = ctypes.windll.advapi32
    descriptor, owner, dacl = c_void_p(), c_void_p(), c_void_p()
    # SE_FILE_OBJECT, OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION
    code = adv.GetNamedSecurityInfoW(str(path), 1, 5, byref(owner), None, byref(dacl), None, byref(descriptor))
    if code:
        raise ctypes.WinError(code)
    text = c_wchar_p()
    try:
        if not dacl or _sid_text(owner) not in {_user_sid(), "S-1-5-32-544"}:
            raise ValueError("Unsafe evidence owner or missing DACL")
        if not adv.ConvertSecurityDescriptorToStringSecurityDescriptorW(descriptor, 1, 4, byref(text), None):
            raise ctypes.WinError()
        # Reject unfamiliar ACE forms. Only the user, SYSTEM and local administrators may have access.
        entries = re.findall(r"\(([^()]*)\)", text.value)
        if not entries or text.value.count("(") != len(entries):
            raise ValueError("Unsafe evidence DACL")
        for entry in entries:
            fields = entry.split(";")
            if len(fields) != 6 or fields[0] != "A" or fields[-1] not in {"SY", "BA", "OW", _user_sid()}:
                raise ValueError("Unsafe evidence permissions")
    finally:
        if text:
            ctypes.windll.kernel32.LocalFree(text)
        ctypes.windll.kernel32.LocalFree(descriptor)


def restrict_acl(path: Path):
    """Replace the entire DACL, including explicit grants, with locale-independent SIDs."""
    adv = ctypes.windll.advapi32
    flags = "OICI" if path.is_dir() else ""
    acl = "D:P" + "".join(f"(A;{flags};FA;;;{sid})" for sid in (_user_sid(), "S-1-5-18", "S-1-5-32-544"))
    descriptor = c_void_p()
    if not adv.ConvertStringSecurityDescriptorToSecurityDescriptorW(acl, 1, byref(descriptor), None):
        raise ctypes.WinError()
    try:
        # DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION
        if not adv.SetFileSecurityW(str(path), wintypes.DWORD(0x80000004), descriptor):
            raise ctypes.WinError()
    finally:
        ctypes.windll.kernel32.LocalFree(descriptor)
    check_acl(path)


def check_closed(path: Path):
    """An exclusive, read-only open fails if another process has the SQLite file open."""
    kernel = ctypes.windll.kernel32
    create = kernel.CreateFileW
    create.restype = wintypes.HANDLE
    handle = create(str(path), 0x80000000, 0, None, 3, 0, None)
    if handle == wintypes.HANDLE(-1).value:
        raise ValueError("Session busy or inaccessible")
    kernel.CloseHandle(wintypes.HANDLE(handle))
