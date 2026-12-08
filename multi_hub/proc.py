"""Windows process-launch details shared by every spawn site.

The scheduler normally runs detached (no console of its own). On Windows a
*console* child of a console-less process gets a brand new console window, so
every `python.exe` / `node.exe` / `taskkill.exe` we start would flash a window on
the desktop. `CREATE_NO_WINDOW` suppresses that; it does not change stdio
piping, exit codes or timeouts.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from typing import Any

CREATE_NO_WINDOW = 0x08000000
_PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
_SYNCHRONIZE = 0x00100000
_WAIT_TIMEOUT = 258
_ERROR_ACCESS_DENIED = 5


def pid_alive(pid: Any) -> bool:
    """Fast, subprocess-free process liveness check (Win32 OpenProcess / POSIX kill 0)."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
        handle = kernel.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION | _SYNCHRONIZE, False, pid)
        if not handle:
            return ctypes.get_last_error() == _ERROR_ACCESS_DENIED
        try:
            return kernel.WaitForSingleObject(handle, 0) == _WAIT_TIMEOUT
        finally:
            kernel.CloseHandle(handle)
    try:  # pragma: no cover - non-Windows fallback
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except OSError:
        return False


def quiet_flags() -> int:
    """creationflags for a child that must never open a console window."""
    return CREATE_NO_WINDOW if sys.platform == "win32" else 0


def run_quiet(*args, **kwargs) -> subprocess.CompletedProcess:
    kwargs.setdefault("creationflags", quiet_flags())
    return subprocess.run(*args, **kwargs)


def popen_quiet(*args, **kwargs) -> subprocess.Popen:
    kwargs.setdefault("creationflags", quiet_flags())
    return subprocess.Popen(*args, **kwargs)


def process_created_at(pid: int, *, live_only: bool = False) -> float | None:
    """Windows creation time in epoch seconds, compatible with ADMS leases."""
    if sys.platform != "win32" or not pid:
        return None
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.GetProcessTimes.argtypes = (wintypes.HANDLE, *([ctypes.POINTER(wintypes.FILETIME)] * 4))
    kernel.GetProcessTimes.restype = wintypes.BOOL
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    synchronize = 0x00100000 if live_only else 0
    handle = kernel.OpenProcess(0x1000 | synchronize, False, pid)
    if not handle:
        return None
    try:
        if live_only:
            kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
            kernel.WaitForSingleObject.restype = wintypes.DWORD
            if kernel.WaitForSingleObject(handle, 0) != 258:  # WAIT_TIMEOUT
                return None
        created, exited, cpu_kernel, cpu_user = (wintypes.FILETIME() for _ in range(4))
        if kernel.GetProcessTimes(handle, ctypes.byref(created), ctypes.byref(exited),
                                  ctypes.byref(cpu_kernel), ctypes.byref(cpu_user)):
            return ((created.dwHighDateTime << 32) | created.dwLowDateTime) / 10_000_000 - 11644473600
        return None
    finally:
        kernel.CloseHandle(handle)


def pid_matches(pid: Any, created_at: float | None = None, *, tolerance: float = 2.0) -> bool:
    """Return True iff *pid* is alive and (when *created_at* is given on Windows) has matching start time."""
    if not pid_alive(pid):
        return False
    if created_at is None or sys.platform != "win32":
        return True
    actual = process_created_at(int(pid), live_only=True)
    if actual is None:
        return False
    return abs(actual - float(created_at)) <= tolerance


def kill_pid_tree(pid: Any, created_at: float | None = None) -> bool:
    """Kill *pid* (and its descendants on Windows) after verifying creation time against PID reuse."""
    if not pid_matches(pid, created_at):
        return False
    pid_int = int(pid)
    if sys.platform == "win32":
        system_root = os.environ.get("SystemRoot") or os.environ.get("WINDIR") or r"C:\Windows"
        taskkill = os.path.join(system_root, "System32", "taskkill.exe")
        try:
            run_quiet(
                [taskkill, "/PID", str(pid_int), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
            )
            return True
        except (OSError, subprocess.SubprocessError):
            return False
    try:  # pragma: no cover - non-Windows fallback
        os.kill(pid_int, signal.SIGTERM)
        return True
    except OSError:
        return False
