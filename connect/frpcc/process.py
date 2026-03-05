from __future__ import annotations

from collections import deque
from pathlib import Path
import subprocess
import time
from typing import Iterable

import psutil


def start_frpc(*, frpc_bin: Path, config_path: Path, log_path: Path) -> int:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    command = [str(frpc_bin), "-c", str(config_path)]

    with log_path.open("ab") as log_file:
        proc = subprocess.Popen(  # noqa: S603
            command,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            cwd=str(frpc_bin.parent),
            start_new_session=True,
        )
    return int(proc.pid)


def is_running(pid: int) -> bool:
    try:
        proc = psutil.Process(pid)
    except psutil.Error:
        return False
    return proc.is_running() and proc.status() != psutil.STATUS_ZOMBIE


def pid_matches(pid: int, *, frpc_bin: Path, config_path: Path) -> bool:
    try:
        proc = psutil.Process(pid)
        cmdline = proc.cmdline()
    except psutil.Error:
        return False

    if not cmdline:
        return False

    exe_name = frpc_bin.name
    cmd_joined = " ".join(cmdline)
    config_str = str(config_path)

    return exe_name in cmd_joined and config_str in cmd_joined


def stop_process(pid: int, *, timeout_seconds: float = 8.0) -> bool:
    try:
        proc = psutil.Process(pid)
    except psutil.Error:
        return False

    if not proc.is_running():
        return True

    proc.terminate()
    try:
        proc.wait(timeout=timeout_seconds)
        return True
    except psutil.TimeoutExpired:
        proc.kill()
        try:
            proc.wait(timeout=2.0)
        except psutil.Error:
            return False
        return True


def tail_lines(path: Path, line_count: int) -> list[str]:
    if not path.exists():
        return []

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        return list(deque(handle, maxlen=line_count))


def stream_log(path: Path, *, from_end_lines: int = 30) -> Iterable[str]:
    for line in tail_lines(path, from_end_lines):
        yield line

    if not path.exists():
        return

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        handle.seek(0, 2)
        while True:
            line = handle.readline()
            if line:
                yield line
                continue
            time.sleep(0.35)
