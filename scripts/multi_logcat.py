#!/usr/bin/env python3
"""
Capture Android logcat output for multiple devices concurrently.

Features:
- Watches `adb devices` and tracks device connect/disconnect events.
- Writes logs to per-device files: <log-dir>/logcat-<serial>.log
- On reconnect, attempts to resume from the last timestamp found in that file
  (using `adb logcat -T <timestamp>` when possible).
- Keeps appending logs continuously while devices are connected.

Example:
  nohup python3 scripts/multi_logcat.py --log-dir logs >/tmp/multi-logcat.out 2>&1 &
"""

from __future__ import annotations

import argparse
import os
import re
import signal
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional, Set

TIMESTAMP_RE = re.compile(r"^(\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})\b")


def run_cmd(args: list[str], timeout: Optional[float] = None) -> subprocess.CompletedProcess:
    return subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)


def list_connected_devices() -> Set[str]:
    """Return serial numbers of devices in 'device' state."""
    result = run_cmd(["adb", "devices"])  # plain format is easiest to parse
    if result.returncode != 0:
        return set()

    devices: Set[str] = set()
    for raw in result.stdout.splitlines():
        line = raw.strip()
        if not line or line.startswith("List of devices attached"):
            continue
        parts = line.split()
        if len(parts) >= 2 and parts[1] == "device":
            devices.add(parts[0])
    return devices


def extract_timestamp(line: str) -> Optional[str]:
    m = TIMESTAMP_RE.match(line)
    if m:
        return m.group(1)
    return None


def read_last_timestamp(log_file: Path, scan_lines: int = 2000) -> Optional[str]:
    """
    Read up to the last `scan_lines` lines and return the latest threadtime timestamp.

    This keeps startup fast for large logs while still having enough history to find
    a recent timestamp in normal cases.
    """
    if not log_file.exists() or log_file.stat().st_size == 0:
        return None

    try:
        with log_file.open("rb") as f:
            f.seek(0, os.SEEK_END)
            end = f.tell()
            block = 8192
            data = b""
            while end > 0 and data.count(b"\n") <= scan_lines:
                step = min(block, end)
                end -= step
                f.seek(end)
                data = f.read(step) + data
    except OSError:
        return None

    try:
        text = data.decode("utf-8", errors="replace")
    except Exception:
        return None

    last_ts: Optional[str] = None
    for line in text.splitlines():
        ts = extract_timestamp(line)
        if ts:
            last_ts = ts
    return last_ts


def append_header(log_file: Path, message: str) -> None:
    stamp = time.strftime("%Y-%m-%d %H:%M:%S")
    with log_file.open("a", encoding="utf-8") as out:
        out.write(f"\n--- [{stamp}] {message} ---\n")


@dataclass
class DeviceWorker:
    serial: str
    log_file: Path
    reconnect_delay: float
    stop_event: threading.Event
    poll_is_connected: callable

    def run(self) -> None:
        while not self.stop_event.is_set():
            if not self.poll_is_connected(self.serial):
                # Device currently absent; wait until monitor re-adds or stop is requested.
                break

            last_ts = read_last_timestamp(self.log_file)
            if last_ts:
                append_header(self.log_file, f"{self.serial} reconnect; resuming from {last_ts}")
            else:
                append_header(self.log_file, f"{self.serial} connected; starting fresh stream")

            # Build logcat command with timestamp resume when available.
            cmd = ["adb", "-s", self.serial, "logcat", "-v", "threadtime"]
            if last_ts:
                cmd.extend(["-T", last_ts])

            try:
                with self.log_file.open("a", encoding="utf-8") as out:
                    proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        bufsize=1,
                    )

                    for line in proc.stdout or []:
                        if self.stop_event.is_set():
                            break
                        if not self.poll_is_connected(self.serial):
                            break

                        # Avoid obvious duplicate replays on reconnect when -T includes
                        # the boundary timestamp.
                        line_ts = extract_timestamp(line)
                        if last_ts and line_ts and line_ts <= last_ts:
                            continue

                        out.write(line)

                    # Ensure process is gone before retrying.
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(timeout=2)
            except FileNotFoundError:
                append_header(self.log_file, "adb not found in PATH; worker stopped")
                break
            except Exception as exc:
                append_header(self.log_file, f"worker error: {exc}")

            if self.stop_event.is_set():
                break

            # If device disappeared, the monitor thread will stop this worker.
            if not self.poll_is_connected(self.serial):
                append_header(self.log_file, f"{self.serial} disconnected")
                break

            # logcat ended unexpectedly while device is still connected.
            append_header(self.log_file, f"{self.serial} stream ended; retrying in {self.reconnect_delay:.1f}s")
            time.sleep(self.reconnect_delay)


class MultiLogcatManager:
    def __init__(self, log_dir: Path, poll_interval: float, reconnect_delay: float) -> None:
        self.log_dir = log_dir
        self.poll_interval = poll_interval
        self.reconnect_delay = reconnect_delay
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._workers: Dict[str, tuple[threading.Event, threading.Thread]] = {}

    def _is_connected(self, serial: str) -> bool:
        return serial in list_connected_devices()

    def _start_worker(self, serial: str) -> None:
        with self._lock:
            if serial in self._workers:
                return

            worker_stop = threading.Event()
            log_file = self.log_dir / f"logcat-{serial}.log"
            worker = DeviceWorker(
                serial=serial,
                log_file=log_file,
                reconnect_delay=self.reconnect_delay,
                stop_event=worker_stop,
                poll_is_connected=self._is_connected,
            )
            thread = threading.Thread(target=worker.run, name=f"logcat-{serial}", daemon=True)
            self._workers[serial] = (worker_stop, thread)
            thread.start()
            print(f"[manager] started worker for {serial} -> {log_file}", flush=True)

    def _stop_worker(self, serial: str) -> None:
        with self._lock:
            entry = self._workers.pop(serial, None)
        if not entry:
            return
        stop_event, thread = entry
        stop_event.set()
        thread.join(timeout=3)
        print(f"[manager] stopped worker for {serial}", flush=True)

    def run(self) -> None:
        self.log_dir.mkdir(parents=True, exist_ok=True)
        print(f"[manager] logging to {self.log_dir}", flush=True)

        while not self._stop_event.is_set():
            devices = list_connected_devices()

            # Start workers for newly connected devices.
            for serial in sorted(devices):
                if serial not in self._workers:
                    self._start_worker(serial)

            # Stop workers whose devices disappeared.
            for serial in list(self._workers.keys()):
                if serial not in devices:
                    self._stop_worker(serial)

            time.sleep(self.poll_interval)

        # Global shutdown
        for serial in list(self._workers.keys()):
            self._stop_worker(serial)

    def stop(self) -> None:
        self._stop_event.set()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Capture adb logcat per connected device")
    parser.add_argument(
        "--log-dir",
        default="logs",
        help="Directory for per-device log files (default: logs)",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=2.0,
        help="How often to refresh connected devices in seconds (default: 2.0)",
    )
    parser.add_argument(
        "--reconnect-delay",
        type=float,
        default=2.0,
        help="Delay before restarting a broken logcat stream in seconds (default: 2.0)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    manager = MultiLogcatManager(
        log_dir=Path(args.log_dir),
        poll_interval=args.poll_interval,
        reconnect_delay=args.reconnect_delay,
    )

    def _handle_signal(signum, _frame) -> None:
        print(f"[manager] received signal {signum}, shutting down", flush=True)
        manager.stop()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        manager.run()
    except KeyboardInterrupt:
        manager.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
