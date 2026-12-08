from __future__ import annotations

import multiprocessing
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import suppress
from multiprocessing.connection import Connection
from multiprocessing.process import BaseProcess
from multiprocessing.sharedctypes import Synchronized
from pathlib import Path
from typing import ClassVar, Literal


class NativeSampler:
    _LOCK_TIMEOUT: ClassVar[float] = 0.1
    _CLOSE_TIMEOUT: ClassVar[float] = 16
    _REAP_TIMEOUT: ClassVar[float] = 1

    _backend: Literal["sample", "gdb", "lldb"]
    _executable: str
    _pid: int
    _thread_id: int | None
    _threshold: float
    _interval: float
    _deadline: Synchronized[float] | None
    _control: Connection
    _parent_control: Connection
    _directory: Path
    _process: BaseProcess
    _temporary_directory: tempfile.TemporaryDirectory[str]
    _stop_requested: bool
    _waited: bool
    _closed: bool
    _failure: RuntimeError | None

    def __init__(self, threshold: float, interval: float) -> None:
        self._backend, self._executable = self._select_backend()
        self._pid = os.getpid()
        self._thread_id = (
            threading.get_native_id() if hasattr(threading, "get_native_id") else None
        )
        self._threshold = threshold
        self._interval = interval
        self._stop_requested = False
        self._waited = False
        self._closed = False
        self._failure = None
        context = multiprocessing.get_context("spawn")
        self._deadline = context.Value("d", 0.0)
        parent_control, self._control = context.Pipe()
        directory = tempfile.TemporaryDirectory(prefix="asyncio-native-")
        self._directory = Path(directory.name)
        # Keep parent-only resources local until spawn has serialized self.
        process = context.Process(
            target=self._watchdog, name="asyncio-native-watchdog", daemon=True
        )
        try:
            process.start()
            self._process = process
            self._temporary_directory = directory
            self._parent_control = parent_control
            self._control.close()
            if not parent_control.poll(5):
                raise RuntimeError("Native watchdog did not start within 5 seconds")
            try:
                ready = parent_control.recv_bytes(maxlength=5)
            except (EOFError, OSError) as exc:
                raise RuntimeError("Native watchdog failed before readiness") from exc
            if ready != b"ready":
                raise RuntimeError("Native watchdog sent an invalid readiness message")
            self.ping()
        except BaseException:
            parent_control.close()
            self._control.close()
            if process.pid is not None:
                self._process = process
                self._temporary_directory = directory
                self._parent_control = parent_control
                self._failure = RuntimeError("Native watchdog failed during startup")
                with suppress(RuntimeError):
                    self.close()
            else:
                directory.cleanup()
            raise

    def ping(self) -> float | None:
        if self._closed:
            raise RuntimeError("Native sampler is closed")
        self._check_process()
        return self._advance()

    def stop(self) -> float | None:
        if self._closed:
            self._check_process()
            return None
        try:
            self._check_process()
            return self._advance(True)
        finally:
            self._stop_requested = True
            self._parent_control.close()

    def poll(self) -> list[tuple[float, str]]:
        self._check_process()
        if self._closed:
            return []
        observations: list[tuple[float, str]] = []
        files = self._directory.glob("*.ready")
        for output in sorted(files, key=lambda path: int(path.stem)):
            lateness, _, stack = output.read_text().partition("\n")
            observations.append((float(lateness), stack))
            output.unlink()
        return observations

    def is_alive(self) -> bool:
        return not self._closed and self._process.is_alive()

    def wait(self) -> None:
        if not self._waited:
            try:
                self.stop()
            except RuntimeError as exc:
                self._failure = exc
            self._process.join(timeout=0 if self._failure else self._CLOSE_TIMEOUT)
            if self._process.is_alive():
                if self._failure is None:
                    self._failure = RuntimeError("Native watchdog did not stop in time")
                self._process.terminate()
                self._process.join(timeout=self._REAP_TIMEOUT)
                if self._process.is_alive():
                    self._process.kill()
                    self._process.join(timeout=self._REAP_TIMEOUT)
                if self._process.is_alive():
                    self._failure = RuntimeError("Native watchdog could not be reaped after SIGKILL")
            if self._failure is None:
                try:
                    self._check_process()
                except RuntimeError as exc:
                    self._failure = exc
            self._waited = True
        if self._failure is not None:
            raise self._failure

    def close(self) -> None:
        try:
            self.wait()
        finally:
            self._parent_control.close()
            self._control.close()
            if not self._closed:
                if not self._process.is_alive():
                    self._process.close()
                    self._deadline = None
                    self._closed = True
                try:
                    self._temporary_directory.cleanup()
                except OSError as exc:
                    if self._failure is None:
                        raise RuntimeError(f"Native report cleanup failed: {exc}") from exc

    def _check_process(self) -> None:
        if self._closed:
            if self._failure is not None:
                raise self._failure
            return
        exitcode = self._process.exitcode
        if exitcode is not None and (exitcode != 0 or not self._stop_requested):
            raise RuntimeError(f"Native watchdog exited unexpectedly (exit code {exitcode})")

    def _advance(self, stopping: bool = False) -> float | None:
        shared_deadline = self._deadline
        if shared_deadline is None:
            return None
        lock = shared_deadline.get_lock()
        if not lock.acquire(timeout=self._LOCK_TIMEOUT):
            raise RuntimeError("Native watchdog heartbeat lock is unavailable")
        try:
            if self._stop_requested:
                return None
            deadline = shared_deadline.get_obj()
            now = time.monotonic()
            previous = deadline.value
            deadline.value = 0 if stopping else now + self._interval
            if previous and now - previous > self._threshold:
                return now - previous
            return None
        finally:
            lock.release()

    def _watchdog(self) -> None:
        deadline = self._deadline
        if deadline is None:
            return
        self._control.send_bytes(b"ready")
        sequence = 0
        while not self._control.poll(self._interval):
            with deadline.get_lock():
                lateness = time.monotonic() - deadline.value
                if not deadline.value or lateness <= self._threshold:
                    continue
                deadline.value = 0
            output = self._directory / f"{sequence}.tmp"
            sequence += 1
            stack = self._capture_stack(output)
            output.write_text(f"{lateness}\n{stack}")
            output.replace(output.with_suffix(".ready"))

    def _capture_stack(self, output: Path) -> str:
        try:
            returncode, text = self._run_command(self._command(output))
            if returncode:
                return (
                    f"Native capture failed ({self._backend}, exit {returncode}):\n{text}\n"
                    "Attaching requires OS debugging permission; on Linux, "
                    "ptrace/Yama and container policy may restrict it.\n"
                )
            if self._backend == "sample":
                text = output.read_text(errors="replace")
            return self._extract_thread(text)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return f"Native capture failed: {exc}\n"

    def _select_backend(self) -> tuple[Literal["sample", "gdb", "lldb"], str]:
        if os.name != "posix":
            raise RuntimeError("Native capture requires a Unix system")
        if sys.platform == "darwin" and os.access("/usr/bin/sample", os.X_OK):
            return "sample", "/usr/bin/sample"
        kinds: tuple[Literal["gdb", "lldb"], ...] = (
            ("lldb", "gdb") if sys.platform == "darwin" else ("gdb", "lldb")
        )
        for kind in kinds:
            executable = shutil.which(kind)
            if executable is not None:
                return kind, executable
        raise RuntimeError("Native capture requires GDB or LLDB (or sample on macOS)")

    def _command(self, output: Path) -> list[str]:
        if self._backend == "sample":
            return [self._executable, str(self._pid), "0", "1", "-file", str(output)]
        if self._backend == "gdb":
            return [
                self._executable, "--nx", "--nh", "--batch", "--quiet",
                "-iex", "set auto-load off",
                "-ex", "set pagination off",
                "-ex", f"attach {self._pid}",
                "-ex", "thread apply all bt 128",
                "-ex", "detach",
            ]
        return [
            self._executable, "--no-lldbinit", "--batch",
            "-O", "settings set target.load-script-from-symbol-file false",
            "--attach-pid", str(self._pid),
            "-o", 'settings set thread-stop-format "thread #${thread.index}, tid = ${thread.id%tid}\\n"',
            "-o", "thread backtrace -c 128 all",
            "-o", "process detach",
        ]

    def _run_command(self, command: list[str], timeout: float = 10) -> tuple[int, str]:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            env={**os.environ, "LC_ALL": "C", "DEBUGINFOD_URLS": ""},
            start_new_session=True,
        )
        try:
            try:
                text, _ = process.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError, PermissionError):
                    os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.communicate(timeout=2)
                except subprocess.TimeoutExpired:
                    with suppress(ProcessLookupError, PermissionError):
                        os.killpg(process.pid, signal.SIGKILL)
                    try:
                        process.communicate(timeout=self._REAP_TIMEOUT)
                    except subprocess.TimeoutExpired:
                        pass
                raise
            return process.returncode, text
        finally:
            if process.stdout is not None:
                process.stdout.close()
            if process.poll() is None:
                process.kill()
            try:
                process.wait(timeout=self._REAP_TIMEOUT)
            except subprocess.TimeoutExpired as exc:
                raise RuntimeError("Native capture process could not be reaped") from exc

    def _extract_thread(self, text: str) -> str:
        header_pattern, id_pattern = {
            "sample": (r"\s+\d+ Thread_\d+\b", r"Thread_(\d+)\b"),
            "gdb": (r"Thread \d+\b", r"\bLWP (\d+)\b"),
            "lldb": (r"\s*\*?\s*thread #\d+\b", r"\btid = (0x[\da-fA-F]+|\d+)\b"),
        }[self._backend]
        lines: list[str] = []
        collecting = False
        for line in text.splitlines():
            if re.match(header_pattern, line):
                if collecting:
                    break
                native_id = re.search(id_pattern, line)
                identifier = None
                if native_id:
                    value = native_id[1]
                    identifier = int(value, 16 if value.startswith("0x") else 10)
                collecting = self._thread_id is not None and identifier == self._thread_id
            if collecting:
                if not line.strip() or line.startswith(("(lldb)", "[Inferior ")):
                    break
                lines.append(line)
        if lines:
            return "\n".join(lines) + "\n"
        return (
            f"Could not identify event loop native thread {self._thread_id}; "
            "full debugger output follows (all threads):\n" + text
        )
