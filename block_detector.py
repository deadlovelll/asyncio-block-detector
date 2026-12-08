from __future__ import annotations

import asyncio
import logging
import queue
import sys
import threading
import time
import traceback
from contextlib import suppress
from dataclasses import dataclass
from types import TracebackType
from typing import ClassVar, Literal, Self

from native_stack import NativeSampler


class LoopBlockedError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class _Observation:
    lateness: float
    stack: traceback.StackSummary | None
    native_stack: str | None = None


class LoopBlockDetector:
    _active: ClassVar[set[asyncio.AbstractEventLoop]] = set()
    _active_lock: ClassVar[threading.Lock] = threading.Lock()

    _threshold: float
    _action: Literal["log", "raise"]
    _error: str | None
    _interval: float
    _loop: asyncio.AbstractEventLoop
    _loop_thread_id: int
    _thread: threading.Thread | None
    _timer: asyncio.TimerHandle | None
    _deadline: float
    _reported: bool
    _state_lock: threading.Lock
    _stop_event: threading.Event
    _pending: queue.SimpleQueue[_Observation]
    _native_enabled: bool
    _native: NativeSampler | None
    _failure: str | None
    _cleanup_thread: threading.Thread | None

    def __init__(
        self,
        threshold: float = 0.1,
        action: Literal["log", "raise"] = "log",
        *,
        native_stack: bool = False,
    ) -> None:
        interval = threshold / 2
        if not 0 < interval <= threading.TIMEOUT_MAX:
            raise ValueError("threshold is outside the supported timer range")
        if action not in ("log", "raise"):
            raise ValueError("action must be 'log' or 'raise'")
        self._threshold = threshold
        self._action = action
        self._error = None
        self._interval = interval
        self._thread = None
        self._timer = None
        self._reported = False
        self._state_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._pending = queue.SimpleQueue()
        self._native_enabled = native_stack
        self._native = None
        self._failure = None
        self._cleanup_thread = None

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        if self._thread is not None:
            raise RuntimeError("A detector instance can only be started once")
        with self._active_lock:
            if loop in self._active:
                raise RuntimeError("This event loop already has a detector")
            self._active.add(loop)
        self._loop = loop
        self._loop_thread_id = threading.get_ident()
        self._deadline = time.monotonic() + self._interval
        try:
            if self._native_enabled:
                self._native = NativeSampler(self._threshold, self._interval)
            self._timer = loop.call_later(self._interval, self._ping)
            self._thread = threading.Thread(
                target=self._watchdog, name="asyncio-loop-watchdog", daemon=True
            )
            self._thread.start()
        except BaseException:
            if self._native is not None:
                with suppress(Exception):
                    self._native.close()
                self._native = None
            if self._timer is not None:
                self._timer.cancel()
            with self._active_lock:
                self._active.discard(loop)
            self._thread = None
            raise

    async def stop(self) -> None:
        if self._thread is None:
            return
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Stop the detector from its owning event loop")
        if self._cleanup_thread is None:
            self._start_cleanup()
        cancellation: asyncio.CancelledError | None = None
        while self._cleanup_thread is not None and self._cleanup_thread.is_alive():
            try:
                await asyncio.sleep(0.01)
            except asyncio.CancelledError as exc:
                cancellation = exc
        if cancellation is not None:
            raise cancellation
        if self._failure is not None:
            raise RuntimeError(f"Event loop detector failed: {self._failure}")
        if self._error is not None:
            raise LoopBlockedError(self._error)

    def _start_cleanup(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        try:
            if self._native is not None:
                recovered = self._native.stop()
                if recovered is not None:
                    self._pending.put(_Observation(recovered, None))
            else:
                with self._state_lock:
                    if not self._stop_event.is_set():
                        self._record_recovered_delay(time.monotonic())
        except Exception as exc:
            self._record_failure(exc)
        self._cleanup_thread = threading.Thread(
            target=self._cleanup_resources, name="asyncio-detector-cleanup", daemon=True
        )
        try:
            self._cleanup_thread.start()
        except RuntimeError as exc:
            self._record_failure(exc)
            # If no new thread can start, finish the bounded cleanup here.
            self._cleanup_resources()

    def _cleanup_resources(self) -> None:
        try:
            if self._native is not None:
                try:
                    self._native.wait()
                except Exception as exc:
                    self._record_failure(exc)
        finally:
            self._stop_event.set()
            try:
                if self._thread is not None:
                    self._thread.join(timeout=2)
                    if self._thread.is_alive():
                        self._record_failure(RuntimeError("Python watchdog did not stop"))
                if self._native is not None:
                    try:
                        self._native.close()
                    except Exception as exc:
                        self._record_failure(exc)
            finally:
                with self._active_lock:
                    self._active.discard(self._loop)

    def _record_failure(self, error: Exception) -> None:
        with self._state_lock:
            first_failure = self._failure is None
            if first_failure:
                self._failure = f"{type(error).__name__}: {error}"
        self._stop_event.set()
        if first_failure:
            with suppress(RuntimeError):
                self._loop.call_soon_threadsafe(
                    self._loop.call_exception_handler,
                    {"message": "Event loop detector stopped after an internal failure",
                     "exception": error},
                )

    async def __aenter__(self) -> Self:
        self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_traceback: TracebackType | None,
    ) -> None:
        try:
            await self.stop()
        except RuntimeError:
            if exc_type is None:
                raise

    def _record_recovered_delay(self, now: float) -> None:
        lateness = now - self._deadline
        if lateness > self._threshold and not self._reported:
            self._pending.put(_Observation(lateness, None))

    def _ping(self) -> None:
        try:
            with self._state_lock:
                if self._stop_event.is_set():
                    return
                now = time.monotonic()
                if self._native is not None:
                    recovered = self._native.ping()
                    if recovered is not None:
                        self._pending.put(_Observation(recovered, None))
                else:
                    self._record_recovered_delay(now)
                self._deadline = now + self._interval
                self._reported = False
        except Exception as exc:
            self._record_failure(exc)
            return
        self._timer = self._loop.call_later(self._interval, self._ping)

    def _capture_stack(self) -> traceback.StackSummary:
        frame = sys._current_frames().get(self._loop_thread_id)
        stack = traceback.StackSummary()
        while frame is not None:
            stack.append(
                traceback.FrameSummary(
                    frame.f_code.co_filename,
                    frame.f_lineno,
                    frame.f_code.co_name,
                    lookup_line=False,
                )
            )
            frame = frame.f_back
        stack.reverse()
        return stack

    def _sample(self) -> None:
        if self._native is not None:
            for lateness, native_stack in self._native.poll():
                self._pending.put(
                    _Observation(lateness, self._capture_stack(), native_stack)
                )
            return
        with self._state_lock:
            lateness = time.monotonic() - self._deadline
            if self._stop_event.is_set() or self._reported or lateness <= self._threshold:
                return
            self._reported = True
        stack = self._capture_stack()
        self._pending.put(_Observation(lateness, stack))

    def _report(self, observation: _Observation) -> None:
        message = (
            "[EventLoopDelay] Heartbeat lateness at observation: "
            f"{observation.lateness:.3f}s (threshold: {self._threshold}s).\n"
        )
        if observation.native_stack is not None:
            message += (
                "\nEvent loop native stack:\n"
                + observation.native_stack
                + "\nPython stack at report collection:\n"
            )
            message += (
                "".join(observation.stack.format())
                if observation.stack
                else "Python stack unavailable."
            )
        elif observation.stack is None:
            message += (
                "Delay detected after the event loop resumed; "
                "no stack was captured during the delay."
            )
        elif observation.stack:
            message += "\nEvent loop thread stack at observation:\n"
            message += "".join(observation.stack.format())
        else:
            message += "Event loop thread stack unavailable."
        if self._action == "raise":
            if self._error is None:
                self._error = message
        else:
            logging.getLogger("event_loop_block").warning(message)

    def _watchdog(self) -> None:
        try:
            while True:
                stopping = self._stop_event.wait(self._interval)
                if not stopping or self._native is not None:
                    self._sample()
                while not self._pending.empty():
                    self._report(self._pending.get_nowait())
                if stopping:
                    return
        except Exception as exc:
            self._record_failure(exc)
        finally:
            self._stop_event.set()


async def foo() -> None:
    time.sleep(1)
    await asyncio.sleep(1)

async def main() -> None:
    async with LoopBlockDetector(threshold=0.1, action="raise", native_stack=True):
        await foo()

if __name__ == "__main__":
    asyncio.run(main())
