import asyncio
import logging
import queue
import sys
import threading
import time
import traceback
from dataclasses import dataclass
from types import TracebackType
from typing import ClassVar, Literal, Self


class LoopBlockedError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class _Observation:
    lateness: float
    stack: traceback.StackSummary | None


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

    def __init__(
        self, threshold: float = 0.1, action: Literal["log", "raise"] = "log"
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
            self._timer = loop.call_later(self._interval, self._ping)
            self._thread = threading.Thread(
                target=self._watchdog, name="asyncio-loop-watchdog", daemon=True
            )
            self._thread.start()
        except BaseException:
            if self._timer is not None:
                self._timer.cancel()
            with self._active_lock:
                self._active.discard(loop)
            self._thread = None
            raise

    async def stop(self) -> None:
        thread = self._thread
        if thread is None:
            return
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Stop the detector from its owning event loop")
        with self._state_lock:
            if not self._stop_event.is_set():
                self._record_recovered_delay(time.monotonic())
                self._stop_event.set()
        if self._timer is not None:
            self._timer.cancel()
        while thread.is_alive():
            await asyncio.sleep(0.01)
        if self._error is not None:
            raise LoopBlockedError(self._error)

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
        except LoopBlockedError:
            if exc_type is None:
                raise

    def _record_recovered_delay(self, now: float) -> None:
        lateness = now - self._deadline
        if lateness > self._threshold and not self._reported:
            self._pending.put(_Observation(lateness, None))

    def _ping(self) -> None:
        with self._state_lock:
            if self._stop_event.is_set():
                return
            now = time.monotonic()
            self._record_recovered_delay(now)
            self._deadline = now + self._interval
            self._reported = False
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
        if observation.stack is None:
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
                if not stopping:
                    self._sample()
                while not self._pending.empty():
                    self._report(self._pending.get_nowait())
                if stopping:
                    return
        finally:
            self._stop_event.set()
            with self._active_lock:
                self._active.discard(self._loop)


async def foo() -> None:
    time.sleep(1)
    await asyncio.sleep(1)

async def main() -> None:
    async with LoopBlockDetector(threshold=0.1, action="raise"):
        await foo()

if __name__ == "__main__":
    asyncio.run(main())
