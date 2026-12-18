from dataclasses import dataclass
from enum import IntEnum
from heapq import heappop, heappush
from itertools import count

from .model import integer


class Phase(IntEnum):
    END = 0
    SCENARIO_CHANGE = 1
    DELIVERY = 2
    TIMER = 3
    TX_START = 4
    RX_START = 5


class EventBudgetExceeded(RuntimeError):
    def __init__(self, now_tick, processed_events):
        super().__init__(f"Event budget exhausted at tick {now_tick} after {processed_events} callbacks")
        self.now_tick = now_tick
        self.processed_events = processed_events


class EventHandle:
    __slots__ = ("_pending",)

    def __init__(self):
        self._pending = True

    def cancel(self):
        pending = self._pending
        self._pending = False
        return pending


@dataclass(frozen=True, slots=True)
class RunResult:
    now_tick: int
    processed_events: int
    pending_events: int


class EventLoop:
    def __init__(self):
        self.now_tick = 0
        self.phase = None
        self._queue = []
        self._sequence = count()
        self._running = False

    def at(self, tick, phase, callback, *args):
        integer(tick, "event tick", self.now_tick)
        if self.phase is not None and tick == self.now_tick and phase < self.phase:
            raise ValueError("cannot schedule an earlier phase of the same tick")
        if not callable(callback):
            raise TypeError("event callback must be callable")
        handle = EventHandle()
        heappush(self._queue, (tick, phase, next(self._sequence), handle, callback, args))
        return handle

    def run(self, until_tick=None, max_events=1_000_000):
        if self._running:
            raise RuntimeError("run() is not reentrant")
        if until_tick is not None:
            integer(until_tick, "until_tick", self.now_tick)
        integer(max_events, "max_events", 1)
        processed = 0
        self._running = True
        try:
            while self._queue and (until_tick is None or self._queue[0][0] <= until_tick):
                tick, phase, _, handle, callback, args = self._queue[0]
                if not handle._pending:
                    heappop(self._queue)
                    continue
                if processed == max_events:
                    raise EventBudgetExceeded(self.now_tick, processed)
                heappop(self._queue)
                handle._pending = False
                self.now_tick, self.phase = tick, phase
                callback(*args)
                processed += 1
            if until_tick is not None and until_tick > self.now_tick:
                self.now_tick, self.phase = until_tick, None
        finally:
            self._running = False
        return RunResult(self.now_tick, processed, sum(e[3]._pending for e in self._queue))
