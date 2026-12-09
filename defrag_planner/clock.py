"""时钟抽象与确定性虚拟时间内核。

规划器只依赖 ``Clock`` 协议，因此同一份异步代码既可以跑在真实
``asyncio`` 时间上（生产环境），也可以跑在 :class:`SimKernel` 的
虚拟时间上（确定性验收测试）。
"""

from __future__ import annotations

import asyncio
import heapq
from typing import Any, Awaitable, Callable, Optional, TypeVar

T = TypeVar("T")


class Clock:
    """时钟协议：单调时间、睡眠、带超时等待。"""

    def now(self) -> float:
        raise NotImplementedError

    async def sleep(self, seconds: float) -> None:
        raise NotImplementedError

    async def wait_for(self, coro: Awaitable[T], timeout: float) -> T:
        raise NotImplementedError


class AsyncioClock(Clock):
    """基于真实 ``asyncio`` 事件循环的时钟。"""

    def now(self) -> float:
        return asyncio.get_running_loop().time()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    async def wait_for(self, coro: Awaitable[T], timeout: float) -> T:
        return await asyncio.wait_for(coro, timeout=timeout)


class SimCancelledError(Exception):
    """虚拟任务被取消（对齐 ``asyncio.CancelledError`` 的语义）。"""


class SimFuture:
    """虚拟时间内核上的 Future，可通过 ``await`` 挂起任务。"""

    __slots__ = ("_done", "_result", "_exc", "_waiters", "_callbacks", "_cancelled")

    def __init__(self) -> None:
        self._done = False
        self._cancelled = False
        self._result: Any = None
        self._exc: Optional[BaseException] = None
        self._waiters: list[SimTask] = []
        self._callbacks: list[Callable[[SimFuture], None]] = []

    def done(self) -> bool:
        return self._done

    def cancelled(self) -> bool:
        return self._cancelled

    def result(self) -> Any:
        if self._cancelled:
            raise SimCancelledError()
        if self._exc is not None:
            raise self._exc
        return self._result

    def add_done_callback(self, fn: Callable[[SimFuture], None]) -> None:
        if self._done:
            fn(self)
        else:
            self._callbacks.append(fn)

    def set_result(self, result: Any) -> None:
        if self._done:
            raise RuntimeError("future already done")
        self._done = True
        self._result = result
        self._fire()

    def set_exception(self, exc: BaseException) -> None:
        if self._done:
            raise RuntimeError("future already done")
        self._done = True
        self._exc = exc
        self._fire()

    def cancel(self) -> bool:
        if self._done:
            return False
        self._done = True
        self._cancelled = True
        self._fire()
        return True

    def _fire(self) -> None:
        waiters = self._waiters
        self._waiters = []
        for task in waiters:
            task._wakeup(self)
        callbacks = self._callbacks
        self._callbacks = []
        for fn in callbacks:
            fn(self)

    def __await__(self):
        if not self._done:
            yield self
        if self._cancelled:
            raise SimCancelledError()
        if self._exc is not None:
            raise self._exc
        return self._result


class SimTask(SimFuture):
    """对协程的虚拟调度封装。"""

    def __init__(self, kernel: SimKernel, coro) -> None:
        super().__init__()
        self._kernel = kernel
        self._coro = coro
        self._waiting_on: Optional[SimFuture] = None
        self._was_cancelled = False
        kernel._ready.append(self)

    def cancel(self) -> bool:
        if self._done:
            return False
        if self._waiting_on is not None:
            fut = self._waiting_on
            self._waiting_on = None
            if self in fut._waiters:
                fut._waiters.remove(self)
        self._was_cancelled = True
        self._kernel._ready.append(self)
        return True

    def exception(self):
        if not self._done:
            raise RuntimeError("exception() called before task completion")
        return None if self._cancelled else self._exc

    def _wakeup(self, fut: SimFuture) -> None:
        if self._done:
            return
        self._waiting_on = None
        self._kernel._ready.append(self)

    def step(self) -> None:
        if self._done:
            return
        try:
            if self._was_cancelled:
                self._was_cancelled = False
                self._coro.throw(SimCancelledError())
            else:
                next_fut = self._coro.send(None)
            if next_fut.done():
                self._kernel._ready.append(self)
            else:
                self._waiting_on = next_fut
                next_fut._waiters.append(self)
        except StopIteration as stop:
            self._done = True
            self._result = stop.value
            self._fire()
        except BaseException as exc:  # noqa: BLE001 - 内核需要传播所有异常
            self._done = True
            if isinstance(exc, SimCancelledError):
                self._cancelled = True
            self._exc = exc
            self._fire()


class _TimeoutHandle:
    __slots__ = ("deadline", "seq", "future")

    def __init__(self, deadline: float, seq: int, future: SimFuture) -> None:
        self.deadline = deadline
        self.seq = seq
        self.future = future

    def __lt__(self, other: "_TimeoutHandle") -> bool:
        return (self.deadline, self.seq) < (other.deadline, other.seq)


class SimKernel(Clock):
    """单线程离散事件内核：所有任务在虚拟时间上确定性推进。"""

    def __init__(self, start_time: float = 0.0) -> None:
        self._time = start_time
        self._ready: list[SimTask] = []
        self._timers: list[_TimeoutHandle] = []
        self._tasks: list[SimTask] = []
        self._seq = 0

    def now(self) -> float:
        return self._time

    def create_task(self, coro) -> SimTask:
        task = SimTask(self, coro)
        self._tasks.append(task)
        return task

    def sleep(self, seconds: float) -> SimFuture:  # type: ignore[override]
        fut: SimFuture = SimFuture()
        if seconds <= 0:
            self._ready.append(_Immediate(self, fut))
            return fut
        self._seq += 1
        heapq.heappush(self._timers, _TimeoutHandle(self._time + seconds, self._seq, fut))
        return fut

    def wait_for(self, coro, timeout: float):  # type: ignore[override]
        return _wait_for(self, coro, timeout)

    def run_until_complete(self, main_coro) -> Any:
        """运行主协程到结束；后台任务随后被取消并排空。"""
        main = self.create_task(main_coro)
        while not main.done():
            self._tick()
        self._drain_background()
        if main._exc is not None:
            raise main._exc
        return main.result()

    def shutdown(self) -> None:
        self._drain_background()

    def _drain_background(self) -> None:
        for task in self._tasks:
            if not task.done():
                task.cancel()
        while any(not task.done() for task in self._tasks):
            self._tick()

    def _tick(self) -> None:
        if self._ready:
            task = self._ready.pop(0)
            task.step()
            return
        if not self._timers:
            raise RuntimeError("deadlock: no ready tasks and no pending timers")
        handle = heapq.heappop(self._timers)
        self._time = handle.deadline
        if not handle.future.done():
            handle.future.set_result(None)


class _Immediate:
    """零延迟睡眠：放入就绪队列的可调度单元。"""

    def __init__(self, kernel: SimKernel, future: SimFuture) -> None:
        self._kernel = kernel
        self._future = future

    def step(self) -> None:
        if not self._future.done():
            self._future.set_result(None)


async def _wait_for(kernel: SimKernel, coro, timeout: float) -> Any:
    task = kernel.create_task(coro)
    timer = kernel.sleep(timeout)
    state = {"decided": False, "task": task, "timer": timer}
    wakeup: SimFuture = SimFuture()

    def _on_task_done(_: SimFuture) -> None:
        if state["decided"]:
            return
        state["decided"] = True
        if not timer.done():
            timer.cancel()
        if not wakeup.done():
            wakeup.set_result("task")

    def _on_timer_done(_: SimFuture) -> None:
        if state["decided"]:
            return
        state["decided"] = True
        if not task.done():
            task.cancel()
        if not wakeup.done():
            wakeup.set_result("timer")

    task.add_done_callback(_on_task_done)
    timer.add_done_callback(_on_timer_done)
    winner = await wakeup
    if winner == "task":
        return task.result()
    raise TimeoutError(f"operation exceeded {timeout}s")


def run(coro_factory: Callable[[], Awaitable[T]], start_time: float = 0.0) -> T:
    """便捷入口：在全新虚拟内核上运行一个协程工厂。"""
    kernel = SimKernel(start_time=start_time)
    return kernel.run_until_complete(coro_factory())
