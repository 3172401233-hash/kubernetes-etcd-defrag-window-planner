"""客户端侧探针：请求延迟采样与 watch 断流监控。"""

from __future__ import annotations

from typing import AsyncIterator, List, Protocol


class LatencyProbe(Protocol):
    """客户端请求延迟探针。"""

    async def baseline_p99_ms(self) -> float: ...

    def drain_samples(self) -> AsyncIterator[float]: ...


class WatchMonitor(Protocol):
    """watch 流健康监控，等待所有 watch 客户端重新建立并追平。"""

    async def wait_until_settled(self) -> None: ...

    def total_gap_seconds(self) -> float: ...


class InMemoryLatencyProbe:
    """测试用延迟探针：外部负载生成器持续写入采样值。"""

    def __init__(self, baseline_p99_ms: float) -> None:
        self._baseline = float(baseline_p99_ms)
        self._pending: List[float] = []

    async def baseline_p99_ms(self) -> float:
        return self._baseline

    def push_sample(self, latency_ms: float) -> None:
        self._pending.append(float(latency_ms))

    async def drain_samples(self) -> AsyncIterator[float]:
        pending = self._pending
        self._pending = []
        for sample in pending:
            yield sample
