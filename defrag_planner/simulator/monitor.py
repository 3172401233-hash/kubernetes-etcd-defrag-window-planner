"""模拟器侧的 watch 监控与负载探针实现。"""

from __future__ import annotations

from ..clock import SimKernel
from .cluster import SimEtcdCluster


class SimWatchMonitor:
    """等待所有 watch 客户端重新连接，即视为断流恢复。"""

    def __init__(self, kernel: SimKernel, cluster: SimEtcdCluster) -> None:
        self._kernel = kernel
        self._cluster = cluster

    async def wait_until_settled(self) -> None:
        while True:
            states = list(self._cluster.watch_clients.values())
            if states and all(state.connected for state in states):
                return
            await self._kernel.sleep(0.05)

    def total_gap_seconds(self) -> float:
        return self._cluster.total_watch_gap_s()
