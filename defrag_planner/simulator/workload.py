"""模拟客户端持续负载，驱动延迟采样与 P99 统计。

延迟由基线叠加集群事件乘数构成：
- 成员正在 defrag：本地请求变慢（硬上限内，默认 1.8x）；
- leader 切换/无主窗口：全局请求变慢（默认 2.2x）；
- 外部注入乘数：用于延迟护栏验收。
"""

from __future__ import annotations

from typing import Dict

from ..clock import SimKernel
from ..probes import InMemoryLatencyProbe
from .cluster import ClusterConfig, SimEtcdCluster


class SimWorkload:
    def __init__(
        self,
        kernel: SimKernel,
        cluster: SimEtcdCluster,
        probe: InMemoryLatencyProbe,
        config: ClusterConfig,
        seed: int = 7,
    ) -> None:
        self._kernel = kernel
        self._cluster = cluster
        self._probe = probe
        self._config = config
        self._seed = seed
        self._stop = False
        self.samples_emitted = 0
        self.peak_latency_ms = 0.0
        self.external_multiplier = 1.0

    def stop(self) -> None:
        self._stop = True

    async def run(self) -> None:
        while not self._stop:
            latency = self._next_latency_ms()
            self._probe.push_sample(latency)
            self.samples_emitted += 1
            self.peak_latency_ms = max(self.peak_latency_ms, latency)
            await self._kernel.sleep(self._config.request_interval_s)

    def _next_latency_ms(self) -> float:
        self._seed = (self._seed * 1103515245 + 12345) & 0x7FFFFFFF
        jitter = 0.8 + (self._seed % 400) / 1000.0  # 0.8 ~ 1.2
        multiplier = self._current_multiplier()
        return self._config.baseline_p99_ms * jitter * multiplier

    def _current_multiplier(self) -> float:
        multiplier = self.external_multiplier
        if any(member.defragging for member in self._cluster.members.values()):
            multiplier = max(multiplier, self._config.defrag_latency_multiplier)
        if not self._cluster.leader_id():
            multiplier = max(multiplier, self._config.leader_switch_multiplier)
        return multiplier

    async def ramp_multiplier(self, target: float, step_s: float = 0.1) -> None:
        """平滑抬高外部负载乘数，用于延迟护栏场景。

        每步小幅增加，确保越过护栏阈值时能连续产生多个越界样本，
        而不是一次性跳到目标值导致采样点不足。
        """
        increment = 0.1
        while self.external_multiplier < target:
            self.external_multiplier = min(
                target, self.external_multiplier + increment
            )
            await self._kernel.sleep(step_s)

    def observed_multipliers(self) -> Dict[str, float]:
        return {
            "external": self.external_multiplier,
            "defrag": self._config.defrag_latency_multiplier,
            "leader_switch": self._config.leader_switch_multiplier,
        }
