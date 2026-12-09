"""生产环境探针：测量客户端请求延迟与 watch 流健康。

真实部署通常由 apiserver / etcd 客户端侧的监控提供数据。这里给出
基于 etcd ``endpoint status`` 往返时间的最小实现，以及一个通过
watch 心跳判断断流的监控骨架，便于直接接入现有指标系统替换。
"""

from __future__ import annotations
import time
from collections import deque
from typing import Deque, List


class EtcdLatencyProbe:
    def __init__(self, admin, baseline_p99_ms: float, sample_size: int = 200) -> None:
        self._admin = admin
        self._baseline = float(baseline_p99_ms)
        self._samples: Deque[float] = deque(maxlen=sample_size)

    async def baseline_p99_ms(self) -> float:
        return self._baseline

    async def record_round_trip(self) -> float:
        started = time.monotonic()
        await self._admin.health()
        latency_ms = (time.monotonic() - started) * 1000.0
        self._samples.append(latency_ms)
        return latency_ms

    async def drain_samples(self):
        pending = list(self._samples)
        self._samples.clear()
        for sample in pending:
            yield sample


class WatchHeartbeatMonitor:
    """基于最近 watch 事件时间判断断流并等待恢复。"""

    def __init__(self, heartbeat_timeout_s: float = 2.0, poll_s: float = 0.25) -> None:
        self._heartbeat_timeout = heartbeat_timeout_s
        self._poll = poll_s
        self._last_event_at = time.monotonic()
        self._connected = True
        self._gaps: List[float] = []
        self._gap_started: float | None = None

    def mark_event(self) -> None:
        now = time.monotonic()
        if not self._connected:
            self._gaps.append(now - (self._gap_started or now))
            self._connected = True
            self._gap_started = None
        self._last_event_at = now

    def mark_disconnected(self) -> None:
        if self._connected:
            self._connected = False
            self._gap_started = time.monotonic()

    async def wait_until_settled(self) -> None:
        while not self._connected:
            if time.monotonic() - self._last_event_at < self._heartbeat_timeout:
                self._connected = True
                return
            time.sleep(self._poll)

    def total_gap_seconds(self) -> float:
        return float(sum(self._gaps))
