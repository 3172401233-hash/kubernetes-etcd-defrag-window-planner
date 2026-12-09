"""安全不变量：quorum、P99 延迟、watch 断流预算。

三个护栏对应三条硬性验收指标，规划器在每个成员的 defrag 前后
都会检查，任一指标越界即中止本轮维护并保留现场。
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import List, Sequence


def quorum_size(member_count: int) -> int:
    """Raft 多数派大小。"""
    return member_count // 2 + 1


@dataclass
class ClusterHealth:
    """某一时刻的集群健康快照。"""

    member_count: int
    live_members: int
    leader_id: str

    @property
    def quorum(self) -> int:
        return quorum_size(self.member_count)

    @property
    def has_quorum(self) -> bool:
        return self.live_members >= self.quorum

    @property
    def headroom(self) -> int:
        """再损失一个成员后剩余的在线成员数。"""
        return self.live_members - 1


class QuorumGuard:
    """defrag 全程不允许丢失 quorum。

    由于被 defrag 的成员在阻塞期间不提供服务，准入条件比单纯
    ``live >= quorum`` 更严格：要求 ``live - 1 >= quorum``，即目标
    成员离线后集群仍然多数派在线。
    """

    def __init__(self, member_count: int) -> None:
        self.member_count = member_count
        self.quorum = quorum_size(member_count)
        self.min_live_seen = member_count

    def admit(self, health: ClusterHealth) -> bool:
        return (
            health.member_count == self.member_count
            and health.has_quorum
            and health.headroom >= self.quorum
            and bool(health.leader_id)
        )

    def record(self, health: ClusterHealth) -> None:
        self.min_live_seen = min(self.min_live_seen, health.live_members)

    def invariant_holds(self, health: ClusterHealth) -> bool:
        return health.has_quorum


def percentile(samples: Sequence[float], pct: float) -> float:
    """最近邻法百分位，空序列返回 0。"""
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[index]


class LatencyGuard:
    """客户端 P99 延迟不得超过基线的 ``limit_ratio`` 倍。

    使用滑动窗口采样，要求越界持续 ``grace_samples`` 个采样点才判定
    为真实越界，避免单次抖动触发误中止。
    """

    def __init__(
        self,
        baseline_p99: float,
        limit_ratio: float = 3.0,
        window: int = 60,
        grace_samples: int = 3,
    ) -> None:
        if baseline_p99 <= 0:
            raise ValueError("baseline_p99 must be positive")
        self.baseline_p99 = float(baseline_p99)
        self.limit_ratio = limit_ratio
        self._window = window
        self._grace = grace_samples
        self._samples: List[float] = []
        self._breach_streak = 0
        self.peak_ratio = 1.0

    @property
    def hard_limit(self) -> float:
        return self.baseline_p99 * self.limit_ratio

    def observe(self, latency_ms: float) -> None:
        self._samples.append(float(latency_ms))
        if len(self._samples) > self._window:
            self._samples.pop(0)
        ratio = self.p99() / self.baseline_p99
        self.peak_ratio = max(self.peak_ratio, ratio)
        if latency_ms >= self.hard_limit:
            self._breach_streak += 1
        else:
            self._breach_streak = 0

    def p99(self) -> float:
        return percentile(self._samples, 99.0)

    @property
    def breached(self) -> bool:
        return self._breach_streak >= self._grace


class WatchBudget:
    """watch 累计断流预算，硬上限 10 秒。"""

    def __init__(self, max_total_gap_seconds: float = 10.0) -> None:
        self.max_total_gap_seconds = float(max_total_gap_seconds)
        self.consumed_seconds = 0.0
        self.longest_gap_seconds = 0.0

    def charge(self, gap_seconds: float) -> None:
        gap = max(0.0, float(gap_seconds))
        self.consumed_seconds += gap
        self.longest_gap_seconds = max(self.longest_gap_seconds, gap)

    @property
    def remaining_seconds(self) -> float:
        return max(0.0, self.max_total_gap_seconds - self.consumed_seconds)

    @property
    def exhausted(self) -> bool:
        return self.consumed_seconds >= self.max_total_gap_seconds

    def can_absorb(self, estimated_gap_seconds: float) -> bool:
        return self.consumed_seconds + max(0.0, estimated_gap_seconds) <= self.max_total_gap_seconds


@dataclass
class SafetyVerdict:
    """一次护栏检查的综合结论。"""

    ok: bool
    reason: str = ""
    live_members: int = 0
    quorum: int = 0
    p99_ratio: float = 0.0
    watch_consumed_s: float = 0.0
    details: List[str] = field(default_factory=list)
