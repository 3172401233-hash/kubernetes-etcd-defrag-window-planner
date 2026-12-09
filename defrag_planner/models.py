"""规划器领域模型与外部依赖协议。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import List, Protocol


class StepStatus(str, Enum):
    PLANNED = "planned"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    DEFERRED = "deferred"


@dataclass
class Member:
    member_id: str
    name: str
    endpoint: str
    is_leader: bool = False
    alive: bool = True
    db_size_bytes: int = 0


@dataclass
class MemberDefragReport:
    """单个成员一次 defrag 的执行记录。"""

    member_id: str
    status: StepStatus
    started_at: float
    finished_at: float
    duration_s: float
    was_leader: bool
    leader_transfer_s: float = 0.0
    watch_gap_s: float = 0.0
    p99_peak_ratio: float = 1.0
    attempts: int = 1
    error: str = ""


@dataclass
class MaintenanceResult:
    """整轮维护的结论。"""

    started_at: float
    finished_at: float
    window_seconds: float
    members_total: int
    reports: List[MemberDefragReport] = field(default_factory=list)
    aborted: bool = False
    abort_reason: str = ""
    lock_token: Optional[int] = None
    quorum_lost: bool = False
    peak_p99_ratio: float = 1.0
    total_watch_gap_s: float = 0.0
    longest_watch_gap_s: float = 0.0
    min_live_members: int = 0

    @property
    def duration_s(self) -> float:
        return self.finished_at - self.started_at

    @property
    def succeeded(self) -> List[MemberDefragReport]:
        return [r for r in self.reports if r.status == StepStatus.SUCCEEDED]

    @property
    def deferred(self) -> List[MemberDefragReport]:
        return [r for r in self.reports if r.status == StepStatus.DEFERRED]

    @property
    def failed(self) -> List[MemberDefragReport]:
        return [r for r in self.reports if r.status == StepStatus.FAILED]

    @property
    def completed_all(self) -> bool:
        return not self.aborted and len(self.succeeded) == self.members_total

    def within_window(self) -> bool:
        return self.duration_s <= self.window_seconds


class DefragError(RuntimeError):
    """defrag RPC 失败（可重试）。"""


class LeadershipTransferError(RuntimeError):
    pass


class EtcdAdmin(Protocol):
    """etcd 控制面操作协议，模拟实现与真实 etcdctl 适配器都满足。"""

    async def list_members(self) -> List[Member]: ...

    async def health(self) -> "ClusterHealthSnapshot": ...

    async def transfer_leadership(self, from_leader: str, to_member: str) -> float:
        """转移 leader，返回客户端观察到的断流秒数。"""

    async def defragment(self, member: Member) -> "DefragOutcome": ...


@dataclass
class ClusterHealthSnapshot:
    member_count: int
    live_members: int
    leader_id: str


@dataclass
class DefragOutcome:
    member_id: str
    duration_s: float
    watch_gap_s: float
    db_size_reclaimed_bytes: int = 0
