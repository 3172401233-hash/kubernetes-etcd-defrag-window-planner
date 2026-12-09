"""模拟 etcd 集群：成员状态、defrag、leader 切换、故障注入、watch。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List

from ..clock import SimKernel
from ..models import ClusterHealthSnapshot, DefragOutcome, Member


@dataclass
class SimMember:
    member_id: str
    endpoint: str
    alive: bool = True
    is_leader: bool = False
    db_size_bytes: int = 0
    defragging: bool = False


@dataclass
class WatchClientState:
    client_id: str
    connected: bool = True
    disconnected_at: float = 0.0
    total_gap_s: float = 0.0
    longest_gap_s: float = 0.0
    gap_events: int = 0


@dataclass
class ClusterConfig:
    member_count: int = 3
    defrag_duration_s: float = 4.0
    defrag_watch_gap_s: float = 1.2
    transfer_watch_gap_s: float = 1.5
    election_gap_s: float = 3.0
    request_interval_s: float = 0.1
    baseline_p99_ms: float = 20.0
    defrag_latency_multiplier: float = 1.8
    leader_switch_multiplier: float = 2.2


class SimEtcdCluster:
    """满足 :class:`EtcdAdmin` 协议的内存集群。"""

    def __init__(self, kernel: SimKernel, config: ClusterConfig) -> None:
        self.kernel = kernel
        self.config = config
        self.members: Dict[str, SimMember] = {}
        self._leader_id = ""
        for index in range(config.member_count):
            member_id = f"etcd-{index}"
            is_leader = index == 0
            self.members[member_id] = SimMember(
                member_id=member_id,
                endpoint=f"https://10.0.0.{index + 1}:2379",
                is_leader=is_leader,
                db_size_bytes=500 * 1024 * 1024,
            )
            if is_leader:
                self._leader_id = member_id
        self.watch_clients: Dict[str, WatchClientState] = {}
        self.defrag_history: List[str] = []
        self.transfer_history: List[str] = []
        self.fault_log: List[str] = []

    async def list_members(self) -> List[Member]:
        return [
            Member(
                member_id=m.member_id,
                name=m.member_id,
                endpoint=m.endpoint,
                is_leader=m.is_leader,
                alive=m.alive,
                db_size_bytes=m.db_size_bytes,
            )
            for m in self.members.values()
        ]

    async def health(self) -> ClusterHealthSnapshot:
        live = sum(1 for m in self.members.values() if m.alive)
        return ClusterHealthSnapshot(
            member_count=len(self.members),
            live_members=live,
            leader_id=self._leader_id if self._leader_alive() else "",
        )

    async def transfer_leadership(self, from_leader: str, to_member: str) -> float:
        target = self.members[to_member]
        if not target.alive:
            raise RuntimeError(f"transfer target {to_member} is not alive")
        gap = self.config.transfer_watch_gap_s
        self._disrupt_watch(gap)
        await self.kernel.sleep(gap)
        self.members[from_leader].is_leader = False
        target.is_leader = True
        self._leader_id = to_member
        self.transfer_history.append(f"{from_leader}->{to_member}")
        return gap

    async def defragment(self, member: Member) -> DefragOutcome:
        sim_member = self.members[member.member_id]
        if not sim_member.alive:
            raise RuntimeError(f"member {member.member_id} is down")
        sim_member.defragging = True
        gap = self.config.defrag_watch_gap_s
        self._disrupt_watch(gap)
        await self.kernel.sleep(self.config.defrag_duration_s)
        sim_member.defragging = False
        reclaimed = int(sim_member.db_size_bytes * 0.4)
        sim_member.db_size_bytes -= reclaimed
        self.defrag_history.append(member.member_id)
        return DefragOutcome(
            member_id=member.member_id,
            duration_s=self.config.defrag_duration_s,
            watch_gap_s=gap,
            db_size_reclaimed_bytes=reclaimed,
        )

    def attach_watch_client(self, client_id: str) -> WatchClientState:
        state = WatchClientState(client_id=client_id)
        self.watch_clients[client_id] = state
        return state

    def _disrupt_watch(self, gap_s: float) -> None:
        now = self.kernel.now()
        for state in self.watch_clients.values():
            if not state.connected:
                continue
            state.connected = False
            state.disconnected_at = now
            state.total_gap_s += gap_s
            state.longest_gap_s = max(state.longest_gap_s, gap_s)
            state.gap_events += 1
        self.kernel.create_task(self._reconnect_after(gap_s))

    async def _reconnect_after(self, gap_s: float) -> None:
        await self.kernel.sleep(gap_s)
        for state in self.watch_clients.values():
            state.connected = True

    def total_watch_gap_s(self) -> float:
        return max((s.total_gap_s for s in self.watch_clients.values()), default=0.0)

    def longest_watch_gap_s(self) -> float:
        return max((s.longest_gap_s for s in self.watch_clients.values()), default=0.0)

    def leader_id(self) -> str:
        return self._leader_id

    def live_count(self) -> int:
        return sum(1 for m in self.members.values() if m.alive)

    def _leader_alive(self) -> bool:
        leader = self.members.get(self._leader_id)
        return bool(leader and leader.alive)

    # ---- 故障注入（验收用） ----

    async def kill_member(self, member_id: str) -> None:
        member = self.members[member_id]
        member.alive = False
        self.fault_log.append(f"kill:{member_id}@{self.kernel.now():.2f}")
        if member.is_leader:
            member.is_leader = False
            self._leader_id = ""
            await self._hold_election()

    async def restore_member(self, member_id: str) -> None:
        member = self.members[member_id]
        member.alive = True
        self.fault_log.append(f"restore:{member_id}@{self.kernel.now():.2f}")
        if not self._leader_alive():
            await self._hold_election()

    async def force_leader_switch(self) -> str:
        """模拟外部触发的 leader 切换（非规划器发起）。"""
        old = self._leader_id
        candidates = [
            m.member_id
            for m in self.members.values()
            if m.alive and m.member_id != old
        ]
        if not candidates:
            raise RuntimeError("no alternative leader candidate")
        new_leader = candidates[0]
        gap = self.config.election_gap_s
        self._disrupt_watch(gap)
        await self.kernel.sleep(gap)
        if old and old in self.members:
            self.members[old].is_leader = False
        self.members[new_leader].is_leader = True
        self._leader_id = new_leader
        self.fault_log.append(f"leader-switch:{old}->{new_leader}@{self.kernel.now():.2f}")
        return new_leader

    async def _hold_election(self) -> None:
        gap = self.config.election_gap_s
        self._disrupt_watch(gap)
        await self.kernel.sleep(gap)
        candidate = next(
            (m.member_id for m in self.members.values() if m.alive and not m.is_leader),
            "",
        )
        if candidate:
            self.members[candidate].is_leader = True
            self._leader_id = candidate

    def active_defrag_targets(self) -> List[str]:
        return [m.member_id for m in self.members.values() if m.defragging]
