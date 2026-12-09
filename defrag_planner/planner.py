"""逐成员 etcd defrag 规划器（安全状态机）。

针对事故根因的控制点：

1. 维护锁串行化所有控制面维护任务，避免与并发维护争抢 etcd；
2. 同一时刻只对一个成员做 defrag，follower 优先、leader 放最后，
   defrag leader 前先做 leadership transfer，把 watch 断流变可控；
3. 每步前后检查 quorum（准入要求离线一个成员后仍多数派在线）；
4. P99 延迟护栏（硬上限基线 3 倍）与 watch 断流预算（硬上限 10 秒）；
5. 维护窗口不足时延后剩余成员并续期执行，绝不在窗口内硬冲；
6. 每轮基于最新健康快照选下一个成员，运行期 leader 切换不会打乱顺序。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, List, Optional

from .clock import Clock
from .locks import LeaseRenewer, MaintenanceLock
from .models import (
    ClusterHealthSnapshot,
    MaintenanceResult,
    Member,
    MemberDefragReport,
    StepStatus,
)
from .safety import ClusterHealth, LatencyGuard, QuorumGuard, WatchBudget


@dataclass
class PlannerConfig:
    window_seconds: float
    window_reserve_seconds: float = 15.0
    lock_acquire_timeout_s: float = 30.0
    lock_ttl_seconds: float = 30.0
    max_attempts_per_member: int = 2
    p99_limit_ratio: float = 3.0
    p99_grace_samples: int = 2
    watch_budget_seconds: float = 10.0
    settle_timeout_s: float = 8.0
    poll_interval_s: float = 0.25
    member_recovery_wait_s: float = 12.0
    estimated_transfer_gap_s: float = 1.5
    estimated_defrag_s: float = 4.0


class DefragPlanner:
    def __init__(
        self,
        clock: Clock,
        admin,
        lock: MaintenanceLock,
        config: PlannerConfig,
        latency_probe,
        watch_monitor,
        time_fn: Optional[Callable[[], float]] = None,
    ) -> None:
        self._clock = clock
        self._admin = admin
        self._lock = lock
        self._config = config
        self._latency = latency_probe
        self._watch = watch_monitor
        self._time = time_fn or clock.now
        self._members: List[Member] = []

    async def run(self, owner: str = "defrag-planner") -> MaintenanceResult:
        cfg = self._config
        start = self._time()
        deadline = start + cfg.window_seconds
        members = await self._admin.list_members()
        self._members = members
        result = MaintenanceResult(
            started_at=start,
            finished_at=start,
            window_seconds=cfg.window_seconds,
            members_total=len(members),
            min_live_members=len(members),
        )

        try:
            lease = await self._lock.acquire(owner, timeout=cfg.lock_acquire_timeout_s)
        except Exception as exc:  # noqa: BLE001 - 抢锁失败需结构化上报
            self._finish(result)
            result.aborted = True
            result.abort_reason = f"cannot acquire maintenance lock: {exc}"
            self._defer_all(result, members, result.abort_reason)
            return result

        result.lock_token = lease.token
        renewer = LeaseRenewer(self._clock, self._lock, lease)
        renew_task = (
            self._clock.create_task(renewer.run())
            if hasattr(self._clock, "create_task")
            else None
        )
        try:
            await self._run_locked(members, deadline, result)
        finally:
            await renewer.stop()
            if renew_task is not None and not renew_task.done():
                renew_task.cancel()
            await self._lock.release(renewer.lease)
            self._finish(result)
        return result

    async def _run_locked(
        self, members: List[Member], deadline: float, result: MaintenanceResult
    ) -> None:
        cfg = self._config
        quorum_guard = QuorumGuard(len(members))
        latency_guard = LatencyGuard(
            baseline_p99=await self._latency.baseline_p99_ms(),
            limit_ratio=cfg.p99_limit_ratio,
            grace_samples=cfg.p99_grace_samples,
        )
        watch_budget = WatchBudget(cfg.watch_budget_seconds)

        health = await self._snapshot_health(quorum_guard, result)
        if not quorum_guard.admit(health):
            result.aborted = True
            result.abort_reason = (
                f"precondition failed: live={health.live_members} quorum={health.quorum} "
                f"need live-1>={health.quorum}, leader={health.leader_id or 'none'}"
            )
            self._defer_all(result, members, result.abort_reason)
            return

        done_ids = set()
        while len(done_ids) < len(members):
            health = await self._snapshot_health(quorum_guard, result)
            await self._sample_latency(latency_guard)
            verdict = self._evaluate_guards(health, latency_guard, watch_budget)
            if not verdict.ok:
                self._abort_remaining(result, members, done_ids, verdict.reason)
                return

            member = self._next_member(members, done_ids, health.leader_id)
            if not self._fits_remaining_window(member, deadline):
                self._abort_remaining(result, members, done_ids, "maintenance window exhausted")
                return

            report = await self._defrag_one(member, health, latency_guard, watch_budget)
            result.reports.append(report)
            done_ids.add(member.member_id)
            result.peak_p99_ratio = max(result.peak_p99_ratio, report.p99_peak_ratio)
            result.total_watch_gap_s += report.watch_gap_s
            result.longest_watch_gap_s = max(result.longest_watch_gap_s, report.watch_gap_s)

            if report.status == StepStatus.FAILED:
                self._abort_remaining(
                    result,
                    members,
                    done_ids,
                    f"member {member.member_id} defrag failed: {report.error}",
                )
                return

            post_health = await self._snapshot_health(quorum_guard, result)
            verdict = self._evaluate_guards(post_health, latency_guard, watch_budget)
            if not verdict.ok:
                self._abort_remaining(result, members, done_ids, verdict.reason)
                return

    async def _defrag_one(
        self,
        member: Member,
        health: ClusterHealth,
        latency_guard: LatencyGuard,
        watch_budget: WatchBudget,
    ) -> MemberDefragReport:
        started = self._time()
        was_leader = member.is_leader or member.member_id == health.leader_id
        transfer_gap = 0.0
        attempts = 0
        last_error = ""

        ready = await self._wait_member_ready(member, latency_guard, watch_budget)
        if ready is not None:
            return ready

        if was_leader:
            follower = self._pick_transfer_target(member)
            if follower is None:
                return self._failed_report(member, started, health, attempts,
                                           "no healthy follower to receive leadership")
            if not watch_budget.can_absorb(self._config.estimated_transfer_gap_s):
                return self._failed_report(member, started, health, attempts,
                                           "watch budget cannot cover leadership transfer")
            try:
                transfer_gap = await self._admin.transfer_leadership(
                    member.member_id, follower.member_id
                )
            except Exception as exc:  # noqa: BLE001
                return self._failed_report(
                    member, started, health, attempts,
                    f"leadership transfer failed: {exc}", transfer_gap,
                )
            watch_budget.charge(transfer_gap)
            member.is_leader = False
            follower.is_leader = True

        while attempts < self._config.max_attempts_per_member:
            attempts += 1
            try:
                outcome, guard_reason = await self._run_defrag_with_guards(
                    member, latency_guard, watch_budget
                )
                if outcome is None:
                    return self._failed_report(
                        member, started, health, attempts,
                        guard_reason or "safety guard tripped during defrag",
                        transfer_gap,
                    )
                watch_budget.charge(outcome.watch_gap_s)
                await self._wait_watch_settle()
                await self._sample_latency(latency_guard)
                finished = self._time()
                return MemberDefragReport(
                    member_id=member.member_id,
                    status=StepStatus.SUCCEEDED,
                    started_at=started,
                    finished_at=finished,
                    duration_s=finished - started,
                    was_leader=was_leader,
                    leader_transfer_s=transfer_gap,
                    watch_gap_s=transfer_gap + outcome.watch_gap_s,
                    p99_peak_ratio=latency_guard.peak_ratio,
                    attempts=attempts,
                )
            except Exception as exc:  # noqa: BLE001
                last_error = str(exc)
                if attempts >= self._config.max_attempts_per_member:
                    break
                await self._clock.sleep(self._config.poll_interval_s)

        return self._failed_report(member, started, health, attempts, last_error, transfer_gap)

    async def _run_defrag_with_guards(
        self,
        member: Member,
        latency_guard: LatencyGuard,
        watch_budget: WatchBudget,
    ):
        """defrag 与安全监控并发执行，护栏越界即取消 defrag。"""
        defrag_task = self._clock.create_task(self._admin.defragment(member))
        breach: List[str] = []
        monitor = self._clock.create_task(
            self._monitor_during_defrag(latency_guard, watch_budget, breach)
        )

        await defrag_task
        monitor.cancel()
        exc = defrag_task.exception()
        if exc is not None:
            raise exc
        if breach:
            return None, breach[0]
        return defrag_task.result(), ""

    async def _monitor_during_defrag(
        self,
        latency_guard: LatencyGuard,
        watch_budget: WatchBudget,
        breach: list,
    ) -> None:
        while not breach:
            await self._sample_latency(latency_guard)
            if latency_guard.breached:
                breach.append(
                    f"p99 latency {latency_guard.p99():.1f}ms exceeds "
                    f"{latency_guard.limit_ratio}x baseline"
                )
                return
            if watch_budget.exhausted:
                breach.append(
                    f"watch budget exhausted: {watch_budget.consumed_seconds:.2f}s"
                )
                return
            await self._clock.sleep(self._config.poll_interval_s)

    async def _wait_member_ready(
        self,
        member: Member,
        latency_guard: LatencyGuard,
        watch_budget: WatchBudget,
    ) -> Optional[MemberDefragReport]:
        """等待暂时下线的成员恢复；等待期间持续评估护栏。"""
        wait_deadline = self._time() + self._config.member_recovery_wait_s
        polls = 0
        while True:
            snap = await self._admin.health()
            members = await self._admin.list_members()
            target = next((item for item in members if item.member_id == member.member_id), None)
            current_health = ClusterHealth(snap.member_count, snap.live_members, snap.leader_id)
            if target is not None and target.alive and current_health.has_quorum:
                return None
            await self._sample_latency(latency_guard)
            if latency_guard.breached or watch_budget.exhausted:
                return self._failed_report(
                    member, self._time(),
                    current_health, polls,
                    "guard tripped while waiting for member recovery",
                )
            polls += 1
            if self._time() >= wait_deadline:
                return self._failed_report(
                    member, self._time(),
                    current_health, polls,
                    f"member {member.member_id} did not recover in time",
                )
            await self._clock.sleep(self._config.poll_interval_s)

    async def _wait_watch_settle(self) -> None:
        try:
            await self._clock.wait_for(
                self._watch.wait_until_settled(),
                timeout=self._config.settle_timeout_s,
            )
        except TimeoutError:
            # 断流已由 watch monitor 记账；超时不额外抛错，交给预算护栏判断
            pass

    async def _sample_latency(self, latency_guard: LatencyGuard) -> None:
        async for sample in self._latency.drain_samples():
            latency_guard.observe(sample)

    async def _snapshot_health(
        self, quorum_guard: QuorumGuard, result: MaintenanceResult
    ) -> ClusterHealth:
        snap: ClusterHealthSnapshot = await self._admin.health()
        health = ClusterHealth(
            member_count=snap.member_count,
            live_members=snap.live_members,
            leader_id=snap.leader_id,
        )
        quorum_guard.record(health)
        result.min_live_members = min(result.min_live_members, health.live_members)
        if not health.has_quorum:
            result.quorum_lost = True
        return health

    def _evaluate_guards(
        self,
        health: ClusterHealth,
        latency_guard: LatencyGuard,
        watch_budget: WatchBudget,
    ) -> "_Verdict":
        if not health.has_quorum:
            return _Verdict(
                False,
                f"quorum lost: live={health.live_members} < {health.quorum}",
            )
        if latency_guard.breached:
            return _Verdict(
                False,
                f"p99 latency {latency_guard.p99():.1f}ms exceeds "
                f"{latency_guard.limit_ratio}x baseline {latency_guard.baseline_p99:.1f}ms",
            )
        if watch_budget.exhausted:
            return _Verdict(
                False,
                f"watch disruption budget exhausted: {watch_budget.consumed_seconds:.2f}s "
                f">= {watch_budget.max_total_gap_seconds:.2f}s",
            )
        return _Verdict(True, "")

    def _fits_remaining_window(self, member: Member, deadline: float) -> bool:
        cfg = self._config
        needed = cfg.estimated_defrag_s + cfg.window_reserve_seconds
        if member.is_leader:
            needed += cfg.estimated_transfer_gap_s
        return deadline - self._time() >= needed

    def _next_member(self, members: List[Member], done_ids: set, leader_id: str) -> Member:
        """follower 优先、leader 最后；每轮基于最新 leader 信息决策。"""
        for member in members:
            member.is_leader = member.member_id == leader_id
        remaining = [m for m in members if m.member_id not in done_ids]
        followers = [m for m in remaining if not m.is_leader]
        return followers[0] if followers else remaining[0]

    def _pick_transfer_target(self, current_leader: Member) -> Optional[Member]:
        candidates = [
            member
            for member in self._members
            if member.member_id != current_leader.member_id and not member.is_leader
        ]
        return candidates[0] if candidates else None

    def _abort_remaining(
        self, result: MaintenanceResult, members: List[Member], done_ids: set, reason: str
    ) -> None:
        now = self._time()
        for member in members:
            if member.member_id in done_ids:
                continue
            result.reports.append(self._deferred_report(member, now, reason))
        result.aborted = True
        result.abort_reason = reason

    def _defer_all(self, result: MaintenanceResult, members: List[Member], reason: str) -> None:
        now = self._time()
        result.reports = [self._deferred_report(member, now, reason) for member in members]
        result.aborted = True
        result.abort_reason = reason

    def _deferred_report(self, member: Member, now: float, reason: str) -> MemberDefragReport:
        return MemberDefragReport(
            member_id=member.member_id,
            status=StepStatus.DEFERRED,
            started_at=now,
            finished_at=now,
            duration_s=0.0,
            was_leader=member.is_leader,
            error=reason,
        )

    def _failed_report(
        self,
        member: Member,
        started: float,
        health: ClusterHealth,
        attempts: int,
        error: str,
        transfer_gap: float = 0.0,
    ) -> MemberDefragReport:
        return MemberDefragReport(
            member_id=member.member_id,
            status=StepStatus.FAILED,
            started_at=started,
            finished_at=self._time(),
            duration_s=self._time() - started,
            was_leader=member.member_id == health.leader_id,
            leader_transfer_s=transfer_gap,
            watch_gap_s=transfer_gap,
            p99_peak_ratio=1.0,
            attempts=max(1, attempts),
            error=error,
        )

    def _finish(self, result: MaintenanceResult) -> None:
        result.finished_at = self._time()


@dataclass
class _Verdict:
    ok: bool
    reason: str
