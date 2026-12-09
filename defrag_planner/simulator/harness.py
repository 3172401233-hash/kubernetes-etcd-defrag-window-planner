"""验收场景编排：把内核、集群、负载、规划器和故障注入组装起来。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

from ..clock import SimKernel
from ..locks import InMemoryLeaseLock
from ..planner import DefragPlanner, PlannerConfig
from ..probes import InMemoryLatencyProbe
from ..models import MaintenanceResult
from .cluster import ClusterConfig, SimEtcdCluster
from .monitor import SimWatchMonitor
from .workload import SimWorkload


@dataclass
class FaultSpec:
    """计划注入的故障。"""

    at_s: float
    kind: str  # kill_member | restore_member | force_leader_switch
    member_id: str = ""


@dataclass
class ScenarioConfig:
    name: str
    member_count: int = 3
    window_seconds: float = 120.0
    start_delay_s: float = 0.0
    cluster: ClusterConfig = field(default_factory=ClusterConfig)
    faults: List[FaultSpec] = field(default_factory=list)
    competing_maintenance: bool = False
    competing_release_at_s: float = 20.0
    latency_ramp_target: Optional[float] = None
    watch_budget_seconds: float = 10.0
    planner: Optional[PlannerConfig] = None


@dataclass
class ScenarioRun:
    config: ScenarioConfig
    result: MaintenanceResult
    cluster: SimEtcdCluster
    workload: SimWorkload
    lock: InMemoryLeaseLock


class ScenarioHarness:
    def __init__(self, kernel: Optional[SimKernel] = None) -> None:
        self.kernel = kernel or SimKernel(start_time=0.0)

    async def run(self, config: ScenarioConfig) -> ScenarioRun:
        kernel = self.kernel
        cluster_config = ClusterConfig(member_count=config.member_count, **{
            key: value
            for key, value in vars(config.cluster).items()
            if key != "member_count"
        })
        cluster = SimEtcdCluster(kernel, cluster_config)
        for index in range(3):
            cluster.attach_watch_client(f"watch-{index}")

        probe = InMemoryLatencyProbe(config.cluster.baseline_p99_ms)
        workload = SimWorkload(kernel, cluster, probe, config.cluster)
        watch_monitor = SimWatchMonitor(kernel, cluster)
        lock = InMemoryLeaseLock(
            kernel, key="maintenance/etcd", ttl_seconds=30.0
        )

        planner_config = config.planner or PlannerConfig(
            window_seconds=config.window_seconds,
            watch_budget_seconds=config.watch_budget_seconds,
            estimated_defrag_s=config.cluster.defrag_duration_s,
            estimated_transfer_gap_s=config.cluster.transfer_watch_gap_s,
        )
        planner = DefragPlanner(
            clock=kernel,
            admin=cluster,
            lock=lock,
            config=planner_config,
            latency_probe=probe,
            watch_monitor=watch_monitor,
        )

        workload_task = kernel.create_task(workload.run())
        background = [workload_task]
        background.extend(self._schedule_faults(cluster, workload, config))
        if config.competing_maintenance:
            background.append(self._preacquire_competing_lock(lock, config))

        if config.start_delay_s:
            await kernel.sleep(config.start_delay_s)

        result = await planner.run()
        workload.stop()
        for task in background:
            if not task.done():
                task.cancel()

        return ScenarioRun(
            config=config,
            result=result,
            cluster=cluster,
            workload=workload,
            lock=lock,
        )

    def _schedule_faults(self, cluster: SimEtcdCluster, workload: SimWorkload,
                         config: ScenarioConfig):
        tasks = []
        for fault in sorted(config.faults, key=lambda item: item.at_s):
            tasks.append(self.kernel.create_task(self._inject_fault(cluster, fault)))
        if config.latency_ramp_target is not None:
            tasks.append(self.kernel.create_task(
                workload.ramp_multiplier(config.latency_ramp_target)))
        return tasks

    async def _inject_fault(self, cluster: SimEtcdCluster, fault: FaultSpec) -> None:
        await self.kernel.sleep(fault.at_s)
        if fault.kind == "kill_member":
            await cluster.kill_member(fault.member_id)
        elif fault.kind == "restore_member":
            await cluster.restore_member(fault.member_id)
        elif fault.kind == "force_leader_switch":
            await cluster.force_leader_switch()
        else:
            raise ValueError(f"unknown fault kind: {fault.kind}")

    def _preacquire_competing_lock(self, lock: InMemoryLeaseLock,
                                   config: ScenarioConfig):
        lease = lock.try_acquire_now("snapshot-controller")
        if lease is None:
            raise RuntimeError("competing maintenance lock could not be pre-acquired")

        async def holder() -> None:
            await self.kernel.sleep(config.competing_release_at_s)
            await lock.release(lease)

        return self.kernel.create_task(holder())
