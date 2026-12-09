"""验收场景套件。

覆盖验收要求的三类输入：多成员集群负载、成员故障、并发维护请求，
并补充窗口不足、延迟护栏、watch 预算与运行期 leader 切换场景。
"""

from __future__ import annotations

from typing import List

from ..planner import PlannerConfig
from .acceptance import (
    ScenarioReport,
    check_planner_never_held_lock,
    check_all_members_defragged,
    check_planner_aborted,
    execute_scenario,
)
from .cluster import ClusterConfig
from .harness import FaultSpec, ScenarioConfig


def _cluster(**overrides) -> ClusterConfig:
    config = ClusterConfig()
    for key, value in overrides.items():
        setattr(config, key, value)
    return config


def scenarios() -> List[ScenarioConfig]:
    return [
        ScenarioConfig(
            name="happy_path_3_members",
            member_count=3,
            window_seconds=120.0,
        ),
        ScenarioConfig(
            name="happy_path_5_members",
            member_count=5,
            window_seconds=180.0,
        ),
        ScenarioConfig(
            name="follower_failure_during_run",
            member_count=5,
            window_seconds=180.0,
            faults=[
                FaultSpec(at_s=6.0, kind="kill_member", member_id="etcd-3"),
                FaultSpec(at_s=11.0, kind="restore_member", member_id="etcd-3"),
            ],
        ),
        ScenarioConfig(
            name="preexisting_down_member_rejected",
            member_count=3,
            window_seconds=120.0,
            start_delay_s=1.0,
            faults=[FaultSpec(at_s=0.0, kind="kill_member", member_id="etcd-2")],
        ),
        ScenarioConfig(
            name="concurrent_maintenance_lock_contention",
            member_count=3,
            window_seconds=120.0,
            competing_maintenance=True,
            competing_release_at_s=10.0,
            planner=PlannerConfig(
                window_seconds=120.0,
                lock_acquire_timeout_s=15.0,
                estimated_defrag_s=4.0,
            ),
        ),
        ScenarioConfig(
            name="concurrent_maintenance_lock_timeout",
            member_count=3,
            window_seconds=120.0,
            competing_maintenance=True,
            competing_release_at_s=40.0,
            planner=PlannerConfig(
                window_seconds=120.0,
                lock_acquire_timeout_s=5.0,
                estimated_defrag_s=4.0,
            ),
        ),
        ScenarioConfig(
            name="window_too_small_defers_work",
            member_count=3,
            window_seconds=9.0,
            planner=PlannerConfig(
                window_seconds=9.0,
                window_reserve_seconds=2.0,
                estimated_defrag_s=4.0,
                estimated_transfer_gap_s=1.5,
            ),
        ),
        ScenarioConfig(
            name="latency_guard_aborts",
            member_count=3,
            window_seconds=120.0,
            latency_ramp_target=2.4,
            cluster=_cluster(defrag_duration_s=8.0),
            planner=PlannerConfig(
                window_seconds=120.0,
                p99_limit_ratio=2.5,
                estimated_defrag_s=8.0,
            ),
        ),
        ScenarioConfig(
            name="watch_budget_too_tight_aborts",
            member_count=3,
            window_seconds=120.0,
            watch_budget_seconds=2.0,
        ),
        ScenarioConfig(
            name="leader_switch_mid_run",
            member_count=5,
            window_seconds=180.0,
            faults=[FaultSpec(at_s=9.0, kind="force_leader_switch")],
            cluster=_cluster(election_gap_s=2.0),
        ),
    ]


async def run_suite() -> List[ScenarioReport]:
    reports: List[ScenarioReport] = []
    for config in scenarios():
        reports.append(await _run_one(config))
    return reports


async def _run_one(config: ScenarioConfig) -> ScenarioReport:
    expect_abort = config.name in {
        "preexisting_down_member_rejected",
        "concurrent_maintenance_lock_timeout",
        "window_too_small_defers_work",
        "latency_guard_aborts",
        "watch_budget_too_tight_aborts",
    }
    extra = [check_planner_aborted] if expect_abort else [check_all_members_defragged]
    skip_default = []
    if config.name == "concurrent_maintenance_lock_timeout":
        extra.append(check_planner_never_held_lock)
        skip_default.append("maintenance-lock-released")
    expectation = "planner aborts/defers safely without SLO breach" if expect_abort \
        else "all members defragged while holding every SLO"
    return await execute_scenario(config, expectation, extra, skip_default=skip_default)
