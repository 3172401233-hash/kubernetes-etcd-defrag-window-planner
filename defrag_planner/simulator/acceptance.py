"""验收判定：把 SLO 编码为机器可检查的断言。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, List, Optional

from ..safety import quorum_size
from .harness import ScenarioConfig, ScenarioRun, ScenarioHarness


@dataclass
class SloCheck:
    name: str
    passed: bool
    detail: str


@dataclass
class ScenarioReport:
    scenario: str
    expectation: str
    checks: List[SloCheck] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks)


def check_no_quorum_loss(run: ScenarioRun, tolerance: Optional[int] = None) -> SloCheck:
    result = run.result
    quorum = quorum_size(result.members_total)
    minimum = tolerance if tolerance is not None else quorum
    ok = result.min_live_members >= minimum and not result.quorum_lost
    return SloCheck(
        "no-quorum-loss",
        ok,
        f"min_live={result.min_live_members} required>={minimum} quorum={quorum}",
    )


def check_p99_ratio(run: ScenarioRun, max_ratio: float = 3.0) -> SloCheck:
    ratio = run.result.peak_p99_ratio
    return SloCheck(
        "p99-within-3x-baseline",
        ratio < max_ratio,
        f"peak_p99_ratio={ratio:.2f} limit={max_ratio}",
    )


def check_watch_gap(run: ScenarioRun, max_gap_s: float = 10.0) -> SloCheck:
    gap = run.cluster.longest_watch_gap_s()
    return SloCheck(
        "watch-gap-under-10s",
        gap < max_gap_s,
        f"longest_watch_gap={gap:.2f}s limit={max_gap_s}s "
        f"total={run.cluster.total_watch_gap_s():.2f}s",
    )


def check_window(run: ScenarioRun) -> SloCheck:
    result = run.result
    ok = result.duration_s <= result.window_seconds
    return SloCheck(
        "within-maintenance-window",
        ok,
        f"duration={result.duration_s:.2f}s window={result.window_seconds:.2f}s",
    )


def check_all_members_defragged(run: ScenarioRun) -> SloCheck:
    done = len(run.result.succeeded)
    total = run.result.members_total
    return SloCheck(
        "all-members-defragged",
        done == total,
        f"succeeded={done}/{total} aborted={run.result.aborted} "
        f"reason={run.result.abort_reason}",
    )


def check_planner_aborted(run: ScenarioRun) -> SloCheck:
    return SloCheck(
        "planner-safely-aborted",
        run.result.aborted,
        f"aborted={run.result.aborted} reason={run.result.abort_reason}",
    )


def check_lock_released(run: ScenarioRun) -> SloCheck:
    token = run.lock.current_token()
    return SloCheck(
        "maintenance-lock-released",
        token is None,
        f"current_lock_token={token}",
    )


def check_planner_never_held_lock(run: ScenarioRun) -> SloCheck:
    """抢锁失败场景：规划器没有拿到锁，竞争者仍合法持有。"""
    return SloCheck(
        "planner-never-acquired-lock",
        run.result.lock_token is None,
        f"planner_lock_token={run.result.lock_token} "
        f"current_token={run.lock.current_token()}",
    )


def default_slo_checks(run: ScenarioRun) -> List[SloCheck]:
    return [
        check_no_quorum_loss(run),
        check_p99_ratio(run),
        check_watch_gap(run),
        check_window(run),
        check_lock_released(run),
    ]


async def execute_scenario(
    config: ScenarioConfig,
    expectation: str,
    extra_checks: Optional[List[Callable[[ScenarioRun], SloCheck]]] = None,
    skip_default: Optional[List[str]] = None,
) -> ScenarioReport:
    harness = ScenarioHarness()
    run = harness.kernel.run_until_complete(harness.run(config))
    report = ScenarioReport(scenario=config.name, expectation=expectation)
    skipped = set(skip_default or [])
    report.checks.extend(
        check for check in default_slo_checks(run) if check.name not in skipped
    )
    if extra_checks:
        for builder in extra_checks:
            report.checks.append(builder(run))
    return report
