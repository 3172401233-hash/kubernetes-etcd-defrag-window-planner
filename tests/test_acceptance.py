import unittest

from defrag_planner.models import StepStatus
from defrag_planner.planner import PlannerConfig
from defrag_planner.simulator.cluster import ClusterConfig
from defrag_planner.simulator.harness import FaultSpec, ScenarioConfig, ScenarioHarness


class AcceptanceTests(unittest.TestCase):
    def run_scenario(self, config):
        harness = ScenarioHarness()
        return harness.kernel.run_until_complete(harness.run(config))

    def test_happy_path_holds_all_slos(self):
        run = self.run_scenario(ScenarioConfig(name="happy", member_count=3))
        result = run.result
        self.assertFalse(result.aborted)
        self.assertEqual(len(result.succeeded), 3)
        self.assertLess(result.peak_p99_ratio, 3.0)
        self.assertLess(run.cluster.longest_watch_gap_s(), 10.0)
        self.assertLessEqual(result.duration_s, result.window_seconds)
        self.assertIsNone(run.lock.current_token())
        self.assertEqual(run.cluster.defrag_history[-1], "etcd-0")

    def test_leader_defragged_last_with_transfer(self):
        run = self.run_scenario(ScenarioConfig(name="order", member_count=3))
        history = run.cluster.defrag_history
        self.assertEqual(history[-1], "etcd-0")
        self.assertEqual(len(run.cluster.transfer_history), 1)
        leader_report = next(item for item in run.result.reports if item.member_id == "etcd-0")
        self.assertTrue(leader_report.was_leader)
        self.assertGreater(leader_report.leader_transfer_s, 0.0)

    def test_preexisting_down_member_is_refused(self):
        config = ScenarioConfig(
            name="down",
            start_delay_s=1.0,
            faults=[FaultSpec(at_s=0.0, kind="kill_member", member_id="etcd-2")],
        )
        run = self.run_scenario(config)
        self.assertTrue(run.result.aborted)
        self.assertIn("precondition", run.result.abort_reason)
        self.assertTrue(all(r.status == StepStatus.DEFERRED for r in run.result.reports))
        self.assertEqual(run.cluster.defrag_history, [])

    def test_member_recovery_allows_run_to_complete(self):
        config = ScenarioConfig(
            name="recover",
            member_count=5,
            window_seconds=180.0,
            faults=[
                FaultSpec(at_s=6.0, kind="kill_member", member_id="etcd-3"),
                FaultSpec(at_s=11.0, kind="restore_member", member_id="etcd-3"),
            ],
        )
        run = self.run_scenario(config)
        self.assertFalse(run.result.aborted, run.result.abort_reason)
        self.assertEqual(len(run.result.succeeded), 5)
        self.assertGreaterEqual(run.result.min_live_members, 3)

    def test_concurrent_maintenance_is_serialized(self):
        config = ScenarioConfig(
            name="lock",
            competing_maintenance=True,
            competing_release_at_s=8.0,
            planner=PlannerConfig(
                window_seconds=120.0,
                lock_acquire_timeout_s=20.0,
                estimated_defrag_s=4.0,
            ),
        )
        run = self.run_scenario(config)
        self.assertFalse(run.result.aborted)
        self.assertEqual(len(run.result.succeeded), 3)
        self.assertGreaterEqual(run.result.duration_s, 8.0)

    def test_lock_timeout_defers_everything_safely(self):
        config = ScenarioConfig(
            name="lock-timeout",
            competing_maintenance=True,
            competing_release_at_s=40.0,
            planner=PlannerConfig(
                window_seconds=120.0,
                lock_acquire_timeout_s=5.0,
                estimated_defrag_s=4.0,
            ),
        )
        run = self.run_scenario(config)
        self.assertTrue(run.result.aborted)
        self.assertIsNone(run.result.lock_token)
        self.assertEqual(run.cluster.defrag_history, [])
        self.assertTrue(all(r.status == StepStatus.DEFERRED for r in run.result.reports))

    def test_window_exhaustion_defers_remaining(self):
        config = ScenarioConfig(
            name="window",
            window_seconds=9.0,
            planner=PlannerConfig(
                window_seconds=9.0,
                window_reserve_seconds=2.0,
                estimated_defrag_s=4.0,
            ),
        )
        run = self.run_scenario(config)
        self.assertTrue(run.result.aborted)
        self.assertIn("window", run.result.abort_reason)
        self.assertLess(run.result.duration_s, 9.0)
        self.assertLess(len(run.result.succeeded), 3)

    def test_latency_guard_aborts_before_hard_limit(self):
        config = ScenarioConfig(
            name="latency",
            latency_ramp_target=2.4,
            cluster=ClusterConfig(defrag_duration_s=8.0),
            planner=PlannerConfig(
                window_seconds=120.0,
                p99_limit_ratio=2.5,
                estimated_defrag_s=8.0,
            ),
        )
        run = self.run_scenario(config)
        self.assertTrue(run.result.aborted)
        self.assertIn("p99", run.result.abort_reason)
        self.assertLess(run.result.peak_p99_ratio, 3.0)

    def test_watch_budget_breach_aborts(self):
        config = ScenarioConfig(name="watch", watch_budget_seconds=2.0)
        run = self.run_scenario(config)
        self.assertTrue(run.result.aborted)
        self.assertIn("watch", run.result.abort_reason)

    def test_external_leader_switch_does_not_break_ordering(self):
        config = ScenarioConfig(
            name="leader-switch",
            member_count=5,
            window_seconds=180.0,
            faults=[FaultSpec(at_s=9.0, kind="force_leader_switch")],
        )
        run = self.run_scenario(config)
        self.assertFalse(run.result.aborted, run.result.abort_reason)
        self.assertEqual(len(run.result.succeeded), 5)
        self.assertLess(run.cluster.longest_watch_gap_s(), 10.0)


class SuiteReportTests(unittest.TestCase):
    def test_full_suite_reports_all_scenarios(self):
        from defrag_planner.simulator.suite import run_suite

        reports = SimKernelRunner().run(run_suite())
        self.assertTrue(reports)
        self.assertTrue(all(report.passed for report in reports))


class SimKernelRunner:
    def run(self, coro):
        from defrag_planner.clock import SimKernel

        return SimKernel().run_until_complete(coro)


if __name__ == "__main__":
    unittest.main()
