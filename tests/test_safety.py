import unittest

from defrag_planner.safety import (
    ClusterHealth,
    LatencyGuard,
    QuorumGuard,
    WatchBudget,
    percentile,
    quorum_size,
)


class QuorumTests(unittest.TestCase):
    def test_quorum_size(self):
        self.assertEqual(quorum_size(3), 2)
        self.assertEqual(quorum_size(5), 3)
        self.assertEqual(quorum_size(7), 4)

    def test_admission_requires_headroom_for_one_member(self):
        guard = QuorumGuard(3)
        full = ClusterHealth(member_count=3, live_members=3, leader_id="etcd-0")
        self.assertTrue(guard.admit(full))

        one_down = ClusterHealth(member_count=3, live_members=2, leader_id="etcd-0")
        self.assertTrue(one_down.has_quorum)
        self.assertFalse(guard.admit(one_down))

    def test_five_member_cluster_allows_one_down(self):
        guard = QuorumGuard(5)
        one_down = ClusterHealth(member_count=5, live_members=4, leader_id="etcd-0")
        self.assertTrue(guard.admit(one_down))
        two_down = ClusterHealth(member_count=5, live_members=3, leader_id="etcd-0")
        self.assertTrue(two_down.has_quorum)
        self.assertFalse(guard.admit(two_down))

    def test_admission_rejects_without_leader(self):
        guard = QuorumGuard(3)
        no_leader = ClusterHealth(member_count=3, live_members=3, leader_id="")
        self.assertFalse(guard.admit(no_leader))


class LatencyGuardTests(unittest.TestCase):
    def test_percentile(self):
        self.assertEqual(percentile([], 99), 0.0)
        self.assertEqual(percentile([1, 2, 3, 4, 5], 99), 5)
        self.assertEqual(percentile([10, 20, 30], 50), 20)

    def test_breach_requires_sustained_samples(self):
        guard = LatencyGuard(baseline_p99=20.0, limit_ratio=3.0, grace_samples=3)
        for _ in range(10):
            guard.observe(20.0)
        self.assertFalse(guard.breached)
        guard.observe(70.0)
        self.assertFalse(guard.breached)
        guard.observe(70.0)
        guard.observe(70.0)
        self.assertTrue(guard.breached)

    def test_recovery_clears_streak(self):
        guard = LatencyGuard(baseline_p99=10.0, grace_samples=2, window=8)
        guard.observe(40.0)
        guard.observe(10.0)
        guard.observe(40.0)
        self.assertFalse(guard.breached)

    def test_two_consecutive_breaches_trip_guard(self):
        guard = LatencyGuard(baseline_p99=10.0, grace_samples=2, window=4)
        guard.observe(40.0)
        guard.observe(40.0)
        self.assertTrue(guard.breached)


class WatchBudgetTests(unittest.TestCase):
    def test_budget_accumulates_gaps(self):
        budget = WatchBudget(max_total_gap_seconds=10.0)
        budget.charge(4.0)
        budget.charge(5.5)
        self.assertAlmostEqual(budget.consumed_seconds, 9.5)
        self.assertFalse(budget.exhausted)
        self.assertTrue(budget.can_absorb(0.5))
        self.assertFalse(budget.can_absorb(0.6))
        budget.charge(0.5)
        self.assertTrue(budget.exhausted)
        self.assertEqual(budget.longest_gap_seconds, 5.5)


if __name__ == "__main__":
    unittest.main()
