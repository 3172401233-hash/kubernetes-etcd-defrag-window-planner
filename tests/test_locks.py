import unittest

from defrag_planner.clock import SimKernel
from defrag_planner.locks import (
    InMemoryLeaseLock,
    LeaseRenewer,
    LockAcquireError,
    LockExpiredError,
)


class LeaseLockTests(unittest.TestCase):
    def test_mutual_exclusion_and_fencing_tokens(self):
        kernel = SimKernel()
        lock = InMemoryLeaseLock(kernel, ttl_seconds=5.0)

        async def scenario():
            first = await lock.acquire("owner-a", timeout=1.0)
            self.assertEqual(first.token, 1)
            await lock.release(first)
            second = await lock.acquire("owner-b", timeout=1.0)
            self.assertEqual(second.token, 2)
            self.assertGreater(second.token, first.token)
            await lock.release(second)
            self.assertIsNone(lock.current_token())

        kernel.run_until_complete(scenario())

    def test_acquire_times_out_when_held(self):
        kernel = SimKernel()
        lock = InMemoryLeaseLock(kernel, ttl_seconds=30.0)

        async def scenario():
            await lock.acquire("holder", timeout=1.0)
            with self.assertRaises(LockAcquireError):
                await lock.acquire("waiter", timeout=2.0)

        kernel.run_until_complete(scenario())

    def test_ttl_expiry_releases_lock(self):
        kernel = SimKernel()
        lock = InMemoryLeaseLock(kernel, ttl_seconds=3.0)

        async def scenario():
            lease = await lock.acquire("holder", timeout=1.0)
            await kernel.sleep(3.1)
            self.assertIsNone(lock.current_token())
            new_lease = await lock.acquire("other", timeout=0.5)
            self.assertNotEqual(new_lease.token, lease.token)

        kernel.run_until_complete(scenario())

    def test_stale_renewal_rejected(self):
        kernel = SimKernel()
        lock = InMemoryLeaseLock(kernel, ttl_seconds=30.0)

        async def scenario():
            stale = await lock.acquire("a", timeout=1.0)
            await lock.release(stale)
            current = await lock.acquire("b", timeout=1.0)
            with self.assertRaises(LockExpiredError):
                await lock.renew(stale)
            renewed = await lock.renew(current)
            self.assertEqual(renewed.token, current.token)

        kernel.run_until_complete(scenario())

    def test_renewer_extends_lease(self):
        kernel = SimKernel()
        lock = InMemoryLeaseLock(kernel, ttl_seconds=4.0)

        async def scenario():
            lease = await lock.acquire("a", timeout=1.0)
            renewer = LeaseRenewer(kernel, lock, lease)
            task = kernel.create_task(renewer.run())
            await kernel.sleep(9.0)
            await renewer.stop()
            task.cancel()
            self.assertIsNotNone(lock.current_token())
            await lock.release(renewer.lease)

        kernel.run_until_complete(scenario())


if __name__ == "__main__":
    unittest.main()
