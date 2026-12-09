import unittest

from defrag_planner.clock import SimCancelledError, SimKernel, SimTask


class SimKernelTests(unittest.TestCase):
    def test_sleep_advances_virtual_time(self):
        kernel = SimKernel()

        async def scenario():
            await kernel.sleep(2.5)
            return kernel.now()

        self.assertEqual(kernel.run_until_complete(scenario()), 2.5)

    def test_parallel_tasks_share_timeline(self):
        kernel = SimKernel()

        async def worker(seconds):
            await kernel.sleep(seconds)
            return seconds

        async def scenario():
            fast = kernel.create_task(worker(1.0))
            slow = kernel.create_task(worker(3.0))
            return await fast, await slow, kernel.now()

        self.assertEqual(kernel.run_until_complete(scenario()), (1.0, 3.0, 3.0))

    def test_wait_for_times_out_and_cancels(self):
        kernel = SimKernel()

        async def long_running():
            await kernel.sleep(10.0)

        async def scenario():
            with self.assertRaises(TimeoutError):
                await kernel.wait_for(long_running(), timeout=1.0)
            return kernel.now()

        self.assertEqual(kernel.run_until_complete(scenario()), 1.0)

    def test_wait_for_returns_success_before_timeout(self):
        kernel = SimKernel()

        async def quick():
            await kernel.sleep(0.5)
            return "done"

        async def scenario():
            return await kernel.wait_for(quick(), timeout=2.0)

        self.assertEqual(kernel.run_until_complete(scenario()), "done")

    def test_cancellation_propagates(self):
        kernel = SimKernel()

        async def cancellable():
            try:
                await kernel.sleep(10.0)
            except SimCancelledError:
                return "cancelled"

        async def scenario():
            task: SimTask = kernel.create_task(cancellable())
            await kernel.sleep(0.5)
            task.cancel()
            return await task

        self.assertEqual(kernel.run_until_complete(scenario()), "cancelled")


if __name__ == "__main__":
    unittest.main()
