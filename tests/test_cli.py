import io
import json
import unittest
from contextlib import redirect_stdout

from defrag_planner.__main__ import main


class CliTests(unittest.TestCase):
    def test_acceptance_exit_zero_when_all_pass(self):
        with redirect_stdout(io.StringIO()):
            self.assertEqual(main(["acceptance"]), 0)

    def test_acceptance_json_is_machine_readable(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            exit_code = main(["acceptance", "--json"])
        payload = json.loads(buffer.getvalue())
        self.assertEqual(exit_code, 0)
        self.assertTrue(payload)
        self.assertTrue(all(report["passed"] for report in payload))
        for report in payload:
            check_names = {check["name"] for check in report["checks"]}
            self.assertIn("no-quorum-loss", check_names)
            self.assertIn("watch-gap-under-10s", check_names)

    def test_plan_reports_fit_and_order(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            exit_code = main(["plan", "--members", "5", "--window", "180"])
        payload = json.loads(buffer.getvalue())
        self.assertEqual(exit_code, 0)
        self.assertTrue(payload["fits_window"])
        self.assertEqual(payload["quorum"], 3)
        self.assertEqual(payload["admission_live_members_required"], 4)
        self.assertEqual(payload["order"][-1], "leader:last")

    def test_plan_nonzero_when_window_too_small(self):
        with redirect_stdout(io.StringIO()):
            self.assertEqual(main(["plan", "--members", "5", "--window", "5"]), 2)


if __name__ == "__main__":
    unittest.main()
