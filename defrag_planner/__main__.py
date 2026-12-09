"""命令行入口：运行验收套件并输出结构化报告。

用法::

    python -m defrag_planner acceptance     # 跑全部验收场景
    python -m defrag_planner plan --members 5 --window 180
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict

from .clock import SimKernel
from .simulator.suite import run_suite


def _print_reports(reports, as_json: bool) -> int:
    if as_json:
        payload = [
            {
                "scenario": report.scenario,
                "expectation": report.expectation,
                "passed": report.passed,
                "checks": [asdict(check) for check in report.checks],
            }
            for report in reports
        ]
        print(json.dumps(payload, indent=2, ensure_ascii=False))
    else:
        for report in reports:
            status = "PASS" if report.passed else "FAIL"
            print(f"[{status}] {report.scenario} — {report.expectation}")
            for check in report.checks:
                mark = "ok " if check.passed else "xx "
                print(f"    {mark}{check.name}: {check.detail}")
            print()
    return 0 if all(report.passed for report in reports) else 1


def _dry_plan(members: int, window: float) -> int:
    quorum = members // 2 + 1
    estimate = members * 4.0 + 1.5 + 15.0
    print(json.dumps(
        {
            "members": members,
            "quorum": quorum,
            "admission_live_members_required": quorum + 1,
            "estimated_window_seconds": estimate,
            "window_seconds": window,
            "fits_window": estimate <= window,
            "order": [f"follower:{i}" for i in range(1, members)] + ["leader:last"],
        },
        indent=2,
        ensure_ascii=False,
    ))
    return 0 if estimate <= window else 2


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="defrag_planner")
    sub = parser.add_subparsers(dest="command", required=True)

    accept = sub.add_parser("acceptance", help="运行全部虚拟时间验收场景")
    accept.add_argument("--json", action="store_true", help="输出 JSON")

    plan = sub.add_parser("plan", help="输出一次 defrag 的干跑计划")
    plan.add_argument("--members", type=int, default=3)
    plan.add_argument("--window", type=float, default=120.0)

    args = parser.parse_args(argv)
    if args.command == "acceptance":
        reports = SimKernel().run_until_complete(run_suite())
        return _print_reports(reports, args.json)
    if args.command == "plan":
        return _dry_plan(args.members, args.window)
    return 1


if __name__ == "__main__":
    sys.exit(main())
