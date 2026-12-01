"""实验入口：python -m muxlab.run [--rounds N] [--scenario name]"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import pathlib

from .experiments import POOLS, SCENARIOS, build_scenario, run_all, run_once
from .report import render_markdown, render_svg, write_outputs


async def main() -> int:
    ap = argparse.ArgumentParser(description="muxlab 多路复用连接对照实验")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--scenario", choices=SCENARIOS + ["all"], default="all")
    ap.add_argument("--out", default="results")
    args = ap.parse_args()

    if args.scenario == "all":
        results = await run_all(rounds=args.rounds)
    else:
        results = []
        for r in range(args.rounds):
            spec = build_scenario(args.scenario, seed=11 + r)
            for pool_name in POOLS:
                results.append(await run_once(spec, pool_name))

    failed = [r for r in results if not r.ok]
    outdir = pathlib.Path(args.out)
    outdir.mkdir(parents=True, exist_ok=True)
    write_outputs(results, outdir)

    for r in results:
        flag = "PASS" if r.ok else "FAIL"
        print(f"[{flag}] {r.spec.name:13s} {r.pool_name:8s} "
              f"done={r.metrics.done} cancel={r.metrics.cancelled} "
              f"nonretry={r.metrics.failed_non_retryable} "
              f"retry_reqs={r.metrics.retried_reqs} "
              f"blast={r.metrics.blast_radius} "
              f"q_avg={r.metrics.row()['queue_avg_ms']}ms "
              f"q_p95={r.metrics.row()['queue_p95_ms']}ms")
        for name, passed, detail in r.assertions:
            if not passed:
                print(f"    ✗ {name}: {detail}")

    print()
    print(render_markdown(results))
    print(f"\n输出目录: {outdir.resolve()}  (metrics.json / report.md / charts.svg)")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
