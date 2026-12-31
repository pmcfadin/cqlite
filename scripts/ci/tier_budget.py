#!/usr/bin/env python3
"""tier_budget.py -- the `test-budget:` verdict of one tier run (issue #4259, tasks 3.1/3.2).

Called by scripts/ci/run-tier.sh, which measures the times. The budgets come from `test-budgets.yml` NEXT TO THIS
FILE: there is deliberately no option or environment variable that names another file or another value.

  --check --tier T --start EPOCH [--since EPOCH]   before the run: budgets are usable and --since is sane
  --tier T --junit F --start E --run-start E --end E [--since E]   after the run: print the verdict

`run` is run-start..end. `total` is measured only with --since: end - min(since, start), where `start` is the
runner's own start, so a caller can lengthen the total but never make it shorter than what the runner saw.
Without --since the total is reported as unmeasured, and the runner's own elapsed time (a lower bound of the
total) is still checked against the total budget.

Every line starts `test-budget:`. Exit: 0 within budget, 2 usage, 3 breach, 5 no verdict could be measured.
"""
import argparse
import math
import os
import sys

sys.dont_write_bytecode = True  # no __pycache__ in the worktree (gate tree-integrity)
import check_test_tiers as tiers  # noqa: E402  (JUnit reader and `durations:` loader)
import yaml  # noqa: E402  (check_test_tiers already exited 2 if PyYAML is missing)

BUDGETS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "test-budgets.yml")
SECTIONS = {
    "small": ("run_max_seconds", "total_max_seconds"),
    "medium": ("total_max_seconds",),
    "large": ("total_max_seconds",),
    "python_lane": ("total_max_seconds",),
    "node_lane": ("total_max_seconds",),
}
BINARY_BUDGET_TIERS = ("small", "medium")
BREACH, UNMEASURED = 3, 5


def load_budgets(problems):
    """-> ({section: {key: seconds}}, per-binary seconds); any problem means no usable budgets."""
    durations = tiers.load_duration_thresholds(BUDGETS, problems)
    if problems:
        return {}, None
    with open(BUDGETS) as fh:
        doc = yaml.safe_load(fh)
    budgets = doc.get("budgets")
    if not isinstance(budgets, dict) or set(budgets) != set(SECTIONS):
        problems.append(f"{BUDGETS}: `budgets:` must hold exactly {', '.join(SECTIONS)}")
        return {}, None
    for name, keys in SECTIONS.items():
        section = budgets[name]
        if not isinstance(section, dict) or set(section) != set(keys):
            problems.append(f"{BUDGETS}: budgets.{name} must hold exactly {', '.join(keys)}")
            continue
        for k, v in section.items():
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not v > 0:
                problems.append(f"{BUDGETS}: budgets.{name}.{k} must be a finite positive number of seconds, got {v!r}")
    return budgets, durations["nonlarge_binary_max_seconds"]


def secs(value):
    """A measured time is never printed as a bare zero."""
    return "<0.001s" if value < 0.001 else f"{value:.3f}s"


def parse_since(text, start):
    try:
        since = float(text)
    except ValueError:
        return None
    # `start` is taken after the caller took `since`, so a later value is a mistake or an attempt to shrink the total.
    return since if math.isfinite(since) and 0 < since <= start else None


def report(a, budgets, binary_max, since):
    budget = budgets[a.tier]
    total_max, run_max = budget["total_max_seconds"], budget.get("run_max_seconds")
    run = a.end - a.run_start
    elapsed = a.end - a.start
    total = None if since is None else a.end - min(since, a.start)
    run_txt = f"run={secs(run)}/{'none' if run_max is None else f'{run_max:g}s'}"
    total_shown = "unmeasured(no --since)" if total is None else secs(total)
    total_txt = f"total={total_shown}/{total_max:g}s"

    problems = []
    rows = tiers.read_junit(a.junit, problems)
    if not rows and not problems:
        problems.append(f"{a.junit} holds 0 RECOGNISED tests")
    binaries = {}
    for binary, _, t in rows:
        binaries[binary] = binaries.get(binary, 0.0) + t
    slowest = sorted(binaries.items(), key=lambda kv: (-kv[1], kv[0]))

    breaches = []
    if run_max is not None and run > run_max:
        breaches.append(f"tier {a.tier} run {secs(run)} > budget {run_max:g}s")
    if total is not None and total > total_max:
        breaches.append(f"tier {a.tier} total {secs(total)} > budget {total_max:g}s")
    elif total is None and elapsed > total_max:
        breaches.append(f"tier {a.tier} total is at least {secs(elapsed)} (runner elapsed) > budget {total_max:g}s")
    if a.tier in BINARY_BUDGET_TIERS:
        tier_total = f"tier {a.tier} total {total_shown}, budget {total_max:g}s"
        breaches += [f"binary {b} {secs(t)} serial > budget {binary_max:g}s ({tier_total})" for b, t in slowest if t > binary_max]

    if breaches:
        verdict = "BREACH"
    elif problems:
        verdict = "UNMEASURED"
    else:
        verdict = "PASS" if total is not None else "PASS-RUN-ONLY"
    counts = (f"binaries={len(binaries)} tests={len(rows)} slowest-binary={slowest[0][0]} {secs(slowest[0][1])}"
              if slowest and not problems else "binaries=unmeasured")
    print(f"test-budget: tier={a.tier} verdict={verdict} {run_txt} {total_txt} {counts}")
    for p in problems:
        print(f"test-budget: UNMEASURED {p}")
    for b in breaches:
        print(f"test-budget: BREACH {b}")
    if breaches:
        for i, (b, t) in enumerate(slowest[:5], 1):
            print(f"test-budget: slowest {i}: {b} {secs(t)} serial")
        print("test-budget: remedies: speed up or split the slow tests; consolidate test binaries; move a slow test "
              "to a later tier in test-data/test-tiers.yml; cache or shard the build; or raise the budget in "
              "scripts/ci/test-budgets.yml in a reviewed diff (no environment variable overrides it)")
        return BREACH
    return UNMEASURED if problems else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], allow_abbrev=False)
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--tier", required=True, choices=tiers.TIERS)
    ap.add_argument("--start", type=float, required=True)
    ap.add_argument("--run-start", type=float)
    ap.add_argument("--end", type=float)
    ap.add_argument("--junit")
    ap.add_argument("--since")
    a = ap.parse_args()
    if not a.check and (a.run_start is None or a.end is None or a.junit is None):
        ap.error("--run-start, --end and --junit are required without --check")
    problems = []
    budgets, binary_max = load_budgets(problems)
    if problems:
        for p in problems:
            print(f"test-budget: UNMEASURED {p}")
        return UNMEASURED
    since = None
    if a.since is not None:
        since = parse_since(a.since, a.start)
        if since is None:
            print(f"test-budget: usage: --since must be epoch seconds no later than the runner's start, got {a.since!r}")
            return 2
    return 0 if a.check else report(a, budgets, binary_max, since)


if __name__ == "__main__":
    sys.exit(main())
