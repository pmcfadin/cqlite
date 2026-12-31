#!/usr/bin/env python3
"""The testing-pipeline cutover record has a row for everything it must map (issue #4259, task 5.1).

Fails when docs/development/testing-pipeline-cutover.md lacks a row for a full-gate component
(scripts/agent-gate.components, which the gate asserts equals `--list`) or for a job of the aggregator or of a tier
workflow named in .github/ci-gating-tiers.yml, has a row for one that no longer exists, has a duplicate row, or has a row
whose status is not `covered`, `planned N.M` or `GAP`. It checks that rows exist, not that their content is true.
Retire it with the cutover PR (task 5.3).

Usage: check_cutover_record.py [repo-root]. Exit 0 PASS, 1 FAIL (the record is wrong), 2 environment (PyYAML is
missing, or the record or one of its sources cannot be read or parsed).
"""
import os
import re
import sys

try:
    import yaml
except ImportError:
    print("cutover-record: python3 PyYAML is required; this check never SKIPs", file=sys.stderr)
    sys.exit(2)

DOC = "docs/development/testing-pipeline-cutover.md"
STATUS = re.compile(r"^(covered\b|planned \d+\.\d+\b|GAP\b)")


def rows(text, name, problems):
    """-> {first cell without backticks: status cell} of the table between the BEGIN/END markers."""
    m = re.search(rf"<!-- BEGIN {name} -->\n(.*?)<!-- END {name} -->", text, re.S)
    if not m:
        problems.append(f"{DOC}: missing the `{name}` markers")
        return {}
    out = {}
    table = [line for line in m.group(1).splitlines() if line.startswith("|")]
    for line in table[2:]:  # header and separator
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        key = cells[0].strip("`")
        if key in out:
            problems.append(f"{name}: duplicate row for {key}")
        out[key] = cells[-1]
    return out


def expected_components(root, problems):
    """Names from the manifest, under its closed grammar: nothing is trimmed, a padded line is a refusal."""
    with open(os.path.join(root, "scripts/agent-gate.components"), encoding="utf-8") as f:
        lines = f.read().split("\n")
    names = [line for line in lines if line and not line.startswith("#")]
    problems += [f"gate-components: manifest line {n!r} has surrounding whitespace" for n in names if n != n.strip()]
    return names


def expected_jobs(root):
    with open(os.path.join(root, ".github/ci-gating-tiers.yml"), encoding="utf-8") as f:
        registry = yaml.safe_load(f)
    workflows = [registry["aggregator"]["workflow"]] + [t["workflow"] for t in registry["tiers"]]
    jobs = []
    for wf in workflows:
        with open(os.path.join(root, ".github/workflows", wf), encoding="utf-8") as f:
            jobs += [f"{wf}/{job}" for job in yaml.safe_load(f)["jobs"]]
    return jobs


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(__file__), "..", "..")
    problems = []
    try:
        with open(os.path.join(root, DOC), encoding="utf-8") as f:
            text = f.read()
        wanted = {"gate-components": expected_components(root, problems), "ci-jobs": expected_jobs(root)}
    except (OSError, KeyError, TypeError, ValueError, yaml.YAMLError) as e:
        print(f"cutover-record: cannot read an input: {e}", file=sys.stderr)
        return 2
    for name, expected in wanted.items():
        if not expected:
            problems.append(f"{name}: 0 RECOGNISED in the source; the derivation is broken")
        found = rows(text, name, problems)
        problems += [f"{name}: no row for {k}" for k in expected if k not in found]
        problems += [f"{name}: row for {k}, which does not exist" for k in found if k not in expected]
        problems += [f"{name}: {k} has status {s!r}" for k, s in found.items() if not STATUS.match(s)]
    for p in problems:
        print(f"cutover-record: FAIL {p}")
    if problems:
        return 1
    counts = ", ".join(f"{len(v)} {k} RECOGNISED" for k, v in wanted.items())
    print(f"cutover-record: PASS {counts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
