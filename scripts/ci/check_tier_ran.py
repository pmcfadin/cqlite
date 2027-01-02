#!/usr/bin/env python3
"""Fail when a registered small/medium target executed no test in the M check (#4259).

    scripts/ci/check_tier_ran.py --junit DIR      DIR holds one `junit-<feature set>/*.xml` directory per planned set

A target passes when any run of any set executed one of its testcases. One that ran nothing must have a reason this
script can DERIVE (there is no hand-kept list); it is printed, and anything else fails:
  gated        its required-features, or its crate-root `#![cfg]`, is false under every set the M check builds
  no-tests     a lib/bin/example whose sources hold no test attribute (an empty integration test is NOT excused)
  all-ignored  every test attribute in its sources is `#[ignore]`d
  unrunnable   cqlite-py: its extension-module lib (not an integration test) cannot be linked as a test binary (see binding-rust-tests)
Unknown cfg predicates, unresolved module trees and item-level gates are not excused.
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_test_tiers as tiers  # noqa: E402

UNRUNNABLE = {"cqlite-py"}
TEST_ATTR = re.compile(r"#\[\s*(?:\w+\s*::\s*)*(?:test|rstest|test_case)\b")
IGNORE_ATTR = re.compile(r"#\[\s*ignore\b")


def root_cfgs(code):
    out = []
    for m in re.finditer(r"^\s*#!\[cfg\(", code, re.M):
        i, depth = m.end(), 1
        while depth and i < len(code):
            depth += {"(": 1, ")": -1}.get(code[i], 0)
            i += 1
        out.append(code[m.end():i - 1])
    return out


def excuse(pkg, target, enabled_sets):
    """-> (reason or None, detail) for a target that ran nothing."""
    if not os.path.isfile(target["src_path"]):
        return None, f"source file not found: {target['src_path']}"
    if pkg["name"] in UNRUNNABLE and "test" not in target["kind"]:
        return "unrunnable", ""
    required = set(target.get("required-features") or [])
    cfgs = root_cfgs(tiers.read_code(target["src_path"]))
    if all(not required <= on or any(tiers.evaluate(c, on) is False for c in cfgs) for on in enabled_sets):
        return "gated", " ".join("".join(cfgs).split()) or "requires " + ",".join(sorted(required))
    # The mod tree from the crate root, for every kind: a bin must not borrow its library's tests.
    files, complete = tiers.target_sources(target["src_path"], ["test"], os.path.dirname(pkg["manifest_path"]))
    if not complete:
        return None, "module tree not resolved"
    code = "".join(tiers.read_code(f) for f in files)
    found, ignored = len(TEST_ATTR.findall(code)), len(IGNORE_ATTR.findall(code))
    if not found:
        if "test" not in target["kind"]:
            return "no-tests", ""
        return None, "an integration test with no test attribute"
    if ignored >= found:
        return "all-ignored", ""
    return None, f"{found} test attribute(s), {ignored} ignored"


def executed(junit_dir, names, problems):
    ran = set()
    for name in names:
        files = glob.glob(os.path.join(junit_dir, f"junit-{name}", "*.xml"))
        if not files:
            problems.append(f"no JUnit report for feature set `{name}`: what it executed is unknown")
        for path in files:
            try:
                root = ET.parse(path).getroot()
            except (OSError, ET.ParseError) as e:
                problems.append(f"cannot read {path}: {e}")
                continue
            for suite in root.iter("testsuite"):
                if any(case.find("skipped") is None for case in suite.findall("testcase")):
                    ran.add(suite.get("name"))
    return ran


def read_registry(path, problems):
    """-> (feature sets, entries), validated as check_test_tiers.py does; any defect is a named problem."""
    try:
        sets, raw = tiers.load_registry(path, problems)
        return sets, tiers.validate_entries(raw, problems)
    except Exception as e:  # a shape the validator does not model is still a named FAIL, never a traceback
        problems.append(f"the registry {path} is malformed ({type(e).__name__}: {e})")
        return {}, []


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--junit", required=True)
    ap.add_argument("--metadata", help="cargo metadata JSON file WITH `resolve` (default: run cargo metadata)")
    ap.add_argument("--registry", default=os.path.join(tiers.repo_root(), "test-data", "test-tiers.yml"))
    a = ap.parse_args(argv)
    if a.metadata:
        with open(a.metadata) as fh:
            meta = json.load(fh)
    else:
        try:
            meta = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1"],
                                                      cwd=tiers.repo_root()))
        except (OSError, subprocess.CalledProcessError, ValueError) as e:
            print(f"tier-ran: FAIL: `cargo metadata --locked` failed: {e}", file=sys.stderr)
            return 1
    problems = []
    sets, entries = read_registry(a.registry, problems)
    if problems:
        for p in problems:
            print(f"tier-ran: FAIL: {p}", file=sys.stderr)
        return 1
    wanted = {e["target"] for e in entries if e["tier"] in tiers.PLAN_TIERS and not e.get("disposition")}
    ran = executed(a.junit, tiers.plan_set_names(sets), problems)
    unified = {n["id"]: set(n["features"]) for n in meta["resolve"]["nodes"]}
    excused, seen = {}, set()
    for pkg in meta["packages"]:
        if pkg["id"] not in meta["workspace_members"]:
            continue
        enabled_sets = [unified[pkg["id"]]] + [
            tiers.closure(pkg["features"], d.get("features") or [], bool(d.get("no_default_features")))
            for name, d in sets.get(pkg["name"], {}).items()
            if name != "default" and set(d["tiers"]) & set(tiers.PLAN_TIERS)]
        for target in pkg["targets"]:
            tid = tiers.target_id(pkg["name"], target) if target.get("test", False) else None
            if tid not in wanted:
                continue
            seen.add(tid)
            if tid in ran:
                continue
            try:
                reason, detail = excuse(pkg, target, enabled_sets)
            except (OSError, ValueError) as e:
                reason, detail = None, f"cannot read its sources: {e}"
            if reason is None:
                problems.append(f"{tid} executed no test and nothing explains it ({detail})")
            else:
                excused.setdefault(reason, []).append(f"{tid} {detail}".rstrip())
    for tid in sorted(wanted - seen):
        problems.append(f"{tid} is registered but cargo metadata has no such target")
    empty = sum(map(len, excused.values()))
    print(f"tier-ran: {len(wanted)} registered small/medium targets, {len(wanted & ran)} executed a test, "
          f"{empty} empty with a derived reason")
    for reason, names in sorted(excused.items()):
        print(f"tier-ran: {reason}: {len(names)}")
        for name in sorted(names):
            print(f"tier-ran:   {name}")
    for p in problems:
        print(f"tier-ran: FAIL: {p}", file=sys.stderr)
    return 1 if problems or not wanted else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
