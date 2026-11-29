#!/usr/bin/env python3
"""check_test_tiers.py -- the test-tiers inventory check (issue #4259, tasks 1.1/1.2/1.7).

WHAT IT ANSWERS (one question, every full gate): is every test target of every workspace
package, under every declared feature set, registered in `test-data/test-tiers.yml` with a
tier, and is every registered target actually SELECTED by its tier's nextest profile?

INPUTS
  * `cargo metadata --no-deps` (no build): the targets (lib, bin, test, example with
    `test = true`) of every workspace package and their `required-features`.
  * `test-data/test-tiers.yml`: the registry (schema in that file's header).
  * `.config/nextest.toml`: the `small` / `medium` / `large` profiles, whose
    `default-filter` is GENERATED from the registry between the BEGIN/END markers.

PROFILE-SYNC APPROACH (task 1.7): GENERATE + VERIFY. `--write` regenerates the marked block
in `.config/nextest.toml` from the registry; the default mode READS the file and FAILs when
the block is stale ("run --write"). The check never mutates a file. A registered target that
is selected by no profile (the block lacks it) therefore fails as a stale block. Dispositioned
entries (`quarantined`, `deleted`) are deliberately selected by NO profile.

NEXTEST BINARY IDS are the registry key: lib = `<pkg>`, integration test = `<pkg>::<name>`,
bin = `<pkg>::bin/<name>`, example = `<pkg>::example/<name>`.

FEATURE SETS are declared per crate with the tiers that compile and run them. A target
"compiles under" a set when its `required-features` are within the set's feature closure
(default features included unless `no_default_features`). An entry with no `feature_sets`
covers every declared set of the crate that lists the entry's tier. Rules (all FAIL):
  unregistered target; stale entry (target gone); unknown feature set; entry tier not run
  by a named set; a compiling set of the entry's tier left uncovered by every entry of that
  tier; two entries covering the same (target, set); expired quarantine; malformed entry.
NON-FAILING reports: `compiled-not-executed` (declared features no tier's matrix enables;
targets compiled under none of their tier's sets).

Counts always print as `N RECOGNISED`, so an empty tier reads `0 RECOGNISED`, never a bare 0.

Exit: 0 PASS, 1 FAIL, 2 usage / environment. python3 + PyYAML are mandatory (no SKIP).
"""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys

try:
    import yaml
except ImportError:  # a verdict that was not measured is not a verdict
    print("test-tiers: python3 PyYAML is a MANDATORY prerequisite (pip install pyyaml / apt python3-yaml); this check never SKIPs", file=sys.stderr)
    sys.exit(2)

TIERS = ("small", "medium", "large")
BEGIN = "# BEGIN GENERATED test-tiers profiles (scripts/ci/check_test_tiers.py --write; do not edit by hand)"
END = "# END GENERATED test-tiers profiles"
ENTRY_KEYS = {"target", "tier", "feature_sets", "disposition", "issue", "expires", "isolation_reason"}
SET_KEYS = {"tiers", "features", "no_default_features"}
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def repo_root():
    return os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def target_id(pkg, t):
    kinds = t["kind"]
    if "test" in kinds:
        return f"{pkg}::{t['name']}"
    if "bin" in kinds:
        return f"{pkg}::bin/{t['name']}"
    if "example" in kinds:
        return f"{pkg}::example/{t['name']}"
    if any(k in ("lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro") for k in kinds):
        return pkg
    return None


def enumerate_targets(meta):
    """-> ({id: required_features}, {pkg: declared features map}); testable targets only."""
    ws = set(meta["workspace_members"])
    targets, feats = {}, {}
    for p in meta["packages"]:
        if p["id"] not in ws:
            continue
        feats[p["name"]] = p["features"]
        for t in p["targets"]:
            if not t.get("test", False):
                continue
            tid = target_id(p["name"], t)
            if tid is None:
                continue
            targets[tid] = list(t.get("required-features") or [])
    return targets, feats


def closure(features, start, no_default):
    seen, todo = set(), list(start)
    if not no_default and "default" in features:
        todo.append("default")
    while todo:
        f = todo.pop()
        if f in seen:
            continue
        seen.add(f)
        for dep in features.get(f, []):
            if "/" in dep or dep.startswith("dep:"):
                continue  # a dependency's feature or an optional dep: not this package's feature
            todo.append(dep)
    return seen


def pkg_of(tid):
    return tid.split("::", 1)[0]


def load_registry(path, problems):
    with open(path) as fh:
        doc = yaml.safe_load(fh)
    if not isinstance(doc, dict) or doc.get("version") != 1:
        problems.append(f"{path}: top level must be a mapping with `version: 1`")
        return {}, []
    sets = doc.get("feature_sets") or {}
    entries = doc.get("tests") or []
    for crate, by in sets.items():
        if not isinstance(by, dict):
            problems.append(f"feature_sets.{crate}: must map set name -> definition")
            continue
        for name, d in by.items():
            d = d or {}
            bad = set(d) - SET_KEYS
            if bad or not d.get("tiers") or any(t not in TIERS for t in d["tiers"]):
                problems.append(f"feature_sets.{crate}.{name}: needs `tiers` (subset of {TIERS}); unknown keys {sorted(bad)}")
    return sets, entries


def validate_entries(entries, today, problems):
    out = []
    for i, e in enumerate(entries):
        where = f"tests[{i}]"
        if not isinstance(e, dict) or "target" not in e:
            problems.append(f"{where}: an entry needs `target`")
            continue
        where = f"entry {e['target']}"
        bad = set(e) - ENTRY_KEYS
        if bad:
            problems.append(f"{where}: unknown keys {sorted(bad)}")
        if e.get("tier") not in TIERS:
            problems.append(f"{where}: `tier` must be one of {TIERS}")
            continue
        disp = e.get("disposition")
        if disp not in (None, "quarantined", "deleted"):
            problems.append(f"{where}: `disposition` must be quarantined or deleted")
        if disp == "quarantined":
            exp = str(e.get("expires", ""))
            if not isinstance(e.get("issue"), int) or not DATE_RE.match(exp):
                problems.append(f"{where}: a quarantine needs an integer `issue` and `expires: YYYY-MM-DD`")
            else:
                try:
                    if datetime.date.fromisoformat(exp) < today:
                        problems.append(f"{where}: QUARANTINE EXPIRED {exp} (issue #{e['issue']}); fix, delete or re-quarantine with a reviewed new date")
                except ValueError:
                    problems.append(f"{where}: `expires` {exp} is not a calendar date")
        elif disp is None and ("issue" in e or "expires" in e):
            problems.append(f"{where}: `issue`/`expires` belong to a quarantine only")
        out.append(e)
    return out


def check(targets, feats, sets, entries, problems):
    """Core inventory rules; returns (tier_counts, cne_targets, covered_features)."""
    by_target = {}
    for e in entries:
        by_target.setdefault(e["target"], []).append(e)
    for tid in sorted(by_target):
        if tid not in targets:
            problems.append(f"stale entry: {tid} names a target that does not exist")
    cne_targets, covered = [], {}
    for crate, by in sets.items():
        feat_map = feats.get(crate)
        if feat_map is None:
            problems.append(f"feature_sets.{crate}: not a workspace package")
            continue
        cov = covered.setdefault(crate, set())
        for name, d in by.items():
            for f in d.get("features") or []:
                if f not in feat_map:
                    problems.append(f"feature_sets.{crate}.{name}: feature `{f}` is not declared by {crate}")
            cov |= closure(feat_map, d.get("features") or [], bool(d.get("no_default_features")))
    for tid in sorted(targets):
        crate = pkg_of(tid)
        es = by_target.get(tid, [])
        csets = sets.get(crate, {})
        if not es:
            compiling = [n for n, d in csets.items()
                         if set(targets[tid]) <= closure(feats.get(crate, {}), d.get("features") or [], bool(d.get("no_default_features")))]
            problems.append(f"unregistered target {tid} (compiles under feature sets: {', '.join(compiling) or 'none declared'})")
            continue
        pair_owner = {}
        for e in es:
            tier = e["tier"]
            explicit = e.get("feature_sets")
            if explicit is not None:
                names = list(explicit)
                for n in names:
                    if n not in csets:
                        problems.append(f"{tid}: feature set `{n}` is not declared for {crate}")
                    elif tier not in csets[n]["tiers"]:
                        problems.append(f"{tid}: tier {tier} entry names feature set `{n}`, which the matrix does not run in {tier}")
            else:
                names = [n for n, d in csets.items() if tier in d["tiers"]]
            for n in names:
                if n not in csets:
                    continue
                if n in pair_owner:
                    problems.append(f"duplicate entries: {tid} under feature set `{n}` is registered twice ({'/'.join(sorted(pair_owner[n]))} and {tier})")
                pair_owner.setdefault(n, set()).add(tier)
        for tier in sorted({e["tier"] for e in es}):
            need = [n for n, d in csets.items() if tier in d["tiers"]
                    and set(targets[tid]) <= closure(feats.get(crate, {}), d.get("features") or [], bool(d.get("no_default_features")))]
            for n in need:
                if tier not in pair_owner.get(n, set()):
                    problems.append(f"{tid} under feature set `{n}` has no {tier} entry")
            if not need:
                cne_targets.append((tid, tier, targets[tid]))
    return cne_targets, covered


def profile_block(entries):
    sel = {t: sorted({e["target"] for e in entries if e["tier"] == t and not e.get("disposition")}) for t in TIERS}
    lines = [BEGIN,
             "# Each tier's default-filter selects exactly the registry entries of that tier (dispositioned entries run nowhere).",
             "# Binary ids are nextest's: lib = <pkg>, test = <pkg>::<name>, bin = <pkg>::bin/<name>."]
    for t in TIERS:
        body = " |\n  ".join(f"binary_id(={x})" for x in sel[t]) or "none()"
        lines += [f"[profile.{t}]", "default-filter = '''", f"  {body}", "'''", ""]
    lines.append(END)
    return "\n".join(lines) + "\n", sel


def split_nextest(text):
    if BEGIN in text and END in text:
        head, rest = text.split(BEGIN, 1)
        _, tail = rest.split(END, 1)
        return head, tail.lstrip("\n")
    return None, None


def parse_profile_ids(text):
    got = {}
    for t in TIERS:
        m = re.search(rf"\[profile\.{t}\]\s*\ndefault-filter = '''(.*?)'''", text, re.S)
        got[t] = None if not m else sorted(re.findall(r"binary_id\(=([^)]+)\)", m.group(1)))
    return got


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    root = repo_root()
    ap.add_argument("--registry", default=os.path.join(root, "test-data/test-tiers.yml"))
    ap.add_argument("--nextest", default=os.path.join(root, ".config/nextest.toml"))
    ap.add_argument("--metadata", help="cargo metadata JSON file (default: run `cargo metadata --no-deps`)")
    ap.add_argument("--write", action="store_true", help="regenerate the nextest profile block from the registry")
    a = ap.parse_args()
    today = datetime.date.fromisoformat(os.environ["TEST_TIERS_TODAY"]) if os.environ.get("TEST_TIERS_TODAY") else datetime.date.today()
    if a.metadata:
        with open(a.metadata) as fh:
            meta = json.load(fh)
    else:
        r = subprocess.run(["cargo", "metadata", "--no-deps", "--locked", "--format-version", "1"], cwd=root, capture_output=True, text=True)
        if r.returncode != 0:
            print("test-tiers: `cargo metadata --no-deps` failed:\n" + r.stderr, file=sys.stderr)
            return 2
        meta = json.loads(r.stdout)
    targets, feats = enumerate_targets(meta)
    problems = []
    sets, raw = load_registry(a.registry, problems)
    entries = validate_entries(raw, today, problems)
    cne_targets, covered = check(targets, feats, sets, entries, problems)

    block, sel = profile_block(entries)
    with open(a.nextest) as fh:
        text = fh.read()
    head, tail = split_nextest(text)
    if a.write:
        if head is None:
            head, tail = text.rstrip("\n") + "\n\n", ""
        with open(a.nextest, "w") as fh:
            fh.write(head + block + (("\n" + tail) if tail else ""))
        print(f"test-tiers: wrote profiles small/medium/large to {a.nextest}")
    else:
        got = parse_profile_ids(text)
        for t in TIERS:
            if got[t] is None:
                problems.append(f"nextest profile `{t}` has no generated default-filter; run: python3 scripts/ci/check_test_tiers.py --write")
            elif got[t] != sel[t]:
                missing, extra = sorted(set(sel[t]) - set(got[t])), sorted(set(got[t]) - set(sel[t]))
                problems.append(f"nextest profile `{t}` is stale vs the registry (selected by no profile: {missing[:5]}; selected but unregistered: {extra[:5]}); run: python3 scripts/ci/check_test_tiers.py --write")
        if head is not None and parse_profile_ids(head + tail) != {t: None for t in TIERS}:
            problems.append("a profile.small/medium/large block exists outside the generated markers; delete it")

    counts = {t: len({e["target"] for e in entries if e["tier"] == t}) for t in TIERS}
    nq = len([e for e in entries if e.get("disposition") == "quarantined"])
    nd = len([e for e in entries if e.get("disposition") == "deleted"])
    for p in problems:
        print(f"test-tiers: FAIL: {p}")
    # compiled-not-executed (non-failing): declared features no tier's matrix enables
    for crate in sorted(feats):
        if crate not in sets:
            continue
        miss = sorted(f for f in feats[crate] if f != "default" and f not in covered.get(crate, set()))
        if miss:
            print(f"test-tiers: compiled-not-executed features {crate}: {len(miss)} not enabled by any tier's matrix: {', '.join(miss)}")
    print(f"test-tiers: compiled-not-executed targets: {len(cne_targets)} registered target(s) compile under none of their tier's feature sets")
    print(f"test-tiers: {len(targets)} test targets in {len(feats)} workspace packages enumerated from cargo metadata; "
          + ", ".join(f"{t}: {counts[t]} RECOGNISED" for t in TIERS)
          + f"; {nq} quarantined, {nd} deleted; {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
