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
in `.config/nextest.toml` from the registry (and refuses on an invalid registry); the default
mode READS the file and compares the whole block BYTE FOR BYTE with a fresh in-memory
regeneration, FAILing when it differs or the markers are missing/duplicated. Opt-in
`--verify-nextest --verify-package P` additionally asks `cargo nextest list` (which BUILDS) and
is not part of the gate. A registered target that
is selected by no profile (the block lacks it) therefore fails as a stale block. Dispositioned
entries (`quarantined`) are deliberately selected by NO profile.

NEXTEST BINARY IDS are the registry key: lib = `<pkg>`, integration test = `<pkg>::<name>`,
bin = `<pkg>::bin/<name>`, example = `<pkg>::example/<name>`.

FEATURE SETS are declared per crate with the tiers that compile and run them. A target
"compiles under" a set when its `required-features` are within the set's feature closure
(default features included unless `no_default_features`). An entry with no `feature_sets`
covers every declared set of the crate that lists the entry's tier. Rules (all FAIL):
  unregistered target; package with tests but no matrix; stale entry (target gone, also the only way
  a deleted target is handled: there is no `deleted` disposition); unmapped target kind; unknown feature set; entry tier not run
  by a named set; a compiling set of the entry's tier left uncovered by every entry of that
  tier; two entries covering the same (target, set); expired quarantine; malformed entry.
NON-FAILING reports: `compiled-not-executed` (declared features no tier's matrix enables;
targets compiled under none of their tier's sets).

Counts always print as `N RECOGNISED`, so an empty tier reads `0 RECOGNISED`, never a bare 0.

DURATION MODE (task 1.3): `--durations <junit.xml>...` reads nextest JUnit output (one file per profile run =
one feature set) and checks it against the thresholds committed in `scripts/ci/test-budgets.yml` (`durations:`
block) and each binary's registered tier: a `small` test over 1 s, ANY non-`large` test over 10 s, and a
non-`large` binary whose tests total over 30 s serial in one run. It prints `duration: N breach(es) RECOGNISED`
and one `duration: BREACH ...` line per breach (test, time, threshold, tier). It is ADVISORY (exit 0 on
breaches) until phase 2 moves the breaching tests; `--strict` makes breaches, and a run that measured zero
tests, FAIL. A malformed JUnit file always FAILs (exit 1). An empty file is zero tests: `0 RECOGNISED`.
It needs no cargo and no nextest.toml; only the registry (for tiers). A target registered in several tiers
(disjoint feature sets) is judged by its STRICTEST tier. A NaN, infinite or negative `time` FAILs.

PLAN MODES (task 4.1): `--list-sets` prints the M check's matrix (every set a package runs in small or medium);
`--plan-set SET` prints its runs as
`<tier> TAB <cargo args> TAB deny|-` (the last: build with `-D warnings`). `default` is the whole workspace; another set selects only the targets whose
sources (or required-features) name a feature the set turns on (or, if it only turns features off, off), plus those
where a feature it turns off switches code IN (see `switched_in`), and fails if that selects nothing.

Exit: 0 PASS, 1 FAIL, 2 usage / environment. python3 + PyYAML are mandatory (no SKIP).
"""
import argparse
import datetime
import json
import math
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

try:
    import yaml
except ImportError:  # a verdict that was not measured is not a verdict
    print("test-tiers: python3 PyYAML is a MANDATORY prerequisite (pip install pyyaml / apt python3-yaml); this check never SKIPs", file=sys.stderr)
    sys.exit(2)

TIERS = ("small", "medium", "large")
BEGIN = "# BEGIN GENERATED test-tiers profiles (scripts/ci/check_test_tiers.py --write; do not edit by hand)"
END = "# END GENERATED test-tiers profiles"
ENTRY_KEYS = {"target", "tier", "feature_sets", "disposition", "issue", "expires", "isolation_reason", "provisional"}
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
    if "bench" in kinds:
        return f"{pkg}::bench/{t['name']}"
    if any(k in ("lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro") for k in kinds):
        return pkg
    return None


def enumerate_targets(meta, problems):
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
                problems.append(f"testable target {p['name']}/{t['name']} has an unmapped kind {t['kind']}; map it in target_id() rather than dropping it")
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
    try:
        with open(path) as fh:
            doc = yaml.safe_load(fh)
    except OSError as e:
        problems.append(f"cannot read the registry {path}: {e.strerror}")
        return {}, []
    except UnicodeDecodeError:
        problems.append(f"the registry {path} is not UTF-8 text")
        return {}, []
    except yaml.YAMLError as e:
        problems.append(f"the registry {path} is not valid YAML: {str(e).splitlines()[0] if str(e) else 'parse error'}")
        return {}, []
    if not isinstance(doc, dict) or doc.get("version") != 1:
        problems.append(f"{path}: top level must be a mapping with `version: 1`")
        return {}, []
    sets = doc.get("feature_sets")
    entries = doc.get("tests")
    if not isinstance(sets, dict) or not sets:
        problems.append("`feature_sets` must be a non-empty mapping of package -> named sets")
        sets = {}
    if not isinstance(entries, list):
        problems.append("`tests` must be a list of entries")
        entries = []
    for crate in [c for c in sets if not isinstance(c, str)]:
        problems.append(f"feature_sets: package key {crate!r} must be a string")
        del sets[crate]
    for crate, by in list(sets.items()):
        if not isinstance(by, dict) or not by:
            problems.append(f"feature_sets.{crate}: must map set name -> definition")
            sets[crate] = {}
            continue
        for name in [n for n in by if not isinstance(n, str)]:
            problems.append(f"feature_sets.{crate}: feature-set name {name!r} must be a string")
            del by[name]
        for name, d in by.items():
            if d is None:
                d = by[name] = {}
            if not isinstance(d, dict):
                problems.append(f"feature_sets.{crate}.{name}: must be a mapping")
                by[name] = {"tiers": []}
                continue
            bad = set(d) - SET_KEYS
            tiers = d.get("tiers")
            if bad or not isinstance(tiers, list) or not tiers or any(t not in TIERS for t in tiers):
                problems.append(f"feature_sets.{crate}.{name}: needs `tiers` (non-empty subset of {TIERS}); unknown keys {sorted(bad)}")
                d["tiers"] = []
            if "features" in d and (not isinstance(d["features"], list) or not all(isinstance(f, str) for f in d["features"])):
                problems.append(f"feature_sets.{crate}.{name}: `features` must be a list of strings")
                d["features"] = []
            if "no_default_features" in d and not isinstance(d["no_default_features"], bool):
                problems.append(f"feature_sets.{crate}.{name}: `no_default_features` must be a boolean (true/false), got {d['no_default_features']!r}")
                d["no_default_features"] = False
    return sets, entries


def validate_entries(entries, problems):
    out = []
    for i, e in enumerate(entries):
        where = f"tests[{i}]"
        if not isinstance(e, dict) or "target" not in e:
            problems.append(f"{where}: an entry needs `target`")
            continue
        if not isinstance(e["target"], str):
            problems.append(f"{where}: `target` must be a string, got {e['target']!r}")
            continue
        where = f"entry {e['target']}"
        bad = set(e) - ENTRY_KEYS
        if bad:
            problems.append(f"{where}: unknown keys {sorted(bad)}")
        if e.get("tier") not in TIERS:
            problems.append(f"{where}: `tier` must be one of {TIERS}")
            continue
        if "feature_sets" in e and (not isinstance(e["feature_sets"], list) or not all(isinstance(n, str) for n in e["feature_sets"])):
            problems.append(f"{where}: `feature_sets` must be a list of strings")
            e["feature_sets"] = []
        if "isolation_reason" in e and not isinstance(e["isolation_reason"], str):
            problems.append(f"{where}: `isolation_reason` must be a string")
        if "provisional" in e and e["provisional"] is not True:
            problems.append(f"{where}: `provisional` is either `true` or absent")
        disp = e.get("disposition")
        # `deleted` is deliberately NOT a disposition: a deleted target is gone from cargo metadata, so its
        # entry is a stale entry and fails; keeping an entry for a live target as "deleted" would be a silent
        # permanent exclusion from every tier.
        if disp not in (None, "quarantined"):
            problems.append(f"{where}: `disposition` must be `quarantined` (or absent); delete the entry when the target is deleted")
        if disp == "quarantined":
            exp = str(e.get("expires", ""))
            if isinstance(e.get("issue"), bool) or not isinstance(e.get("issue"), int) or not DATE_RE.match(exp):
                problems.append(f"{where}: a quarantine needs an integer `issue` and `expires: YYYY-MM-DD`")
            else:
                try:
                    datetime.date.fromisoformat(exp)
                except ValueError:
                    problems.append(f"{where}: `expires` {exp} is not a calendar date")
        elif disp is None and ("issue" in e or "expires" in e):
            problems.append(f"{where}: `issue`/`expires` belong to a quarantine only")
        out.append(e)
    return out


def check_expiry(entries, today, problems):
    for e in entries:
        if e.get("disposition") == "quarantined" and DATE_RE.match(str(e.get("expires", ""))):
            try:
                if datetime.date.fromisoformat(str(e["expires"])) < today:
                    problems.append(f"entry {e['target']}: QUARANTINE EXPIRED {e['expires']} (issue #{e['issue']}); fix, delete or re-quarantine with a reviewed new date")
            except ValueError:
                pass


def check(targets, feats, sets, entries, problems):
    """Core inventory rules; returns (tier_counts, cne_targets, covered_features)."""
    by_target = {}
    for e in entries:
        by_target.setdefault(e["target"], []).append(e)
    for tid in sorted(by_target):
        if tid not in targets:
            problems.append(f"stale entry: {tid} names a target that does not exist")
    cne_targets, covered, nomatrix = [], {}, set()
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
        if not csets and crate not in nomatrix:
            nomatrix.add(crate)
            problems.append(f"package {crate} has test targets but no feature_sets entry; declare its matrix (at least `default`)")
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
             "# Each tier's default-filter selects exactly the registry entries of that tier (quarantined entries run nowhere).",
             "# Binary ids are nextest's: lib = <pkg>, test = <pkg>::<name>, bin = <pkg>::bin/<name>."]
    for t in TIERS:
        body = " |\n  ".join(f"binary_id(={x})" for x in sel[t]) or "none()"
        lines += [f"[profile.{t}]", "default-filter = '''", f"  {body}", "'''", "",
                  f"[profile.{t}.junit]", "# nextest writes target/nextest/<profile>/junit.xml; `check_test_tiers.py --durations` reads it (task 1.3).",
                  'path = "junit.xml"', ""]
    lines.append(END)
    return "\n".join(lines) + "\n", sel


def marker_span(text):
    """-> (start, end_exclusive) of the generated block, or an error string (missing / duplicated markers)."""
    if text.count(BEGIN) != 1 or text.count(END) != 1:
        return f"expected exactly one BEGIN and one END marker, found {text.count(BEGIN)} and {text.count(END)}"
    i, j = text.index(BEGIN), text.index(END)
    if j < i:
        return "END marker precedes BEGIN marker"
    return i, j + len(END) + (1 if text[j + len(END):j + len(END) + 1] == "\n" else 0)


def outside_profiles(text):
    return [t for t in TIERS if re.search(rf"^\[profile\.{t}\]", text, re.M)]


def verify_nextest(entries, targets, feats, sets, packages, problems):
    """Opt-in: ask nextest itself which binaries each tier profile selects (needs a build)."""
    for tier in TIERS:
        for pkg in packages:
            r = subprocess.run(["cargo", "nextest", "list", "-p", pkg, "--profile", tier, "--list-type", "binaries-only",
                                "--message-format", "json"], cwd=repo_root(), capture_output=True, text=True)
            if r.returncode != 0:
                problems.append(f"`cargo nextest list -p {pkg} --profile {tier}` failed: {r.stderr.strip().splitlines()[-1] if r.stderr.strip() else r.returncode}")
                continue
            try:
                listed = {v["binary-id"] for v in json.loads(r.stdout)["rust-binaries"].values()}
            except (ValueError, KeyError):
                problems.append(f"`cargo nextest list -p {pkg} --profile {tier}` printed unparseable JSON")
                continue
            dflt = sets.get(pkg, {}).get("default")
            for e in entries:
                if e["target"] not in targets or pkg_of(e["target"]) != pkg or e["tier"] != tier or e.get("disposition"):
                    continue
                if dflt is None or tier not in dflt["tiers"]:
                    continue
                if not set(targets[e["target"]]) <= closure(feats.get(pkg, {}), dflt.get("features") or [], bool(dflt.get("no_default_features"))):
                    continue  # not built under the default set: nextest cannot list it there
                if e["target"] not in listed:
                    problems.append(f"nextest profile `{tier}` does not list registered target {e['target']} (verified by cargo nextest)")


# ---- M-check planning (issue #4259, task 4.1; D5 as amended by Q71) ------------------------------------
# One CI job per declared feature set. `default` runs the whole workspace; any other set runs, per package,
# ONLY the targets whose compiled sources its features change (Q63). Both are DERIVED here from the registry,
# `cargo metadata` and the sources, so .github/workflows/medium.yml keeps no list of binaries.
PLAN_TIERS = ("medium", "small")  # run order; `large` never runs in the M check
# cqlite-py is a PyO3 extension-module cdylib: its test binary cannot link libpython under cargo, the same
# reason agent-gate.sh never runs `cargo test -p cqlite-py`. Its tests run in the python lane (maturin + pytest).
PLAN_WORKSPACE_ARGS = ["--workspace", "--exclude", "cqlite-py"]
MOD_RE = re.compile(r'(?:#\[path\s*=\s*"([^"]+)"\]\s*(?:#\[[^\]]*\]\s*)*)?^[ \t]*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', re.M)
INCLUDE_RE = re.compile(r'include!\(\s*"([^"]+\.rs)"\s*\)')


def plan_set_names(sets):
    """Feature-set names the M check runs: those any package runs in small or medium."""
    names = {n for by in sets.values() for n, d in by.items() if set(d["tiers"]) & set(PLAN_TIERS)}
    return sorted(names, key=lambda n: (n != "default", n))


def read_code(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return "".join(line for line in fh if not line.lstrip().startswith("//"))
    except UnicodeDecodeError:
        raise ValueError(f"{path} is not UTF-8 text") from None


def target_sources(src_path, kinds, manifest_dir):
    """-> (files, complete). lib/bin: every .rs under src/. Others: the crate root plus its `mod` tree."""
    if not set(kinds) & {"test", "example", "bench"}:
        top = os.path.join(manifest_dir, "src")
        if not os.path.isdir(top):
            top = os.path.dirname(src_path)
        return sorted(os.path.join(d, f) for d, _, fs in os.walk(top) for f in fs if f.endswith(".rs")), True
    files, todo, complete = [], [(src_path, True)], True
    while todo:
        path, is_root = todo.pop()
        if path in files:
            continue
        if not os.path.isfile(path):
            complete = False
            continue
        files.append(path)
        code, here = read_code(path), os.path.dirname(path)
        stem = os.path.splitext(os.path.basename(path))[0]
        base = here if is_root or stem == "mod" else os.path.join(here, stem)
        for explicit, name in MOD_RE.findall(code):
            if explicit:
                todo.append((os.path.normpath(os.path.join(here, explicit)), True))
                continue
            flat, nested = os.path.join(base, name + ".rs"), os.path.join(base, name, "mod.rs")
            todo.append((flat if os.path.isfile(flat) else nested, False))
        todo += [(os.path.normpath(os.path.join(here, inc)), False) for inc in INCLUDE_RE.findall(code)]
    return files, complete


# The M check runs on ubuntu-24.04 x86_64.
HOST_CFG = {'target_os="linux"': True, 'target_os="macos"': False, 'target_os="windows"': False,
            'target_arch="x86_64"': True, 'target_arch="aarch64"': False, "unix": True, "windows": False, "test": True}
def split_args(text):
    parts, depth, cur = [], 0, ""
    for ch in text:
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += ch
    return [p for p in parts + [cur] if p.strip()]


def evaluate(expr, enabled):
    """-> True, False, or None when the predicate is not understood."""
    expr = expr.strip()
    m = re.match(r"^(all|any|not)\s*\((.*)\)$", expr, re.S)
    if m:
        values = [evaluate(p, enabled) for p in split_args(m[2])]
        if m[1] == "not":
            return None if len(values) != 1 or values[0] is None else not values[0]
        decisive = m[1] == "any"
        if decisive in values:
            return decisive
        return None if None in values else not decisive
    m = re.match(r'^feature\s*=\s*"([^"]+)"$', expr)
    if m:
        return m[1] in enabled
    return HOST_CFG.get(re.sub(r"\s", "", expr))


def names_a_feature(files, features):
    if not features:
        return False
    site = re.compile(r'feature\s*=\s*"(?:%s)"' % "|".join(re.escape(f) for f in sorted(features)))
    return any(site.search(read_code(p)) for p in files)


# (package, set) whose planned run compiles a shape the full gate already builds with `-D warnings`: clippy's
# read-only CLI pass, legacy-heuristics, feature-iso-delta-scan. Any other run must not deny, or the M check could
# go red on code the gate accepts. cqlite-core `minimal` and `parquet` are denied by the gate on the lib only; the
# workflow covers those with the minimal-build lane and a `--lib --no-run` step.
GATE_DENIES_WARNINGS = {("cqlite-cli", "minimal"), ("cqlite-core", "legacy-heuristics"), ("cqlite-core", "delta-scan")}


CFG_RE = re.compile(r"\bcfg(_attr|!)?\s*\(")


def switched_in(files, off, enabled, base):
    """Can turning `off` features OFF make these sources compile or take anything the default build does not?

    A plain `cfg(..)` counts only when it holds under the set and not under default (`not(..)`): code that only
    disappears gives this set nothing to run. `cfg!`/`cfg_attr` choose between two behaviours, so any change counts.
    A predicate that is not understood, or a feature named outside one, counts too."""
    if not off:
        return False
    named = re.compile(r'feature\s*=\s*"(?:%s)"' % "|".join(re.escape(f) for f in sorted(off)))
    for path in files:
        code, spans = read_code(path), []
        for m in CFG_RE.finditer(code):
            i, depth = m.end(), 1
            while depth and i < len(code):
                depth += {"(": 1, ")": -1}.get(code[i], 0)
                i += 1
            pred = code[m.end():i - 1]
            if m[1] == "_attr":
                pred = (split_args(pred) or [""])[0]
            spans.append((m.end(), m.end() + len(pred)))
            if not named.search(pred):
                continue
            now, before = evaluate(pred, enabled), evaluate(pred, base)
            if now is None or before is None or (now != before and (m[1] or now)):
                return True
        if any(not any(a <= hit.start() < b for a, b in spans) for hit in named.finditer(code)):
            return True
    return False


def plan_set(meta, sets, entries, name, problems, notes):
    """-> [(tier, [cargo selection args])] for one feature set, in run order."""
    if name not in plan_set_names(sets):
        problems.append(f"no package runs a feature set named `{name}` in {' or '.join(PLAN_TIERS)}")
        return []
    if name == "default":
        declared = {t for by in sets.values() for t in by.get(name, {}).get("tiers", [])}
        return [(t, list(PLAN_WORKSPACE_ARGS)) for t in PLAN_TIERS if t in declared]
    by_target = {}
    for e in entries:
        if not e.get("disposition") and e["tier"] in PLAN_TIERS:
            by_target.setdefault(e["target"], []).append(e)
    runs = []
    for p in sorted(meta["packages"], key=lambda p: p["name"]):
        d = sets.get(p["name"], {}).get(name)
        if p["id"] not in meta["workspace_members"] or d is None or not set(d["tiers"]) & set(PLAN_TIERS):
            continue
        feats, no_default = d.get("features") or [], bool(d.get("no_default_features"))
        enabled = closure(p["features"], feats, no_default)
        base = closure(p["features"], [], False)
        # A set that turns features ON selects what names them, plus what its OFF features (no_default_features)
        # switch in. A set that only turns features off is about what went away, so there every naming counts.
        on, off = enabled - base - {"default"}, base - enabled - {"default"}
        changed = on or off
        flags = ["-p", p["name"]] + (["--no-default-features"] if no_default else []) + (["--features", ",".join(feats)] if feats else [])
        picked = {}
        for t in p["targets"]:
            tid = target_id(p["name"], t) if t.get("test", False) else None
            required = set(t.get("required-features") or [])
            if tid not in by_target or not required <= enabled:
                continue
            tiers = {e["tier"] for e in by_target[tid] if name in e.get("feature_sets", [name]) and e["tier"] in d["tiers"]}
            if not tiers:
                continue
            files, complete = target_sources(t["src_path"], t["kind"], os.path.dirname(p["manifest_path"]))
            if not complete:
                notes.append(f"{tid}: module tree not fully resolved; selected rather than assumed unchanged")
            if complete and not (required & changed) and not names_a_feature(files, changed) \
                    and not (on and switched_in(files, off, enabled, base)):
                continue
            kind, _, leaf = tid.partition("::")[2].rpartition("/")
            selector = ["--lib"] if not leaf else [f"--{kind or 'test'}", leaf]
            for tier in tiers:
                picked.setdefault(tier, []).extend(selector)
        runs += [(tier, flags + picked[tier]) for tier in PLAN_TIERS if tier in picked]
    if not runs:
        problems.append(f"feature set `{name}` selects no target: an M job for it would test nothing")
    return runs


def emit_plan(meta, sets, entries, a, problems):
    """`--list-sets` prints the workflow matrix as JSON; `--plan-set` prints `<tier>\t<cargo args>` lines."""
    notes, runs = [], []
    if a.list_sets:
        names = plan_set_names(sets)
        if "default" not in names:
            problems.append("the registry declares no `default` feature set")
        include = [{"set": n, "datasets": any("medium" in by[n]["tiers"] for by in sets.values() if n in by)} for n in names]
    else:
        try:
            runs = plan_set(meta, sets, entries, a.plan_set, problems, notes)
        except (OSError, ValueError) as e:
            problems.append(f"cannot plan `{a.plan_set}`: {e}")
    for note in notes:
        print(f"test-tiers: plan: {note}", file=sys.stderr)
    if problems:
        for p in problems:
            print(f"test-tiers: FAIL: {p}", file=sys.stderr)
        return 1
    if a.list_sets:
        print(json.dumps({"include": include}, separators=(",", ":")))
    for tier, args in runs:
        package = args[args.index("-p") + 1] if "-p" in args else None
        deny = "deny" if (package, a.plan_set) in GATE_DENIES_WARNINGS else "-"
        print(f"{tier}\t{' '.join(args)}\t{deny}")
    return 0


BUDGETS_REL = "scripts/ci/test-budgets.yml"
DURATION_KEYS = ("small_test_max_seconds", "nonlarge_test_max_seconds", "nonlarge_binary_max_seconds")


def load_duration_thresholds(path, problems):
    """-> {key: float seconds} from the `durations:` block of the budgets file (phase 3 adds the budgets)."""
    try:
        with open(path) as fh:
            doc = yaml.safe_load(fh)
    except OSError as e:
        problems.append(f"cannot read the thresholds file {path}: {e.strerror}")
        return {}
    except yaml.YAMLError:
        problems.append(f"{path} is not valid YAML")
        return {}
    d = doc.get("durations") if isinstance(doc, dict) else None
    if not isinstance(d, dict):
        problems.append(f"{path}: needs a `durations:` mapping with {', '.join(DURATION_KEYS)}")
        return {}
    n0 = len(problems)
    for k in sorted(set(d) - set(DURATION_KEYS), key=str):
        problems.append(f"{path}: unknown durations key {k!r} (valid: {', '.join(DURATION_KEYS)})")
    out = {}
    for k in DURATION_KEYS:
        v = d.get(k)
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not v > 0:
            problems.append(f"{path}: durations.{k} must be a finite positive number of seconds, got {v!r}")
        else:
            out[k] = float(v)
    # A partial or invalid mapping yields NO thresholds (and the problems above FAIL the run): a half-checked
    # duration verdict is not a verdict.
    return out if len(problems) == n0 else {}


def read_junit(path, problems):
    """-> [(binary_id, test_name, seconds)] from one nextest JUnit file; an empty file is zero tests."""
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except OSError as e:
        problems.append(f"cannot read JUnit file {path}: {e.strerror}")
        return []
    if not data.strip():
        return []
    try:
        root = ET.fromstring(data)
    except ET.ParseError as e:
        problems.append(f"malformed JUnit file {path}: {e}")
        return []
    if root.tag not in ("testsuites", "testsuite"):
        problems.append(f"malformed JUnit file {path}: the root element must be <testsuites> or <testsuite>, got <{root.tag}>")
        return []
    rows = []
    for ts in root.iter("testsuite"):
        for tc in ts.iter("testcase"):
            try:
                secs = float(tc.get("time", ""))
            except ValueError:
                secs = math.nan
            if not math.isfinite(secs) or secs < 0:
                problems.append(f"malformed JUnit file {path}: testcase {tc.get('name')!r} has no finite non-negative `time` (got {tc.get('time')!r})")
                continue
            rows.append((tc.get("classname") or ts.get("name") or "?", tc.get("name") or "?", secs))
    return rows


def check_durations(junit_paths, registry, budgets, strict):
    problems, breaches, unregistered = [], [], set()
    sets, raw = load_registry(registry, problems)
    entries = validate_entries(raw, problems)
    th = load_duration_thresholds(budgets, problems)
    # A target can legitimately carry entries in DIFFERENT tiers (disjoint `feature_sets`); a JUnit file does not
    # say which set it ran, so the verdict uses the STRICTEST registered tier (small < medium < large),
    # deterministic and never more lenient than any entry.
    rank = {t: i for i, t in enumerate(TIERS)}
    tier_of = {}
    for e in entries:
        cur = tier_of.get(e["target"])
        if cur is None or rank[e["tier"]] < rank[cur]:
            tier_of[e["target"]] = e["tier"]
    ntests, nbin = 0, 0
    for jp in junit_paths:
        rows = read_junit(jp, problems)
        ntests += len(rows)
        totals = {}
        for binary, name, secs in rows:
            tier = tier_of.get(binary)
            if tier is None:
                unregistered.add(binary)
            totals[binary] = totals.get(binary, 0.0) + secs
            if tier == "large" or not th:
                continue
            if tier == "small" and secs > th["small_test_max_seconds"]:
                breaches.append(f"small test {binary} {name} took {secs:.3f}s > {th['small_test_max_seconds']:g}s (registered tier: small; {jp})")
            elif secs > th["nonlarge_test_max_seconds"]:
                breaches.append(f"non-large test {binary} {name} took {secs:.3f}s > {th['nonlarge_test_max_seconds']:g}s (registered tier: {tier or 'unregistered'}; {jp})")
        nbin += len(totals)
        for binary, tot in sorted(totals.items()):
            if tier_of.get(binary) != "large" and th and tot > th["nonlarge_binary_max_seconds"]:
                breaches.append(f"non-large binary {binary} totals {tot:.3f}s serial > {th['nonlarge_binary_max_seconds']:g}s (registered tier: {tier_of.get(binary) or 'unregistered'}; {jp})")
    if strict and ntests == 0 and not problems:
        problems.append("--strict: the JUnit input held zero tests; a duration verdict that measured nothing is not a verdict")
    for p in problems:
        print(f"duration: FAIL: {p}")
    for b in breaches:
        print(f"duration: BREACH {b}")
    if unregistered:
        print(f"duration: {len(unregistered)} binary id(s) in the JUnit input are not in the registry (checked as non-large): {', '.join(sorted(unregistered)[:10])}")
    print(f"duration: {ntests} tests in {nbin} binaries across {len(junit_paths)} JUnit file(s) RECOGNISED")
    print(f"duration: {len(breaches)} breach(es) RECOGNISED" + (" (ADVISORY: not failing until phase 2 moves them; --strict fails)" if breaches and not strict else ""))
    if problems:
        return 1
    return 1 if (strict and breaches) else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    root = repo_root()
    ap.add_argument("--registry", default=os.path.join(root, "test-data/test-tiers.yml"))
    ap.add_argument("--nextest", default=os.path.join(root, ".config/nextest.toml"))
    ap.add_argument("--metadata", help="cargo metadata JSON file (default: run `cargo metadata --no-deps`)")
    ap.add_argument("--write", action="store_true", help="regenerate the nextest profile block from the registry")
    ap.add_argument("--verify-nextest", action="store_true",
                    help="opt-in (BUILDS test binaries): ask `cargo nextest list` whether each tier profile lists the registered targets of --verify-package")
    ap.add_argument("--verify-package", action="append", default=[], help="package to verify with --verify-nextest (repeatable)")
    ap.add_argument("--list-sets", action="store_true", help="print the M check's feature-set matrix as JSON")
    ap.add_argument("--plan-set", metavar="SET", help="print the `<tier>TAB<cargo args>TAB<deny|->` runs of one feature set")
    ap.add_argument("--durations", nargs="+", metavar="JUNIT_XML", help="duration mode (task 1.3): check nextest JUnit file(s); advisory unless --strict")
    ap.add_argument("--strict", action="store_true", help="with --durations: breaches (and a zero-test input) FAIL")
    ap.add_argument("--budgets", default=os.path.join(root, BUDGETS_REL), help="thresholds file for --durations")
    a = ap.parse_args()
    if a.list_sets and a.plan_set is not None:
        print("test-tiers: FAIL: --plan-set cannot be combined with --list-sets")
        return 2
    if a.durations:
        return check_durations(a.durations, a.registry, a.budgets, a.strict)
    if a.strict:
        print("test-tiers: FAIL: --strict only applies to --durations")
        return 2
    try:
        today = datetime.date.fromisoformat(os.environ["TEST_TIERS_TODAY"]) if os.environ.get("TEST_TIERS_TODAY") else datetime.date.today()
    except ValueError:
        print("test-tiers: FAIL: TEST_TIERS_TODAY is not YYYY-MM-DD")
        return 2
    if a.metadata:
        try:
            with open(a.metadata) as fh:
                meta = json.load(fh)
        except (OSError, ValueError) as e:
            print(f"test-tiers: FAIL: cannot read cargo metadata file {a.metadata}: {e}")
            return 2
    else:
        try:
            r = subprocess.run(["cargo", "metadata", "--no-deps", "--locked", "--format-version", "1"], cwd=root, capture_output=True, text=True)
        except OSError as e:
            print(f"test-tiers: FAIL: cannot run cargo: {e}")
            return 2
        if r.returncode != 0:
            print("test-tiers: FAIL: `cargo metadata --no-deps --locked` failed: " + (r.stderr.strip().splitlines() or ["no stderr"])[-1])
            return 2
        try:
            meta = json.loads(r.stdout)
        except ValueError:
            print("test-tiers: FAIL: `cargo metadata` printed unparseable JSON")
            return 2
    problems = []
    targets, feats = enumerate_targets(meta, problems)
    sets, raw = load_registry(a.registry, problems)
    entries = validate_entries(raw, problems)
    if a.list_sets or a.plan_set is not None:
        return emit_plan(meta, sets, entries, a, problems)
    check_expiry(entries, today, problems)
    cne_targets, covered = check(targets, feats, sets, entries, problems)

    block, sel = profile_block(entries)
    try:
        with open(a.nextest) as fh:
            text = fh.read()
    except OSError as e:
        print(f"test-tiers: FAIL: cannot read {a.nextest}: {e.strerror}")
        return 2
    span = marker_span(text)
    if a.write:
        # ANY problem (schema, stale/unregistered/duplicate, expired quarantine, metadata) refuses: a profile
        # block generated from an inconsistent registry would bless the inconsistency.
        refuse = list(problems)
        if isinstance(span, str) and (text.count(BEGIN) or text.count(END)):
            refuse.append(f"{a.nextest}: {span}")
        if isinstance(span, str) and outside_profiles(text):
            refuse.append(f"profile(s) {outside_profiles(text)} already defined in {a.nextest} outside the generated markers; writing would create duplicate tables (move or delete them)")
        if refuse:
            for p in refuse:
                print(f"test-tiers: FAIL: {p}")
            print("test-tiers: FAIL: refusing --write: fix the problems above first; nextest.toml is untouched")
            return 1
        if isinstance(span, str):
            new = text.rstrip("\n") + "\n\n" + block
        else:
            new = text[:span[0]] + block + text[span[1]:]
        with open(a.nextest, "w") as fh:
            fh.write(new)
        print(f"test-tiers: wrote profiles small/medium/large to {a.nextest}")
    else:
        regen = "run: python3 scripts/ci/check_test_tiers.py --write"
        if isinstance(span, str):
            problems.append(f"{a.nextest}: generated profile block: {span}; {regen}")
        else:
            if text[span[0]:span[1]] != block:
                got = set(re.findall(r"binary_id\(=([^)]+)\)", text[span[0]:span[1]]))
                want = {x for v in sel.values() for x in v}
                problems.append(f"nextest generated profile block differs from the registry (byte-for-byte; selected by no profile: {sorted(want - got)[:5]}; selected but unregistered: {sorted(got - want)[:5]}); {regen}")
            rest = text[:span[0]] + text[span[1]:]
            if outside_profiles(rest):
                problems.append(f"profile(s) {outside_profiles(rest)} defined outside the generated markers; delete them")
        if a.verify_nextest:
            verify_nextest(entries, targets, feats, sets, a.verify_package, problems)

    counts = {t: len({e["target"] for e in entries if e["tier"] == t}) for t in TIERS}
    nq = len([e for e in entries if e.get("disposition") == "quarantined"])
    npv = len([e for e in entries if e.get("provisional")])
    for p in problems:
        print(f"test-tiers: FAIL: {p}")
    # compiled-not-executed (non-failing): declared features no tier's matrix enables
    for crate in sorted(feats):
        if crate not in sets:
            continue
        miss = sorted(f for f in feats[crate] if f != "default" and f not in covered.get(crate, set()))
        if miss:
            print(f"test-tiers: compiled-not-executed features {crate}: {len(miss)} not enabled by any tier's matrix: {', '.join(miss)}")
    names = [f"{t}({tier})" for t, tier, _ in cne_targets]
    more = f", +{len(names) - 40} more" if len(names) > 40 else ""
    print(f"test-tiers: compiled-not-executed targets: {len(cne_targets)} registered target(s) compile under none of their tier's feature sets" + (": " + ", ".join(names[:40]) + more if names else ""))
    print(f"test-tiers: {len(targets)} test targets in {len(feats)} workspace packages enumerated from cargo metadata; "
          + ", ".join(f"{t}: {counts[t]} RECOGNISED" for t in TIERS)
          + f"; {nq} quarantined, {npv} provisional; {len(problems)} problems")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
