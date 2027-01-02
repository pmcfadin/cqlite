#!/usr/bin/env bash
# Regression test for issue #1338: the agent-gate `parity-report` component must
# catch a stale committed parity report (docs/reports/cassandra-test-parity.md)
# before push, and must SKIP — never silently PASS — when the cassandra-parity
# tool or the manifest is unavailable.
#
# It drives the real gate via `agent-gate.sh --only parity-report` and asserts the
# three outcomes from the SUMMARY block:
#   SKIP - manifest (or tool crate) absent          -> `parity-report: SKIP`
#   PASS - committed report matches a fresh render   -> `parity-report: PASS`
#   FAIL - manifest changed without regenerating     -> `parity-report: FAIL`,
#          the tool output contains the genuine STALE render-mismatch marker, and
#          the gate output names docs/reports/cassandra-test-parity.md
#
# Docker/dataset-free. The SKIP case needs no cargo; the PASS/FAIL cases render the
# manifest with `cassandra-parity report --check` (one small crate, reused from the
# gate's own build cache). If cargo is unavailable they are reported as INFO/SKIP
# rather than failing, mirroring the component's own SKIP-awareness.
#
# Run standalone:   bash scripts/tests/test_agent_gate_parity_report.sh
# Or via the gate:  scripts/agent-gate.sh runs it inside the `tooling-tests` component.
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib/offline-baseline.bash"   # nested gates read main from this checkout (#4620)

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
GATE="$SCRIPT_DIR/../agent-gate.sh"
# #2751 defense-in-depth: this self-test drives nested `agent-gate.sh --only
# parity-report` runs. Each case below pins its own AGENT_GATE_SUMMARY_FILE, but
# scrub any inherited value up front so a standalone run can never clobber the
# caller's summary file (the tooling-tests component scrubs it too).
unset AGENT_GATE_SUMMARY_FILE
REPO_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)
# The manifest the PASS/FAIL render cases use. Env-overridable (matching the
# parity-report component's own `${PARITY_REPORT_MANIFEST:-...}`, agent-gate.sh) so a
# caller can point it at a nonexistent path to force the fast no-cargo SKIP path — used
# by test_agent_gate_nested_isolation.sh's concurrency probe to exercise the per-run
# fixture create+trap-rm cheaply, without cargo-backed nested gates (#2874 review).
MANIFEST="${PARITY_REPORT_MANIFEST:-$REPO_ROOT/test-data/cassandra-parity-manifest.yml}"
REPORT_REL="docs/reports/cassandra-test-parity.md"
# The FAIL case's mutated manifest MUST live at <repo-root>/test-data/<file> so
# the tool's repo_root() = manifest.canonicalize().parent().parent() resolves to the
# real repo and lint's file-existence checks pass — only then does --check reach the
# genuine STALE render-mismatch path instead of bailing on lint errors (#1338). A
# mktemp DIR path would fail lint identically to a real staleness and let the FAIL
# case pass for the wrong reason, so it must stay under test-data/.
# #2874: PER-RUN unique name (mktemp, terminal XXXXXX — macOS-safe) instead of a
# FIXED `.tmp-parity-manifest-mutated.yml`. The fixed name was a cross-lane delete
# race: two concurrent lanes running this self-test in one checkout shared the file,
# and one lane's EXIT trap `rm`'d the other's live fixture (a residual #2874 kill
# surface). The trap below removes ONLY this run's file. It is removed on exit (even
# on failure) so it never pollutes the working tree.
MUT=$(mktemp "$REPO_ROOT/test-data/.tmp-parity-manifest-mutated.XXXXXX")

PASS=0
FAIL=0
ok()  { printf 'ok   - %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf 'FAIL - %s\n' "$1"; FAIL=$((FAIL + 1)); }
inf() { printf 'info - %s\n' "$1"; }

tmp=$(mktemp -d "${TMPDIR:-/tmp}/agent-gate-parity.XXXXXX")
trap 'rm -rf "$tmp"; rm -f "$MUT"' EXIT INT TERM

# parity_status <summary-file>: print the component's status token (PASS/FAIL/SKIP)
# from the SUMMARY block, or empty if absent.
parity_status() {
  sed -n '/^parity-report:[[:space:]]*\([A-Z]*\).*/{s/^parity-report:[[:space:]]*\([A-Z]*\).*/\1/p;q;}' "$1"
}

# --- Outcome 1: SKIP when the manifest is absent (no cargo needed). -----------
sum="$tmp/skip.txt"; log="$tmp/skip.log"
AGENT_GATE_SUMMARY_FILE="$sum" PARITY_REPORT_MANIFEST="$tmp/does-not-exist.yml" \
  bash "$GATE" --only parity-report >"$log" 2>&1
if [ "$(parity_status "$sum")" = "SKIP" ]; then
  ok "manifest-absent -> parity-report SKIP"
else
  bad "manifest-absent: expected SKIP, got '$(parity_status "$sum")'"
  echo "------- summary -------"; cat "$sum"; echo "-----------------------"
fi

# Also SKIP when the tool crate dir is absent.
sum="$tmp/skip-tool.txt"
AGENT_GATE_SUMMARY_FILE="$sum" PARITY_REPORT_TOOL_DIR="$tmp/no-tool" \
  bash "$GATE" --only parity-report >/dev/null 2>&1
if [ "$(parity_status "$sum")" = "SKIP" ]; then
  ok "tool-crate-absent -> parity-report SKIP"
else
  bad "tool-crate-absent: expected SKIP, got '$(parity_status "$sum")'"
fi

# The PASS/FAIL cases render the manifest, which needs cargo + the manifest.
if ! command -v cargo >/dev/null 2>&1 || [ ! -f "$MANIFEST" ]; then
  inf "cargo or manifest unavailable; skipping PASS/FAIL render cases (component is SKIP-aware here)"
  echo "----"; echo "passed: $PASS  failed: $FAIL"; [ "$FAIL" -eq 0 ]; exit $?
fi

# --- Outcome 2: PASS when the committed report matches a fresh render. ---------
# Uses the real manifest + committed report (in sync on this branch).
sum="$tmp/pass.txt"; log="$tmp/pass.log"
AGENT_GATE_SUMMARY_FILE="$sum" \
  bash "$GATE" --only parity-report >"$log" 2>&1
if [ "$(parity_status "$sum")" = "PASS" ]; then
  ok "report-in-sync -> parity-report PASS"
else
  bad "report-in-sync: expected PASS, got '$(parity_status "$sum")'"
  echo "------- gate output -------"; tail -30 "$log"; echo "---------------------------"
fi

# --- Outcome 3: FAIL when the manifest changed without regenerating the report.
# Render a MUTATED manifest against the (unchanged) committed report: the fresh
# render no longer matches the committed report -> --check prints "STALE" and exits
# nonzero. We mutate a rendered field (cassandra_source.repo appears in the report
# header), keeping the YAML valid. The mutated manifest lives at a real repo-layout
# path ($MUT under test-data/) so the tool's repo_root() resolves correctly and lint
# passes — otherwise --check would bail on lint errors BEFORE rendering and this case
# would (wrongly) observe FAIL without ever exercising the STALE path. --output stays
# the canonical committed report, which --check only READS, so the tree is unmodified.
# Match the cassandra_source.repo by KEY, not by its current value, so a
# routine edit does not silently turn this into a no-op (which would make
# the FAIL case unexercised and hard-FAIL the whole gate for an unrelated reason).
# roborev finding (#1338): value-coupled `sed` on `cassandra-5.0.2` was brittle.
# `repo` rather than `ref` (#4482): every scenario's evidence version/sha must match a
# declared pin, so mutating `ref`/`sha` made the manifest fail LINT before it rendered.
sed -E 's#^(  repo: ).*#\1https://github.com/apache/cassandra-staleness-probe#' "$MANIFEST" >"$MUT"
if cmp -s "$MANIFEST" "$MUT"; then
  bad "could not mutate manifest copy (cassandra_source.repo not found); FAIL case not exercised"
else
  sum="$tmp/fail.txt"; log="$tmp/fail.log"
  AGENT_GATE_SUMMARY_FILE="$sum" PARITY_REPORT_MANIFEST="$MUT" \
    bash "$GATE" --only parity-report >"$log" 2>&1
  if [ "$(parity_status "$sum")" = "FAIL" ]; then
    ok "manifest-changed-without-regen -> parity-report FAIL"
  else
    bad "manifest-changed-without-regen: expected FAIL, got '$(parity_status "$sum")'"
    echo "------- gate output -------"; tail -30 "$log"; echo "---------------------------"
  fi
  # Strengthen the assertion so this can't pass for the wrong reason (e.g. a lint
  # bail): the captured tool output must contain the genuine render-mismatch marker
  # STALE, proving the render/compare path actually ran and detected drift.
  if grep -q 'STALE' "$log"; then
    ok "FAIL case output contains the genuine STALE render-mismatch marker"
  else
    bad "FAIL case did not emit STALE (render/compare path not exercised — likely a manifest lint bail)"
    echo "------- gate output -------"; tail -30 "$log"; echo "---------------------------"
  fi
  if grep -q "$REPORT_REL" "$log"; then
    ok "FAIL output names $REPORT_REL"
  else
    bad "FAIL output does not name $REPORT_REL"
  fi
  # The committed report must be untouched by a --check run.
  if git -C "$REPO_ROOT" diff --quiet -- "$REPORT_REL" 2>/dev/null; then
    ok "committed report unchanged by the FAIL-case --check run"
  else
    bad "committed report was modified by a --check run (must be read-only)"
  fi
fi
rm -f "$MUT"

echo "----"
echo "passed: $PASS  failed: $FAIL"
[ "$FAIL" -eq 0 ]
