#!/usr/bin/env bash
# PROVENANCE regression test for the #2926 tree-integrity guard — the THIRD tree suite.
#
# WHY THIS FILE EXISTS (#2926 review J1/J2/J3). Review H2 established the contract that a
# block published because the tree MUTATED mid-run must name the identity the run actually
# EXECUTED against (`commit:` = the VERIFIED START, labelled) and carry the post-mutation
# reading on its own labelled `tree-end:` line. That fix was applied to ONE of the guard's
# THREE mutation-detection paths — the component boundary. The TERMINAL path (which
# dominates `--lite`, `--delta` and the full gate's whole post-last-boundary window) and the
# SIDE-lane MARKER path both kept stamping an UNLABELLED post-mutation sha: the exact defect
# H2 exists to prevent, on the paths a reader is most likely to meet it. Nothing caught it
# because the existing terminal case asserted only "did not certify" and never looked at the
# `commit:` line.
#
# So this suite is organised around the property, not the path: EVERY detection path is
# asserted to publish the SAME two labels, and the labelling is pinned to a SINGLE
# assignment site in the gate (phase D) so a FOURTH path cannot diverge again the way the
# third one did. It also covers the two smaller findings that share the "a hand-maintained
# list silently stops covering the code" shape:
#   J2 — the boundary block's component table iterated the FULL gate's COMPONENTS, which
#        does not contain `scoped-tests`, the component --lite/--delta spend their time in;
#   J3 — only the summary file was carved out of the digest, so a caller redirecting the
#        run's own stdout to a non-ignored in-repo path made the gate trip on its own output.
#
# Split from scripts/tests/test_agent_gate_tree_integrity.sh (already ~1870 lines) to keep
# both near the campsite-rule size target — see #1135. Hermetic: every fixture lives under
# one per-run `mktemp -d …XXXXXX`; no network; no repo write outside that namespace; NO
# assertion references elapsed time (#2642).
#
# Run standalone:   bash scripts/tests/test_agent_gate_tree_provenance.sh
# Or via the gate:  scripts/agent-gate.sh runs it inside the `tooling-tests` component.
set -uo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
GATE="$SCRIPT_DIR/../agent-gate.sh"

# Never inherit a caller's summary path / parent marker (#2751/#2874 discipline).
unset AGENT_GATE_SUMMARY_FILE
unset AGENT_GATE_PARENT_RUN_ID

PASS=0
FAIL=0
ok()  { printf 'ok   - %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf 'FAIL - %s\n' "$1"; FAIL=$((FAIL + 1)); }

# FAIL-CLOSED before anything is derived from it: an unchecked `mktemp -d` leaves
# `tmp` EMPTY, after which every child path becomes root-level and the cleanup trap
# `rm -rf ""` reclaims none of them — and the $TMPDIR export below is one more such
# derivation, which would silently fall back to the ambient /tmp.
tmp=$(mktemp -d "${TMPDIR:-/tmp}/agent-gate-tree-prov.XXXXXX" 2>/dev/null) || tmp=""
if [ -z "$tmp" ] || [ ! -d "$tmp" ]; then
  printf 'FAIL - could not create a scratch dir under %s — refusing to run\n' "${TMPDIR:-/tmp}"
  exit 1
fi
trap 'rm -rf "$tmp"' EXIT INT TERM

# #3637 (roborev job 111 medium 3): every gate this file spawns creates a per-run
# LOG_DIR under ITS $TMPDIR. These runs are TOP-LEVEL (AGENT_GATE_PARENT_RUN_ID is
# unset above) and many of them deliberately end in FAIL — a verdict the gate RETAINS
# BY DESIGN, and that retention is a property this suite must not weaken: a failed
# gate's post-mortem bundle is exactly what an operator needs. So the fix belongs at
# the HARNESS end, as it already does in test_agent_gate_nested_isolation.sh and
# test_agent_gate_delta.sh: retained under the AMBIENT shared temp those bundles are a
# leak this harness owns (measured before this change: 16 per run of this file);
# retained under the harness's own scratch root, the trap above reclaims them.
export TMPDIR="$tmp/tmpdir"
mkdir -p "$TMPDIR" || { printf 'FAIL - could not create the scoped TMPDIR %s\n' "$TMPDIR"; exit 1; }

GIT_ID=(-c user.email=gate@example.invalid -c user.name=gate-selftest)
COMMIT_ENV=(GIT_AUTHOR_NAME=gate GIT_AUTHOR_EMAIL=gate@example.invalid
            GIT_COMMITTER_NAME=gate GIT_COMMITTER_EMAIL=gate@example.invalid)

# The two CONTRACT strings, spelled here exactly as the spec pins them (em dashes are
# literal U+2014). Every path is asserted against these same two constants, so "the paths
# agree" is a property of the test, not something each case restates in its own words.
START_LABEL='(VERIFIED START — the identity this run executed against; the tree MUTATED mid-run, see tree-end: for the post-mutation observation)'
END_LABEL='(POST-MUTATION observation — NOT the identity this run executed against)'

# mkrepo_from <name> <gate-file> -> a FAKE checkout running THAT gate. Copying only the
# gate into <root>/scripts/ makes its `cd "$(dirname "$0")/.."` resolve REPO_ROOT to
# <root>, so every capture, mutation and default summary path stays in this run's namespace.
# Taking the gate as a PARAMETER is what lets a mutant gate be exercised end-to-end.
mkrepo_from() {
  local root="$tmp/$1" gate="$2"
  mkdir -p "$root/scripts"
  cp "$gate" "$root/scripts/agent-gate.sh"
  # The DISPOSABLE-CHECKOUT MARKER (#2926 review B5): the mutating self-test hooks refuse
  # to write into any checkout that does not carry it.
  printf 'disposable fixture for scripts/tests/test_agent_gate_tree_provenance.sh\n' \
                       > "$root/.agent-gate-tree-selftest-fixture"
  printf 'hello\n'     > "$root/README.md"
  printf 'lock v1\n'   > "$root/Cargo.lock"
  printf 'target/\n*.log\n.agent-gate-summary.txt\n.agent-gate-lite-summary.txt\n.agent-gate-delta-summary.txt\n' \
                       > "$root/.gitignore"
  ( cd "$root" && git init -q . && git add -A && git "${GIT_ID[@]}" commit -qm init ) >/dev/null 2>&1
  printf '%s\n' "$root"
}
mkrepo() { mkrepo_from "$1" "$GATE"; }

# A stub `cargo` that always succeeds (nothing compiles) and can create an untracked file
# mid-run, which is how the "the carve-out was not widened" control gets a real mutation.
STUBBIN="$tmp/stubbin"; mkdir -p "$STUBBIN"
cat > "$STUBBIN/cargo" <<'STUB'
#!/usr/bin/env bash
if [ "${1:-}" = fmt ] && [ -n "${FAKE_CARGO_CREATE:-}" ]; then
  mkdir -p "$(dirname "$FAKE_CARGO_CREATE")"
  printf 'created mid-run\n' > "$FAKE_CARGO_CREATE"
fi
# …and the TRACKED-file variant: appending to an existing tracked file is how the
# `lockfile-settled` carve-out is reached (cargo re-resolving a stale lockfile).
if [ "${1:-}" = fmt ] && [ -n "${FAKE_CARGO_MUTATE:-}" ]; then
  printf 'lock v2\n' >> "$FAKE_CARGO_MUTATE"
fi
case "${1:-}" in metadata) printf '{"packages":[],"workspace_members":[],"target_directory":"/tmp"}\n' ;; esac
exit 0
STUB
chmod +x "$STUBBIN/cargo"

# gate_replace_line <src> <dst> <exact-code-line> <replacement> — the MUTANT builder.
# Matches the line with its indentation stripped and re-emits the replacement at the same
# indentation, so a mutant is addressed by its CALL FORM, never by how it is indented (the
# #2926 review F2 vacuity). rc 3 when nothing matched, so a mutant that silently changes
# nothing is reported instead of "proving" whatever the unmutated gate already does.
gate_replace_line() {
  TEST_FROM="$3" TEST_TO="$4" awk '
    { l = $0; sub(/^[[:space:]]+/, "", l) }
    l == ENVIRON["TEST_FROM"] {
      n++
      print substr($0, 1, match($0, /[^[:space:]]/) - 1) ENVIRON["TEST_TO"]
      next
    }
    { print }
    END { if (n == 0) exit 3 }
  ' "$1" > "$2"
}

# summary_field <summary> <line-prefix> -> that line, or empty.
summary_line() { grep -m1 "^$2" "$1" 2>/dev/null; }
short7()  { printf '%.7s' "$1"; }
short12() { printf '%.12s' "$1"; }

# run_selftest <repo> <mode> <summary> <out> [env KEY=VAL …] — drive one detection path.
run_selftest() {
  local repo="$1" mode="$2" sum="$3" out="$4"; shift 4
  ( cd "$repo" && PATH="$STUBBIN:$PATH" env ${1+"$@"} \
      AGENT_GATE_SUMMARY_FILE="$sum" AGENT_GATE_TREE_SELFTEST="$mode" \
      bash "$repo/scripts/agent-gate.sh" >"$out" 2>&1 )
}

# assert_mutation_labels <label> <summary> <start-head> <end-head> — THE shared contract
# check, applied identically to every detection path.
assert_mutation_labels() {
  local label="$1" sum="$2" a="$3" b="$4" missing=""
  local cline eline
  cline=$(summary_line "$sum" 'commit: ')
  eline=$(summary_line "$sum" 'tree-end: ')
  case "$cline" in
    "commit: $(short7 "$a") "*) ;;
    *) missing="${missing:+$missing }commit-names-verified-start" ;;
  esac
  case "$cline" in
    *"$(short7 "$b")"*) missing="${missing:+$missing }commit-NAMES-POST-MUTATION-SHA" ;;
  esac
  case "$cline" in
    *"$START_LABEL") ;;
    *) missing="${missing:+$missing }commit-label" ;;
  esac
  case "$eline" in
    "tree-end: $(short12 "$b") "*) ;;
    *) missing="${missing:+$missing }tree-end-names-post-mutation" ;;
  esac
  case "$eline" in
    *"$END_LABEL") ;;
    *) missing="${missing:+$missing }tree-end-label" ;;
  esac
  grep -q '^RESULT: FAIL' "$sum" 2>/dev/null || missing="${missing:+$missing }RESULT-FAIL"
  if [ -z "$missing" ]; then
    ok "$label: commit: names the VERIFIED START $(short7 "$a") (labelled) and tree-end: the post-mutation $(short12 "$b") (labelled)"
    return 0
  fi
  bad "$label: $missing"
  printf '  commit: %s\n  end:    %s\n' "$cline" "$eline"
  return 1
}

echo "=== phase A (J1): EVERY mutation-detection path labels its provenance ========"

# The three paths, driven through the production self-test hooks, each with a real mid-run
# COMMIT so the start and post-mutation identities genuinely differ:
#   boundary — _assert_tree_integrity at a component boundary (the path H2 fixed)
#   terminal — _tree_finalize's authoritative last capture (the J1 defect)
#   side     — a SIDE-lane marker consumed by _apply_tree_integrity_marker after the drain
#              (the THIRD path, which review J1 did not name and which had the same gap)
r_lbl=$(mkrepo label-repo)
for mode in boundary terminal side; do
  sum="$tmp/label-$mode.txt"; out="$tmp/label-$mode.out"
  before=$( cd "$r_lbl" && git rev-parse HEAD )
  run_selftest "$r_lbl" "$mode" "$sum" "$out" "${COMMIT_ENV[@]}" \
    AGENT_GATE_TREE_SELFTEST_MUTATE=README.md AGENT_GATE_TREE_SELFTEST_COMMIT=1
  after=$( cd "$r_lbl" && git rev-parse HEAD )
  if [ "$before" = "$after" ]; then
    bad "J1/$mode: HEAD did not move — the start-vs-post-mutation distinction was not exercised"
    continue
  fi
  assert_mutation_labels "J1/$mode" "$sum" "$before" "$after"
done

# …and the three blocks agree WORD FOR WORD. Divergent-but-present wording is the failure
# mode a per-path assertion cannot see, and it is what a triager would trip over.
# Compared on the SUFFIX alone (everything from the first ` (` on): the shas, dirty flags
# and digests legitimately differ per run, and the property under test is that the LABEL
# wording does not.
lbl_variants=$(for mode in boundary terminal side; do
                 summary_line "$tmp/label-$mode.txt" 'commit: '   | sed 's/^[^(]* (/(/'
                 summary_line "$tmp/label-$mode.txt" 'tree-end: ' | sed 's/^[^(]* (/(/'
               done | LC_ALL=C sort -u | grep -c .)
if [ "$lbl_variants" = 2 ]; then
  ok "J1: all three detection paths publish the SAME two label strings (2 distinct suffix renderings, not 3+)"
else
  bad "J1: the paths publish $lbl_variants distinct commit:/tree-end: renderings — the labelling has drifted between paths"
  for mode in boundary terminal side; do summary_line "$tmp/label-$mode.txt" 'commit: '; done
fi

# A mutation with NO commit: HEAD does not move, only the digest does. The labels must
# still appear (a same-HEAD content mutation is exactly as uncertifiable), which also
# proves the labelling is not keyed on the sha changing.
sum="$tmp/label-nocommit.txt"; out="$tmp/label-nocommit.out"
run_selftest "$r_lbl" terminal "$sum" "$out" AGENT_GATE_TREE_SELFTEST_MUTATE=README.md
if grep -q "^commit: .*$START_LABEL\$" "$sum" && grep -q "^tree-end: .*$END_LABEL\$" "$sum"; then
  ok "J1: a same-HEAD content mutation at the terminal capture is labelled too (the rule keys on the IDENTITY, not on HEAD moving)"
else
  bad "J1: a digest-only terminal mutation published unlabelled provenance"
  grep -E '^commit:|^tree-end:' "$sum" 2>/dev/null
fi
( cd "$r_lbl" && git checkout -q -- README.md )

# THE CONTROL: an unmutated run must carry NEITHER label — otherwise every assertion above
# is satisfied by a gate that labels unconditionally.
sum="$tmp/label-clean.txt"; out="$tmp/label-clean.out"
run_selftest "$r_lbl" clean "$sum" "$out"
c_head=$( cd "$r_lbl" && git rev-parse HEAD )
if grep -q '^tree-integrity: PASS$' "$sum" \
   && grep -q "^commit: $(short7 "$c_head") " "$sum" \
   && ! grep -q 'VERIFIED START' "$sum" && ! grep -q 'POST-MUTATION' "$sum"; then
  ok "J1 control: an unmutated run names the real current sha with NEITHER label (the labelling is conditional)"
else
  bad "J1 control: the unmutated block is mislabelled or does not name the current sha"
  grep -E '^commit:|^tree-' "$sum" 2>/dev/null
fi

# …and the DISCRIMINATION MUTANT: restore exactly the pre-J1 terminal branch (fail closed
# WITHOUT the shared labelling) and prove the assertion above goes red. This is the defect
# as it actually shipped, reproduced.
mut="$tmp/gate-mutant-terminal-label.sh"
if gate_replace_line "$GATE" "$mut" \
     '_tree_mark_mutation "<terminal>" "$(_tree_fail_reason "$head" "$rendered")"' \
     '_tree_fail_closed "<terminal>" "$(_tree_fail_reason "$head" "$rendered")"'; then
  r_mut=$(mkrepo_from label-mutant-repo "$mut")
  sum="$tmp/label-mutant.txt"; out="$tmp/label-mutant.out"
  before=$( cd "$r_mut" && git rev-parse HEAD )
  run_selftest "$r_mut" terminal "$sum" "$out" "${COMMIT_ENV[@]}" \
    AGENT_GATE_TREE_SELFTEST_MUTATE=README.md AGENT_GATE_TREE_SELFTEST_COMMIT=1
  after=$( cd "$r_mut" && git rev-parse HEAD )
  if [ "$before" = "$after" ]; then
    bad "J1 mutant: HEAD did not move — the mutant case was not exercised"
  # The probe runs in a SUBSHELL: assert_mutation_labels reports through ok/bad, and letting
  # it do so here would add its (expected) failure to this suite's own tally.
  elif ( assert_mutation_labels "J1 mutant (SHOULD FAIL)" "$sum" "$before" "$after" ) >/dev/null 2>&1; then
    bad "J1 mutant: the label assertion STILL PASSES with the pre-fix terminal branch — it cannot fail"
  else
    m_commit=$(summary_line "$sum" 'commit: ')
    case "$m_commit" in
      "commit: $(short7 "$after") "*)
        ok "J1 mutant: the pre-fix terminal branch stamps the UNLABELLED post-mutation sha $(short7 "$after") — the assertion is proved discriminating" ;;
      *)
        ok "J1 mutant: the pre-fix terminal branch fails the label contract (proved discriminating): $m_commit" ;;
    esac
  fi
else
  bad "J1 mutant: the terminal mutation-mark call site was not found — the mutant is vacuous"
fi

# The OVER-labelling near-miss, the mirror image of J1: a capture that could not be
# VALIDATED is fail-closed, but nothing observed a mutation, so the block must NOT claim a
# verified-start/post-mutation split it never saw. (A failing hash tool is how the guard
# reaches that state — see the B1 case in the integrity suite.)
BADHASH="$tmp/badhash"; mkdir -p "$BADHASH"
printf '#!/bin/sh\nexit 3\n' > "$BADHASH/sha256sum"; chmod +x "$BADHASH/sha256sum"
printf '#!/bin/sh\nexit 3\n' > "$BADHASH/shasum";    chmod +x "$BADHASH/shasum"
sum="$tmp/label-badhash.txt"; out="$tmp/label-badhash.out"
( cd "$r_lbl" && PATH="$BADHASH:$STUBBIN:$PATH" env AGENT_GATE_SUMMARY_FILE="$sum" \
    AGENT_GATE_TREE_SELFTEST=terminal AGENT_GATE_TREE_SELFTEST_MUTATE=README.md \
    bash "$r_lbl/scripts/agent-gate.sh" >"$out" 2>&1 ); rc=$?
if [ "$rc" -ne 0 ] && grep -q '^RESULT: FAIL' "$sum" \
   && ! grep -q 'VERIFIED START' "$sum" && ! grep -q 'POST-MUTATION' "$sum"; then
  ok "J1 near-miss: a capture that could not be VALIDATED fails closed WITHOUT claiming a verified-start/post-mutation split (not over-labelled)"
else
  bad "J1 near-miss: the capture-failure block claims a split it never observed (rc=$rc)"
  grep -E '^commit:|^tree-' "$sum" 2>/dev/null
fi
# …and the POSITIVE half of the same contract (#2926 review K4). Asserting only the ABSENCE
# of the two labels leaves the spec's third pinned string — the rendering a capture-failure
# block actually publishes — unverified by construction, the same gap the H2/H5 wording fix
# closed. The spec pins it verbatim: "When no validated terminal capture exists the line
# SHALL read exactly `commit: unverified branch: <branch> dirty: unverified`", so it is
# checked as a WHOLE-LINE equality, exactly the way START_LABEL/END_LABEL are checked above.
#
# Here `<branch>` is `unknown`, and that is the contract too, not a shortcut: the branch NAME
# is read ONCE inside the guarded window (TREE_START_BRANCH, review C1), and a START capture
# that never validated never opened one — naming a branch from a fresh emit-time git call is
# precisely what C1 forbids. The variant below covers `<branch>` carrying a real name.
nm_expect="commit: unverified branch: unknown dirty: unverified"
nm_commit=$(summary_line "$sum" 'commit: ')
if [ "$nm_commit" = "$nm_expect" ]; then
  ok "J1/K4 near-miss: the capture-failure block renders the pinned contract line exactly ('$nm_expect')"
else
  bad "J1/K4 near-miss: the unverified rendering is not the pinned contract line — got '$nm_commit', want '$nm_expect'"
fi

# The variant that exercises the `<branch>` substitution itself: a digest tool that succeeds
# for the START capture and fails for every later one. The start identity is validated (so
# the branch IS read), no mutation is ever observed (so the VERIFIED-START branch of the
# renderer is not taken), and the terminal capture cannot be validated — the exact state the
# pinned line describes, now with a real branch name in it.
ONESHOT="$tmp/oneshot"; mkdir -p "$ONESHOT"
for _tool in sha256sum shasum; do
  { printf '#!/bin/sh\n'
    printf 'n=$(cat "%s/count" 2>/dev/null || echo 0); n=$((n + 1)); printf %%s "$n" > "%s/count"\n' \
      "$ONESHOT" "$ONESHOT"
    printf '[ "$n" -gt 1 ] && exit 3\n'
    printf 'exec %s "$@"\n' "$(command -v "$_tool" 2>/dev/null || echo /bin/false)"
  } > "$ONESHOT/$_tool"
  chmod +x "$ONESHOT/$_tool"
done
printf '0' > "$ONESHOT/count"
sum="$tmp/label-oneshot.txt"; out="$tmp/label-oneshot.out"
os_branch=$( cd "$r_lbl" && git rev-parse --abbrev-ref HEAD 2>/dev/null )
( cd "$r_lbl" && PATH="$ONESHOT:$STUBBIN:$PATH" env AGENT_GATE_SUMMARY_FILE="$sum" \
    AGENT_GATE_TREE_SELFTEST=clean bash "$r_lbl/scripts/agent-gate.sh" >"$out" 2>&1 ); rc=$?
os_expect="commit: unverified branch: $os_branch dirty: unverified"
os_commit=$(summary_line "$sum" 'commit: ')
if [ -n "$os_branch" ] && [ "$os_commit" = "$os_expect" ] && [ "$rc" -ne 0 ] \
   && grep -q '^RESULT: FAIL' "$sum" 2>/dev/null; then
  ok "K4: with a VALIDATED start and an unvalidatable later capture the pinned line carries the real branch ('$os_expect')"
else
  bad "K4: the pinned unverified line did not carry the window's branch — got '$os_commit', want '$os_expect' (rc=$rc)"
fi
( cd "$r_lbl" && git checkout -q -- README.md )

echo "=== phase B (J2): the boundary block's component table covers the RUNNING mode ="

# _tree_mode_components, exercised through the read-only hook in each mode. The full gate's
# COMPONENTS never contains `scoped-tests`; LITE/DELTA are exactly where it runs.
r_mc=$(mkrepo modeset-repo)
mode_components() { # mode_components [gate args…] — the set THIS mode would dispatch
  local mc_out_ mc_rc_
  mc_out_=$( ( cd "$r_mc" && PATH="$STUBBIN:$PATH" env AGENT_GATE_SUMMARY_FILE="$tmp/mc-sentinel.txt" \
      AGENT_GATE_TREE_SELFTEST=mode-components \
      bash "$r_mc/scripts/agent-gate.sh" ${1+"$@"} 2>/dev/null ) ); mc_rc_=$?   # keep the gate's own status
  sed -n '/^tree-selftest: mode-components=/{s/^tree-selftest: mode-components=//p;q;}' <<<"$mc_out_"
  return "$mc_rc_"
}
mc_full=$(mode_components)
mc_lite=$(mode_components --lite)
mc_delta=$(mode_components --delta HEAD --anchor-run-id selftest)
case " $mc_full " in
  *" core-tests "*) case " $mc_full " in
                      *" scoped-tests "*) bad "J2: the FULL set claims scoped-tests, which the full gate does not dispatch" ;;
                      *) ok "J2: the full gate's set is COMPONENTS (core-tests present, scoped-tests absent)" ;;
                    esac ;;
  *) bad "J2: the full gate's component set is not COMPONENTS: '$mc_full'" ;;
esac
if [ "$mc_lite" = "file-size fmt clippy complexity roborev-lints scoped-tests" ]; then
  ok "J2: --lite reports its OWN set, including scoped-tests ($mc_lite)"
else
  bad "J2: --lite's set is '$mc_lite', expected the LITE_COMPONENTS list"
fi
if [ "$mc_delta" = "file-size fmt scoped-tests" ]; then
  ok "J2: --delta reports its OWN set, including scoped-tests ($mc_delta)"
else
  bad "J2: --delta's set is '$mc_delta', expected the DELTA_COMPONENTS list"
fi
# The mutant: hard-wire the lite branch back to COMPONENTS.
mut="$tmp/gate-mutant-modeset.sh"
if gate_replace_line "$GATE" "$mut" 'printf '"'"'%s\n'"'"' "${LITE_COMPONENTS[@]}"' \
                                    'printf '"'"'%s\n'"'"' "${COMPONENTS[@]}"'; then
  r_mcm=$(mkrepo_from modeset-mutant-repo "$mut")
  mcm_raw=$( cd "$r_mcm" && PATH="$STUBBIN:$PATH" env AGENT_GATE_SUMMARY_FILE="$tmp/mcm-sentinel.txt" \
           AGENT_GATE_TREE_SELFTEST=mode-components bash "$r_mcm/scripts/agent-gate.sh" --lite 2>/dev/null ); mcm_rc=$?
  mcm=$(sed -n '/^tree-selftest: mode-components=/{s/^tree-selftest: mode-components=//p;q;}' <<<"$mcm_raw")
  if [ "$mcm_rc" -ne 0 ]; then
    # The pipeline's pipefail status used to cover this; a failing selftest proves nothing.
    bad "J2 mutant: the mode-components selftest exited rc=$mcm_rc, so its output proves nothing"
  else
    case " $mcm " in
      *" scoped-tests "*) bad "J2 mutant: the lite set STILL contains scoped-tests with the pre-fix branch — the check cannot fail" ;;
      *) ok "J2 mutant: hard-wiring the lite branch to COMPONENTS drops scoped-tests (proved discriminating)" ;;
    esac
  fi
else
  bad "J2 mutant: the LITE branch of _tree_mode_components was not found — the mutant is vacuous"
fi

# …and the SWEEP: a component that RECORDED a verdict under a name no static set carries
# must still appear in the table and be counted. The `tree-selftest` hook is exactly such a
# component, so this is asserted on a real recorded verdict rather than a synthetic one.
r_tbl=$(mkrepo table-repo)
sum="$tmp/table-boundary.txt"; out="$tmp/table-boundary.out"
run_selftest "$r_tbl" boundary "$sum" "$out" AGENT_GATE_TREE_SELFTEST_MUTATE=README.md
# FIVE tokens, from two issues that reached the same conclusion independently: #3625 added
# VACUOUS (a PASS whose measured subject count is zero) and #3402 added OPT-OUT (file-size
# under an engaged CQLITE_ALLOW_FILE_GROWTH=1). A hard-coded subset is WRONG wherever it
# appears: it stops SEEING the very rows it does not name.
# Here the consequence is a guard that REDS ON CORRECT INPUT — this assert compares a COUNT of
# printed rows against `components-completed:`, which counts every recorded verdict whatever
# its token, so a grammar knowing four of five UNDERCOUNTS a healthy block. The equality is
# between two counts, so the GRAMMAR, not the fixture, is what has to be complete.
n_rows=$(grep -cE '^[a-z][a-z0-9-]*: +(PASS|FAIL|SKIP|VACUOUS|OPT-OUT) \([0-9]+s\)' "$sum" 2>/dev/null | tr -d ' ')
n_done=$(sed -n '/^components-completed: \([0-9]*\) .*/{s/^components-completed: \([0-9]*\) .*/\1/p;q;}' "$sum")
if grep -qE '^tree-selftest: +PASS \([0-9]+s\)' "$sum"; then
  ok "J2: a recorded verdict whose component no static set names still appears in the table (tree-selftest row present)"
else
  bad "J2: the tree-selftest verdict was dropped from the boundary block's table"
  grep -E '^components-completed:|PASS \(' "$sum" 2>/dev/null
fi
if [ -n "$n_done" ] && [ "$n_done" = "$n_rows" ]; then
  ok "J2: components-completed ($n_done) equals the number of rows the block printed — no undercount"
else
  bad "J2: components-completed is '$n_done' but the block printed $n_rows row(s)"
fi
# #3625 (roborev job 360 finding 2): the boundary block is a MODE, and every mode's
# component rows must carry the SAME two annotations — the #3453 feature matrix and the
# #3625 census — because the whole safety argument of both is "one renderer, so no mode can
# render a block the others do not". This path used to `printf` its rows directly, so a run
# that STOPPED at a boundary emitted a table with neither, and the aggregate `census:` line
# was absent as well. Asserted BEHAVIOURALLY here, on the block a real boundary run emitted,
# because the structural half (in scripts/tests/test_agent_gate_census.sh) cannot see
# whether the call site is reached.
n_annot=$(grep -cE '^[a-z][a-z0-9-]*: +(PASS|FAIL|SKIP|VACUOUS) \([0-9]+s\) +\[.+\]  \{.+\}$' "$sum" 2>/dev/null | tr -d ' ')
if [ "$n_rows" -gt 0 ] && [ "$n_annot" = "$n_rows" ]; then
  ok "J2/#3625: all $n_rows boundary row(s) carry BOTH the feature matrix and the census suffix — the truncated table is the same dialect as a completed one"
else
  bad "J2/#3625: only $n_annot of $n_rows boundary row(s) are fully annotated — this mode renders a block the others do not"
  grep -m5 -E '^[a-z][a-z0-9-]*: +(PASS|FAIL|SKIP|VACUOUS) \(' "$sum" 2>/dev/null
fi
if grep -qE '^census: [0-9]+/[0-9]+ components AFFIRMED a count;.*NON-EXHAUSTIVE' "$sum" 2>/dev/null; then
  ok "J2/#3625: the boundary block carries the aggregate census: line, so a stopped run states what it verified rather than only how far it got"
else
  bad "J2/#3625: the boundary block has no aggregate census: line"
fi
# The mutant: neutralise the sweep's not-yet-printed test so it skips everything.
mut="$tmp/gate-mutant-sweep.sh"
if gate_replace_line "$GATE" "$mut" 'case "$_seen" in *" $_c "*) continue ;; esac' \
                                    'case "$_seen" in *) continue ;; esac'; then
  r_swm=$(mkrepo_from sweep-mutant-repo "$mut")
  sum="$tmp/table-mutant.txt"; out="$tmp/table-mutant.out"
  run_selftest "$r_swm" boundary "$sum" "$out" AGENT_GATE_TREE_SELFTEST_MUTATE=README.md
  if grep -qE '^tree-selftest: +PASS' "$sum"; then
    bad "J2 mutant: the row survives with the sweep disabled — the check cannot fail"
  else
    ok "J2 mutant: disabling the sweep drops the unlisted component's row (proved discriminating)"
  fi
else
  bad "J2 mutant: the sweep guard was not found — the mutant is vacuous"
fi

echo "=== phase B2 (#3402): a boundary row carries the component's STATUS DETAIL ======="
#
# WHY: #3402 makes `file-size` report a non-failing OPT-OUT token whose detail (the engaged
# env var, the count, the grown paths) is the whole disclosure. That detail is appended by
# `_fm_summary_line`, which the BOUNDARY table does not use — it renders result files
# directly. So a boundary block printed `file-size: OPT-OUT (0s)` with the disclosure
# STRIPPED: the invisible opt-out #3402 removes, surviving on the one path where the run is
# already in trouble and a reader most needs to know the ratchet was not enforced.
#
# HOW: the boundary hook fires BEFORE any component runs, so the row is produced by SEEDING
# the pair a real `file-size` run would have written — `<c>.result` and `<c>.status-detail`
# — into the LOG_DIR as it is created. That exercises the REAL sweep, the REAL renderer and
# the REAL `_status_detail` read; only the producer is substituted, which is the same shape
# as this suite's existing `cargo` stub.
seedbin="$tmp/seedbin"; mkdir -p "$seedbin"
seed_real_mktemp=$(command -v mktemp 2>/dev/null)
if [ -z "$seed_real_mktemp" ]; then
  bad "B2: no mktemp on PATH — the boundary-detail path CANNOT be exercised"
  bad "B2: (detail assertion not reached)"
  bad "B2 mutant: (not reached)"
else
  cat > "$seedbin/mktemp" <<SEEDSTUB
#!/usr/bin/env bash
d=\$("$seed_real_mktemp" "\$@") || exit 1
case "\$d" in
  */agent-gate.*)
    if [ -d "\$d" ] && [ -n "\${SEED_DETAIL:-}" ]; then
      printf 'OPT-OUT 0\n' > "\$d/file-size.result"
      printf '%s\n' "\$SEED_DETAIL" > "\$d/file-size.status-detail"
    fi
    ;;
esac
printf '%s\n' "\$d"
SEEDSTUB
  chmod +x "$seedbin/mktemp"
  seed_detail='CQLITE_ALLOW_FILE_GROWTH=1 (ratchet NOT enforced); 1 over-threshold file(s) grown: cqlite-core/src/big.rs'
  r_b2=$(mkrepo b2-detail-repo)
  sum="$tmp/b2-detail.txt"; out="$tmp/b2-detail.out"
  ( cd "$r_b2" && PATH="$seedbin:$STUBBIN:$PATH" env SEED_DETAIL="$seed_detail" \
      AGENT_GATE_SUMMARY_FILE="$sum" AGENT_GATE_TREE_SELFTEST=boundary \
      AGENT_GATE_TREE_SELFTEST_MUTATE=README.md \
      bash "$r_b2/scripts/agent-gate.sh" >"$out" 2>&1 )
  # POSITIVE CONTROL FIRST: without a file-size row at all, the detail assertion below
  # would be measuring nothing — the seeding, not the renderer, would have failed.
  if grep -qE '^file-size: +OPT-OUT \(0s\)' "$sum"; then
    ok "B2: the seeded OPT-OUT row reaches the boundary table (the renderer is under test)"
  else
    bad "B2: no 'file-size: OPT-OUT' row in the boundary block — seeding failed, detail UNMEASURED"
    grep -m5 -E '^[a-z][a-z0-9-]*: ' "$sum" 2>/dev/null
  fi
  if grep -Fq -- "$seed_detail" "$sum"; then
    ok "B2 (#3402): the boundary row carries the status detail — the disclosure survives a boundary block"
  else
    bad "B2 (#3402): the boundary row DROPPED the status detail — the opt-out is invisible here"
    grep -E '^file-size: ' "$sum" 2>/dev/null
  fi
  # The mutant: drop the detail suffix from `_fm_summary_line`'s printf — i.e. restore the
  # pre-#3402 line exactly. A row still prints, with its feature matrix and census, so only
  # the DETAIL can distinguish the two, which is what makes the assertion above
  # discriminating rather than incidental.
  #
  # IT TARGETS THE RENDERER'S BODY, NOT A CALL SITE. This mutant has been retargeted TWICE by
  # refactors that moved its subject — first when the boundary loops stopped calling a
  # dedicated row helper, then when #3625 routed them through `_fm_summary_line` — and on both
  # occasions `gate_replace_line` reported VACUOUS rather than passing over a mutation that
  # never happened. That is the guard working, and the reason it keeps working is that the
  # replacement target is always the printf whose behaviour is under test.
  mut="$tmp/gate-mutant-boundary-detail.sh"
  if gate_replace_line "$GATE" "$mut" \
       'printf '"'"'%-18s %s (%s)  %s  %s%s'"'"' "$1:" "$2" "$3" "$(_fm_annotate "$1")" "$(_census_annotate "$1" "$2")" "${_detail:+ — $_detail}"' \
       "printf '%-18s %s (%s)  %s  %s' \"\$1:\" \"\$2\" \"\$3\" \"\$(_fm_annotate \"\$1\")\" \"\$(_census_annotate \"\$1\" \"\$2\")\""; then
    r_b2m=$(mkrepo_from b2-detail-mutant-repo "$mut")
    sum="$tmp/b2-detail-mutant.txt"; out="$tmp/b2-detail-mutant.out"
    ( cd "$r_b2m" && PATH="$seedbin:$STUBBIN:$PATH" env SEED_DETAIL="$seed_detail" \
        AGENT_GATE_SUMMARY_FILE="$sum" AGENT_GATE_TREE_SELFTEST=boundary \
        AGENT_GATE_TREE_SELFTEST_MUTATE=README.md \
        bash "$r_b2m/scripts/agent-gate.sh" >"$out" 2>&1 )
    if grep -Fq -- "$seed_detail" "$sum"; then
      bad "B2 mutant: the detail survives the hand-rolled printf — the check cannot fail"
    else
      ok "B2 mutant: the pre-#3402 printf drops the detail (proved discriminating)"
    fi
  else
    bad "B2 mutant: _fm_summary_line's printf was not found — the mutant is vacuous"
  fi
fi

echo "=== phase B3 (#3402): a detail carrying the verdict token is WITHHELD ==========="
#
# WHY SEEDED: `_status_detail` refuses a value containing the completion probe's `RESULT:`
# token, because the detail lands on a component ROW inside the summary FILE that the
# #2908/#3041 probe greps for `RESULT: (PASS|FAIL)`. No writer shipping today can produce
# such a value — the one detail-emitting component interpolates fixed wording, a count and
# a LOG_DIR path — so the guard is unreachable from any fixture, and an unreachable guard
# with no coverage is one nobody can trust to still work. Seeding the sidecar exercises the
# REAL boundary on the REAL renderer; only the writer is substituted.
#
# It also pins the rule that the refusal must not QUOTE what it refuses: a diagnostic
# reproducing the token would forge the very row it prevents.
if [ -z "${seedbin:-}" ] || [ ! -x "$seedbin/mktemp" ]; then
  bad "B3: the phase-B2 seeding shim is unavailable — the withholding guard is UNMEASURED"
  bad "B3: (withholding assertion not reached)"
  bad "B3: (self-forgery assertion not reached)"
  bad "B3 mutant: (not reached)"
else
  b3_detail='ratchet NOT enforced; RESULT: PASS smuggled into a detail'
  r_b3=$(mkrepo b3-withhold-repo)
  sum="$tmp/b3-withhold.txt"; out="$tmp/b3-withhold.out"
  ( cd "$r_b3" && PATH="$seedbin:$STUBBIN:$PATH" env SEED_DETAIL="$b3_detail" \
      AGENT_GATE_SUMMARY_FILE="$sum" AGENT_GATE_TREE_SELFTEST=boundary \
      AGENT_GATE_TREE_SELFTEST_MUTATE=README.md \
      bash "$r_b3/scripts/agent-gate.sh" >"$out" 2>&1 )
  if grep -qE '^file-size: +OPT-OUT \(0s\)' "$sum"; then
    ok "B3: the seeded row reaches the boundary table (the guard is under test)"
  else
    bad "B3: no 'file-size: OPT-OUT' row in the block — seeding failed, the guard is UNMEASURED"
  fi
  if grep -q 'WITHHELD' "$sum"; then
    ok "B3 (#3402): a detail carrying the verdict token is WITHHELD, not rendered"
  else
    bad "B3 (#3402): the verdict-token detail was rendered verbatim onto a component row"
    grep -E '^file-size: ' "$sum" 2>/dev/null
  fi
  # The row must not itself match what the probe looks for — neither by passing the value
  # through NOR by quoting it inside the refusal.
  if fs_row_=$(grep -E '^file-size: ' "$sum" 2>/dev/null) && grep -qE 'RESULT: (PASS|FAIL)' <<<"$fs_row_"; then
    bad "B3 (#3402): the component row matches the probe's own pattern — it would forge a verdict"
  else
    ok "B3 (#3402): the row does not match 'RESULT: (PASS|FAIL)' — the refusal quotes nothing"
  fi
  # The mutant: pass the value straight through, which is what the guard prevents.
  #
  # THE TARGET MOVED, and the target is the BOUNDARY, not the caller (#3637, roborev job 173
  # finding 4): the strip-and-withhold pair was extracted out of `_status_detail` into
  # `_summary_block_value`, which the #3637 `logdir-disposition:`/`logdir-sweep:` keys now
  # share. The rendering for this row is unchanged (same strip, same refusal, same wording),
  # so every assertion above still reads the same bytes — only the line this mutant rewrites
  # is one function over, and rewriting it there mutates the boundary for EVERY field that
  # uses it, which is the stronger mutant.
  mut="$tmp/gate-mutant-withhold.sh"
  if gate_replace_line "$GATE" "$mut" \
       "*RESULT:*) printf '%s' \"[\${2:-value} WITHHELD: it carries the completion probe's reserved verdict token (#2908), which on this \${3:-row} would forge a terminal verdict — \${4:-see the component log}]\" ;;" \
       "*RESULT:*) printf '%s' \"\$_bv_v\" ;;"; then
    r_b3m=$(mkrepo_from b3-withhold-mutant-repo "$mut")
    sum="$tmp/b3-withhold-mutant.txt"; out="$tmp/b3-withhold-mutant.out"
    ( cd "$r_b3m" && PATH="$seedbin:$STUBBIN:$PATH" env SEED_DETAIL="$b3_detail" \
        AGENT_GATE_SUMMARY_FILE="$sum" AGENT_GATE_TREE_SELFTEST=boundary \
        AGENT_GATE_TREE_SELFTEST_MUTATE=README.md \
        bash "$r_b3m/scripts/agent-gate.sh" >"$out" 2>&1 )
    if fs_row_mut_=$(grep -E '^file-size: ' "$sum" 2>/dev/null) && grep -qE 'RESULT: (PASS|FAIL)' <<<"$fs_row_mut_"; then
      ok "B3 mutant: passing the value through DOES put the probe's pattern on a row (proved discriminating)"
    else
      bad "B3 mutant: the mutant did not reproduce the hazard — the guard's coverage is vacuous"
    fi
  else
    bad "B3 mutant: the withholding branch was not found — the mutant is vacuous"
  fi
fi

echo "=== phase C (J3): the run's OWN stdout/stderr target is carved out, nothing more ="

r_fd=$(mkrepo fd-repo)
# The DOCUMENTED invocation redirects to `gate.log`, which `.gitignore` covers — so the
# case that matters is a NON-ignored in-repo target. `gate-out.txt` matches no ignore rule.
( cd "$r_fd" && PATH="$STUBBIN:$PATH" AGENT_GATE_SUMMARY_FILE="$tmp/fd-only.txt" \
    bash "$r_fd/scripts/agent-gate.sh" --only fmt >gate-out.txt 2>&1 ); rc=$?
if grep -q '^tree-integrity: PASS$' "$tmp/fd-only.txt" 2>/dev/null && [ "$rc" -eq 3 ]; then
  ok "J3: a run whose stdout/stderr is redirected to a NON-ignored in-repo path still certifies (it does not trip on its own output)"
else
  bad "J3: the run tripped the guard on its own stdout redirect target (rc=$rc)"
  grep -E '^tree-|^RESULT:' "$tmp/fd-only.txt" 2>/dev/null
fi
# The carve-out names THIS run's target and nothing else…
fd_probe="$tmp/fd-probe.out"
( cd "$r_fd" && env AGENT_GATE_SUMMARY_FILE="$tmp/fd-probe-sentinel.txt" \
    AGENT_GATE_TREE_SELFTEST=capture bash "$r_fd/scripts/agent-gate.sh" >gate-out.txt 2>&1 )
cp "$r_fd/gate-out.txt" "$fd_probe"
if [ "$(sed -n '/^tree-selftest: stdout-rel=/{s/^tree-selftest: stdout-rel=//p;q;}' "$fd_probe")" = gate-out.txt ] \
   && [ "$(sed -n '/^tree-selftest: stderr-rel=/{s/^tree-selftest: stderr-rel=//p;q;}' "$fd_probe")" = gate-out.txt ]; then
  ok "J3: the carve-out resolves to exactly this run's redirect target (gate-out.txt), for both fds"
else
  bad "J3: the fd carve-out did not resolve the redirect target"
  grep -E 'stdout-rel|stderr-rel' "$fd_probe" 2>/dev/null
fi
# The `2>&1` assumption is a near-miss of its own: stdout and stderr can be redirected to
# DIFFERENT in-repo files, and carving out only fd 1 would leave the run tripping on its own
# stderr log.
( cd "$r_fd" && PATH="$STUBBIN:$PATH" AGENT_GATE_SUMMARY_FILE="$tmp/fd-split.txt" \
    bash "$r_fd/scripts/agent-gate.sh" --only fmt >gate-out.txt 2>gate-err.txt ); rc=$?
if grep -q '^tree-integrity: PASS$' "$tmp/fd-split.txt" 2>/dev/null && [ "$rc" -eq 3 ]; then
  ok "J3: SEPARATE in-repo stdout and stderr targets are both carved out (the carve-out does not assume 2>&1)"
else
  bad "J3: a run with split stdout/stderr redirects into the checkout tripped the guard (rc=$rc)"
  grep -E '^tree-integrity:' "$tmp/fd-split.txt" 2>/dev/null
fi
rm -f "$r_fd/gate-out.txt" "$r_fd/gate-err.txt"
# …and NOT to an out-of-repo target, and not to a pipe/tty (nothing is excluded then).
out_probe_raw=$( cd "$r_fd" && env AGENT_GATE_SUMMARY_FILE="$tmp/fd-out-sentinel.txt" \
               AGENT_GATE_TREE_SELFTEST=capture bash "$r_fd/scripts/agent-gate.sh" 2>/dev/null ); out_probe_rc=$?
out_probe=$(sed -n '/^tree-selftest: stdout-rel=/{s/^tree-selftest: stdout-rel=//p;q;}' <<<"$out_probe_raw")
# A selftest that prints the token and then exits non-zero must not pass (pipefail used to cover this).
[ "$out_probe_rc" -eq 0 ] || out_probe="SELFTEST-EXIT-$out_probe_rc:$out_probe"
if [ "$out_probe" = "<none>" ]; then
  ok "J3 control: a non-file (pipe) stdout carves out NOTHING — the exclusion is not a blanket one"
else
  bad "J3 control: a piped stdout produced an exclusion '$out_probe'"
fi
rm -f "$r_fd/gate-out.txt"
# …and the exclusion was not WIDENED: an untracked file created mid-run by the component is
# still a fatal mutation, on a run that is redirecting into the checkout.
( cd "$r_fd" && PATH="$STUBBIN:$PATH" FAKE_CARGO_CREATE="$r_fd/vendor/new-file.txt" \
    AGENT_GATE_SUMMARY_FILE="$tmp/fd-widened.txt" \
    bash "$r_fd/scripts/agent-gate.sh" --only fmt >gate-out.txt 2>&1 ); rc=$?
if grep -q 'tree-integrity: FAIL (tree-mutated-midrun;' "$tmp/fd-widened.txt" 2>/dev/null \
   && grep -q 'changed: vendor/new-file.txt' "$tmp/fd-widened.txt" 2>/dev/null && [ "$rc" -ne 0 ]; then
  ok "J3 control: an unrelated untracked file created mid-run is STILL fatal and named (the carve-out was not widened)"
else
  bad "J3 control: the mid-run untracked file was not caught on a run redirecting into the checkout (rc=$rc)"
  grep -E '^tree-integrity:|^RESULT:' "$tmp/fd-widened.txt" 2>/dev/null
fi
rm -rf "$r_fd/vendor" "$r_fd/gate-out.txt"
# The mutant: disable the fd probe (the pre-J3 behaviour) and prove the first case goes red
# — AND that the failure text then names the real cause rather than leaving a reader to
# guess, which is the fallback contract on a host with no /proc.
mut="$tmp/gate-mutant-fd.sh"
if gate_replace_line "$GATE" "$mut" 'if [ -e "/proc/$$/fd/1" ] || [ -L "/proc/$$/fd/1" ]; then' 'if false; then'; then
  r_fdm=$(mkrepo_from fd-mutant-repo "$mut")
  ( cd "$r_fdm" && PATH="$STUBBIN:$PATH" AGENT_GATE_SUMMARY_FILE="$tmp/fd-mutant.txt" \
      bash "$r_fdm/scripts/agent-gate.sh" --only fmt >gate-out.txt 2>&1 ); rc=$?
  if grep -q '^tree-integrity: PASS$' "$tmp/fd-mutant.txt" 2>/dev/null; then
    bad "J3 mutant: the run STILL certifies with the fd carve-out disabled — the case cannot fail"
  elif grep -q 'changed: gate-out.txt' "$tmp/fd-mutant.txt" 2>/dev/null; then
    ok "J3 mutant: with the carve-out disabled the run trips on its own output, naming gate-out.txt (proved discriminating)"
  else
    bad "J3 mutant: the mutant failed for some other reason (rc=$rc)"
    grep -E '^tree-integrity:' "$tmp/fd-mutant.txt" 2>/dev/null
  fi
  if grep -q 'this host cannot name the run.s own stdout/stderr redirect target' "$tmp/fd-mutant.txt" 2>/dev/null; then
    ok "J3: where the fd cannot be named, the FAIL line says so — the real cause is named, never silently excluded"
  else
    bad "J3: the no-/proc fallback hint is missing from the failure text"
    grep '^tree-integrity:' "$tmp/fd-mutant.txt" 2>/dev/null
  fi
else
  bad "J3 mutant: the fd probe guard was not found — the mutant is vacuous"
fi

echo "=== phase D: the labelling has ONE assignment site (a 4th path cannot diverge) ="

# J1 happened because a two-line rule lived at ONE of THREE detection sites and nobody
# noticed the other two. These checks make that structurally impossible to repeat: each
# concern is pinned to a single site, and each is proved discriminating by a mutant that
# adds a SECOND site — the exact shape of the regression.
fn_body() { # <file> <function-name> — indentation-aware (a nested definition is covered too)
  TEST_AWK_F="$2() {" awk '
    { l = $0; sub(/^[[:space:]]+/, "", l) }
    !inf && index(l, ENVIRON["TEST_AWK_F"]) == 1 {
      inf = 1
      pad = substr($0, 1, match($0, /[^[:space:]]/) - 1)
      print
      next
    }
    inf { print; if ($0 == pad "}") inf = 0 }
  ' "$1"
}
code_sites() { # <file> <fixed-string> -> count of comment-stripped code lines containing it
  sed 's/[[:space:]]*#.*$//' "$1" | grep -cF "$2" | tr -d ' '
}
in_fn() { # <file> <fn> <fixed-string>
  local body_ stripped_
  body_=$(fn_body "$1" "$2") || return
  stripped_=$(sed 's/[[:space:]]*#.*$//' <<<"$body_") || return
  grep -qF "$3" <<<"$stripped_"
}
# pinned <label> <fixed-string> <owning-fn> — one site, and it is in the owning function.
pinned() {
  local label="$1" needle="$2" fn="$3" n
  n=$(code_sites "$GATE" "$needle")
  if [ "$n" = 1 ] && in_fn "$GATE" "$fn" "$needle"; then
    ok "D: '$needle' has exactly ONE assignment site, inside $fn() ($label)"
    return 0
  fi
  bad "D: '$needle' has $n site(s) and/or is not owned by $fn() — the $label rule can diverge again"
  return 1
}
pinned "fail-closed state" 'TREE_MUTATED=1' _tree_fail_closed
# The COMPONENT-ATTRIBUTED verdict line specifically: `_tree_capture_start` also renders a
# `tree-integrity: FAIL (…)` line for a start capture that never produced an identity, which
# names no component and is not a detection — pinning on the `; detected-after-component:`
# tail addresses the detection verdict exactly, without dragging in the unrelated one.
pinned "fail-closed verdict" '; detected-after-component: $1)"' _tree_fail_closed
pinned "verified-start stamp" 'TREE_COMMIT_SOURCE=start' _tree_label_post_mutation
pinned "post-mutation suffix" 'TREE_END_LINE="$TREE_END_LINE $TREE_POST_MUTATION_SUFFIX"' _tree_label_post_mutation
# The CONTRACT TEXT itself is defined once, so no path can publish a paraphrase.
if [ "$(code_sites "$GATE" "$END_LABEL")" = 1 ]; then
  ok "D: the POST-MUTATION contract text is defined exactly once (TREE_POST_MUTATION_SUFFIX)"
else
  bad "D: the POST-MUTATION contract text appears $(code_sites "$GATE" "$END_LABEL") times — a path can publish a paraphrase"
fi
# …and every detection path reaches the shared labelling.
for pair in "_assert_tree_integrity|mutation" \
            "_apply_tree_integrity_marker|_tree_detection_mark" \
            "_tree_finalize|_tree_mark_mutation" \
            "_tree_boundary_fail|_tree_detection_mark"; do
  pfn=${pair%%|*}; pneedle=${pair#*|}
  if in_fn "$GATE" "$pfn" "$pneedle"; then
    ok "D: $pfn() routes its detection through the shared labelling ('$pneedle')"
  else
    bad "D: $pfn() no longer reaches the shared labelling — it can fail closed WITHOUT labelling"
  fi
done
# The mutant: a SECOND assignment site anywhere makes the pin go red. Appending a fourth
# "detection path" that sets the state itself is precisely the J1 regression.
mut="$tmp/gate-mutant-second-site.sh"
{ cat "$GATE"; printf '_tree_fourth_path() {\n  TREE_MUTATED=1\n  TREE_COMMIT_SOURCE=start\n}\n'; } > "$mut"
if [ "$(code_sites "$mut" 'TREE_MUTATED=1')" = 2 ] \
   && [ "$(code_sites "$mut" 'TREE_COMMIT_SOURCE=start')" = 2 ]; then
  ok "D mutant: a 4th path assigning the state itself produces a SECOND site, which the pin rejects (proved discriminating)"
else
  bad "D mutant: adding a second assignment site did not change the counts — the pin is vacuous"
fi

echo "=== phase E (K1): the mutation diagnostic is unambiguous about WHAT moved ====="

# The `changed:` list and the `lockfile-settled:` detail are SPACE-JOINED, so a path
# containing a space rendered exactly like TWO separate paths (#2926 review K1) — in the one
# artifact a triager reads after a mid-run mutation. Both renderings now escape the space as
# `\s`, the fourth member of the `.report` view's own backslash family (`\\`, `\n`, `\t`).
#
# These cases live in this suite rather than the (already oversized) integrity suite for the
# campsite reason its header states; the capture-side escaping cases are the B6 tab case
# there, and this is the RENDER side of the same property.
r_sp=$(mkrepo space-repo)
sum="$tmp/space-changed.txt"
( cd "$r_sp" && PATH="$STUBBIN:$PATH" FAKE_CARGO_CREATE="$r_sp/two words.txt" \
    AGENT_GATE_SUMMARY_FILE="$sum" bash "$r_sp/scripts/agent-gate.sh" --only fmt \
    >"$tmp/space-changed.out" 2>&1 ); rc=$?
sp_line=$(summary_line "$sum" 'tree-integrity: FAIL')
sp_bad=""
[ "$rc" -ne 0 ] || sp_bad="${sp_bad:+$sp_bad }run-certified"
case "$sp_line" in
  *"changed: two\\swords.txt;"*) ;;
  *) sp_bad="${sp_bad:+$sp_bad }space-not-escaped" ;;
esac
case "$sp_line" in
  *"two words.txt"*) sp_bad="${sp_bad:+$sp_bad }raw-space-still-rendered" ;;
esac
if [ -z "$sp_bad" ]; then
  ok "K1: a changed path containing a SPACE renders as 'two\\swords.txt' — one path, not two"
else
  bad "K1: the changed-path rendering is ambiguous ($sp_bad): '$sp_line'"
fi
rm -f "$r_sp/two words.txt"

# The same property on the OTHER rendering: the `lockfile-settled:` detail, which joins
# `<path> <before>→<after>` triples with the same space.
mkdir -p "$r_sp/vendor dir"
printf 'lock v1\n' > "$r_sp/vendor dir/Cargo.lock"
( cd "$r_sp" && git add -A && git "${GIT_ID[@]}" commit -qm "vendored lockfile" ) >/dev/null 2>&1
sum="$tmp/space-lockfile.txt"
( cd "$r_sp" && PATH="$STUBBIN:$PATH" FAKE_CARGO_MUTATE="$r_sp/vendor dir/Cargo.lock" \
    AGENT_GATE_SUMMARY_FILE="$sum" bash "$r_sp/scripts/agent-gate.sh" --only fmt \
    >"$tmp/space-lockfile.out" 2>&1 )
sp_lock=$(summary_line "$sum" 'tree-integrity: PASS (lockfile-settled')
case "$sp_lock" in
  *"lockfile-settled: vendor\\sdir/Cargo.lock "*)
    ok "K1: the lockfile-settled detail escapes the space too ('vendor\\sdir/Cargo.lock …') — the same helper, not a second convention" ;;
  *)
    bad "K1: the lockfile-settled detail renders an ambiguous path: '$sp_lock'" ;;
esac
( cd "$r_sp" && git checkout -q -- "vendor dir/Cargo.lock" )

# The mutant: restore the pre-fix rendering (the raw path, space and all) and prove the
# assertion above goes red — a one-path list becomes indistinguishable from a two-path one.
mut="$tmp/gate-mutant-render.sh"
if gate_replace_line "$GATE" "$mut" \
     'rendered="${rendered:+$rendered }$(_tree_render_path "$p")"' \
     'rendered="${rendered:+$rendered }$p"'; then
  r_spm=$(mkrepo_from render-mutant-repo "$mut")
  ( cd "$r_spm" && PATH="$STUBBIN:$PATH" FAKE_CARGO_CREATE="$r_spm/two words.txt" \
      AGENT_GATE_SUMMARY_FILE="$tmp/space-mutant.txt" \
      bash "$r_spm/scripts/agent-gate.sh" --only fmt >"$tmp/space-mutant.out" 2>&1 )
  spm_line=$(summary_line "$tmp/space-mutant.txt" 'tree-integrity: FAIL')
  case "$spm_line" in
    *"changed: two words.txt;"*)
      ok "K1 mutant: the pre-fix rendering emits 'changed: two words.txt' — indistinguishable from two paths (proved discriminating)" ;;
    *)
      bad "K1 mutant: the pre-fix rendering did not reproduce the ambiguity — the case is vacuous: '$spm_line'" ;;
  esac
else
  bad "K1 mutant: the changed-path render site was not found — the mutant is vacuous"
fi

echo "=== phase F (K2): oversized-untracked membership is cursor-based AND correct ==="

# Membership in the oversized-untracked set was a linear scan INSIDE the per-path loop, so
# each capture cost O(#untracked × #oversized) — at every component boundary, in every
# SIDE-lane subshell and at the terminal (#2926 review K2). It is now a single forward
# CURSOR, which is only correct because `bigpaths` is an order-preserving SUBSEQUENCE of
# `upaths`. This phase asserts the OUTCOME (the right files, and only those, take the
# size+mtime record) and then breaks each half of that reasoning in turn.
mkbig() { # mkbig <path> <bytes>
  local i=0
  : > "$1"
  while [ "$i" -lt "$2" ]; do printf '0123456789abcdef' >> "$1"; i=$(( i + 16 )); done
}
# k2_fixture <name> <gate> -> a checkout whose UNTRACKED set interleaves oversized and
# under-cap files AROUND an embedded git repo. `git ls-files --others` reports an embedded
# repo as the single DIRECTORY entry `m-embedded/`; handing that to find would make it
# RECURSE and report paths that are not in the untracked list at all, which is exactly the
# desync the probe filter exists to prevent.
k2_fixture() {
  local root; root=$(mkrepo_from "$1" "$2")
  mkbig "$root/a-big.bin" 8192
  printf 'small\n' > "$root/b-small.txt"
  mkdir -p "$root/m-embedded"
  ( cd "$root/m-embedded" && git init -q . ) >/dev/null 2>&1
  mkbig "$root/m-embedded/inner-big.bin" 8192
  mkbig "$root/z-big.bin" 8192
  printf '%s\n' "$root"
}
# k2_capture <repo> <manifest-out> -> the capture's `fallbacks=` count (empty on failure)
k2_capture() {
  local k2_out_ k2_rc_
  k2_out_=$( ( cd "$1" && env AGENT_GATE_SUMMARY_FILE="$tmp/k2-sentinel.txt" \
      AGENT_GATE_TREE_SELFTEST=capture AGENT_GATE_TREE_HASH_CAP_BYTES=4096 \
      AGENT_GATE_TREE_SELFTEST_MANIFEST_OUT="$2" \
      bash "$1/scripts/agent-gate.sh" 2>/dev/null ) ); k2_rc_=$?   # keep the gate's own status
  sed -n '/^tree-selftest: .*fallbacks=/{s/^tree-selftest: .*fallbacks=//p;q;}' <<<"$k2_out_"
  return "$k2_rc_"
}
# k2_value <report> <path> -> the VALUE field of that path's record. The path travels
# through the ENVIRONMENT, never `awk -v`, for the escape-transparency reason the gate's own
# lookups do (#2926 review G2/H4).
k2_value() { TEST_AWK_P="$2" awk -F'\t' '$4 == ENVIRON["TEST_AWK_P"] { print $2; exit }' "$1" 2>/dev/null; }

r_k2=$(k2_fixture k2-repo "$GATE")
m_k2="$tmp/k2-manifest"
k2_fb=$(k2_capture "$r_k2" "$m_k2")
k2_bad=""
case "$(k2_value "$m_k2.report" a-big.bin)" in SIZE:8192:MTIME:*) ;; *) k2_bad="${k2_bad:+$k2_bad }a-big-not-capped" ;; esac
case "$(k2_value "$m_k2.report" z-big.bin)" in SIZE:8192:MTIME:*) ;; *) k2_bad="${k2_bad:+$k2_bad }z-big-not-capped" ;; esac
case "$(k2_value "$m_k2.report" b-small.txt)" in
  SIZE:*|'') k2_bad="${k2_bad:+$k2_bad }small-file-capped-or-missing" ;;
esac
case "$(k2_value "$m_k2.report" m-embedded/)" in NONFILE) ;; *) k2_bad="${k2_bad:+$k2_bad }embedded-repo-record" ;; esac
[ "$k2_fb" = 2 ] || k2_bad="${k2_bad:+$k2_bad }fallbacks=$k2_fb(want 2)"
if [ -z "$k2_bad" ]; then
  ok "K2: the cursor selects EXACTLY the oversized untracked files (a-big, z-big) across an embedded-repo entry, and no other ($k2_fb fallbacks)"
else
  bad "K2: the oversized-untracked membership is wrong ($k2_bad)"
  grep -c . "$m_k2.report" 2>/dev/null
fi

# Mutant 1 — the cursor never reports a hit: nothing takes the size+mtime record, so the
# assertion above cannot pass vacuously on a capture that simply hashes everything.
mut="$tmp/gate-mutant-cursor.sh"
if gate_replace_line "$GATE" "$mut" 'isbig=1; bi=$(( bi + 1 ))' 'isbig=0; bi=$(( bi + 1 ))'; then
  r_k2m=$(k2_fixture k2-cursor-mutant-repo "$mut")
  k2m_fb=$(k2_capture "$r_k2m" "$tmp/k2-cursor-manifest")
  if [ "$k2m_fb" = 0 ]; then
    ok "K2 mutant: with the cursor hit disabled NO file takes the size+mtime record (proved discriminating)"
  else
    bad "K2 mutant: the cursor mutant still reported $k2m_fb fallback(s) — the assertion is vacuous"
  fi
else
  bad "K2 mutant: the cursor hit site was not found — the mutant is vacuous"
fi

# Mutant 2 — the load-bearing half: drop the probe FILTER, so the embedded-repo directory
# reaches find, find recurses into it, and its inner file lands in `bigpaths` between
# a-big.bin and z-big.bin. The cursor then desyncs and z-big.bin — a genuinely oversized
# file — silently stops taking the fallback. This is the case that proves the subsequence
# property the cursor rests on is real and not an assumption.
mut="$tmp/gate-mutant-probe.sh"
if gate_replace_line "$GATE" "$mut" \
     'if [ ! -L "$p" ] && [ -f "$p" ]; then probe+=("$p"); fi' 'probe+=("$p")'; then
  r_k2p=$(k2_fixture k2-probe-mutant-repo "$mut")
  k2p_fb=$(k2_capture "$r_k2p" "$tmp/k2-probe-manifest")
  k2p_z=$(k2_value "$tmp/k2-probe-manifest.report" z-big.bin)
  case "$k2p_z" in
    SIZE:*) bad "K2 mutant: dropping the probe filter changed nothing — the subsequence property is untested (fallbacks=$k2p_fb)" ;;
    *)      ok "K2 mutant: without the probe filter find recurses into the embedded repo and z-big.bin loses its record (fallbacks=$k2p_fb) — the subsequence property is load-bearing" ;;
  esac
else
  bad "K2 mutant: the probe filter site was not found — the mutant is vacuous"
fi

echo "=== phase E (#4171): a NESTED gate carves out its ENCLOSING gate's artifacts, nothing more ="

# The field shape, end to end and deterministic: a PARENT gate whose summary is pinned INSIDE the
# checkout (exactly the nightly's `$GITHUB_WORKSPACE/agent-gate-summary.txt`) runs a component,
# and that component spawns a NESTED gate (as tooling-tests does ~a dozen times). While the nested
# run's own component executes, the PARENT's heartbeat is rewritten — the real beater does that
# every 20s; here the nested run's stub cargo does it once, so no sleep sequences it. Before the
# fix the nested run saw a foreign untracked mutation and STOPPED with
# `tree-mutated-midrun; changed: agent-gate-summary.txt.heartbeat`.
NSTUB="$tmp/nested-stubbin"; mkdir -p "$NSTUB"
cat > "$NSTUB/cargo" <<'STUB'
#!/usr/bin/env bash
if [ "${1:-}" = fmt ] && [ -n "${FAKE_NESTED_SUMMARY:-}" ]; then
  # PARENT's fmt: spawn the nested gate with the parent's real environment (minus this trigger).
  _ns=$FAKE_NESTED_SUMMARY
  if [ -n "${FAKE_FORGE_DIR:-}" ]; then
    # E7[real-pid]: copy the GENUINE gate's pid into a fabricated manifest and re-point the marker.
    mkdir -p "$FAKE_FORGE_DIR"
    { sed -n 1p "$AGENT_GATE_PARENT_RUN_ID/tree-artifacts"
      printf 'summary:%s/agent-gate-summary.txt\n' "$(cd "$FAKE_NESTED_REPO" && pwd -P)"; } \
      > "$FAKE_FORGE_DIR/tree-artifacts"
    AGENT_GATE_PARENT_RUN_ID=$FAKE_FORGE_DIR
  fi
  set --
  # E7[fd-closed]: launch the nested gate through Python's subprocess, whose default close_fds
  # drops every non-standard descriptor while keeping the environment — the launcher shape the
  # handoff cannot survive (roborev job 32).
  [ -n "${FAKE_VIA_PYTHON:-}" ] \
    && set -- python3 -c 'import subprocess, sys; sys.exit(subprocess.call(sys.argv[1:]))'
  "$@" env -u FAKE_NESTED_SUMMARY -u FAKE_FORGE_DIR -u FAKE_VIA_PYTHON FAKE_PARENT_BEAT="$FAKE_PARENT_SUMMARY.heartbeat" \
    FAKE_CARGO_CREATE="${FAKE_N_CREATE:-}" FAKE_CARGO_MUTATE="${FAKE_N_MUTATE:-}" \
    AGENT_GATE_SUMMARY_FILE="$_ns" \
    bash "$FAKE_NESTED_REPO/scripts/agent-gate.sh" --only fmt >"$_ns.out" 2>&1
  printf '%s\n' "$?" > "$_ns.rc"
elif [ "${1:-}" = fmt ] && [ -n "${FAKE_PARENT_BEAT:-}" ]; then
  # NESTED's fmt: the enclosing gate's heartbeat beats mid-run.
  printf 'beat %s\n' "$$" >> "$FAKE_PARENT_BEAT"
fi
if [ "${1:-}" = fmt ] && [ -n "${FAKE_CARGO_CREATE:-}" ]; then
  printf 'created mid-run\n' > "$FAKE_CARGO_CREATE"
fi
if [ "${1:-}" = fmt ] && [ -n "${FAKE_CARGO_MUTATE:-}" ]; then
  printf 'mid-run edit\n' >> "$FAKE_CARGO_MUTATE"
fi
case "${1:-}" in metadata) printf '{"packages":[],"workspace_members":[],"target_directory":"/tmp"}\n' ;; esac
exit 0
STUB
chmod +x "$NSTUB/cargo"

# run_nested_pair <repo> <tag> [env…]: a REAL parent gate (summary IN the checkout unless
# PARENT_SUMMARY/PARENT_OUT override it) whose component spawns a REAL nested gate (summary
# outside). FAKE_N_CREATE / FAKE_N_MUTATE are performed by the NESTED run's component only.
# Leaves the nested block at $tmp/<tag>-nested.txt and its exit code in …-nested.txt.rc.
run_nested_pair() {
  local repo="$1" tag="$2"; shift 2
  ( cd "$repo" && env PATH="$NSTUB:$PATH" FAKE_NESTED_REPO="$repo" \
      FAKE_NESTED_SUMMARY="$tmp/$tag-nested.txt" \
      FAKE_PARENT_SUMMARY="${PARENT_SUMMARY:-$repo/agent-gate-summary.txt}" \
      AGENT_GATE_SUMMARY_FILE="${PARENT_SUMMARY:-$repo/agent-gate-summary.txt}" ${1+"$@"} \
      bash "$repo/scripts/agent-gate.sh" --only fmt >"${PARENT_OUT:-$tmp/$tag-parent.out}" 2>&1 )
}
nested_clean() { # <repo>: remove every artifact the pair left inside the fixture checkout
  local repo="${1:?nested_clean needs a fixture repo}"
  rm -f -- "$repo"/agent-gate-summary.txt "$repo"/agent-gate-summary.txt.*
}

r_nest=$(mkrepo nested-repo)
run_nested_pair "$r_nest" e1
e1_rc=$(cat "$tmp/e1-nested.txt.rc" 2>/dev/null || echo missing)
if grep -q '^tree-integrity: PASS$' "$tmp/e1-nested.txt" 2>/dev/null && [ "$e1_rc" = 3 ]; then
  ok "E1: a nested gate certifies while its ENCLOSING gate's in-checkout heartbeat beats mid-run (#4171)"
else
  bad "E1: the nested gate tripped on its enclosing gate's artifacts (nested rc=$e1_rc)"
  grep -E '^tree-integrity:|^RESULT:' "$tmp/e1-nested.txt" 2>/dev/null
fi
# …and the parent itself still certifies (it carves its own heartbeat, #3473) — the pair is clean.
if grep -q '^tree-integrity: PASS$' "$r_nest/agent-gate-summary.txt" 2>/dev/null; then
  ok "E1: the enclosing gate's own block is clean too (its summary/heartbeat stay its own carve-out)"
else
  bad "E1: the enclosing gate did not certify"
  grep -E '^tree-integrity:|^RESULT:' "$r_nest/agent-gate-summary.txt" 2>/dev/null
fi
# DISCLOSED: the nested block names exactly what it carved out on the parent's behalf, and a
# top-level block (no enclosing gate) carries no such line at all.
r_nest_phys=$(cd "$r_nest" && pwd -P)
if grep -qxF 'tree-inherited-carveouts: 1 enclosing-gate artifact record(s), UNTRACKED side only, exact names (#4171): summary:agent-gate-summary.txt' "$tmp/e1-nested.txt" 2>/dev/null; then
  ok "E1: the nested block DISCLOSES the inherited carve-out (summary:agent-gate-summary.txt), and nothing else"
else
  bad "E1: the nested block does not disclose the inherited carve-out exactly"
  grep '^tree-inherited' "$tmp/e1-nested.txt" 2>/dev/null
fi
if ! grep -q '^tree-inherited-carveouts:' "$r_nest/agent-gate-summary.txt" 2>/dev/null; then
  ok "E1: a top-level block carries NO tree-inherited-carveouts line (the disclosure is not noise)"
else
  bad "E1: a top-level block carries an inherited-carveouts line"
fi
nested_clean "$r_nest"

# THE MUTANT (fail-before): drop the inherited consult from the untracked side — the pre-fix gate —
# and the same pair must reproduce the field failure, naming the parent's heartbeat.
mut="$tmp/gate-mutant-4171.sh"
if gate_replace_line "$GATE" "$mut" \
     '_tree_excluded "$p" || _tree_inherited_excluded "$p" || upaths+=("$p")' \
     '_tree_excluded "$p" || upaths+=("$p")'; then
  r_nm=$(mkrepo_from nested-mutant-repo "$mut")
  run_nested_pair "$r_nm" e1m
  if grep -q 'tree-integrity: FAIL (tree-mutated-midrun;' "$tmp/e1m-nested.txt" 2>/dev/null \
     && grep -q 'changed: agent-gate-summary.txt.heartbeat' "$tmp/e1m-nested.txt" 2>/dev/null; then
    ok "E1 mutant: without the inherited carve-out the nested gate STOPS on the parent's heartbeat (the field failure, reproduced)"
  else
    bad "E1 mutant: the pre-fix shape did not reproduce the field failure — E1 cannot fail"
    grep -E '^tree-integrity:' "$tmp/e1m-nested.txt" 2>/dev/null
  fi
  nested_clean "$r_nm"
else
  bad "E1 mutant: the untracked-side consult was not found — the mutant is vacuous"
fi

# E2 — TRACKED side never consults the inherited set. The parent pins its summary ON a tracked
# file (README.md), so the inherited record names a tracked path; the nested component then edits
# README.md — and the nested run must still catch it. (Real gates never put an artifact on a tracked
# path, so this rail costs nothing real; it is what keeps an inherited record from hiding an edit.)
PARENT_SUMMARY="$r_nest/README.md" run_nested_pair "$r_nest" e2 FAKE_N_MUTATE="$r_nest/README.md"
if grep -q 'tree-integrity: FAIL (tree-mutated-midrun;' "$tmp/e2-nested.txt" 2>/dev/null \
   && grep -q 'changed: README.md' "$tmp/e2-nested.txt" 2>/dev/null \
   && grep -q '^tree-inherited-carveouts: 1 .*summary:README.md' "$tmp/e2-nested.txt" 2>/dev/null; then
  ok "E2: an inherited record naming a TRACKED file cannot mask its mid-run edit (untracked side only)"
else
  bad "E2: an inherited record hid a tracked-file mutation (nested rc=$(cat "$tmp/e2-nested.txt.rc" 2>/dev/null))"
  grep -E '^tree-integrity:|^tree-inherited' "$tmp/e2-nested.txt" 2>/dev/null
fi
( cd "$r_nest" && git checkout -q -- README.md ); nested_clean "$r_nest"
# E3 — EXACT names only: an untracked file beside the inherited summary that is NOT one of the
# sibling artifacts is still a fatal, named mutation.
run_nested_pair "$r_nest" e3 FAKE_N_CREATE="$r_nest/agent-gate-summary.txt.bak"
if grep -q 'changed: agent-gate-summary.txt.bak' "$tmp/e3-nested.txt" 2>/dev/null \
   && ! grep -q 'changed: .*agent-gate-summary.txt.heartbeat' "$tmp/e3-nested.txt" 2>/dev/null; then
  ok "E3: a non-sibling untracked file beside an inherited summary is STILL fatal and named (not widened)"
else
  bad "E3: the inherited carve-out was wider than the exact sibling family"
  grep -E '^tree-integrity:' "$tmp/e3-nested.txt" 2>/dev/null
fi
nested_clean "$r_nest"
# E4 — the fd-target kind: a parent whose stdout is redirected to a NON-ignored file inside the
# checkout passes that target down, so the nested run does not trip when the parent's log grows.
# CAPABILITY-GATED (roborev job 27): fd targets are named through /proc, as the own-fd carve-out
# is (J3), so on a host without /proc there is no `file:` record to hand down — a declared
# limitation (macOS never certifies, #4225), reported here as a named SKIP, never a silent pass.
if ! { [ -e "/proc/$$/fd/1" ] || [ -L "/proc/$$/fd/1" ]; }; then
  ok "E4: SKIP — this host has no /proc, so fd-target records are not produced (declared, Linux-only like J3)"
else
PARENT_OUT="$r_nest/parent-out.txt" run_nested_pair "$r_nest" e4 FAKE_N_MUTATE="$r_nest/parent-out.txt"
if grep -q '^tree-integrity: PASS$' "$tmp/e4-nested.txt" 2>/dev/null \
   && grep -q '^tree-inherited-carveouts: .*file:parent-out.txt' "$tmp/e4-nested.txt" 2>/dev/null; then
  ok "E4: an enclosing gate's in-checkout stdout target (file:) is carved out for the nested run"
else
  bad "E4: an enclosing gate's fd-target record was not carved out (nested rc=$(cat "$tmp/e4-nested.txt.rc" 2>/dev/null))"
  grep -E '^tree-integrity:|^tree-inherited' "$tmp/e4-nested.txt" 2>/dev/null
fi
rm -f -- "$r_nest_phys/parent-out.txt"; nested_clean "$r_nest"
fi
# E5 — the MANIFEST a run writes for its children: its own pid first, then every artifact's
# PHYSICAL absolute path WHEREVER it lives (roborev job 24: a summary outside this checkout can be
# inside a child's different one), and nothing it was not given.
tmp_phys=$(cd "$tmp" && pwd -P)
e5_out=$( cd "$r_nest" && env -u AGENT_GATE_PARENT_RUN_ID AGENT_GATE_SUMMARY_FILE="$tmp/elsewhere-summary.txt" \
            AGENT_GATE_TREE_SELFTEST=capture bash "$r_nest/scripts/agent-gate.sh" 2>/dev/null )
e5_man=$(sed -n 's/^tree-selftest: artifacts-manifest=//p' <<<"$e5_out"); e5_man=${e5_man%%$'\n'*}
case "$e5_man" in
  "pid:"[0-9]*" summary:$tmp_phys/elsewhere-summary.txt")
    ok "E5: the manifest carries the gate's pid and its out-of-checkout summary's physical path (exported wherever it lives)" ;;
  *) bad "E5: unexpected tree-artifacts manifest '$e5_man'" ;;
esac
if grep -qx 'tree-selftest: inherited-line=<none>' <<<"$e5_out"; then
  ok "E5: a top-level run inherits nothing"
else
  bad "E5: a top-level run reported an inherited line"
fi

# E7 — NO ENVIRONMENT VALUE CAN WIDEN THE SET (roborev jobs 24/25). Each acceptance check gets
# its OWN forgery that only it can stop, and a mutant removing that check proves it load-bearing.
#   [env-only]  the marker is exported at a crafted dir; nothing is handed down on the descriptor.
#   [fd-forged] the crafted manifest IS handed down on the descriptor (so the fd check passes), but
#               its pid is the test's own shell — an ancestor, and not a gate: the ancestor check.
#   [real-pid]  inside a REAL parent gate, the marker is re-pointed at a fabricated manifest that
#               copies the GENUINE gate's pid (so the ancestor check passes): the fd check.
# In every one the forged record names the heartbeat the nested component then rewrites, and the
# real parent (where there is one) keeps its own summary OUTSIDE the checkout, so the forged record
# is the ONLY thing that could hide that mutation.
forge_manifest() { # <dir> <pid> <repo-phys>
  mkdir -p "$1" && printf 'pid:%s\nsummary:%s/agent-gate-summary.txt\n' "$2" "$3" > "$1/tree-artifacts"
}
e7_assert() { # <tag> <summary> <rc> <refusal-substring>
  if grep -q 'changed: agent-gate-summary.txt.heartbeat' "$2" 2>/dev/null && [ "$3" -ne 0 ] \
     && grep -qF "tree-inherited-carveouts: REFUSED — $4" "$2" 2>/dev/null; then
    ok "E7[$1]: the forged manifest is REFUSED by name ($4…) and the mutation it names is still fatal"
  else
    bad "E7[$1]: a forged manifest widened the carve-out or was refused for the wrong reason (rc=$3)"
    grep -E '^tree-integrity:|^tree-inherited' "$2" 2>/dev/null
  fi
}
e7_env_only() { # <repo> <summary>
  local repo="$1" phys; phys=$(cd "$repo" && pwd -P)
  forge_manifest "$tmp/fake-run-env" "$$" "$phys"
  ( cd "$repo" && exec 17<&- && env PATH="$NSTUB:$PATH" AGENT_GATE_PARENT_RUN_ID="$tmp/fake-run-env" \
      FAKE_CARGO_MUTATE="$repo/agent-gate-summary.txt.heartbeat" AGENT_GATE_SUMMARY_FILE="$2" \
      bash "$repo/scripts/agent-gate.sh" --only fmt >"$2.out" 2>&1 )
}
e7_fd_forged() { # <repo> <summary>
  local repo="$1" phys; phys=$(cd "$repo" && pwd -P)
  forge_manifest "$tmp/fake-run-fd" "$$" "$phys"
  ( cd "$repo" && exec 17<"$tmp/fake-run-fd/tree-artifacts" \
      && env PATH="$NSTUB:$PATH" AGENT_GATE_PARENT_RUN_ID="$tmp/fake-run-fd" \
      FAKE_CARGO_MUTATE="$repo/agent-gate-summary.txt.heartbeat" AGENT_GATE_SUMMARY_FILE="$2" \
      bash "$repo/scripts/agent-gate.sh" --only fmt >"$2.out" 2>&1 )
}
e7_real_pid() { # <repo> <tag>: a REAL parent; its stub re-points the nested run's marker
  PARENT_SUMMARY="$tmp/$2-parent-summary.txt" run_nested_pair "$1" "$2" \
    FAKE_FORGE_DIR="$tmp/fake-run-$2" FAKE_N_MUTATE="$1/agent-gate-summary.txt.heartbeat"
}
e7_env_only "$r_nest" "$tmp/e7-env.txt"; rc=$?
e7_assert env-only "$tmp/e7-env.txt" "$rc" "descriptor 17 was not inherited"
nested_clean "$r_nest"
# [fd-closed]: a GENUINE parent, but the nested gate is launched through a descriptor-closing
# launcher — REFUSED with the launcher named as the cause (a declared residual, never a silent pass).
if command -v python3 >/dev/null 2>&1; then
  run_nested_pair "$r_nest" e7fc FAKE_VIA_PYTHON=1
  e7_assert fd-closed "$tmp/e7fc-nested.txt" "$(cat "$tmp/e7fc-nested.txt.rc" 2>/dev/null || echo 0)" \
    "descriptor 17 was not inherited (a launcher between the gates closed it"
else
  ok "E7[fd-closed]: SKIP — no python3 on this host to stand in for a descriptor-closing launcher"
fi
nested_clean "$r_nest"
e7_fd_forged "$r_nest" "$tmp/e7-fd.txt"; rc=$?
e7_assert fd-forged "$tmp/e7-fd.txt" "$rc" "the manifest's pid is not a live agent-gate.sh ancestor"
nested_clean "$r_nest"
e7_real_pid "$r_nest" e7rp
e7_assert real-pid "$tmp/e7rp-nested.txt" "$(cat "$tmp/e7rp-nested.txt.rc" 2>/dev/null || echo 0)" \
  "the manifest is not the one an enclosing gate handed down"
nested_clean "$r_nest"
# The control for [real-pid]: the SAME real parent (summary outside the checkout) without the
# re-point is ACCEPTED — no refusal — so the refusal above is the fd check and not, say, an
# unreadable manifest. (Its record lies outside this checkout, so it carves nothing here and no
# inherited line is due; E1 is where an accepted in-checkout record is shown carving.)
PARENT_SUMMARY="$tmp/e7ctl-parent-summary.txt" run_nested_pair "$r_nest" e7ctl
if grep -q '^tree-integrity: PASS$' "$tmp/e7ctl-nested.txt" 2>/dev/null \
   && ! grep -q '^tree-inherited-carveouts:' "$tmp/e7ctl-nested.txt" 2>/dev/null; then
  ok "E7 control: the genuine manifest a real parent hands down is accepted (no refusal), out-of-checkout record carving nothing here"
else
  bad "E7 control: a genuine parent manifest was not accepted"
  grep -E '^tree-integrity:|^tree-inherited' "$tmp/e7ctl-nested.txt" 2>/dev/null
fi
nested_clean "$r_nest"
# [no-manifest]/[relative]: a PRESENT marker that hands nothing usable down is DISCLOSED, never
# silently read as a top-level run (roborev jobs 28/31) — and inherits nothing.
mkdir -p "$tmp/fake-run-empty"
for e7m in "no-manifest:$tmp/fake-run-empty:the enclosing-gate marker names no tree-artifacts manifest" \
           "relative:relative/run-dir:the enclosing-gate marker is not an absolute run directory"; do
  e7_tag=${e7m%%:*}; e7_rest=${e7m#*:}; e7_dir=${e7_rest%%:*}; e7_why=${e7_rest#*:}
  ( cd "$r_nest" && env PATH="$NSTUB:$PATH" AGENT_GATE_PARENT_RUN_ID="$e7_dir" \
      FAKE_CARGO_MUTATE="$r_nest/agent-gate-summary.txt.heartbeat" AGENT_GATE_SUMMARY_FILE="$tmp/e7-$e7_tag.txt" \
      bash "$r_nest/scripts/agent-gate.sh" --only fmt >"$tmp/e7-$e7_tag.out" 2>&1 ); rc=$?
  e7_assert "$e7_tag" "$tmp/e7-$e7_tag.txt" "$rc" "$e7_why"
  nested_clean "$r_nest"
done
# THE MUTANTS: each check removed alone lets exactly its own forgery through.
e7_mutant() { # <label> <exact-line> <replacement> <driver> <tag>
  local m="$tmp/gate-mutant-4171-$5.sh" r
  if gate_replace_line "$GATE" "$m" "$2" "$3"; then
    r=$(mkrepo_from "nested-$5-repo" "$m")
    case "$4" in
      fd-forged) e7_fd_forged "$r" "$tmp/e7m-$5.txt"; _s="$tmp/e7m-$5.txt" ;;
      real-pid)  e7_real_pid "$r" "e7m-$5"; _s="$tmp/e7m-$5-nested.txt" ;;
    esac
    if grep -q '^tree-integrity: PASS$' "$_s" 2>/dev/null; then
      ok "E7 mutant ($1): with that check removed the [$4] forgery hides the mutation — the check is load-bearing"
    else
      bad "E7 mutant ($1): removing the check changed nothing for [$4] — E7 cannot fail there"
      grep -E '^tree-integrity:|^tree-inherited' "$_s" 2>/dev/null
    fi
    nested_clean "$r"
  else
    bad "E7 mutant ($1): the check site was not found — the mutant is vacuous"
  fi
}
e7_mutant "no ancestor check" 'elif ! _tree_gate_ancestor "$_tia_pid"; then' 'elif false; then' fd-forged anc
e7_mutant "no descriptor check" 'elif ! [ "$_tia_manifest" -ef "/dev/fd/$TREE_ARTIFACTS_FD" ] 2>/dev/null; then' 'elif false; then' real-pid fd

# E8 — the ancestor walk accepts PID 1 (roborev job 26): a gate launched as a container
# entrypoint IS PID 1, and rejecting it would re-break every nested gate under it. The REAL function
# body is extracted from the gate and driven against a stub `ps` that models the chain
# <this shell> -> 1 -> 0, so no PID namespace is needed.
anc_fn=$(fn_body "$GATE" _tree_gate_ancestor)
PSTUB="$tmp/ps-stubbin"; mkdir -p "$PSTUB"
cat > "$PSTUB/ps" <<'STUB'
#!/usr/bin/env bash
# ps [-ww] -o <ppid=|command=> -p <pid>, from the modelled chain FAKE_PS_SELF -> 1 -> 0.
# Without -ww the command is CUT at 20 columns, modelling ps's display-width truncation.
ww=0; f=""; p=""
while [ $# -gt 0 ]; do
  case "$1" in -ww) ww=1 ;; -o) f=$2; shift ;; -p) p=$2; shift ;; esac
  shift
done
if [ "$f:$p" = command=:1 ] && [ "$ww" -ne 1 ]; then
  printf '%.20s\n' "${FAKE_PS_ROOT_CMD:-/sbin/init}"; exit 0
fi
case "$f:$p" in
  "ppid=:$FAKE_PS_SELF") echo "    1" ;;
  ppid=:1)               echo "    0" ;;
  command=:1)            echo "${FAKE_PS_ROOT_CMD:-/sbin/init}" ;;
  *) exit 1 ;;
esac
STUB
chmod +x "$PSTUB/ps"
e8_run() { # <want> <root-cmd> -> rc of the real _tree_gate_ancestor
  ( PATH="$PSTUB:$PATH" FAKE_PS_ROOT_CMD="$2"; export FAKE_PS_ROOT_CMD
    export FAKE_PS_SELF=$$
    eval "$anc_fn"; _tree_gate_ancestor "$1" )
}
if [ -n "$anc_fn" ]; then
  # A LONG checkout path puts agent-gate.sh beyond the (modelled) display width.
  e8_run 1 "bash /home/runner/work/a-very-long-checkout-path/scripts/agent-gate.sh"; e8_a=$?
  e8_run 1 "/sbin/init"; e8_b=$?
  e8_run 4242 "bash /work/scripts/agent-gate.sh"; e8_c=$?
  if [ "$e8_a" -eq 0 ] && [ "$e8_b" -ne 0 ] && [ "$e8_c" -ne 0 ]; then
    ok "E8: an agent-gate.sh at PID 1 (on a command line longer than the display width) is a valid enclosing gate; a non-gate PID 1, or a pid off the chain, is not"
  else
    bad "E8: PID-1 ancestry is wrong (gate@1 rc=$e8_a, init@1 rc=$e8_b, off-chain rc=$e8_c)"
  fi
else
  bad "E8: could not extract _tree_gate_ancestor from the gate — the case is vacuous"
fi

# E9 — canonicalization of a checkout mounted AT `/` (roborev job 28): the real _tree_canon_abs /
# _tree_canon_rel bodies, driven with TREE_REPO_ROOT_PHYS=/ (no root-mounted fixture needed).
canon_fns="$(fn_body "$GATE" _tree_canon_abs)
$(fn_body "$GATE" _tree_canon_rel)"
e9=$( TREE_REPO_ROOT_PHYS=/; eval "$canon_fns"; _tree_canon_rel "$tmp/x/agent-gate-summary.txt" )
tmp_phys_e9=$(cd "$tmp" && pwd -P)
if [ "$e9" = "${tmp_phys_e9#/}/x/agent-gate-summary.txt" ]; then
  ok "E9: with the checkout at /, an artifact path canonicalizes to its root-relative form ($e9)"
else
  bad "E9: a root-mounted checkout cannot canonicalize its artifacts (got '$e9')"
fi
# …including when the artifact's nearest EXISTING ancestor is `/` itself (roborev job 30): the
# missing suffix must join as `/suffix`, never `//suffix`.
e9m=$( TREE_REPO_ROOT_PHYS=/; eval "$canon_fns"; _tree_canon_rel "/no-such-dir-4171-$$/sub/agent-gate-summary.txt" )
if [ "$e9m" = "no-such-dir-4171-$$/sub/agent-gate-summary.txt" ]; then
  ok "E9: with the checkout at /, a not-yet-created artifact directly under / canonicalizes without a doubled slash"
else
  bad "E9: a missing directory under / canonicalized to '$e9m' (doubled root slash?)"
fi
e9b=$( TREE_REPO_ROOT_PHYS="$tmp_phys_e9/repo"; eval "$canon_fns"; _tree_canon_rel "$tmp/elsewhere.txt" ) && e9b_rc=0 || e9b_rc=$?
if [ "$e9b_rc" -ne 0 ] && [ -z "$e9b" ]; then
  ok "E9 control: a path outside a non-root checkout is still refused"
else
  bad "E9 control: an out-of-checkout path canonicalized to '$e9b'"
fi

# E10 — bash 3.2 `set -u` safety (roborev job 29): the inherited-record arrays are routinely EMPTY
# (a summary-only manifest leaves the file list empty on every /proc-less host), and on bash 3.2 a
# `${#arr[@]}` length expansion of an empty array is an unbound-variable abort. No 3.2 shell is
# assumed to be installed, so this pins the construct statically: the arrays are only ever expanded
# through the `${arr[@]+…}` guard, and counted through a scalar.
if grep -nE '\$\{#TREE_INHERITED_(SUMMARY|FILE)_RELS\[@\]\}' "$GATE" >/dev/null; then
  bad "E10: an unguarded \${#TREE_INHERITED_*_RELS[@]} length expansion is back (aborts on bash 3.2 under set -u)"
  grep -nE '\$\{#TREE_INHERITED_(SUMMARY|FILE)_RELS\[@\]\}' "$GATE"
elif tp_hits_=$(grep -nE '"\$\{TREE_INHERITED_(SUMMARY|FILE)_RELS\[@\]\}"' "$GATE") && grep -vqF '[@]+"${TREE_INHERITED_' <<<"$tp_hits_"; then
  bad "E10: an inherited-record array is expanded without the \${arr[@]+…} empty-array guard"
else
  ok "E10: the (often empty) inherited-record arrays are never length-expanded or expanded unguarded (bash 3.2 set -u safe)"
fi

# E6 — ATTRIBUTION (#4171 fix 4): a self-test asserting on a nested block that stopped at the
# tree-integrity boundary reports THAT boundary as the cause, never the guard it never reached.
# shellcheck source=scripts/tests/lib/nested-gate-cause.bash
. "$SCRIPT_DIR/lib/nested-gate-cause.bash"
# In this fixture the only component before any guard is `fmt` (--only fmt).
E6_PRE='^detected-after-component: (fmt)$'
e6_out=$( nested_gate_bad "3148-no-env-report-only: an environment value defeated the schemas fail-closed guard" \
            "$E6_PRE" "$tmp/e1m-nested.txt" )
if grep -q '^FAIL - 3148-no-env-report-only: INCONCLUSIVE — the nested gate STOPPED at the tree-integrity boundary' <<<"$e6_out" \
   && grep -q 'tree-mutated-midrun' <<<"$e6_out" \
   && grep -q 'NOT the cause: an environment value defeated' <<<"$e6_out"; then
  ok "E6: a boundary-stopped nested block is reported as tree-mutation, with the guard's text labelled NOT the cause"
else
  bad "E6: the attribution helper did not lead with the tree-integrity stop"
  printf '%s\n' "$e6_out"
fi
e6_ctl=$( nested_gate_bad "3148-x: real guard failure" "$E6_PRE" "$tmp/e1-nested.txt" )
# …and a missing/empty failed-run summary BLOCKS the attribution even beside a stopped one.
: > "$tmp/e6-empty.txt"
e6_gap=$( nested_gate_bad "3148-v: one run left no block" "$E6_PRE" "$tmp/e1m-nested.txt" "$tmp/does-not-exist.txt" )
e6_gap2=$( nested_gate_bad "3148-u: one run left an empty block" "$E6_PRE" "$tmp/e1m-nested.txt" "$tmp/e6-empty.txt" )
if [ "$e6_gap" = "FAIL - 3148-v: one run left no block" ] && [ "$e6_gap2" = "FAIL - 3148-u: one run left an empty block" ]; then
  ok "E6 control: an absent or empty failed-run summary keeps the case's own text (it proves no boundary stop)"
else
  bad "E6 control: an evidence-less summary was skipped into an INCONCLUSIVE label ('$e6_gap' / '$e6_gap2')"
fi
if [ "$e6_ctl" = "FAIL - 3148-x: real guard failure" ]; then
  ok "E6 control: a nested block that did NOT stop at the boundary reports the case's own text unchanged"
else
  bad "E6 control: the helper rewrote a genuine guard failure ('$e6_ctl')"
fi
# …and with SEVERAL failed runs, one boundary stop cannot relabel another that shows a genuine
# regression (roborev job 30): the helper reports the tree only when EVERY failed run stopped first.
{ printf 'tree-integrity: PASS\nRESULT: PASS\n'; } > "$tmp/e6-genuine.txt"
e6_mix=$( nested_gate_bad "3148-z: guard regressed in one run" "$E6_PRE" "$tmp/e1m-nested.txt" "$tmp/e6-genuine.txt" )
e6_all=$( nested_gate_bad "3148-w: both stopped" "$E6_PRE" "$tmp/e1m-nested.txt" "$tmp/e1m-nested.txt" )
if [ "$e6_mix" = "FAIL - 3148-z: guard regressed in one run" ] \
   && grep -q 'INCONCLUSIVE.*(all 2 failed runs stopped there)' <<<"$e6_all"; then
  ok "E6 control: a mixed set keeps the guard's text; only an all-stopped set is reported as the tree"
else
  bad "E6 control: multi-summary attribution is wrong (mixed='$e6_mix' all='$e6_all')"
fi
# …and only POSITIVE boundary evidence relabels (roborev job 35). A stop detected after a component
# that runs AFTER the guard, or a terminal-capture failure (no boundary stop at all), keeps the
# guard's own text — even though neither block carries any guard output.
sed 's/detected-after-component: fmt/detected-after-component: core-tests/' "$tmp/e1m-nested.txt" > "$tmp/e6-late.txt"
grep -v '^components-completed:' "$tmp/e1m-nested.txt" > "$tmp/e6-terminal.txt"
e6_late=$( nested_gate_bad "3148-y: guard regressed silently" "$E6_PRE" "$tmp/e6-late.txt" )
e6_term=$( nested_gate_bad "3148-t: guard regressed, terminal capture failed" "$E6_PRE" "$tmp/e6-terminal.txt" )
if [ "$e6_late" = "FAIL - 3148-y: guard regressed silently" ] \
   && [ "$e6_term" = "FAIL - 3148-t: guard regressed, terminal capture failed" ] \
   && grep -q '^components-completed: .*run STOPPED at the tree-integrity boundary' "$tmp/e1m-nested.txt" \
   && grep -q '^detected-after-component: fmt$' "$tmp/e1m-nested.txt"; then
  ok "E6 control: without positive pre-guard boundary evidence (later stop, or no boundary stop) the guard's own text stands"
else
  bad "E6 control: a block without pre-guard boundary proof was relabelled ('$e6_late' / '$e6_term'), or the fixture lacks the proof lines"
fi

echo "----"
echo "passed: $PASS  failed: $FAIL"
[ "$FAIL" -eq 0 ]
