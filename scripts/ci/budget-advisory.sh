#!/usr/bin/env bash
# budget-advisory.sh -- write one M-check lane's wall time against its D4 budget to the step summary (#4259).
#
#   scripts/ci/budget-advisory.sh <label> <job-start-epoch-seconds> <budget-seconds>
#
# ADVISORY: it never fails a lane over budget. Budget enforcement (tasks 3.1/3.2) replaces this one script.
set -euo pipefail
[ "$#" -eq 3 ] || { echo "usage: budget-advisory.sh <label> <start-epoch> <budget-seconds>" >&2; exit 2; }
wall=$(( $(date +%s) - $2 ))
verdict=within
[ "$wall" -le "$3" ] || verdict=OVER
echo "test-budget: $1 wall ${wall}s, ${verdict} the $3 s budget (advisory, never fails)" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
