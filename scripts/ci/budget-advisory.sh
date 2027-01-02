#!/usr/bin/env bash
# budget-advisory.sh -- write one M-check lane's wall time against its D4 budget to the step summary (#4259).
#
#   scripts/ci/budget-advisory.sh <label> <job-start-epoch> <budget-seconds> [setup-done-epoch [build-done-epoch]]
#
# The optional epochs split the wall time into setup / build / run (an absent one means that phase never finished).
#
# ADVISORY: it never fails a lane over budget, nor over an epoch it cannot use: without a start time the line reads
# "not measured" (the start step may not have run). Only a wrong argument count fails. Budget enforcement
# (tasks 3.1/3.2) replaces this one script.
set -euo pipefail
[ "$#" -ge 3 ] && [ "$#" -le 5 ] || { echo "usage: budget-advisory.sh <label> <start-epoch> <budget-seconds> [setup-done [build-done]]" >&2; exit 2; }

emit() {
  echo "$1"
  echo "$1" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
}
# a positive decimal integer without a leading zero (which bash arithmetic would read as octal)
epoch() { [[ "$1" =~ ^[1-9][0-9]*$ ]]; }

now=$(date +%s)
if ! epoch "$2" || [ "$2" -gt "$now" ]; then
  emit "test-budget: $1 wall not measured (no usable start time), $3 s budget (advisory, never fails)"
  exit 0
fi
wall=$(( now - $2 ))
verdict=within
[ "$wall" -le "$3" ] || verdict=OVER
phases=""
if [ -n "${4:-}" ]; then
  if ! epoch "$4"; then
    phases="phases not measured"
  elif [ -z "${5:-}" ]; then
    phases="setup $(( $4 - $2 ))s, then $(( now - $4 ))s"
  elif ! epoch "$5"; then
    phases="setup $(( $4 - $2 ))s, build and run not measured"
  else
    phases="setup $(( $4 - $2 ))s, build $(( $5 - $4 ))s, run $(( now - $5 ))s"
  fi
  phases=" ($phases)"
fi
emit "test-budget: $1 wall ${wall}s${phases}, ${verdict} the $3 s budget (advisory, never fails)"
