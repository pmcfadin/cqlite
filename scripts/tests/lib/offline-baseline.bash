# Source from a self-test that launches the real agent-gate.sh: its nested gates then read `main` from this
# checkout instead of GitHub (#4620). Idempotent. A script with its own git stubs does not source this; it
# puts offline-baseline-bin on PATH for the one nested gate that needs it. See offline-baseline-bin/git for what is intercepted.
# Refuses any other caller: a shell that sourced this would have a later real gate read `main` locally.
_offline_baseline_caller="${BASH_SOURCE[1]:-}"
_offline_baseline_dir=""
[ -z "$_offline_baseline_caller" ] ||
  _offline_baseline_dir=$(cd "$(dirname "$_offline_baseline_caller")" 2>/dev/null && pwd -P)
case "$_offline_baseline_dir:${_offline_baseline_caller##*/}" in
  */scripts/tests:test_*.sh) ;;
  *)
    echo "offline-baseline.bash: only a scripts/tests/test_*.sh script may source this (#4620)" >&2
    unset _offline_baseline_caller _offline_baseline_dir
    return 1 ;;
esac
unset _offline_baseline_caller _offline_baseline_dir
_offline_baseline_bin="$(cd "$(dirname "${BASH_SOURCE[0]}")/offline-baseline-bin" && pwd -P)"
case ":$PATH:" in
  *":$_offline_baseline_bin:"*) ;;
  *) PATH="$_offline_baseline_bin:$PATH"; export PATH ;;
esac
unset _offline_baseline_bin
