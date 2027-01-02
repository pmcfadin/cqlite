# Source from a self-test that launches the real agent-gate.sh: its nested gates then read `main` from this
# checkout instead of GitHub (#4620). Idempotent. A script with its own git stubs does not source this; it
# puts offline-baseline-bin on PATH for the one nested gate that needs it. See offline-baseline-bin/git for what is intercepted.
_offline_baseline_bin="$(cd "$(dirname "${BASH_SOURCE[0]}")/offline-baseline-bin" && pwd -P)"
case ":$PATH:" in
  *":$_offline_baseline_bin:"*) ;;
  *) PATH="$_offline_baseline_bin:$PATH"; export PATH ;;
esac
unset _offline_baseline_bin
