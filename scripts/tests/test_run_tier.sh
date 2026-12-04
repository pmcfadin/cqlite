#!/usr/bin/env bash
# test_run_tier.sh -- self-test for scripts/ci/run-tier.sh (#4259, task 1.4). Hermetic: a fake `cargo` (and a fake
# `unshare` where a case needs one) are put first on PATH; nothing builds and nothing needs a namespace.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN="$(cd "$HERE/../.." && pwd)/scripts/ci/run-tier.sh"
W="$(mktemp -d "${TMPDIR:-/tmp}/run-tier-selftest.XXXXXX")" || exit 2
trap 'rm -rf "$W"' EXIT
PASS=0; FAILN=0
ok()  { PASS=$((PASS+1)); echo "ok   $*"; }
bad() { FAILN=$((FAILN+1)); echo "FAIL $*"; }
mkdir -p "$W/bin" "$W/nounshare"
cat >"$W/bin/cargo" <<'SH'
#!/usr/bin/env bash
echo "CARGO-ARGS: $*"
echo "CARGO-TIER: ${CQLITE_TIER-unset}"
echo "CARGO-DATASETS: ${CQLITE_DATASETS_ROOT-unset}"
echo "CARGO-OFFLINE: ${CARGO_NET_OFFLINE-unset}"
exit "${FAKE_CARGO_RC:-0}"
SH
chmod +x "$W/bin/cargo"
# fake unshare: succeeds as a probe (`unshare -n true`), and as a wrapper prints what it was asked and runs the command
cat >"$W/bin/unshare" <<'SH'
#!/usr/bin/env bash
if [ "${FAKE_UNSHARE_DENY:-}" = 1 ]; then exit 1; fi
if [ "${FAKE_UNSHARE_N_DENY:-}" = 1 ] && [ "$1" = -n ]; then exit 1; fi
flags="$1"; shift
[ "${1:-}" = "--" ] && shift
if [ "${1:-}" = true ]; then exit 0; fi
echo "FAKE-UNSHARE: $flags"
exec "$@"
SH
chmod +x "$W/bin/unshare"
# RUN_TIER_UNAME=Linux by default: the self-test must not depend on the host OS (macOS has no netns).
run() { OUT="$(env RUN_TIER_UNAME=Linux "$@" 2>&1)"; RC=$?; }
P="$W/bin:$PATH"

run PATH="$P" CQLITE_DATASETS_ROOT=/some/root "$RUN" small -p cqlite-core
[ "$RC" -eq 0 ] && grep -q '^isolation: netns$' <<<"$OUT" && grep -q 'FAKE-UNSHARE: -n' <<<"$OUT" && ok "S1 small runs under unshare -n and prints isolation: netns" || bad "S1 rc=$RC: $OUT"
grep -q 'CARGO-ARGS: nextest run --profile small -p cqlite-core' <<<"$OUT" && grep -q 'CARGO-TIER: small' <<<"$OUT" && ok "S2 small passes the profile and extra args through, CQLITE_TIER=small" || bad "S2: $OUT"
grep -q 'CARGO-DATASETS: unset' <<<"$OUT" && ok "S3 small UNSETS CQLITE_DATASETS_ROOT" || bad "S3: $OUT"
# S3b: the BUILD (--no-run) runs OUTSIDE the namespace and online; the EXECUTION runs inside, offline
nb="$(grep -n 'CARGO-ARGS: nextest run --no-run --profile small -p cqlite-core' <<<"$OUT" | head -1 | cut -d: -f1)"
nu="$(grep -n 'FAKE-UNSHARE' <<<"$OUT" | head -1 | cut -d: -f1)"
{ [ -n "$nb" ] && [ -n "$nu" ] && [ "$nb" -lt "$nu" ]; } && ok "S3b the --no-run build precedes (is outside) the unshare" || bad "S3b build/unshare order (nb=$nb nu=$nu): $OUT"
[ "$(grep -c 'CARGO-OFFLINE: unset' <<<"$OUT")" -eq 1 ] && [ "$(grep -c 'CARGO-OFFLINE: true' <<<"$OUT")" -eq 1 ] && ok "S3c build online, execution CARGO_NET_OFFLINE=true" || bad "S3c: $OUT"
run PATH="$P" FAKE_UNSHARE_N_DENY=1 "$RUN" small
[ "$RC" -eq 0 ] && grep -q 'FAKE-UNSHARE: -rn' <<<"$OUT" && grep -q '^isolation: netns (user namespace; tests run as uid 0' <<<"$OUT" && ok "S3d -n denied falls back to -rn and says it runs as uid 0" || bad "S3d rc=$RC: $OUT"
FB="$W/failbin"; mkdir -p "$FB"; cp "$W/bin/unshare" "$FB/unshare"
printf '#!/usr/bin/env bash\ncase "$*" in *--no-run*) echo BUILD-BROKE; exit 101;; esac\necho EXECUTED\n' >"$FB/cargo"; chmod +x "$FB/cargo"
run PATH="$FB:$PATH" "$RUN" small
[ "$RC" -eq 1 ] && grep -q BUILD-BROKE <<<"$OUT" && ! grep -q EXECUTED <<<"$OUT" && ok "S3e a failed build stops before executing" || bad "S3e rc=$RC: $OUT"
run PATH="$P" FAKE_UNSHARE_DENY=1 "$RUN" small
[ "$RC" -eq 0 ] && grep -qE '^isolation: none \(unshare -n and -rn are not permitted' <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small' <<<"$OUT" && ok "S4 denied unshare degrades to 'isolation: none (reason)' and still runs" || bad "S4 rc=$RC: $OUT"
# no unshare at all: a PATH with only a fake cargo and the basic tools
for t in bash uname env dirname; do ln -sf "$(command -v $t)" "$W/nounshare/$t"; done
cp "$W/bin/cargo" "$W/nounshare/cargo"
run PATH="$W/nounshare" "$(command -v bash)" "$RUN" small
[ "$RC" -eq 0 ] && grep -q '^isolation: none (unshare not installed)$' <<<"$OUT" && ok "S5 missing unshare is named" || bad "S5 rc=$RC: $OUT"
run PATH="$P" CQLITE_DATASETS_ROOT=/some/root "$RUN" medium
[ "$RC" -eq 0 ] && grep -q '^isolation: none (medium tier needs the network)$' <<<"$OUT" && grep -q 'CARGO-TIER: medium' <<<"$OUT" && grep -q 'CARGO-DATASETS: /some/root' <<<"$OUT" && ! grep -q FAKE-UNSHARE <<<"$OUT" && ok "S6 medium: no namespace, datasets root kept, CQLITE_TIER=medium" || bad "S6 rc=$RC: $OUT"
run PATH="$P" "$RUN" large --no-fail-fast
[ "$RC" -eq 0 ] && grep -q 'CARGO-ARGS: nextest run --profile large --no-fail-fast' <<<"$OUT" && grep -q 'CARGO-TIER: large' <<<"$OUT" && ok "S7 large" || bad "S7 rc=$RC: $OUT"
run PATH="$P" FAKE_CARGO_RC=7 "$RUN" medium
[ "$RC" -eq 7 ] && ok "S8 the nextest exit code is propagated" || bad "S8 rc=$RC"
run PATH="$P" "$RUN" huge
[ "$RC" -eq 2 ] && grep -q usage <<<"$OUT" && ok "S9 an unknown tier is a usage error (exit 2)" || bad "S9 rc=$RC: $OUT"
run PATH="$P" "$RUN"
[ "$RC" -eq 2 ] && ok "S10 no tier is a usage error (exit 2)" || bad "S10 rc=$RC"
run PATH="$P" RUN_TIER_UNAME=Darwin "$RUN" small
[ "$RC" -eq 0 ] && grep -q '^isolation: none (not linux)$' <<<"$OUT" && ! grep -q FAKE-UNSHARE <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small' <<<"$OUT" && ok "S11 non-Linux uname prints 'isolation: none (not linux)' and runs without a namespace" || bad "S11 rc=$RC: $OUT"
# S12: --archive-file (both spellings) skips the --no-run pre-build and still runs inside the namespace
run PATH="$P" "$RUN" small --archive-file /x/a.tar.zst --workspace-remap .
[ "$RC" -eq 0 ] && ! grep -q -- '--no-run' <<<"$OUT" && grep -q 'FAKE-UNSHARE: -n' <<<"$OUT" && grep -q 'CARGO-ARGS: nextest run --profile small --archive-file /x/a.tar.zst --workspace-remap \.' <<<"$OUT" && [ "$(grep -c '^CARGO-ARGS:' <<<"$OUT")" -eq 1 ] && ok "S12 --archive-file skips the pre-build, one cargo run inside the namespace" || bad "S12 rc=$RC: $OUT"
run PATH="$P" "$RUN" small --archive-file=/x/a.tar.zst
[ "$RC" -eq 0 ] && ! grep -q -- '--no-run' <<<"$OUT" && ok "S12b --archive-file=PATH form also skips the pre-build" || bad "S12b rc=$RC: $OUT"
run PATH="$P" "$RUN" small -- --archive-file
[ "$RC" -eq 0 ] && grep -q -- '--no-run' <<<"$OUT" && ok "S12c --archive-file after -- is a test argument: the pre-build still runs" || bad "S12c rc=$RC: $OUT"
echo "run-tier self-test: $PASS passed, $FAILN failed"
[ "$FAILN" -eq 0 ]
