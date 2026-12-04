# cqlite-core feature-set consolidation: measured, not done (issue #4259, task 2.8, Q69)

**Outcome:** no gate change. Merging the feature sets that are safe to merge saves about 1.3% of the full gate's cargo
CPU, which is within run-to-run noise. The owner closed task 2.8 as measured (Q69, 2026-12-04). This record keeps the
numbers and the reasons so nobody has to measure it again.

## Method

The measurement ran on 2026-12-04 against main at 15f4dc8a, with test `opt-level = 0`.

1. **Cold full gate.** A fresh per-worktree target dir with `CQLITE_DISABLE_SCCACHE=1`, plus a `cargo` shim on `PATH`
   that logged every invocation's argv and its wall, user and sys time (children included). The gate passed in about
   21 minutes and used 128 cargo CPU-minutes.
2. **Cold build-only replays.** Each step was `cargo test --no-run` with the exact package, features and targets the
   gate uses, sccache off and `CARGO_INCREMENTAL=0`. Each scenario used a fresh target dir, primed with core-tests'
   set first.

Cargo adds a package's default features to `--features` unless `--no-default-features` is passed. So
`--features write-support` and `--features "state_machine cli-helpers"` are just "default" and "default plus
cli-helpers", and the gate's invocations reduce to **15 distinct effective cqlite-core sets**. A first count said 14,
because the analyzer read a space-separated `--features` list as one feature.

## Marginal cold build cost per set (CPU-s, after core-tests' set)

| set | CPU-s |
|-----|-------|
| core-tests base (`cli-helpers`), all targets | 613 |
| `parquet,vortex` lib | 319 |
| `scan-offload-probe` | 139 |
| plain default (`write-tests --lib` and its targets) | 85 |
| `work-counters` / `tombstones` | 64 / 31 |
| `result-corruption-injection` / `arrow` | 43 / 29 |
| no-default `parquet` / `vortex` isolation lanes | 73 / 40 |

Running the isolation lanes as `cargo check --profile test` is not cheaper, because check metadata for the
no-default-features dependencies isn't shared with the build.

## Why most sets cannot merge

A set can join core-tests' set only if switching its feature on changes nothing that the other tests observe.

| feature | can merge? | evidence |
|---------|------------|----------|
| `cli-helpers` | yes | adds a TOC-walk counter only |
| `arrow`, `parquet`, `vortex`, `delta-scan` | yes | purely additive: no `not(feature = ...)` sites |
| `result-corruption-injection` | yes | inert unless a test arms its `ARMS` registry: with no arm, `corrupt_with` returns `false` (`query/result_corruption.rs:104-115`) |
| `scan-offload-probe` | **no** | `set_test_limit` installs a process-wide low-cap admission semaphore and zeroes the global in-flight counters. `issue_1594_fanout_deadlock_test` calls it from the lib, so in `write-tests`' in-process `cargo test --lib` it would throttle and perturb about 4,700 concurrent lib tests |
| plain default | **no** | `write-tests --lib` is the only cqlite-core lib run in the exact shipping configuration, the probes-off posture that #2647 keeps on purpose (`gate-ops.md`, "Guard-cluster compile/link/exec profile") |
| `tombstones` | **no** | 196 `not(feature = "tombstones")` sites; changes read semantics |
| `work-counters` | **no** | compiles out `debug_assert_trusted_prefix` on the LIMIT pushdown path |
| `legacy-heuristics` | **no** | 20 `not()` sites |

What can merge is `arrow`, `result-corruption-injection` and the default-config integration targets: about 100 CPU-s,
or 1.3%. Q63's "about 6 sets" would have needed the unsafe merges. With only the safe ones, 13 of today's 15 effective sets
remain:

| # | effective cqlite-core set | runs in |
|---|---------------------------|---------|
| 1 | default + `cli-helpers` (would absorb `arrow` and `result-corruption-injection`) | core-tests and most guards |
| 2 | default (shipping configuration) | `write-tests --lib`, compaction-byte-parity, kit-dashboard-drift |
| 3 | default + `cli-helpers,scan-offload-probe` | scan-offload-guard |
| 4 | default + `cli-helpers,tombstones` | tombstones-scan |
| 5 | default + `cli-helpers,work-counters` | work-counters-guard |
| 6 | default + `legacy-heuristics` | legacy-heuristics |
| 7 | default + `parquet,vortex` | vortex-parquet-differential |
| 8 | default + `arrow,cli-helpers,dhat-heap` | memory-budget (L tier) |
| 9 | no-default + `all-compression` | minimal-build |
| 10 | no-default + `write-support` | minimal-build |
| 11 | no-default + `all-compression,parquet` | feature-iso-parquet |
| 12 | no-default + `all-compression,vortex` | feature-iso-vortex |
| 13 | no-default + `all-compression,write-support,delta-scan` | feature-iso-delta-scan |

Rows 9 to 13 are deliberate no-default-features checks (#1699, #3725). Only `--all-features` check/clippy runs
are outside this list.

## Where the cost is instead (CPU-s in the cold gate)

| invocation | CPU-s |
|------------|-------|
| core-tests nextest run | 924 |
| cqlite-cli `write-support` tests | 662 |
| core `parquet,vortex --lib export::vortex::` | 488 |
| core no-default `vortex` lib (first build of vortex deps) | 465 |
| node binding build (`release-unwind` profile) | 403 |
| python binding build (`release-unwind` profile) | 391 |
| cqlite-cli `--features vortex` | 303 |
| core `--all-features` check | 292 |

The bindings' optimized `release-unwind` builds, about 800 CPU-s together, are the next lever to measure.

## Bindings build profile (Q70, record only)

Measured 2026-12-04 on a core-touching rebuild under sccache: each binding's shipped `release-unwind` build (fat LTO, one codegen unit) takes about 130 s wall and 128 CPU-s, most of it the serial LTO link. Building the gate's bindings with the `dev` profile would save about 160 CPU-s and 3.5 min of component wall per gate, with identical test results (jest 602 passed, pytest 855 passed); pytest runs about 20 s slower. An opt3 profile without LTO saves the wall time but uses more CPU. The owner kept the shipped profile in the gate so the LTO build stays checked before merge.
