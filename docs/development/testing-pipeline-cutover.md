# Testing pipeline cutover: coverage-equivalence record (issue #4259, tasks 5.1, 5.2, analysis for 4.7)

This record decides whether the Medium (M) CI check can replace the local full gate. It changes nothing: the required
context is still `required` (`pr-gate.yml`), and the local full gate is still the gate of record.

**Verdict: not safe to cut over today.** Read the gap list (section 3) before the tables.

Baseline: main at 1b66f408. `scripts/ci/check_cutover_record.py` fails when a gate component or a required-CI job has no
row here. It checks that rows exist, not that what a row says is still true. Re-verify the status columns before task 5.3,
and retire the check in the 5.3 PR.

## 0. How to read this

- **Component count: 43 at the baseline** (the design says 41). Derived from `bash scripts/agent-gate.sh --list`, which equals the
  non-comment lines of `scripts/agent-gate.components`. The 2026 census counted 41; `complexity` and `test-tiers` are newer.
- **Required CI** is one context, `required`. It runs `pr-gate-core` and polls five tiers: `flight`, `core-tests`,
  `component-tests`, `bindings-tests`, `gate-lanes` (`.github/ci-gating-tiers.yml`).
- **M today** is `.github/workflows/medium.yml`: not required, triggered only by the pipeline's own files (no `push` to
  main), default feature set, `--workspace --exclude cqlite-py`, M then S. M env: `CQLITE_DATASETS_ROOT`,
  `CQLITE_PARITY_REQUIRE_DATASETS=1`. It does **not** set `CQLITE_REQUIRE_FIXTURES`. S runs with
  `CQLITE_DATASETS_ROOT` unset.
- M builds the whole workspace at once, so features unify. `cargo tree` gives cqlite-core: `default, all-compression,
  arrow, arrow-shape-corpus, cli-helpers, parquet, producer-fault-injection, state_machine, write-support` (+ codecs).
  It does not have `tombstones`, `work-counters`, `scan-offload-probe`, `result-corruption-injection`,
  `legacy-heuristics`, `delta-scan`, `vortex`, `dhat-heap`. cqlite-node has no `write-support`.
- **Status**: `covered` = M runs the same tests, features and environment today (still not required or enforced).
  `planned N.M` = a task or lane in progress owns it; nothing is covered until it lands with the stated conditions.
  `GAP` = nothing owns it, or what is planned would not run the same thing. `GAP (partial)` = part is covered.
- **Budgets**: enforcement (tasks 3.1 and 3.2) is planned in draft PR 4736, not merged. Nothing enforces a budget today.
- **Lanes**: S, M, static, python, node, Cassandra-reads-output, L. The Cassandra-reads-output lane (task 4.3) replaces
  no existing component; it is new coverage.
- **Runtimes** are component seconds from two full-gate summaries on PR 4732 (commits 2d5a5e8 / 8470b46; 32 cores, warm
  sccache). They are not 4-vCPU CI times.
- The `static` lane is design D5 item 5. `tasks.md` has no task line for it and no lane in progress is building it, so its
  rows are GAP.

## 1. Full-gate components

<!-- BEGIN gate-components -->
| Component | What it proves | Features / environment | s | Required CI today | Target lane | Status |
|---|---|---|---|---|---|---|
| `file-size` | source-size ratchet | no cargo | 0 / 0 | gate-lanes lint | static | GAP (static job) |
| `fmt` | rustfmt clean | `cargo fmt --all --check` | 10 / 4 | pr-gate-core | static | GAP (static job) |
| `clippy` | lints under `-D warnings` | 5 passes: workspace and core/cli/flight/bindings feature lists, plus cli `tui,cli-helpers` without defaults | 210 / 132 | gate-lanes lint | static | GAP (static job) |
| `complexity` | cognitive-complexity ratchet | clippy JSON over the clippy matrix | 136 / 111 | gate-lanes lint | static | GAP (static job) |
| `roborev-lints` | workflow injection, wall-clock asserts, review guard, no-resync scans, Cassandra image pin | shell scripts | 70 / 67 | gate-lanes lint | static | GAP (static job) |
| `core-tests` | core lib, integration and doc tests | `cli-helpers`; `CQLITE_REQUIRE_FIXTURES=1`; `CQLITE_SKIP_DOCKER_TESTS=1`; nextest + `cargo test --doc` | 98 / 93 | core-tests tier | S, M; large ones L | GAP (partial): no doctests, no strict fixtures |
| `tombstones-scan` | full-scan parity with tombstone semantics | `write-support,cli-helpers,tombstones` | 18 / 19 | gate-lanes guards | M | GAP: `tombstones` is in no declared set; M runs the target without it |
| `scan-offload-guard` | I/O offload, admission bound, fan-out deadlock (lib) | `cli-helpers,scan-offload-probe` | 53 / 60 | gate-lanes guards | M | GAP: the gated targets compile to 0 tests in S and M |
| `work-counters-guard` | read-work counters (no extra reads or decodes) | `write-support,cli-helpers,state_machine,work-counters` | 27 / 34 | gate-lanes guards | M | GAP: the gated targets compile to 0 tests in S and M |
| `byte-budget-guard` | byte-bounded results, streaming aggregates | `write-support,cli-helpers,state_machine` (inside M's union, no `tombstones`) | 4 / 5 | gate-lanes guards | S | covered (no zero-test guard) |
| `arrow-parity-guard` | Arrow accessor byte identity | `arrow`; fails on 0 tests | 25 / 23 | gate-lanes guards | S | covered, but only because workspace unification turns `arrow` on; no zero-test guard |
| `memory-budget` | dhat allocation budgets (read, export, Flight, rebuild, diagnose, diff) | `dhat-heap` (+`cli-helpers,arrow`); `--test-threads=1`; `CQLITE_REQUIRE_FIXTURES=1` on 3 targets | 123 / 79 | gate-lanes guards | L (owner Q63) | planned 6.1; leaves the PR path |
| `integration-tests` | 6 golden-path targets; whole package compiles | default; `CQLITE_REQUIRE_FIXTURES=1` | 25 / 24 | component-tests | M | GAP (partial): no strict fixtures |
| `format-compat` | `format-compatibility-tests` package | default | 21 / 19 | component-tests | M | covered |
| `write-tests` | core lib in the shipping default config, plus write, salvage, rebuild, diff targets | `write-support` (= default); `CQLITE_REQUIRE_FIXTURES=1` | 64 / 63 | component-tests | S, M | GAP (partial): M's lib build has a different feature union; no strict fixtures |
| `cli-tests` | every CLI target, three passes | default; `write-support`; `--no-default-features --features tui,cli-helpers`; strict fixtures; zero-test guard | 243 / 219 | component-tests | S, M | GAP (partial): read-only pass not run; no strict fixtures; no zero-test guard |
| `compaction-byte-parity` | compaction output bytes against Cassandra-written bytes | `write-support`; `CQLITE_REQUIRE_FIXTURES=1` | 1 / 1 | gate-lanes guards | M | GAP (partial): no strict fixtures |
| `bti-multiclustering` | BTI trie shape, clustering slice, point-vs-full differential and 2 fail-closed shell controls | `state_machine,cli-helpers[,result-corruption-injection]`; `CQLITE_REQUIRE_FIXTURES=1` | 32 / 31 | gate-lanes guards | M | GAP (partial): positive control compiled out, shell controls and strict env absent |
| `query-semantics-oracle` | `SELECT` parity with Cassandra (pinned now) | `state_machine,cli-helpers,result-corruption-injection`; `CQLITE_REQUIRE_FIXTURES=1` | 1 / 2 | pr-gate-core | M | GAP (partial): positive control compiled out; no strict fixtures |
| `flight-query-semantics-oracle` | the same oracle through Flight `do_get`, and static columns | cqlite-flight default; `CQLITE_REQUIRE_FIXTURES=1` | 25 / 20 | gate-lanes guards | M | GAP (partial): no strict fixtures |
| `flight-tests` | cqlite-flight lib and bin unit tests | default; the gate requires the real `sensor_data` fixture first | 61 / 35 | flight tier (no datasets) | S | GAP (partial): S unsets `CQLITE_DATASETS_ROOT`, so `gather_real_cassandra_fixture_authoritative_counts` returns early and passes (G12) |
| `legacy-heuristics` | the opt-in feature builds and its gated tests pass | `legacy-heuristics`, `-D warnings` | 101 / 70 | gate-lanes features | M | planned 4.1 |
| `feature-iso-parquet` | `parquet` compiles without `delta-scan` | `--no-default-features all-compression,parquet`, `-D warnings` | 50 / 30 | gate-lanes features | M | planned 4.1; the registry set is default+`parquet`, which is not isolation |
| `feature-iso-delta-scan` | `delta-scan` alone: lib and derived targets | `--no-default-features all-compression,write-support,delta-scan`; strict fixtures | 66 / 39 | gate-lanes features | M | planned 4.1; the registry set is default+`delta-scan`, which is not isolation |
| `feature-iso-vortex` | `vortex` compiles alone | `--no-default-features all-compression,vortex` | 121 / 31 | none | M or static | GAP: no required CI runs it and `vortex` is in no declared set |
| `vortex-parquet-differential` | Vortex export equals Parquet export over every fixture table | core `parquet,vortex`; cli `vortex`; zero-test guards | 222 / 90 | none | M | GAP: no required CI runs it; the `vortex` targets compile to 0 tests in M |
| `python-bindings` | the whole pytest suite against a fresh maturin build | clean venv; open-files >= 4096; `RUN_SLOW_TESTS=0`; strict fixtures in CI | 204 / 178 | bindings tier | python | planned 4.2 |
| `node-bindings` | the whole jest suite, typecheck, suite reconciliation, leak budgets affirmed by name | `write-support`, `release-unwind`; `CQLITE_LEAK_BUDGET_RELAX` unset; strict fixtures | 184 / 156 | bindings tier | node | planned 4.2 |
| `binding-rust-tests` | Rust tests of ffi-common (all targets) and node (lib) | node with `write-support` | 59 / 40 | bindings tier | M | GAP (partial): ffi-common covered; node builds without `write-support` |
| `delivery-telemetry` | delivery-telemetry python tests | python3 | 0 / 0 | none | static | GAP (static job) |
| `oom-audit` | no unbounded materialisation (structural) | `xtask oom-audit --enforce` | 3 / 1 | gate-lanes lint | static | GAP (static job) |
| `parity-report` | committed parity report is current | `cassandra-parity report --check` | 5 / 0 | gate-lanes lint | static | GAP (static job) |
| `operator-metrics-doc` | generated metrics reference is current | core example `--check` | 1 / 0 | gate-lanes lint | static | GAP (static job) |
| `kit-dashboard-drift` | dashboard metric names exist in the catalog | default features | 0 / 0 | gate-lanes lint | S | covered |
| `binding-unwind-profile` | binding release profiles keep `panic=unwind` | shell | 0 / 0 | gate-lanes lint | static | GAP (static job) |
| `pub-surface` | crate root tells the truth about `pub mod` | shell | 0 / 0 | gate-lanes lint | static | GAP (static job) |
| `dep-duplicates` | duplicate-dependency ratchet (advisory, never fails) | `cargo tree` | 1 / 0 | none | static (advisory) | GAP (static job) |
| `features-load-bearing` | every declared feature changes something | `cargo metadata` | 6 / 4 | gate-lanes lint | static | GAP (static job) |
| `test-tiers` | every test target is registered | `check_test_tiers.py` | 0 / 0 | gate-lanes lint | static | GAP (static job); `medium.yml` does not run it |
| `tooling-tests` | about 120 shell and python self-tests of the gate and delivery tooling | diff-scoped (#4266) | skipped | none (advisory workflow) | M (design D5) | GAP: no task, and 1182 to 2141 s in CI, over the M budget |
| `minimal-build` | minimal feature sets build warning-free, and core lib tests compile | `all-compression`, and `write-support` alone, no defaults; `-D warnings` | 54 / 47 | gate-lanes features | S, static | planned 4.1 (registry `minimal` covers no `all-compression`/`write-support` pair and no `-D warnings`) |
| `all-features-check` | `--all-features` check and clippy (the OTLP stack) | core `--all-features --all-targets` | 113 / 67 | pr-gate-core (build and clippy) | static | GAP (static job) |
| `smoke` | the CLI reads every fixture table | default CLI + `smoke-test-all-tables.sh` | 50 / 31 | gate-lanes smoke | M | GAP: no lane runs the script |
<!-- END gate-components -->

The gate's pre-flights (component-set skew, tree integrity, disk admission, fixture and schema checks) are not components.
M has its own dataset manifest check; it has no schema pre-flight.

## 2. Required CI jobs

CI seconds are successful jobs from recent runs on `ubuntu-24.04` (2026-12-19 to 2026-12-30). Matrix jobs map to the
component rows above.

<!-- BEGIN ci-jobs -->
| Job | What it proves | Features / environment | CI s | Target lane | Status |
|---|---|---|---|---|---|
| `pr-gate.yml/pr-gate-core` | workflow policy, dataset pin, release version, Flight Dockerfile Rust pin, dataset-fetch guard, `Cargo.lock --locked`, fmt, core clippy and build at `--all-features`, core `--lib --all-features` (4 skips), query-semantics oracle; docs-only short circuit | `CQLITE_REQUIRE_FIXTURES=1` on the oracle | 522 to 532 | static, M, L | GAP: no static job for the policy steps; `--all-features` lib tests (220 run only here, per `workspace-test-disposition.txt`) are in no declared PR set |
| `pr-gate.yml/required` | waits for the tiers, fails closed on an absent or red one, `ci:waive:` break-glass | base-ref copy of the aggregator | 1044 to 1404 (mostly waiting) | removed: one required M context needs no aggregator | planned 5.3 |
| `flight-ci.yml/classify` | tier applies to the diff | path regex | 16 to 18 | removed, but see precondition P2 | planned 5.3 |
| `flight-ci.yml/test` | flight fmt, clippy `-D warnings`, lib tests | default | 171 to 220 | static, S | GAP (partial): lib covered; fmt and clippy need the static job |
| `flight-ci.yml/full` | whole `cqlite-flight` package and a release binary build | default | 454 to 471 | M, static or L | GAP (partial): tests covered; nothing in M builds `--release` |
| `flight-ci.yml/image` | container image build and push | push and dispatch only | 499 | removed from the PR check (never runs on a PR); keep on push | covered |
| `flight-ci.yml/tier-gate` | aggregates the tier | none | 3 to 4 | removed with the aggregator | planned 5.3 |
| `core-tests-ci.yml/classify` | skips only docs-only diffs | classifier | 13 to 17 | removed, but see precondition P2 | planned 5.3 |
| `core-tests-ci.yml/core_lib_doc_tests` | core lib tests, doctests, example builds | `cli-helpers`; `CQLITE_PARITY_REQUIRE_DATASETS=1` | 211 to 273 | S, M | GAP (partial): lib covered; nextest runs no doctests and builds no examples |
| `core-tests-ci.yml/core_integration_archive` | archives every core integration target whose required features are met | `cli-helpers` | 409 to 1161 | M | planned 4.1 (D5 drops the archive) |
| `core-tests-ci.yml/core_integration_partitions` | runs those targets, 3 shards | same; `REQUIRE_FIXTURES` deliberately unset (#1995) | 204 to 422 each | M; large ones L | planned 6.1 for the large ones; the rest covered |
| `core-tests-ci.yml/workspace_unit_tests` | cli lib and bins, integration-tests lib and bins, cassandra-parity, xtask, sstabledump-validator, flight-loadgen, format-validator, examples, root `cqlite` | default; 0-test guard per package | 616 to 672 | S, M | GAP (partial): the `cqlite-integration-tests` lib and `sstabledump-validator::integration_tests` are registered `large`, so M skips them |
| `core-tests-ci.yml/tier-gate` | aggregates the tier | none | 2 to 4 | removed with the aggregator | planned 5.3 |
| `component-tests-ci.yml/classify` | skips only docs-only diffs | classifier | 17 to 20 | removed, but see precondition P2 | planned 5.3 |
| `component-tests-ci.yml/gate_component` | `--only` write-tests, cli-tests, integration-tests, format-compat | strict fixtures and parity datasets | 124 to 865 per component | see section 1 | GAP (partial) |
| `component-tests-ci.yml/tier-gate` | aggregates the tier | none | 2 to 3 | removed with the aggregator | planned 5.3 |
| `bindings-tests-ci.yml/classify` | skips only docs-only diffs | classifier | 16 to 18 | removed, but see precondition P2 | planned 5.3 |
| `bindings-tests-ci.yml/gate_component` | `--only` python-bindings, node-bindings, binding-rust-tests | strict fixtures and parity datasets; Python 3.12, Node 20 | 211 to 518 per component | python, node, M | planned 4.2 (see section 1 for binding-rust-tests) |
| `bindings-tests-ci.yml/tier-gate` | aggregates the tier | none | 2 to 5 | removed with the aggregator | planned 5.3 |
| `gate-lanes-ci.yml/classify` | skips only docs-only diffs | classifier | 14 to 19 | removed, but see precondition P2 | planned 5.3 |
| `gate-lanes-ci.yml/gate_component` | `--only` in 4 groups: lint 689 to 849, guards 588 to 787, features 427 to 597, smoke 179 to 259 | strict fixtures and parity datasets; `-j2` | see left | see section 1 | GAP (partial) |
| `gate-lanes-ci.yml/tier-gate` | aggregates the tier | none | 2 to 3 | removed with the aggregator | planned 5.3 |
<!-- END ci-jobs -->

## 3. Gaps, highest risk first

Runtimes are recorded ones. "Gate s" is 32-core warm; "CPU-s" is the cold marginal build cost from
`testing-pipeline-feature-sets.md`. None of the fixes has been run.

| # | Gap | Proposed fix | Recorded cost |
|---|---|---|---|
| G1 | **Strict fixtures are off in M.** The gate sets `CQLITE_REQUIRE_FIXTURES=1` for core, write, CLI and integration tests and the oracle, parity and BTI components; `medium.yml` sets only `CQLITE_PARITY_REQUIRE_DATASETS`. A corpus-gated test with an absent fixture passes having compared nothing. | Set `CQLITE_REQUIRE_FIXTURES=1` on the M step. The nightly `gate.yml` already runs the whole gate with it in CI and passed on 2026-12-30. | no build or run time |
| G2 | **Feature-gated tests run zero tests and pass.** `work-counters` (19 targets), `scan-offload-probe` (8), `tombstones` (`issue_962` plus the tombstones variant of the scan parity), `vortex` (2 plus lib tests and the differential), the `result-corruption-injection` positive controls, node `write-support`. None of the first five sets is in `test-tiers.yml`, so the 4.1 matrix as declared would not run them. The inventory check is per target and cannot see an empty binary. The 29 `observability-testing` targets are also empty, but no gate component runs them today either. | Add M sets `work-counters`, `scan-offload-probe`, `tombstones`, `parquet,vortex` (+cli `vortex`), node `write-support`; add `result-corruption-injection` to the default set (Q69: additive). Fail a run when a registered target executes 0 tests in every set that claims it. Needs an owner ruling: Q63 said about 6 sets. | gate s: 27/34, 53/60, 18/19, 222/90 plus 121/31; CPU-s: 64, 139, 31, 319 |
| G3 | **Isolation and shipping configurations are lost.** The registry's `parquet` and `delta-scan` sets are additive on default, so neither proves isolation. No set runs the core lib in the plain shipping config (#2647), the CLI read-only build (`tui,cli-helpers`), or the minimal builds under `-D warnings`. | Define the 4.1 matrix entries with `no_default_features` exactly as the gate does, add a plain-default lib run and the read-only CLI pass. | gate s: minimal-build 54/47, parquet 50/30, delta-scan 66/39 |
| G4 | **No static job.** fmt, clippy, complexity, file-size, lints, pub-surface, features-load-bearing, test-tiers, all-features-check, oom-audit, report checks, dashboard/profile/telemetry guards, and `pr-gate-core`'s policy steps have no M owner. | Add the D5 item 5 job(s), and a task line. Split it: the CI lint group alone took 689 to 849 s and omits fmt, all-features-check and the policy steps, so one job cannot meet 10 minutes. Put clippy, complexity and all-features in separate parallel jobs. | gate s: clippy 210/132, complexity 136/111, roborev-lints 70/67, all-features 113/67 |
| G5 | **`tooling-tests` does not fit M.** D5 calls it an M lane; it has no task, is advisory in CI today, and takes 2.0 to 3.6 times the M budget. Without it, the gate's own self-tests stop blocking merges. | Keep it diff-scoped, split it into parallel shards of the required context, and add a task. Or the owner moves it to L. | 1182 to 2141 s in CI |
| G6 | **Large and dhat tests leave the PR path before L exists.** 10 targets registered `large` (crash consistency, find corpus, two BTI Docker tests, m1 memory, soak, tail latency, write-path allocs, the integration-tests lib, sstabledump-validator integration) and all `memory-budget` lanes. Several run in the gate or core tier today. | Land 6.1 before 5.3, with `memory-budget` in it. Until then keep `gate.yml` nightly. | memory-budget 123/79 gate s; whole nightly gate 5483 s on CI |
| G7 | **`--all-features` core lib tests** run only in `pr-gate-core`. Q63 puts observability sets in L. | Keep one `--all-features --lib` job in the M context until 6.1, then decide. | not separately measured |
| G8 | **Doctests and example builds** are not run by nextest. | Add `cargo test --doc` and `--examples --no-run` to the default-set job. | inside the 211 to 273 s lib/doc job; doc alone not measured |
| G9 | **Smoke over all tables** has no lane. | Run `smoke-test-all-tables.sh` in the default-set job after the build. | 50/31 gate s; 179 to 259 s as a separate CI job |
| G10 | **Binding conditions** that a new lane can silently drop (task 4.2): node strict leak budgets, suite reconciliation and leak affirmation; python clean venv and open-files floor; strict fixtures on both. | Call `agent-gate.sh --only python-bindings` / `node-bindings`, as the bindings tier does. | CI 340 to 504 (python), 392 to 518 (node), against a 420 s budget each |
| G11 | **Flight `--release` build** is not in M. | Add to a static job, or accept L. | inside the 454 to 471 s `full` job; not separately measured |
| G12 | **11 `small` targets read `CQLITE_DATASETS_ROOT`** and are not feature-gated, while S runs with it unset. One is verified to skip: the `cqlite-flight` lib (see `flight-tests`). Whether the others fall back to committed fixtures or skip was not verified. | Run S once with `CQLITE_REQUIRE_FIXTURES=1` and move the failures to M. | not measured |

### Preconditions for 5.3 that are not coverage

- **P1.** `medium.yml` must run on every PR and on push to main. Today it is path-filtered.
- **P2.** A required check must always report. M needs a docs-only short circuit, not a `paths` filter.
- **P3.** The budget is already tight at the default set alone. The three successful runs of 2026-12-16/17 spent
  496, 523 and 530 s building and 68, 87 and 88 s in M, so setup + build + M was about 590 to 640 s against 600 s. The
  whole job was 782 to 802 s. Task 4.1 records 7.6 min for a 2026-12-15 run.
- **P4.** `--reproduce-m` (task 4.6) must exist before the local full gate stops being the reproduction path.
- **P5.** Draft PR 4736 (tasks 3.1 and 3.2, not merged) enforces the budgets and makes the small tier refuse to run in CI
  without a network namespace. Its description reports that the `medium.yml` runner had none in run 49947799030
  (`isolation: none`), and that with one the 30 s per-binary budget would be breached in that run's log (`cqlite-core` lib
  67.9 s, `cqlite-flight` lib 35.3 s serial). Both must be resolved before the S rows marked `covered` hold under it.

## 4. Task 4.7: non-required duplicate workflows (recommendation only)

| Workflow | Triggers | Unique coverage | Recommendation |
|---|---|---|---|
| `python-ci.yml` | PR (paths), push, nightly. The floors, wheel builds, OS matrix and parity jobs run on a PR only with `ci:bindings-full` | Python 3.9/3.13/3.14 floor smoke of the abi3 wheel; wheel builds for linux aarch64 and macOS x86_64; full pytest on **macOS arm64 and Windows**; slow tests (`RUN_SLOW_TESTS=1`); Python/Node/CLI parity (#1455); `release-unwind` wheel | Split. PR smoke: remove once the python lane exists. Parity: fold into M (4.2). Floors, wheels, macOS, Windows, slow tests: **move to L** (nightly and release). About 279 to 348 s for the PR smoke |
| `node-ci.yml` | same shape, nightly | Node 18.17.0/20.3.0/24 floors; builds for 5 targets incl. **macOS x86_64/arm64, Windows**, linux aarch64; jest on macOS and Windows (Windows is `continue-on-error`); relaxed leak budgets | Same split: PR smoke removed once the node lane exists; floors and OS matrix **move to L**. PR smoke 282 to 339 s; macOS x86_64 build up to 1578 s |
| `ci-minimal-features.yml` | PR and push on core paths | `lz4,snappy` build; core lib tests **executed** at `all-compression` with no defaults and no datasets (the gate only compiles them); default build has no arrow/parquet; feature-list assertions | **Fold**: tests and builds into the 4.1 `minimal` set, the two guards into static. Keep until then. 23 to 167 s per job |
| `smoke-tests.yml` | nightly; PR and push only on its own script | the same script with a `--release` CLI | **Fold** into G9 for PRs; keep the release-build run as L. 263 to 372 s |
| `sstabledump-parity-gate.yml` | every PR (smoke, path-classified), push, daily, release | dataset provenance check and corruption-corpus diagnostics; `REQUIRE_FIXTURES` on compression/corruption targets; PR comment. Its 28 targets are core targets that M runs (`issue_819` and `issue_933` as S) | **Fold**: remove once G1 holds and the provenance check runs in M. 110 to 155 s |
| `compaction-parity.yml` | PR on writer, schema and CLI paths; dispatch | the only differential of CQLite compaction against **Cassandra 5.0.8's own compaction** (built from source); byte tier only on dispatch | **Keep** until 6.1, then **move to L**. Moving loses the pre-merge signal on writer changes, so the owner should confirm. 205 to 297 s |

No Windows or macOS coverage exists in the local gate or in any required tier. It exists only in `python-ci` and
`node-ci`, so removing either without an L replacement loses it.

## 5. Task 5.2: ten consecutive in-budget M runs

The counting rule, verbatim from the spec (`openspec/changes/testing-pipeline/specs/testing-pipeline/spec.md`):

> The cutover SHALL happen only when (a) a committed coverage-equivalence record maps every component and test that the
> old required tiers and the local full gate executed to an S, M or L lane, or to a recorded removal with its reason, and
> (b) the M check has met its budget on at least ten consecutive PR runs. Until both hold, the current gate-of-record rules
> stand.

The budget: "M total ≤ 10 min for the required check, with each bindings lane (Python, Node) ≤ 7 min in parallel",
measured on the reference runner. Scenario: seven consecutive in-budget runs keep the old required context.

The spec does not say the following. The proposed readings need an owner ruling before counting starts:

- Only `pull_request` runs count (the spec says "PR runs"; dispatch and push runs do not).
- A red or cancelled run: proposed, a cancelled run is ignored; a red run breaks the streak.
- "M total": proposed, the wall time of the required context, S included. `medium.yml` currently reports it without S.
- Counting starts when the gaps above are closed, since a lane that later grows is a different check.

| # | PR | Head sha | Run id | Date | M total (s) | python (s) | node (s) | Within budget |
|---|---|---|---|---|---|---|---|---|
| 1 | | | | | | | | |
| 2 | | | | | | | | |
| 3 | | | | | | | | |
| 4 | | | | | | | | |
| 5 | | | | | | | | |
| 6 | | | | | | | | |
| 7 | | | | | | | | |
| 8 | | | | | | | | |
| 9 | | | | | | | | |
| 10 | | | | | | | | |
