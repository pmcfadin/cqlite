# Proposal: the S/M/L testing pipeline (issue #4259)

**Milestone:** 0.20 (the testing-pipeline release, owner Q59 = a) · **Priority:** P1 ·
**Routing:** design-driven. It defines how every test is shaped and placed, what the PR gate of record
is, and what the project claims about its own verification. · **Issue:** #4259 (epic) ·
**Folds in:** #4496 (write-verb contract), #4257 (random schema and history burn), #4258 (docs headline),
the open 0.19 testing gaps (`docs/development/release-0.19-plan.md`, "Testing regimen"). ·
**Supersedes:** the stranded `testing-strategy` change (branch `issue-4259-testing-strategy` @233a0bbd,
written before the history rewrite). Its differential contract shipped in 0.19 (#4255 → #4521,
#4256 → #4570), so this change keeps only the parts that still apply.
**Evidence:** the test-pipeline census on c03888bff
(`/home/dev/.cache-dev/cqlite-planning-0.20/census-4259/REPORT.md`) and the owner rulings Q59–Q61 posted
on #4259 on 2026-11-28.

## Why

The census measured where the testing cost goes:

1. **Building costs far more than running.** There are 604 test binaries holding 10,313 tests. A warm run
   of all of them takes about 77 s. A cold build takes about 656 s.
2. **One-off test binaries dominate the build.** 377 `issue_*` binaries (62% of all binaries) hold 22% of
   the tests and cost 69% of build time. 143 of them hold fewer than 3 tests each.
3. **Each test runs about twice.** The full gate makes 22,023 Rust test executions for 10,647 distinct
   tests. Most of the repeats are the 4,417-test core lib, rerun under four feature sets. The core lib is
   compiled under 17 feature sets (Q69 measured 15 effective cqlite-core sets, 13 after the safe merges; see
   `docs/development/testing-pipeline-feature-sets.md`).
4. **CI repeats the local gate.** Every PR pays for the local full gate (about 24 min) and then for CI
   (the `required` check: median 58 min). Three of CI's five required tiers run
   `agent-gate.sh --only <components>`, which re-executes the local gate's own components.
5. **Some tests run nowhere.** 13 root-package binaries (67 tests) are in no gate component. 164
   quarantined CLI tests compile on every build and never run.
6. **No tier is defined by what it proves.** Tiers today are named after where they run (local gate,
   CI tiers, nightly lanes), not after the confidence each one gives. So a slow or timing-sensitive test
   lands on the merge path, and a nightly red blocks nothing (#2911).

The 0.19 evaluation also left these gaps open:
- Nothing merge-gating has Cassandra read a CQLite-written SSTable.
- CI runs Cassandra 5.0.2 while the authority is 5.0.8.
- Nothing fuzzes above the decoder layer beyond the 0.19 tool targets.
- Every oracle fixes one schema per fixture.

## What changes

Three tiers, each with its own confidence line, enforced size rules and budgets:

| Tier | Confidence line | Runs | Budget |
|---|---|---|---|
| **Small (S)** | The logic is right against our model. Hermetic, in-process, deterministic. | Every commit, local and CI | run ≤ 60 s, total ≤ 5 min cold |
| **Medium (M)** | We match Cassandra on known, real data. Committed Cassandra-written fixtures and oracles, deterministic. | **The single required CI check: the PR gate of record** | total ≤ 10 min; bindings lanes ≤ 7 min each, in parallel |
| **Large (L)** | It holds on data we didn't design, at scale, against live Cassandra. | Nightly, weekly, release | nightly ≤ 30 min excluding campaigns |

Depth is a second axis. Property and fuzz targets exist at every tier, with a different depth at each:
fixed small seeds in S, deterministic replay of committed findings in M, and open-ended **campaigns** that
never run in CI. Campaigns run on the dev box's reserved cores and in scheduled freeside windows, with
live observability. Their findings are minimised and promoted into the M replay set automatically.

Supporting rules:
- **Tier per (test, feature set).** Features are not additive, so a tier is assigned per test and feature
  set. Each tier declares the feature sets it runs, and the core lib runs once per declared set.
- **Duration is a tier rule.** A test over 10 s, or a binary over 30 s of serial time, is L. Wall-clock
  and host-dependent asserts are L only.
- **No unexecuted tests.** Every compiled test binary maps to a tier lane or carries a recorded
  disposition.
- **Consolidated binaries.** Tests live in a few themed binaries per tier, not one binary per issue. A new
  test is a module in an existing binary unless it earns its own target.
- **Cassandra reads our output in M.** A pinned Cassandra 5.0.8 image runs the offline tools
  (`sstabledump`, `sstableverify`) over CQLite-written outputs. This needs no cluster and is deterministic
  (#4496 B). The live-cluster legs (#4257's burn oracle) run in L.
- **One authority version.** Every Cassandra leg pins 5.0.8 by image digest.
- **Cut over to M only with evidence.** M becomes the required check only after a coverage-equivalence
  record and a measured budget run. The local full gate then becomes the way to reproduce M, and stops
  being the gate of record.

## Non-goals

- **The #4257 generator's internal design.** This change fixes the campaign contract #4257 must meet. The
  generator and query-matrix design is its own change when #4257 is activated.
- **The #4496 verb-side behaviour.** Self-verifying writers (part C) change verb behaviour. Each write verb
  takes that as a delta in its own 0.21 change. This change provides the test harnesses for parts A and B.
- **Mutation testing as a gate.** `cargo-mutants` (#4500) stays a weekly advisory campaign.
- **Formal methods.** The Kani spike (#4499) is separate. Lean is not adopted (0.19 plan).
- **Coverage-driven test pruning.** Deferred until a tier approaches its budget.
- **Changing what a test asserts.** Moving a test between tiers or binaries never weakens its assertions.
- **Write verbs.** They are in milestone 0.21.

## Doctrine impact

- `CLAUDE.md` "The agent gate" and "Testing" change at cutover. The required M check becomes the gate of
  record, and the local full gate becomes reproduction. Until cutover, the current text stands.
- A new agent doctrine page, `agents-developing/testing-pipeline`, holds the tiers, size rules, depth
  axis, oracle classes and campaign contract. `test-oracles.md` gains the write-verb rule (#4496 AC6).
- The public "How CQLite Is Tested" section (#4258) ships in 0.20, with a known-blind-spots page.
- `gate-ops.md`, `merge-gate.md`, `premerge-assert.sh` and `.github/ci-gating-tiers.yml` change at
  cutover.
- No change to the no-heuristics mandate, the version floor or the #1406 write-claim boundary.

## Impact

- `cqlite-core/tests/`, `cqlite-cli/tests/`, `cqlite-flight/tests/` and the root `cqlite` package: test
  binaries consolidate into per-tier themed binaries (`autotests = false` where needed).
- `.config/nextest.toml`: `small`, `medium` and `large` profiles. A committed tier registry and an
  inventory check.
- `.github/workflows/`: a new `medium.yml` required check that replaces the five polled tiers. L lanes
  are consolidated under scheduled workflows.
- `scripts/`: a budget and inventory component, a campaign runner and a finding-promotion tool.
- Freeside: a scheduler that creates and deletes clusters within the Q61 windows.
- `tools/`: the #4257 burn harness crate (its own change).
