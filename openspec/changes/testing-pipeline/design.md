# Design: the S/M/L testing pipeline (issue #4259)

## Context

These constraints shape the decisions below. The numbers come from the census on c03888bff.

1. **Build cost dominates.** A cold build takes about 656 s and a warm run about 77 s. Any plan that
   adds binaries or feature sets loses more than any plan that trims tests gains.
2. **nextest runs each test in its own process.** In-memory sharing does nothing across tests. Fixture
   rebuilds cost only 7.6% of serial time, so the old design's fixture cache is dropped.
3. **Features are not additive.** The census union pass failed 44 tests, so a tier is per
   (test, feature set).
4. **The reference runner sets the budget.** The census was measured on the dev box with `-j8`. GitHub
   `ubuntu-24.04` runners have 4 vCPU. The 10-minute M target (Q60) therefore depends on consolidation,
   a cached build and sharded execution. It is a target the cutover must measure, not a figure assumed
   now.
5. **Owner rulings.** Q59 makes 0.20 the testing-pipeline release. Q60 makes M the single required check
   at about 10 min. Q61 sets the freeside windows. Campaigns never run in CI. Features must be
   load-bearing (#1698). Prefer small in-repo code over new crates (the #1700 dep ratchet).

## Decisions

### D1: The tier registry is one committed file, and binaries are themed per tier

**Chosen:** `test-data/test-tiers.yml` maps each test binary (or lib module prefix) and feature set to a
tier, with an optional disposition and isolation reason. After consolidation it holds tens of entries,
not hundreds. Themed binaries carry their tier in their name (`small_*`, `medium_*`, `large_*`), and the
nextest profiles `small`, `medium` and `large` select by that prefix. The registry is the source of truth.
The name prefix is a convenience that the inventory check verifies against the registry.

Lib unit tests default to S. The lib tests that read fixtures (at least 203 in cqlite-core, 4.6%) move
into an M themed binary, or into a lib module whose path prefix the registry names as M.

**Beat:** (a) prefix-only membership. A rename silently changes the tier, and there is nowhere to record
a feature set or a disposition. (b) `#[ignore]`. It is already overloaded here and invisible in counts.
(c) A per-test registry over today's 604 binaries. It is too large to keep and would drift. It becomes
small only after consolidation, which is why D2 comes first.

### D2: Consolidate first, guided by the census

**Chosen:** fold binaries in the order of the census's measured saving:
1. the 20 `issue_NNNN` families with three or more binaries (95 binaries, 759 s build);
2. the 143 `issue_*` binaries with fewer than 3 tests (1,064 s);
3. one compile of `cqlite-cli` lib and bin (48.8 s, 306 duplicate executions);
4. `autotests = false` on the root `cqlite` package, deciding the fate of its 13 never-run binaries;
5. fix, delete or move to L the 164 quarantined CLI tests;
6. move flight's memory-scaling tests to L.

Each step is its own PR and records before-and-after build and run times. A step that moves a test never
edits its assertions.

**Beat:** measuring a 20-binary sample before deciding, as the old D7 planned. The census already
measured the whole population: compile and codegen are the cost, and linking is only 3–7%.

### D3: Mechanical admission checks, with review as backstop

**Chosen:**
- *S isolation.* The S profile runs with `CQLITE_DATASETS_ROOT` unset and `CQLITE_TIER=small`. The shared
  fixture helpers (`datasets_root.rs`, the CLI spawn helpers) refuse under `CQLITE_TIER=small`, naming the
  caller. On Linux the S lane also runs in a network namespace with no interfaces (`unshare -n`, where
  available), so any socket use fails.
- *Duration.* A `test-tiers` gate component reads nextest's JUnit output and checks each test and binary
  against the D4 thresholds and the registry.
- *Determinism.* `proptest_cfg.rs` stops drawing a fresh seed when no seed is given. It uses the committed
  seed list unless `CQLITE_TIER` is `large` or `campaign`. Today it picks a random seed on every PR run,
  which this change fixes.

**Beat:** pure review (the old spec's approach for most shape rules). The census found 13 never-run
binaries and 164 compiled-only tests, all of which got past review.

### D4: Budgets and duration thresholds come from the census

| Item | Value | Derivation |
|---|---|---|
| S per-test | ≤ 1 s | 49 tests of 10,313 exceed 1 s |
| L admission | test > 10 s, or binary > 30 s serial | 3 tests today; 99.9% are under 5 s |
| S run / total | 60 s / 5 min cold | 189 s serial / 8 threads, with 2.5× slack; lib compile 112 s plus S units |
| M total | 10 min (Q60) | M serial 128 s; build sum 2,492 s / 8 = 5.2 min |
| Bindings lanes | 7 min each, in parallel | python 366 s, node 306 s, including the maturin/napi build |
| L nightly | 30 min, excluding campaigns | 20.1 min of measured lanes × 1.5 |

Budgets are committed in `scripts/ci/test-budgets.yml`. They are re-baselined once on the reference
runner after D2, and then change only by a reviewed diff.

### D5: The M check, and the cutover

**Chosen:** a new workflow `medium.yml` with one required context. Its jobs:
1. one job per declared feature set (a matrix), each doing a cached build of that set's test binaries
   and running its `small` and `medium` tiers in place, in the same job;
2. a nextest archive only if a feature set ever needs its tiers sharded across jobs (amended by owner
   decision Q71, 2026-12-16: on the #4718 prototype, moving a 2.1 GiB archive between jobs cost more
   than it saved, 17.8 min end to end against about 7.5 min for build and M in one job);
3. the `python` and `node` lanes in parallel;
4. the Cassandra-reads-output job (D6);
5. `static`: fmt, clippy over the declared matrix, and the policy and inventory checks.

It replaces `pr-gate.yml`'s polling of five tiers. The duplicate non-required workflows (python-ci,
node-ci, ci-minimal-features, smoke-tests, sstabledump-parity-gate, compaction-parity) fold into it or
move to L.

The cutover is a recorded event. `docs/development/testing-pipeline-cutover.md` maps every component of
the 41-component full gate and every job of the five tiers to a lane, or to a removal with its reason.
After ten consecutive in-budget PR runs, branch protection switches to the new context. `CLAUDE.md`,
`gate-ops.md`, `merge-gate.md` and `premerge-assert.sh` change in the same PR. `agent-gate.sh` keeps
`--lite` and gains `--reproduce-m`. The full mode stays for release certification on Linux.

This supersedes the standing decision that CI becomes the gate of record only after the coverage audit
and the tooling-tests tier are required (owner decisions 2026-11-02 and 2026-11-07). The equivalence
record **is** that coverage audit, and tooling-tests becomes an M lane. Q60 = a made this choice; the
design records it so that no doc keeps the older rule.

**Beat:** (a) keep the local full gate as the record and make CI advisory. That is what we have today,
and it costs about 82 min per PR. (b) Cut over immediately. That risks silently dropping coverage, the
#4420-class failure.

### D6: Cassandra reads our output, offline, in M

**Chosen:** a pinned `cassandra:5.0.8@sha256:…` image runs `sstabledump` and `sstableverify` as offline
tools over a directory of CQLite-written outputs. These tools need the JVM and Cassandra's jars, but no
node and no network. One container invocation per M run processes every output, so JVM start-up is paid
once (an estimated 20–40 s, to be measured). The expected rows are committed beside each output's
generator. This is the leg #4496 AC4 asks to be merge-gating. Live-cluster legs (#4257, CQL write
histories, `nodetool` flows) are L.

**Beat:** (a) live Cassandra in M. That needs startup of 60 s or more, is not deterministic, and would
break the budget. (b) Byte-golden comparison only. That exists only where Cassandra has an equivalent
operation, and most write verbs have none.

### D7: Campaigns: one runner, two hosts, one promotion path

**Chosen:** `scripts/campaign/run.sh <target> --host devbox|freeside --budget <dur>` wraps cargo-fuzz,
proptest at depth, the #4257 burn and `cargo-mutants` (#4500). Every run writes a manifest (target,
commit, seed, config, start, end) and a stats stream. On the dev box it pins to the reserved bench cores
(12–15 and 28–31) and never runs while `wm-bench` holds them. On freeside a scheduler (a systemd user
timer on the dev box) creates clusters through the freeside MCP or CLI inside the Q61 windows, labels
each with its purpose and window, syncs the results to the dev box, and deletes the cluster at window
close. Promotion (`scripts/campaign/promote.sh`) deduplicates findings by signature (top frames and the
panic message, or the diff shape for the burn), minimises them (`cargo fuzz tmin`, the proptest shrinker,
the #4257 shrinker), and opens or updates one issue and one PR per signature.

**Beat:** CI-hosted fuzz (today's `fuzz.yml`, failing 5 of 10 runs). It spends CI minutes on
non-deterministic red and gives no live view.

### D8: The burn test's design is deferred to #4257

This change fixes only the contract in the spec. The generator, the query matrix (the full per-partition
matrix from the #4257 design-session comment), the `tools/` crate, the live-directory mode and the
counter burn are #4257's own OpenSpec change.

## Owner decisions (resolved 2026-11-29, after Seam 1)

1. **Q62 — consolidation strictness = (a).** Every existing `issue_*` binary folds during 0.20, and the
   inventory check refuses new ones (D2 steps 1–2 cover all 377).
2. **Q63 — feature-set matrix = about 6 sets.** S: default plus `--no-default-features` minimal. M: default
   plus `legacy-heuristics`, `delta-scan` and `parquet`, each only on the binaries whose cfg sites it
   changes. L: the dhat and observability sets. Replaces today's 17 (task 2.8).
   **Q69 note (2026-12-04):** measured, and not done. The merges that are safe (`arrow`,
   `result-corruption-injection`, the default-config integration targets) save about 1.3% of gate cargo CPU.
   `scan-offload-probe` (a process-wide test semaphore override), the plain default (the only shipping-config
   lib run, #2647), `tombstones`, `work-counters` and `legacy-heuristics` cannot merge, so 13 of today's 15
   effective cqlite-core sets remain, not 6. Record: `docs/development/testing-pipeline-feature-sets.md`.
3. **Q64 — campaign observability = a published Artifact page** with live data (task 7.4). A Wintermute
   Grafana is not used: claude-dev is not in its agents list.
4. **Q65 — CI moves from Cassandra 5.0.2 to the pinned 5.0.8 at the start of 0.20**, as the first PR of
   phase 4, before any M leg is built on it (task 4.5).
5. **Q66 — D6 satisfies #4496 AC4.** The offline-tools leg is the merge-gating Cassandra-reads-output leg;
   the live-cluster read is L.

## Risks

- **10 minutes on 4 vCPU.** If the cached build plus shards cannot meet the budget, the fallback is
  larger runners (a cost decision for the owner) or moving more to L. The cutover's ten-run evidence
  rule keeps this from going live unproven.
- **Coverage loss during the moves.** Each D2 step records test counts per binary before and after, and
  the inventory check fails on a missing test.
- **Freeside leaks.** The scheduler reconciles its labelled clusters on every tick and deletes any
  cluster past its window.
- **Doctrine sprawl.** The doctrine page has a target of about 400 lines. Incident stories stay in the
  linked issues.
