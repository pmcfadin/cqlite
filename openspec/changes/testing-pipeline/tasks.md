# Tasks: testing-pipeline (issue #4259)

Each numbered phase ships as one or more child issues and PRs (1:1:1:1). Every PR follows the implement
loop: `--lite` on each round, then rust-reviewer and roborev
(`bash scripts/flow/roborev-review.sh --agent <agent> --model <model>`), then flow-closer: rebase, the
full gate once, C (spec-auditor against this spec), roborev last, premerge-assert, and arm the merge.
Until the cutover in phase 5, the local full gate stays the gate of record.

## 1. Registry and inventory (surface: the `test-tiers` gate component)

- [x] 1.1 `test-data/test-tiers.yml` schema and loader. Seed it from the census `raw/binaries.tsv` draft
      tiers.
- [x] 1.2 An inventory check: every compiled test binary per feature set is registered, executed by a
      lane or has a disposition; expired quarantines fail; it reports `0 RECOGNISED`, never a bare 0.
- [x] 1.3 A duration check from nextest JUnit (S ≤ 1 s, L > 10 s per test or > 30 s per binary). Advisory
      today (`check_test_tiers.py --durations`); the strict check is turned on in phase 2.
- [x] 1.4 S isolation: fixture and spawn helpers refuse under `CQLITE_TIER=small`; S lane runs under
      `unshare -n` where available.
- [x] 1.5 Determinism: `proptest_cfg.rs` uses committed seeds outside `large` or `campaign`; seed and
      case-count overrides are refused in M.
- [x] 1.6 Cassandra pin check: every image reference is the 5.0.8 digest. (Moved to the 5.0.8 PR, task 4.5:
      today's CI uses 5.0.2, so the check would fail main until that switch lands.)
- [x] 1.7 `.config/nextest.toml` profiles `small`, `medium` and `large`.

## 2. Consolidation (surface: `cargo nextest` per profile; build-time record per PR)

- [ ] 2.1 Fold the 20 `issue_NNNN` families with three or more binaries. (Part 1: 8 of 20 families attempted, 7 folded, see
      `docs/development/testing-pipeline-consolidation.md`. Part 2: 10 families attempted, 8 folded, see
      `docs/development/testing-pipeline-consolidation-part2.md`. Not yet folded: #953 and #2684 (isolation), #3790 (mixed tiers).)
- [ ] 2.2 Fold the 143 `issue_*` binaries with fewer than 3 tests into themed binaries. (Part A: 39 of 122 core binaries
      into six themed binaries, see `docs/development/testing-pipeline-consolidation-small-a.md`.)
- [x] 2.3 Compile `cqlite-cli` lib and bin once. (Figures in
      `docs/development/testing-pipeline-consolidation-cli-compile.md`.)
- [x] 2.4 `autotests = false` on root `cqlite`; decide each of its 13 never-run binaries. (Owner decisions
      2026-12-16: 8 deleted (33 compiled tests: P0_4_modern_format_tests, cache_metrics_test, the three
      schema_discovery/schema_integration files, security_integration_tests, sstable_reading_validation,
      test_import_validation); 6 folded into three cqlite-core S binaries, 34 tests -> 28: `small_crc_synthetic`
      (the three CRC files, 2 exact-duplicate tests dropped), `small_header_security` (sstable_security_test),
      `small_database_contracts` (test_query_fix + 3 of schema_parity_test's 7 tests; the 3 are the ones no other
      test covers, one more than the decision's 2 because `validate_schema` has no other test). The root keeps
      six explicit `[[test]]` entries, the files the gate runs through `cqlite-integration-tests`. The 8 deleted
      files and `tests/sstable_reading/` were unbuilt after the folding PR (`autotests = false`, no `[[test]]`
      entry, `test-tiers.yml` entries removed); the file deletions landed in a separate PR so roborev could
      review the folding diff, #3252.)
- [x] 2.5 Fix, delete or move to L the 164 quarantined CLI tests. Done (owner decisions 2026-12-16): "164" is the default-feature test count of the 8 gate-quarantined `cqlite-cli` binaries (211 with the never-enabled `integration-tests` feature). Fixed and released: `parquet_writer_tests` (S), `comprehensive_select_test` (M, fails closed per table), `table_snapshot_tests` (M, goldens refreshed); `error_handling_tests`' injection and traversal cases were ported to `cli_security_tests`. Deleted in a separate PR (split out so roborev could review the other diffs, #3252): `integration_sstable_tests`, `end_to_end_tests`, `error_handling_tests`, `integration_tests`, `test_runner`; that PR also dropped the `integration-tests` feature and the gate's `QUARANTINE=` list (a self-test now asserts it stays gone).
- [x] 2.6 Move flight memory-scaling tests and other duration-rule L tests (crash-consistency's two 39 s
      tests, `find_corpus`) to L binaries. (Crash-consistency and `find_corpus` moved to `large_crash_consistency` and
      `large_find_corpus`; the flight lib tests need `cfg(test)` `testutil` and the registry has no lib-module prefix, so
      they stay in the S lib: registry gap, phase 2.7. See `docs/development/testing-pipeline-consolidation-large.md`.)
- [ ] 2.7 Move fixture-reading core lib tests to M.
- [x] 2.8 Closed as measured, not done (Q69). Was: collapse the core-lib reruns to one run per declared feature set
      (Q63: about 6 sets). Measured: the safe merges save about 1.3% of gate CPU, so the gate is unchanged;
      13 of the 15 effective sets remain. See `docs/development/testing-pipeline-feature-sets.md`.

## 3. Budgets (surface: the `test-budget:` summary line)

- [ ] 3.1 `scripts/ci/test-budgets.yml` at the D4 values.
- [ ] 3.2 The tier runner emits `test-budget:` and fails on a breach, naming the binary, time, budget and
      remedies; a self-test in `scripts/tests/`.
- [ ] 3.3 Re-baseline on the reference runner after phase 2.

## 4. M check (surface: `.github/workflows/medium.yml`)

- [ ] 4.1 One job per feature set: cached build, S and M run in place (D5 as amended, Q71). (Prototype:
      `medium.yml`, default set only, non-required, PR trigger scoped to the pipeline's files until green.
      First timings, ubuntu-24.04, 2026-12-04: S 6,814 tests in 34 s, M 3,336 in 81 s; the default-set
      archive was 6.9 GiB with line tables and 2.1 GiB without debug info, and moving it dominated: end to
      end 17.8 min (build job 12 min, artifact download 2.6-3.4 min per tier job); sccache never hit,
      because incremental compilation is non-cacheable (643 of 675 requests). 2026-12-15: one job that
      builds once and runs M then S from the same tree, with no archive and no transfer, measured M total
      (setup + build + M) 7.6 min with a warm target/ cache and 7.5 min cold, within the 10 min budget;
      whole job 8.6 min warm, including S. The archive-per-job shape returns only if per-feature-set
      sharding needs it.)
- [ ] 4.2 Python and Node lanes in parallel, ≤ 7 min each.
- [ ] 4.3 Cassandra-reads-output harness (D6): pinned 5.0.8 image, one invocation per run, committed
      expected rows; first wired for the existing flush/compaction writer and `rebuild`/`salvage`
      outputs (#4496 AC3/AC4).
- [ ] 4.4 The #4496 A relation module in `tests/support/`, with its first callers (#4496 AC1/AC2).
- [x] 4.5 Move CI's Cassandra from 5.0.2 to the pinned 5.0.8 (Q65: first PR of phase 4).
- [ ] 4.6 `agent-gate.sh --reproduce-m` runs the same lanes locally.
- [ ] 4.7 Fold or move the duplicate non-required workflows.

## 5. Cutover (surface: branch protection, `premerge-assert.sh`)

- [ ] 5.1 `docs/development/testing-pipeline-cutover.md`: the coverage-equivalence record over the 41
      full-gate components and five CI tiers.
- [ ] 5.2 Ten consecutive in-budget M runs on PRs, recorded.
- [ ] 5.3 Switch the required context. Update `CLAUDE.md`, `gate-ops.md`, `merge-gate.md`,
      `premerge-assert.sh` and `.github/ci-gating-tiers.yml` in one PR. Owner confirms before the
      branch-protection change.

## 6. L lanes (surface: scheduled workflows on `main`)

- [ ] 6.1 Consolidate the nightly and weekly lanes under the `large` profile, ≤ 30 min nightly.
- [ ] 6.2 A red L run opens or updates a tracking issue; the release checklist requires green L on the
      release commit (Q31 rerun rule).

## 7. Campaigns (surface: `scripts/campaign/`, freeside)

- [ ] 7.1 `run.sh` with manifests and stats streams, on the dev box's reserved cores.
- [ ] 7.2 The freeside scheduler inside the Q61 windows: purpose labels, results sync, delete at close,
      yield under pressure, leak reconciliation.
- [ ] 7.3 `promote.sh`: deduplicate, minimise, one issue plus one PR per signature into the M replay
      set.
- [ ] 7.4 Observability surface (Q64: an Artifact page).
- [ ] 7.5 Move `fuzz.yml`'s nightly to campaigns; CI keeps only the deterministic replay. Add
      `cargo-mutants` (#4500) as a weekly advisory campaign.

## 8. Randomized burn (#4257, its own OpenSpec change)

- [ ] 8.1 Activate #4257 against the campaign contract in this spec.

## 9. Documentation (#4258)

- [ ] 9.1 Agent doctrine page `agents-developing/testing-pipeline` (about 400 lines); `CLAUDE.md` links it.
- [ ] 9.2 `test-oracles.md`: the write-verb rule (#4496 AC6).
- [ ] 9.3 The public "How CQLite Is Tested" section with known blind spots; the site builds clean.

## 10. Close-out

- [ ] 10.1 C (spec-auditor) on each child PR against the requirements it claims.
- [ ] 10.2 Archive this change after phases 1–7 and 9 merge (8 tracks separately).
