# Test-binary tier split record, L tier (issue #4259, task 2.6)

The duration rules (design D4: a test over 10 s, or a non-L binary over 30 s serial, belongs in L) place
three groups of tests in L. Each moves into a `large_*` binary; `#[test]` names, bodies and assertions are
unchanged. The shared harness text is `include!`d by both halves, so the two binaries run the same code
(`cqlite-cli/tests/support/crash_consistency_harness.rs`, `cqlite-core/tests/support/find_corpus_harness.rs`;
the includers carry `#![allow(dead_code, unused_imports)]` because each half uses only part of it).

## Moves

| Test | From | To | Measured (s) |
|---|---|---|---|
| `shipped_cli_contains_no_fault_hook` | `cqlite-cli::issue_4498_crash_consistency` | `cqlite-cli::large_crash_consistency` (`issue_4498_fault_sweeps`) | 153.5 cold (release build), 0.7 warm |
| `salvage_survives_a_fault_at_every_boundary` | same | same | 23.9 (up to 85 under load) |
| `rebuild_survives_a_fault_at_every_boundary` | same | same | 23.0 (up to 81 under load) |
| `issue_4529_cassandra_discoverable_partial_sets_salvage` | same | same | 4.8 alone, 12.7 under parallel load |
| `issue_4529_cassandra_discoverable_partial_sets_rebuild` | same | same | 4.0 alone, 10.4 under parallel load |
| `absent_keys_are_index_layer_negatives_never_hit_or_scanned` | `cqlite-core::issue_4205_find_corpus` | `cqlite-core::large_find_corpus` (`issue_4205_absent_keys`) | 7.8-9.1 here, 11.6 in the census |

The M halves keep 14 (crash) and 2 (find) tests. The `issue_4529` pair is under 10 s when run alone and over it
when the profile runs the binary in parallel on a loaded box; they moved because the D4 rule is on the measured
run, and the M binary then totals about 4 s.

## Left in place

- `cqlite-flight` lib memory-scaling tests (`point_read_streaming_tests`, `producer_stream::tests`,
  `warm::registry::summary_only_memory_tests`, each about 1.1-1.3 s, none over 10 s): they use the `#[cfg(test)]`
  `crate::testutil` fixtures and `pub(crate)` seams, so they cannot move to an integration binary. The registry
  keys targets by nextest binary id only, with no lib-module prefix (D1 names one; the schema does not carry it),
  so the lib stays one `small` entry. Gap: the flight lib (about 41 s serial) is a non-L binary over 30 s; phase 2.7
  (per-module split) owns it.
- Already-L binaries, registered `large` (checked, not renamed; renames are phase 6): `soak_resource_leak`,
  `tail_latency_harness`, `m1_memory_validation`, `test_issue_1660_write_path_allocs`,
  `issue_911_bti_partition_deletion_stats`, `issue_911_bti_sstabledump_parity`,
  `sstabledump-validator::integration_tests`, `cqlite-integration-tests`.

## Coverage proof

Method: every `#[test]`/`#[tokio::test]` function name extracted from the file at `origin/main` and from the split
files on this branch, then a sorted multiset compare per package. The `#[path]` module files `stdio_and_linkat.rs` (3 tests) and `strict_publish.rs` (0 tests) are unchanged and not listed. The nextest listing agrees (cqlite-cli default
features: 19 before, 14 + 5 after; cqlite-core default features: 3 before, 2 + 1 after).

## Appendix: test-name evidence (generated)

### `issue_4498_crash_consistency  (M) + large_crash_consistency  (L)`

- before, `cqlite-cli/tests/issue_4498_crash_consistency.rs` at `origin/main` (16): `allowlisted_raw_syscall_is_forwarded`, `every_imported_io_symbol_is_interposed_by_the_shim`, `failed_and_partial_unmaps_keep_the_shared_mapping_tracked`, `issue_4527_filter_enospc_exits_nonzero`, `issue_4528_salvage_manifest_write_error_fails_the_run`, `issue_4529_cassandra_discoverable_partial_sets_rebuild`, `issue_4529_cassandra_discoverable_partial_sets_salvage`, `issue_4549_manifest_is_published_atomically`, `node_creation_xattr_and_mutating_ioctls_are_boundaries_or_fail_closed`, `raw_pwritev2_syscall_is_decoded_with_the_kernel_abi_and_counted`, `raw_pwritev_offsets_follow_the_lp64_kernel_abi`, `rebuild_survives_a_fault_at_every_boundary`, `salvage_survives_a_fault_at_every_boundary`, `shipped_cli_contains_no_fault_hook`, `unlisted_raw_syscalls_abort_the_run_including_mutating_ones_nobody_listed`, `writable_file_mappings_under_the_fault_root_abort_and_harmless_ones_pass`
- after, `cqlite-cli/tests/issue_4498_crash_consistency.rs` -> issue_4498_crash_consistency (M) (11): `allowlisted_raw_syscall_is_forwarded`, `every_imported_io_symbol_is_interposed_by_the_shim`, `failed_and_partial_unmaps_keep_the_shared_mapping_tracked`, `issue_4527_filter_enospc_exits_nonzero`, `issue_4528_salvage_manifest_write_error_fails_the_run`, `issue_4549_manifest_is_published_atomically`, `node_creation_xattr_and_mutating_ioctls_are_boundaries_or_fail_closed`, `raw_pwritev2_syscall_is_decoded_with_the_kernel_abi_and_counted`, `raw_pwritev_offsets_follow_the_lp64_kernel_abi`, `unlisted_raw_syscalls_abort_the_run_including_mutating_ones_nobody_listed`, `writable_file_mappings_under_the_fault_root_abort_and_harmless_ones_pass`
- after, `cqlite-cli/tests/issue_4498_crash_consistency/fault_sweeps.rs` -> large_crash_consistency::issue_4498_fault_sweeps (L) (5): `issue_4529_cassandra_discoverable_partial_sets_rebuild`, `issue_4529_cassandra_discoverable_partial_sets_salvage`, `rebuild_survives_a_fault_at_every_boundary`, `salvage_survives_a_fault_at_every_boundary`, `shipped_cli_contains_no_fault_hook`
- multiset: 16 before / 16 after, IDENTICAL

### `issue_4205_find_corpus (M) + large_find_corpus (L)`

- before, `cqlite-core/tests/issue_4205_find_corpus.rs` at `origin/main` (3): `absent_filter_still_yields_index_miss`, `absent_keys_are_index_layer_negatives_never_hit_or_scanned`, `probe_generation_matches_sstabledump_goldens_per_key_per_generation`
- after, `cqlite-core/tests/issue_4205_find_corpus.rs` -> issue_4205_find_corpus (M) (2): `absent_filter_still_yields_index_miss`, `probe_generation_matches_sstabledump_goldens_per_key_per_generation`
- after, `cqlite-core/tests/large_find_corpus/issue_4205_absent_keys.rs` -> large_find_corpus::issue_4205_absent_keys (L) (1): `absent_keys_are_index_layer_negatives_never_hit_or_scanned`
- multiset: 3 before / 3 after, IDENTICAL


## Duration check, before and after

`python3 scripts/ci/check_test_tiers.py --durations <junit>` over a JUnit run of the touched binaries (files `/var/tmp/cqg/l26-*.xml` on the dev box, 2026-11-30):

- Before, with `issue_4498_crash_consistency` registered `medium` (what the rule flags): `duration: 4 breach(es) RECOGNISED` — non-large tests over 10 s: `rebuild_survives_a_fault_at_every_boundary` 23.0 s, `salvage_survives_a_fault_at_every_boundary` 23.9 s, `shipped_cli_contains_no_fault_hook` 153.5 s (cold release build); and the binary at 216.8 s serial (over the 30 s binary rule).
- After the move: `duration: 19 tests in 2 binaries across 2 JUnit file(s) RECOGNISED`, `duration: 0 breach(es) RECOGNISED`; the M binary `issue_4498_crash_consistency` totals about 4 s over 14 tests.
- `issue_4205_find_corpus`: the moved test measured 7.8–9.1 s on this run (11.6 s in the census); it is moved on the census figure.
