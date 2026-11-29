# Test-binary consolidation record (issue #4259, task 2.1)

Each `issue_NNNN` family folds into themed binaries (design D1, D2). Every former binary becomes a module
inside the themed binary; `#[test]` names, assertions and helpers are unchanged. Support modules
(`tests/support/*.rs`) are hoisted to the themed binary root, gated by the union of their importers' `cfg`.

## Coverage proof

Method: `cargo nextest list --message-format json -p cqlite-core` before and after, with the leading module
segment stripped from the after names, then a sorted multiset compare. Feature sets: F1 = default,
F2 = `cli-helpers,work-counters` (default features on), F3 = `cli-helpers,delta-scan` (only where a
`delta-scan` target is in the family). Targets whose `required-features` are unmet in a set are not built there
and contribute nothing before or after. Every row below compared IDENTICAL (same count, same names).

Build seconds: wall time of `cargo nextest list` over the family's targets with every target file touched first
(warm deps, warm lib, sccache on), F2. They measure recompile plus link of the family only; cold figures are in
the census (`census-4259`, section 8). After this PR the same tests run with `cargo nextest run -p cqlite-core
--features cli-helpers,work-counters --test <themed>`: the seven themed targets pass under both nextest and plain `cargo test` (threads), twice.

## Families (8 of 20 attempted; 7 produce a fold)

| Family | Former binaries | Themed target | Tests before / after (F2) | Build s before / after (F2) |
|---|---|---|---|---|
| #4222 raw view | 8 core | `medium_raw_view` | 34 / 34 (F1: 0 / 0) | 10 / 9 |
| #4309 raw-view parity sweep | 5 core | `medium_raw_view_parity` (`required-features` state_machine, cli-helpers) | 73 / 73 | 8 / 7 |
| #3721 column-decode surface | 2 core (of 4) | `medium_column_decode_surface` (`required-features` cli-helpers) | 43 / 43 with the standalone `bti_point_read_absence`; F3 45 / 45; F1 4 / 4 | 8 / 7 |
| #4193 explain | 5 core (of 7) | `medium_explain` | 36 / 36 with the two standalones; F1 29 / 29 | 8 / 8 |
| #1578 streaming aggregate | 3 core (of 5) | `small_streaming_aggregate` | 12 / 12 with the two standalones | 10 / 8 |
| #1577 limit pushdown | 2 core (of 4) | `medium_limit_pushdown` | 12 / 12 with the two standalones | 9 / 8 |
| #953 seek | none folded | (all 4 stay standalone, see below) | 7 / 7 | n/a |
| #4524 cell visibility | 4 core | `medium_cell_visibility` | 12 / 12 (F1: 3 / 3) | 8 / 7 |

Per-set targets are never merged across different `required-features`, and small and medium members of one
family are split by their registered tier.

## Left standalone

- `issue_4193_explain_vs_select`: process-global state (`std::env::set_var` on the TTL now-override). Registry
  entry carries an `isolation_reason`.
- `issue_953_multichunk_cell_seek`, `issue_953_within_sstable_seek`, `issue_953_seek_window_bound`,
  `issue_1578_aggregate_o1_memory`, `issue_1577_limit_decode_stop`: assert process-global read/probe counters, which
  sibling tests in the same process would perturb (found by the lite gate: `cargo test` threads, 4 partitions
  decoded instead of 1). Registry entries carry an `isolation_reason`. `issue_953_multirow_seek_parity` (no
  counters) stays beside them: a family of one gains nothing. `issue_1577_capped_fallback_branches` likewise.
- `issue_4193_trace_sink_zero_cost` (only small member), `issue_1578_scan_stream_stitch_table_id_regression`
  (only medium member), `issue_3721_bti_point_read_absence` (no `required-features`, so it cannot join the
  declared pair) and `issue_3721_delta_scan_column_decode_variant` (`delta-scan` set): single-member groups.
  They join a themed binary when the other `issue_*` binaries are folded (task 2.1, later PRs).
- `cqlite-cli` `issue_4222_raw_sstable_view_cli_test` and `issue_4193_explain_resolution`: one binary per
  package; folding needs the cli family work in a later PR.
