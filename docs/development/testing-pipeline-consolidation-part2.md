# Test-binary consolidation record, part 2 (issue #4259, task 2.1)

Continues `testing-pipeline-consolidation.md` (part 1, PR #4702, which folded #4222, #4309, #3721, #4193, #1578,
#1577 and #4524). Same method: every former `issue_NNNN` binary becomes a module of a themed binary; `#[test]`
names, assertions and helpers are unchanged. Only `mod`/`use`/`#[path]` lines move: the `#[path]` support
modules (`tests/support/*.rs`, `parquet_parity`) are hoisted to the themed root, gated by the union of their
importers' inner `cfg`, and each module takes `use crate::<support>;`. A `use` that no module needed (a dead
`mod rebuild_fixtures;` in `issue_4204_diagnose_review_fixes`) was dropped.

## Coverage proof

Method as in part 1: `cargo nextest list --message-format json` before and after, leading module segment
stripped from the after names, sorted multiset compare over every binary of the touched families (standalone
binaries included on both sides). Feature sets: F1 = default; F2 = `cli-helpers,work-counters` (core).
`cqlite-cli` ran at its default features (every folded target there is `write-support`, a default).
Result: core F2 129 / 129, core F1 119 / 119, cli default 219 / 219, each IDENTICAL (same names). No family
here has a `delta-scan`-only target.

Build seconds: wall time of `cargo nextest list -p <pkg> [--features F2] --test ...` over the family's
targets, with sccache bypassed and the targets' incremental caches removed first (a warm incremental cache made
a plain touch rebuild in about one second, which would have flattered "before"). Under heavy host load
(load average above 100), so read them as order-of-magnitude figures. The extra cost of a folded binary is
one link instead of N.

After the change each themed target passed twice in a row under plain threaded `cargo test --test <themed>`
with `CQLITE_DATASETS_ROOT` at the committed datasets bundle.

## Families (10 attempted; 8 produce a fold)

| Family | Former binaries | Themed target | Tests before / after | Build s before / after |
|---|---|---|---|---|
| #957 range-bound parity | 3 core | `small_range_bound_parity` | 4 / 4 | 13 / 8 |
| #4196 salvage (core) | 8 core | `medium_salvage` | 27 / 27 | 8 / 5 |
| #4197 rebuild | 6 core (of 8) | `medium_rebuild` | 16 / 16 | 5 / 4 |
| #4204 diagnose | 6 core (of 7) | `medium_diagnose` | 20 / 20 | 6 / 4 |
| #4531 UUID clustering | 3 core (of 4) | `medium_uuid_clustering` | 6 / 6 (F1 1 / 1) | 14 / 10 |
| #4114 vector | 2 core (of 3) | `medium_vector` | 11 / 11 (F1 10 / 10) | 14 / 6 |
| #4626 generations (core) | 3 core (of 6) | `medium_generations` (`required-features` write-support) | 29 / 29 | 5 / 3 |
| #4626 resolution (core) | 2 core | `medium_generation_resolution` | 8 / 8 | 5 / 4 |
| #1490 parquet parity | 7 cli (of 8) | `medium_parquet_parity` | 132 / 132 (+18 in the standalone) | 7 / 5 |
| #4626 generations (cli) | 3 cli | `medium_generations_cli` (`required-features` write-support) | 51 / 51 | 3 / 3 |
| #4196 salvage (cli) | 3 cli | `medium_salvage_cli` (`required-features` write-support) | 18 / 18 | 2 / 2 |

#4626 core splits in two because `required-features` differ: the three former `[[test]]` targets carry
`write-support`, the other two (`unresolved_inputs`, `verify_generation`) carry none, and `verify_generation`
has no `cfg` gate at all, so folding it under `write-support` would stop it running without that feature.

## Package `exclude`

`issue_4114_vector_float_cassandra_golden` and the three #4626 generation tests resolve a fixture outside the
package (`test-data/fixtures/...`) and were listed in `cqlite-core/Cargo.toml` `exclude`. A module cannot be
excluded on its own, so the themed root (`tests/medium_vector.rs`, `tests/medium_generations.rs`) and its module
directory (`tests/<themed>/**`) are excluded instead. `issue_4114_vector_in_udt_and_collection` (no fixture) is
therefore no longer in the published package; it still runs in the workspace.

## Left standalone

- `issue_4197_rebuild_memory_budget`, `issue_4204_diagnose_deep_memory_budget`, `issue_4626_stats_retention`:
  `#[global_allocator]` (dhat, a counting allocator) and a process-global dhat profiler; the first two also run
  `--test-threads=1` from the gate's `memory-budget` component. Registry `isolation_reason`.
- `cqlite-flight` #2684, all four: one test per process by design. A process-global capture harness
  (`observability-testing`), the global tracing subscriber (`set_global_default`), and the process-global
  warm-tables gauge. Nothing to fold. Registry `isolation_reason` on each.
- `issue_1490_parquet_golden_admission` (cli, 1530 lines): over the 1500-line test threshold, and moving it to a
  new path counts as growth from 0 to the `file-size` ratchet; folding it would need a split by responsibility, which
  this PR does not do. It stays beside `medium_parquet_parity`.
- Single-member groups once tier and `required-features` are respected: `issue_4197_rebuild_baseline_provenance`
  (small), `issue_4531_uuid_comparable_order` (small, proptest), `issue_4114_vector_type_string_has_no_type_id`
  (small). #3790 (3 binaries): the golden is medium, `inet_time_value_ordering` is small with no
  `required-features`, `merged_read_time_order` is small with `required-features = ["write-support"]`, so no two
  can merge without changing a feature requirement; all three stay.

## References updated outside `tests/`

- `.config/nextest.toml` (regenerated by `check_test_tiers.py --write`) and `test-data/test-tiers.yml`.
- `cqlite-core/Cargo.toml` and `cqlite-cli/Cargo.toml` (`[[test]]` entries, `exclude`, one comment path).
- `scripts/agent-gate.sh`, `write-tests` component: the eight #4196 and six #4197 `--test` pairs became one
  `--test medium_salvage` and one `--test medium_rebuild`. The two `memory-budget` pairs are unchanged.
- Specs under `openspec/` and source comments still name the old files for traceability; they select nothing.

## Appendix: test-name evidence (generated)

Generated by extracting every `#[test]`/`#[tokio::test]` function name from each moved file at `origin/main` and at this branch. A file-level comparison (`diff <(git show origin/main:<old>) <new>`, ignoring only `mod`/`use crate::`/`use super::`/`#[path]`/`#[allow]`/comment/blank lines) shows no other differing line in any moved file.

Moved files: 46; files whose name list differs: 0.

### `medium_diagnose`

- `issue_4204_diagnose_cheap_tier.rs` (3 before / 3 after, identical): `cheap_tier_fields_match_the_sstablemetadata_oracle`, `cheap_tier_never_reads_data_db`, `fully_expired_at_now_follows_the_strict_gc_before_boundary`
- `issue_4204_diagnose_deep_scan.rs` (2 before / 2 after, identical): `deep_scan_matches_values_derived_from_the_goldens`, `range_tombstone_boundary_counts_once_like_cassandra`
- `issue_4204_diagnose_major_compaction_oracle.rs` (3 before / 3 after, identical): `table_wide_reclaim_equals_the_real_major_compaction_resurrection_gc0`, `table_wide_reclaim_equals_the_real_major_compaction_skipped_partition_delete`, `without_a_schema_the_table_wide_reclaim_is_unmeasured_with_a_cause`
- `issue_4204_diagnose_provenance.rs` (7 before / 7 after, identical): `compression_ratio_none_renders_unmeasured`, `compression_ratio_some_renders_measured`, `diagnose_table_end_to_end_every_field_carries_a_source`, `max_timestamp_none_renders_unmeasured_with_cause`, `max_timestamp_some_renders_measured_statistics`, `pending_repair_decoded_none_is_measured_absent_not_unmeasured`, `pending_repair_unparsed_is_unmeasured`
- `issue_4204_diagnose_review_fixes.rs` (3 before / 3 after, identical): `out_of_range_gc_before_is_an_error`, `unreadable_endpoint_tokens_make_token_overlap_unmeasured`, `uuid_based_sstable_ids_are_reported_verbatim_and_distinct`
- `issue_4204_diagnose_token_overlap.rs` (2 before / 2 after, identical): `big_generations_token_overlap_matches_independent_intersection_counts`, `bti_generations_token_overlap_matches_independent_intersection_counts`

### `medium_generation_resolution`

- `issue_4626_unresolved_inputs.rs` (4 before / 4 after, identical): `a_non_standard_named_input_with_a_corrupt_statistics_db_fails_closed`, `a_txn_hidden_input_with_a_corrupt_statistics_db_fails_closed`, `an_input_in_an_unlistable_directory_with_a_corrupt_statistics_db_fails_closed`, `wrappers_read_the_sibling_statistics_db_of_a_non_standard_name`
- `issue_4626_verify_generation.rs` (4 before / 4 after, identical): `below_floor_generation_is_refused_without_opening_a_component`, `orphans_are_reported_and_snapshots_are_not_entered`, `toc_missing_is_the_existing_missing_toc_finding`, `verdicts_equal_the_pre_migration_capture`

### `medium_generations`

- `issue_4626_forensics_core.rs` (12 before / 12 after, identical): `a_committed_compaction_hides_its_inputs_and_notes_the_relocated_log`, `a_corrupt_statistics_db_is_an_unreadable_generation_not_a_refusal`, `an_auxiliary_only_directory_is_not_a_valid_sstable_directory`, `an_inconsistent_transaction_state_is_an_error_naming_the_log`, `condition_display_wording_is_pinned`, `deep_scan_reads_no_statistics_db_of_its_own`, `each_statistics_db_is_read_once_per_diagnose_run`, `the_diagnose_futures_are_send`, `the_directory_scan_follows_the_generation_module`, `the_directory_scan_warns_about_a_corrupt_transaction_log`, `the_directory_scan_warns_about_a_relocated_transaction_log`, `toc_missing_is_reported_and_the_generation_is_still_diagnosed`
- `issue_4626_rebuild_generations.rs` (7 before / 7 after, identical): `a_file_hidden_by_a_committed_log_is_refused_naming_the_log`, `an_orphan_is_refused_not_rebuilt`, `gd1_1_below_floor_generation_is_refused_before_any_open`, `gd2_1_toc_missing_generation_is_rebuilt_and_recorded`, `gd2_2_uuid_id_generation_is_rebuilt_with_its_id_text`, `gd2_3_txn_inconsistent_directory_is_refused_naming_the_log`, `gd3_1_corrupt_statistics_still_fails_closed_naming_both_remedies`
- `issue_4626_write_engine_ids.rs` (10 before / 10 after, identical): `a_flush_past_the_int_limit_is_refused`, `a_sibling_tables_generations_do_not_count`, `allocation_at_the_int_limit_is_refused`, `allocation_next_to_the_int_limit_succeeds`, `backups_count_and_snapshots_do_not`, `engine_compaction_never_overwrites_an_id_taken_meanwhile`, `engine_compaction_refuses_an_id_past_the_int_limit`, `flush_allocates_above_every_format_and_version`, `two_engines_on_one_directory_never_overwrite_each_other`, `uuid_ids_do_not_contribute`

### `medium_generations_cli`

- `issue_4626_compact_generations.rs` (8 before / 8 after, identical): `an_unrelated_tables_leftover_stage_does_not_block_compact`, `compact_never_reads_snapshots_or_backups`, `compact_refuses_a_toc_missing_generation_by_name`, `compact_refuses_unsupported_formats_and_id_forms_by_name`, `default_generation_never_overwrites_the_live_directory`, `explicit_free_generation_and_fresh_default`, `explicit_generation_onto_an_existing_name_is_refused`, `help_states_the_generation_default`
- `issue_4626_forensics_generations.rs` (24 before / 24 after, identical): `diagnose_exits_one_on_an_inconsistent_transaction_state`, `diagnose_lists_a_below_floor_generation_as_unreadable`, `diagnose_lists_an_orphan_as_unreadable`, `diagnose_lists_the_live_set_in_id_order`, `diagnose_reports_toc_missing_with_exit_zero`, `diff_accepts_a_snapshot_directory_as_a_side`, `diff_refuses_a_below_floor_generation_naming_the_side`, `diff_refuses_an_inconsistent_transaction_state_naming_the_side`, `diff_refuses_an_orphan_only_side_naming_it`, `diff_shows_a_toc_missing_generation_on_side_b`, `explain_committed_compaction_inputs_are_not_read`, `explain_lists_uuid_ids_after_sequence_ids`, `explain_names_an_orphan_on_stderr_and_does_not_list_it`, `explain_on_an_orphan_only_directory_names_it_and_has_nothing_to_explain`, `explain_refuses_a_below_floor_generation_by_path`, `explain_refuses_an_inconsistent_transaction_state`, `explain_shows_a_toc_missing_generation`, `find_does_not_probe_a_hidden_generation`, `find_lists_a_below_floor_generation`, `find_lists_a_corrupt_generation_with_its_condition`, `find_orphan_note_is_verb_correct`, `find_probes_uuid_ids_in_id_order`, `find_refuses_an_inconsistent_transaction_state`, `find_reports_a_corrupt_transaction_log_as_a_blocking_row`
- `issue_4626_rebuild_salvage_generations.rs` (19 before / 19 after, identical): `a_bare_relative_data_db_is_listed_from_the_current_directory`, `a_below_floor_directory_creates_no_output_at_all`, `an_explicit_below_floor_file_fails_without_a_spurious_report_error`, `an_explicit_file_is_refused_by_name_for_each_module_condition`, `an_explicit_orphan_file_is_a_named_usage_error`, `an_orphan_only_directory_writes_its_manifest_and_exits_1`, `an_unrecognised_data_db_refuses_the_run_by_name`, `gd10_1_toc_missing_generation_is_salvaged_and_recorded`, `gd10_2_a_nested_output_directory_is_not_an_input`, `gd10_3_a_uuid_id_generation_refuses_the_whole_run_by_name`, `gd10_below_floor_generation_is_refused_and_not_read`, `gd10_orphan_is_named_and_skipped_with_its_condition`, `gd10_txn_inconsistent_directory_is_refused_naming_the_log`, `gd2_1_toc_missing_generation_is_rebuilt_and_the_manifest_records_it`, `gd2_2_uuid_id_generations_keep_their_id_text`, `gd2_3_txn_inconsistent_directory_is_refused_naming_the_log`, `gd4_1_below_floor_generation_refuses_the_whole_run`, `gd4_2_snapshots_and_backups_are_not_rebuilt`, `gd4_orphan_is_reported_in_the_manifest_and_not_rebuilt`

### `medium_parquet_parity`

- `issue_1490_parquet_column_isolation.rs` (9 before / 9 after, identical): `a_blocked_but_decodable_column_is_skipped_too`, `a_blocked_undecodable_column_does_not_cancel_its_siblings`, `a_type_stage_that_did_not_answer_blocks_every_non_key_column`, `an_undecodable_key_column_blocks_the_comparison_whole`, `an_unmeasurable_udt_column_does_not_cancel_its_siblings`, `comparing_a_column_the_projection_skipped_is_refused`, `the_negative_control_an_unblocked_udt_decimal_field_still_fails_loudly`, `the_negative_control_an_unblocked_undecodable_column_still_fails_loudly`, `the_sibling_columns_still_compare_and_are_counted`
- `issue_1490_parquet_declaration_and_keys.rs` (40 before / 40 after, identical): `a_boolean_key_component_becomes_a_bool`, `a_boolean_path_component_becomes_a_bool`, `a_column_the_schema_does_not_declare_reds`, `a_decimal_cell_without_a_declared_scalar_is_refused`, `a_decimal_key_beyond_the_export_scale_is_refused`, `a_decimal_key_component_becomes_the_exact_arrow_side_decimal`, `a_decimal_path_component_becomes_the_exact_arrow_side_decimal`, `a_declared_type_that_drifts_from_the_committed_schema_reds`, `a_declared_udt_the_schema_does_not_declare_reds`, `a_double_key_component_keeps_64_bits`, `a_drifted_clustering_key_reds`, `a_drifted_partition_key_reds`, `a_float_key_component_narrows_to_32_bits`, `a_float_path_component_narrows_to_32_bits`, `a_golden_decimal_that_lost_its_literal_is_refused`, `a_key_component_that_contradicts_its_declared_type_is_refused`, `a_nested_object_named_like_a_decimal_column_is_not_a_cell`, `a_path_component_that_contradicts_its_declared_type_is_refused`, `a_scale_zero_decimal_cell_compares_as_a_decimal`, `a_scale_zero_varint_cell_stays_an_integer`, `a_synthetic_control_opts_out_of_the_schema_check_only`, `a_table_the_committed_schema_does_not_declare_reds`, `a_text_key_component_that_spells_a_timestamp_stays_text`, `a_text_path_component_that_spells_a_timestamp_stays_text`, `a_varint_above_u64_max_is_preserved_and_compares_exactly`, `an_integral_key_component_is_an_int_either_way`, `an_integral_path_component_converts_and_a_text_one_does_not`, `an_omitted_schema_column_reds`, `an_unrewritten_decimal_cell_is_refused_end_to_end`, `every_real_case_declaration_matches_its_committed_schema`, `f64_colliding_decimal_literals_stay_distinct`, `project_golden_refuses_a_key_component_that_contradicts_its_type`, `project_golden_types_key_components_and_keys_agree_with_cells`, `project_golden_types_multicell_collection_paths`, `the_rewrite_leaves_non_decimal_positions_of_a_decimal_bearing_column_alone`, `the_rewrite_preserves_exact_lexemes_and_nothing_else`, `the_schema_check_is_wired_into_the_case_pipeline`, `the_schema_parser_reads_the_grammar_the_corpus_uses`, `the_schema_parser_refuses_a_table_it_cannot_parse`, `the_true_declaration_validates_against_the_committed_schema`
- `issue_1490_parquet_failclosed_tests.rs` (12 before / 12 after, identical): `ac1_batch_export_rejects_type_mismatched_value`, `ac1_control_null_is_not_a_type_mismatch`, `ac1_control_well_typed_value_still_exports`, `ac1_streaming_export_rejects_mistyped_collection_element`, `ac1_streaming_export_rejects_type_mismatched_value`, `ac3_batch_export_rejects_decimal_scale_above_fixed`, `ac3_control_decimal_at_or_below_fixed_scale_still_exports`, `ac3_control_null_decimal_stays_null`, `ac3_streaming_export_rejects_decimal_scale_above_fixed`, `an_unreadable_candidate_root_is_refused_never_read_as_absent`, `command_surface_ac3_export_fails_and_leaves_no_valid_parquet`, `command_surface_control_export_succeeds_under_the_committed_schema`
- `issue_1490_parquet_harness_units.rs` (24 before / 24 after, identical): `a_one_unit_decimal_perturbation_the_old_f64_path_collapsed_is_detected`, `a_udt_struct_type_claim_is_refused_not_validated`, `decimal128_narrower_precision_than_38_is_rejected`, `decimal_comparison_refuses_what_it_cannot_compare_exactly`, `decimal_scale_normalization_is_exact`, `declared_text_keeps_a_timestamp_spelling_as_text_in_a_collection_element`, `declared_text_keeps_a_timestamp_spelling_as_text_in_a_key_column`, `declared_text_keeps_a_timestamp_spelling_as_text_in_a_map_key`, `declared_text_keeps_a_timestamp_spelling_as_text_in_a_scalar_column`, `declared_type_parser_refuses_unknown_types`, `declared_type_string_typing_does_not_erase_a_real_difference`, `duration_parser_rejects_malformed_spellings`, `duration_spellings_normalize_to_the_same_value`, `every_accepted_arrow_type_is_decodable`, `expected_arrow_type_pins_each_scalar`, `expected_arrow_type_recurses_into_nested_types`, `frozen_map_golden_object_canonicalizes_to_a_map`, `frozen_wrapper_decides_multicell`, `golden_decimal_literals_parse_exactly`, `golden_json_object_order_is_preserved`, `interval_duration_canonicalizes_to_the_golden_spelling`, `list_accept_list_is_narrowed_to_what_the_decoder_handles`, `refused_value_representations_are_keyed_on_the_declared_type`, `whole_valued_decimal_canonicalizes_on_both_sides`
- `issue_1490_parquet_jsonl_parity.rs` (33 before / 33 after, identical): `a_declared_cql_tuple_column_is_refused_not_compared`, `a_known_gap_cannot_absorb_a_different_wrong_type_on_the_same_column`, `a_known_gap_cannot_hide_a_second_unrecorded_failure`, `a_known_gap_cannot_hide_a_value_regression_in_an_unaffected_column`, `a_known_gap_cannot_hide_an_ineligible_golden_behind_an_aborting_export`, `a_known_gap_recording_a_failure_that_no_longer_happens_fails`, `a_known_gap_recording_no_failures_is_refused`, `a_known_gap_recording_the_exact_failure_set_is_excused`, `a_known_type_gap_cannot_absorb_a_different_type_defect`, `a_known_type_gap_must_name_a_declared_column`, `a_known_type_gap_that_no_longer_reproduces_fails`, `a_matching_known_type_gap_excuses_only_that_column`, `a_missing_committed_fixture_reds_the_suite`, `a_refusal_cannot_be_recorded_as_a_known_gap`, `golden_float_literals_parse_exactly`, `harness_detects_a_dropped_row`, `harness_detects_a_nulled_cell`, `harness_detects_a_rewritten_primary_key`, `harness_detects_a_single_changed_cell`, `harness_refuses_a_fixture_with_a_row_deletion`, `harness_refuses_a_fixture_with_a_ttl`, `harness_refuses_an_empty_oracle`, `parquet_values_match_golden_test_basic_composite_key_table`, `parquet_values_match_golden_test_basic_simple_table`, `parquet_values_match_golden_test_collections_collection_table`, `parquet_values_match_golden_test_comp_lz4_table`, `parquet_values_match_golden_test_compactionparityudt_udt_collections`, `parquet_values_match_golden_test_compactionparityudt_udt_frozen_person`, `parquet_values_match_golden_test_da_collection_table`, `parquet_values_match_golden_test_da_simple_table`, `parquet_values_match_golden_test_signed_coll_signed_int_collections`, `parquet_values_match_golden_test_timeseries_sensor_data`, `type_check_reds_on_a_wrong_arrow_type`
- `issue_1490_parquet_preconditions.rs` (12 before / 12 after, identical): `a_gap_does_not_suppress_the_declaration_precondition`, `a_gap_does_not_suppress_the_fixture_correspondence_precondition`, `a_gap_does_not_suppress_the_golden_eligibility_precondition`, `a_gap_does_not_suppress_the_golden_non_emptiness_precondition`, `a_gap_does_not_suppress_the_golden_parses_precondition`, `a_gap_does_not_suppress_the_golden_structure_precondition`, `an_empty_oracle_fails_a_case_that_records_no_gap_at_all`, `an_empty_oracle_is_not_excused_by_a_gap_recording_an_aborting_export`, `assert_case_names_the_precondition_before_it_reads_the_recorded_gap`, `every_precondition_has_a_case_proving_a_gap_does_not_suppress_it`, `no_expected_failure_can_carry_a_precondition_signature`, `the_same_gap_still_excuses_the_case_when_every_precondition_holds`
- `issue_1490_parquet_timestamp_spelling.rs` (2 before / 2 after, identical): `a_declared_timestamp_value_is_refused_at_every_position`, `a_spelling_the_shared_parser_normalizes_is_refused_not_normalized`

### `medium_rebuild`

- `issue_4197_rebuild_bti_scope.rs` (1 before / 1 after, identical): `bti_index_rebuild_is_refused_as_unsupported_format_pending_4336`
- `issue_4197_rebuild_byte_parity.rs` (4 before / 4 after, identical): `rebuild_crc_and_summary_not_applicable_to_bti_input`, `rebuild_crc_not_applicable_to_compressed_input`, `rebuild_digest_and_crc_byte_parity_uncompressed`, `rebuild_digest_and_toc_byte_parity_compressed`
- `issue_4197_rebuild_index_parity.rs` (3 before / 3 after, identical): `rebuild_index_byte_parity_compressed_composite_key`, `rebuild_index_byte_parity_large_blob_table`, `rebuild_index_byte_parity_uncompressed`
- `issue_4197_rebuild_refusal.rs` (2 before / 2 after, identical): `rebuild_refuses_a_data_db_with_one_partition_key_at_two_offsets`, `rebuild_refuses_on_a_cassandra_verified_corrupt_data_db`
- `issue_4197_rebuild_statistics_recompute.rs` (4 before / 4 after, identical): `statistics_opt_in_enforced`, `statistics_recompute_partition_count_matches_golden`, `statistics_repair_fields_recovered_vs_lost`, `statistics_timestamp_aggregates_are_lost_without_the_original_header`
- `issue_4197_rebuild_summary_classification.rs` (2 before / 2 after, identical): `filter_fp_chance_recovered_and_matches_original_membership`, `min_index_interval_is_recomputed_and_differs_from_a_non_default_original`

### `medium_salvage`

- `issue_4196_round16_chunk_size_ceiling.rs` (1 before / 1 after, identical): `snappy_chunk_wider_than_chunk_length_still_reads`
- `issue_4196_salvage_corruption_corpus.rs` (8 before / 8 after, identical): `compressed_chunk_crc_flip_loses_exactly_the_intersecting_partitions`, `damaged_bti_rows_db_missing_refuses_with_the_rebuild_remedy`, `damaged_compression_info_db_refuses_as_classified`, `damaged_crc_db_refuses_as_classified`, `damaged_index_db_refuses_with_the_rebuild_remedy`, `damaged_statistics_db_refuses_as_classified`, `swapped_index_entry_keys_classify_key_mismatch`, `uncompressed_chunk_crc_flip_loses_exactly_the_intersecting_partitions`
- `issue_4196_salvage_effective_schema.rs` (1 before / 1 after, identical): `salvage_with_a_stale_schema_matches_compaction_on_the_effective_column_set`
- `issue_4196_salvage_healthy_parity.rs` (4 before / 4 after, identical): `salvage_of_healthy_big_sstable_matches_no_purge_compaction`, `salvage_of_healthy_bti_sstable_preserves_every_row`, `salvage_of_healthy_uncompressed_big_sstable_matches_no_purge_compaction`, `salvage_of_healthy_uncompressed_zero_clustering_columns_content_only`
- `issue_4196_salvage_oom_bounds.rs` (5 before / 5 after, identical): `implausible_chunk_offset_table_does_not_oom`, `implausible_compression_info_data_length_does_not_oom`, `implausible_last_offset_does_not_oom_and_classifies_truncated`, `implausible_zeroed_data_length_does_not_oom`, `index_entry_offset_past_eof_classifies_truncated`
- `issue_4196_salvage_output_input_contracts.rs` (2 before / 2 after, identical): `salvage_never_modifies_a_byte_of_its_input`, `salvaged_output_never_contains_a_compression_info_db`
- `issue_4196_salvage_partition_atomicity.rs` (2 before / 2 after, identical): `corrupt_row_in_a_bti_partition_loses_it_whole_never_a_prefix`, `corrupt_row_loses_the_needle_partition_whole_never_a_prefix`
- `issue_4196_salvage_round15_bounds.rs` (4 before / 4 after, identical): `implausible_offset_with_no_crc_db_does_not_panic`, `losses_beyond_the_cap_are_counted_not_resident`, `short_boundary_source_uncompressed_does_not_materialize_whole_section`, `short_chunk_offsets_table_does_not_materialize_whole_file`

### `medium_salvage_cli`

- `issue_4196_salvage_publication_barrier.rs` (8 before / 8 after, identical): `all_attempted_generations_refused_plus_a_skipped_sibling_exits_3_not_2`, `all_attempted_generations_refused_with_no_skip_still_exits_2`, `chunk_choice_never_starts_before_the_true_partition_start_for_any_header_shift`, `damaged_input_exits_3_with_losses_and_a_complete_generation_set`, `explicit_data_db_with_toc_txt_exits_0_and_records_no_barrier_finding`, `explicit_data_db_without_toc_txt_is_salvaged_named_and_exits_3`, `golden_partition_positions_accepts_5_0_8_header_shifted_positions`, `undamaged_bti_input_exits_0_with_no_losses`
- `issue_4196_salvage_table_validation.rs` (2 before / 2 after, identical): `cql_schema_declaring_wrong_table_is_refused_and_out_stays_empty`, `json_schema_declaring_wrong_table_is_refused_and_out_stays_empty`
- `issue_4196_salvage_write_guard.rs` (8 before / 8 after, identical): `both_documented_manifest_locations_still_succeed_and_recover_real_bytes`, `f1_manifest_inside_the_planned_output_generation_is_refused_and_out_stays_empty`, `f4a_manifest_symlink_into_the_input_is_refused_and_the_victim_is_byte_identical`, `f5_out_inside_the_input_tree_is_refused_and_the_input_gains_no_recovered_dir`, `help_states_the_out_and_manifest_write_containment_boundaries`, `manifest_dangling_symlink_into_input_is_refused_and_target_not_created`, `manifest_traversal_through_nonexistent_dir_resolves_into_input_and_is_refused`, `nonexistent_input_protects_nothing_and_the_run_still_fails_closed`

### `medium_uuid_clustering`

- `issue_4531_clustering_key_order.rs` (1 before / 1 after, identical): `schema_aware_clustering_compare_reproduces_cassandra_order`
- `issue_4531_separator_bytes.rs` (1 before / 1 after, identical): `cassandra_written_separators_equal_separator_gt_of_cqlite_key_encodings`
- `issue_4531_uuid_clustering_slice.rs` (4 before / 4 after, identical): `full_path_equality_finds_every_row`, `full_path_slices_match_the_golden`, `point_path_equality_finds_every_row`, `point_path_slices_match_the_golden`

### `medium_vector`

- `issue_4114_vector_float_cassandra_golden.rs` (5 before / 5 after, identical): `ac3_clustered_table_vector_with_clustering_column`, `ac3_pk_only_n1_n384_and_null_vectors`, `ac3_select_surface_decodes_vectors_from_the_cql_schema`, `ac3_vector_as_last_regular_column`, `ac3_vector_exact_silent_misdecode_is_fixed`
- `issue_4114_vector_in_udt_and_collection.rs` (6 before / 6 after, identical): `a_non_float_vector_element_is_refused_by_the_registry_path`, `a_null_vector_udt_field_stays_null`, `a_truncated_vector_udt_field_is_refused_rather_than_short_decoded`, `a_vector_collection_element_is_decoded_by_the_registry_path_not_blobbed`, `a_vector_udt_field_is_decoded_by_the_registry_path_not_blobbed`, `a_zero_length_vector_udt_field_is_refused_not_reported_as_null`

### `small_range_bound_parity`

- `issue_957_metadata_range_bound_parity.rs` (1 before / 1 after, identical): `bounded_multi_generation_metadata_scan_enforces_range`
- `issue_957_streaming_materializing_parity.rs` (2 before / 2 after, identical): `streaming_matches_execute_on_cross_generation_overwrite`, `streaming_matches_execute_on_cross_generation_row_tombstone`
- `issue_957_streaming_range_bound_parity.rs` (1 before / 1 after, identical): `bounded_multi_generation_scan_stream_enforces_range_like_scan`

