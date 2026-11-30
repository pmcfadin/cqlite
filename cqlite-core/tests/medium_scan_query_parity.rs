//! Scan and query parity: token order, bare-column output, GROUP BY, aggregate arguments, partition lookup, lazy index rebind, row identity, perf-gate wiring, stream error propagation (issues #1580, #1587, #1871, #949, #2356, #1643, #1562, #1581).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "medium_scan_query_parity/issue_1562_perf_gate_access_path.rs"]
mod issue_1562_perf_gate_access_path;
#[path = "medium_scan_query_parity/issue_1562_perf_gate_fixture.rs"]
mod issue_1562_perf_gate_fixture;
#[path = "medium_scan_query_parity/issue_1580_scan_token_order_oracle.rs"]
mod issue_1580_scan_token_order_oracle;
#[path = "medium_scan_query_parity/issue_1581_streaming_channel_error_propagation.rs"]
mod issue_1581_streaming_channel_error_propagation;
#[path = "medium_scan_query_parity/issue_1587_bare_column_output_parity.rs"]
mod issue_1587_bare_column_output_parity;
#[path = "medium_scan_query_parity/issue_1587_group_by_execute_parity.rs"]
mod issue_1587_group_by_execute_parity;
#[path = "medium_scan_query_parity/issue_1643_arc_row_identity.rs"]
mod issue_1643_arc_row_identity;
#[path = "medium_scan_query_parity/issue_1871_aggregate_arg_projection.rs"]
mod issue_1871_aggregate_arg_projection;
#[path = "medium_scan_query_parity/issue_2356_rebind_lazy_index.rs"]
mod issue_2356_rebind_lazy_index;
#[path = "medium_scan_query_parity/issue_949_partition_lookup_parity.rs"]
mod issue_949_partition_lookup_parity;
