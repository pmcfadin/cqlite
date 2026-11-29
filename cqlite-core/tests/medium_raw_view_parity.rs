//! Raw SSTable view parity sweep and self-tests (issue #4309).
//!
//! Themed binary (issue #4259 task 2.1): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation.md.

#[cfg(all(feature = "state_machine", feature = "cli-helpers"))]
#[path = "support/raw_view_parity.rs"]
mod raw_view_parity;
#[cfg(all(feature = "state_machine", feature = "cli-helpers"))]
#[path = "support/raw_view_synthetic.rs"]
mod synthetic;

#[path = "medium_raw_view_parity/issue_4309_raw_view_census_selftest.rs"]
mod issue_4309_raw_view_census_selftest;
#[path = "medium_raw_view_parity/issue_4309_raw_view_oracle_selftest.rs"]
mod issue_4309_raw_view_oracle_selftest;
#[path = "medium_raw_view_parity/issue_4309_raw_view_parity_sweep_deltas_test.rs"]
mod issue_4309_raw_view_parity_sweep_deltas_test;
#[path = "medium_raw_view_parity/issue_4309_raw_view_parity_sweep_formats_test.rs"]
mod issue_4309_raw_view_parity_sweep_formats_test;
#[path = "medium_raw_view_parity/issue_4309_raw_view_parity_sweep_tomb_test.rs"]
mod issue_4309_raw_view_parity_sweep_tomb_test;
