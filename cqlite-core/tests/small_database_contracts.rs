//! Database and schema-registry public-API contracts: INSERT fails closed without `experimental`, registry validation, comparators and missing-schema errors.
//!
//! Themed binary (issue #4259 task 2.4): the former root `cqlite` binaries `test_query_fix` and the
//! unique tests of `schema_parity_test`. Hermetic: no datasets. `query_insert_fails_closed` asserts
//! behaviour that exists only when `experimental` is OFF, so it is compiled out when a build turns
//! that feature on (the core-tests gate lane builds without it).

#[cfg(not(feature = "experimental"))]
#[path = "small_database_contracts/query_insert_fails_closed.rs"]
mod query_insert_fails_closed;
#[path = "small_database_contracts/schema_registry_contracts.rs"]
mod schema_registry_contracts;
