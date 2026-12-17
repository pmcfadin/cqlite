//! Synthetic CRC and CompressionInfo contracts: inline Data.db CRC accepted/rejected per chunk, `CompressionInfo` construction/validation/parse matrices (bugs #638, #639).
//!
//! Themed binary (issue #4259 task 2.4): the former root `cqlite` binaries `ci_crc_corruption_test`,
//! `comprehensive_compression_crc_validation` and `compression_crc_validation_test`, deduplicated
//! (two exact-duplicate tests dropped, see the notes in the modules). Hermetic: no datasets.

#[path = "small_crc_synthetic/ci_crc_corruption_test.rs"]
mod ci_crc_corruption_test;
#[path = "small_crc_synthetic/comprehensive_compression_crc_validation.rs"]
mod comprehensive_compression_crc_validation;
#[path = "small_crc_synthetic/compression_crc_validation_test.rs"]
mod compression_crc_validation_test;
