//! Compressed and uncompressed scan reads: empty trailing chunk, windowed scan straddle, bounded uncompressed read (issues #2225, #1143, #592).
//!
//! Themed binary (issue #4259 task 2.2): each former `issue_*` test binary is a module here;
//! test function names are unchanged. See docs/development/testing-pipeline-consolidation-small-a.md.

#[path = "medium_compression_scan/issue_1143_windowed_scan_straddle_parity.rs"]
mod issue_1143_windowed_scan_straddle_parity;
#[path = "medium_compression_scan/issue_2225_empty_trailing_chunk.rs"]
mod issue_2225_empty_trailing_chunk;
#[path = "medium_compression_scan/issue_592_bounded_uncompressed_read.rs"]
mod issue_592_bounded_uncompressed_read;
