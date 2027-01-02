//! `cqlite` entry point. The program is [`cqlite_cli::run`]; every module is
//! compiled once, in the library (issue #4259 task 2.3).

// The future `run` returns embeds the TUI event loop, whose layout exceeds the
// default query depth (issue #1990; root-cause note in lib.rs).
#![recursion_limit = "256"]

#[tokio::main]
async fn main() {
    cqlite_cli::run().await
}
