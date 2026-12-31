# cqlite-cli compiles its modules once (issue #4259, task 2.3)

The `cqlite` binary used to declare its own copy of every module the `cqlite_cli` library also declares, so each was
compiled twice and its unit tests ran twice. The binary is now a thin entry point over `cqlite_cli::run`.

## Layout

- `src/main.rs` calls `cqlite_cli::run`, the only item this change made public.
- The dispatch that lived in `main.rs` is the private `app` module (`src/app/`), split by responsibility. `telemetry`
  and `write_engine_config`, which only the binary declared, are private library modules.
- `[[bin]] cqlite` has `test = false`, and its entry is gone from `test-data/test-tiers.yml`.
- Log events keep their targets (`cqlite`, `cqlite::commands::info`, `cqlite::repl::session`) through explicit
  `target:` arguments, so log lines and `RUST_LOG` filters are unchanged.
  `tests/issue_1506_progress_hygiene.rs` pins this. A new log call in a CLI module gets a `cqlite_cli::...` target
  unless it names one.

The module path and source file recorded in an event's metadata do change. Only an `observability` build's OTel
export could show that; it was not measured.

## Tests

Names listed by `cargo nextest list -p cqlite-cli --lib --bins`, default features.

| | before | after |
|---|---|---|
| `cqlite-cli` (lib) | 322 | 327 |
| `cqlite-cli::bin/cqlite` | 311 | 0 (not built) |
| executions | 633 | 327 |
| distinct names | 327 | 327 |

The distinct names are identical before and after. The five tests only the binary had
(`write_engine_config::tests::*`) now run from the library.

## Build and run figures

Unit seconds from `cargo --timings`, medians of 3 after `cargo clean -p cqlite-cli`, dependencies already built,
`-j5`, mold, shared 32-core box.

| unit | before | after |
|---|---|---|
| test build: lib | 5.81 | 6.20 |
| test build: lib (test) | 7.55 | 7.68 |
| test build: bin (test) | 6.75 | 0.42 |
| **test build, sum of units** | **20.11** | **14.30** |
| `cargo build`: lib | 5.09 | 5.79 |
| `cargo build`: bin | 6.10 | 0.67 |
| **`cargo build`, sum of units** | **11.19** | **6.46** |

The box was quiet for "before" (load about 1) and busy for "after" (load about 9). A second "before" run at load 9 to
16 gave bin (test) 7.04 s and bin 6.96 s, so the saving is not a load artefact.

Run time of the two unit-test targets (`cargo nextest run`, three runs): 0.14 to 0.16 s before, 0.08 to 0.10 s after.
The census of 2026-11 measured 48.8 s for the duplicate test build; that was before test code moved to `opt-level = 0`
(Q68).
