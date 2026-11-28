# testing-pipeline: delta (issue #4259)

**Architecture note.** This capability defines CQLite's test tiers (S, M, L), the depth axis
(property and fuzz targets, campaigns), and the cost contract of each tier. A requirement is enforced in
one of three ways: a committed registry plus a mechanical check, a budget that fails the tier, or review.
Review-enforced requirements are marked **(review-enforced)** and are checked against the doctrine page
and the `rust-reviewer` and roborev checklists.

## ADDED Requirements

### Requirement: Every test has exactly one tier per feature set

Each test SHALL belong to exactly one tier, Small (S), Medium (M) or Large (L), for each feature set it
is compiled under. Tier membership SHALL be recorded in a committed tier registry keyed by test binary
(or lib-test module path) and feature set. A test SHALL be placed in the lowest tier whose admission
rules it meets, unless a duration rule moves it up.

#### Scenario: An unregistered test binary
- **WHEN** a PR adds a test binary that has no tier registry entry for a feature set it compiles under
- **THEN** the inventory check fails, naming the binary and the feature set

#### Scenario: Same test under two feature sets
- **WHEN** a test is compiled under the default feature set and under `legacy-heuristics`
- **THEN** the registry holds one tier entry for each (test, feature set) pair, and the two entries may
  name different tiers

### Requirement: S tests are hermetic and in-process

An S test ("the logic is right against our model") SHALL read no file outside its own temp directory
and the source tree, SHALL spawn no process, SHALL open no socket and SHALL run no container.

#### Scenario: An S test opens a fixture
- **WHEN** a test registered as S reads a committed Cassandra fixture
- **THEN** the S admission check fails, naming the test and the path it read

#### Scenario: An S test spawns the CLI
- **WHEN** a test registered as S spawns the `cqlite` binary
- **THEN** the S admission check fails, naming the test

### Requirement: M tests use committed Cassandra data and no live node

An M test ("we match Cassandra on known, real data") MAY read committed Cassandra-written fixtures and
oracles, spawn the CQLite CLI, use loopback sockets, and run pinned Cassandra offline tools in a
container. It SHALL NOT use a live Cassandra node or any network beyond loopback.

#### Scenario: An M test starts a Cassandra node
- **WHEN** a test registered as M starts or connects to a live Cassandra node
- **THEN** review moves it to L **(review-enforced)**

### Requirement: L holds live, scale and host-dependent tests

An L test ("it holds on data we didn't design, at scale, against live Cassandra") MAY use live
Cassandra clusters, freeside, scale or soak workloads, and wall-clock or host-dependent assertions. Any
test that needs one of these SHALL be L.

#### Scenario: A soak test
- **WHEN** a test runs a workload for minutes to look for a leak
- **THEN** its registry entry is L

### Requirement: Duration rules override the touch-set rules

A test whose serial execution time exceeds 1 s SHALL NOT be S. A test whose serial execution time exceeds
10 s, or a test binary whose total serial time exceeds 30 s for one feature set, SHALL be L. Durations
SHALL be measured from nextest's per-test execution time on the reference runner, never from local wall
time. A test that asserts on wall-clock time, thread scheduling or host capacity SHALL be L whatever its
duration.

#### Scenario: A slow crash-consistency test
- **WHEN** a crash-consistency test takes 39 s, though its touch set qualifies it for M
- **THEN** the duration check reports it as L and fails the M tier until the registry places it in L

#### Scenario: A timing assertion
- **WHEN** a test asserts that a query completes within a latency bound
- **THEN** review places it in L, whatever its measured duration **(review-enforced)**

### Requirement: S and M are deterministic

S and M tests SHALL NOT draw a seed from the clock, the OS RNG or any other unreproducible source.
Property tests in S SHALL run a committed fixed seed set with a fixed case count. M SHALL replay committed
regression inputs (fuzz reproducers, proptest regression files, promoted campaign findings)
deterministically. An environment variable MAY raise depth or choose a seed only in L or a campaign.

#### Scenario: A property test in the PR path
- **WHEN** the S profile runs a proptest-based property test with no seed variable set
- **THEN** it uses the committed fixed seed set, and two runs execute identical cases

#### Scenario: A seed override in M
- **WHEN** a seed or case-count override variable is set while the M profile runs
- **THEN** the harness refuses to start and names the variable

### Requirement: Each tier has committed time budgets

Each tier SHALL have committed budgets measured on the reference runner: S run ≤ 60 s and S total
(cold build plus run) ≤ 5 min; M total ≤ 10 min for the required check, with each bindings lane
(Python, Node) ≤ 7 min in parallel; L nightly ≤ 30 min excluding campaigns. Budgets SHALL live in one
committed file.

#### Scenario: Budget line is always present
- **WHEN** any tier run completes
- **THEN** its summary has a `test-budget:` line with measured values, never a bare zero

### Requirement: A budget breach fails the tier, and budgets change only by review

A tier SHALL fail when its total or any test binary exceeds its committed budget. The failure SHALL name
the binary, the measured time, the budget and the remedies. Raising a budget SHALL be a reviewed diff to
the budgets file. No environment variable SHALL override a budget.

#### Scenario: M exceeds its budget
- **WHEN** the required M check takes 11 min on the reference runner
- **THEN** it fails with a `test-budget:` line naming the tier total, the five slowest binaries and the
  10 min budget

#### Scenario: An override variable
- **WHEN** a run sets an environment variable that tries to raise a budget
- **THEN** the budget used is still the committed one

### Requirement: Every compiled test is executed by some tier

Every test binary compiled by the workspace (including root-package auto-discovered tests and
feature-gated binaries) SHALL be executed by at least one tier lane, or SHALL carry a disposition in the
registry (`quarantined` with a linked issue and an expiry date, or `deleted`). A quarantine past its
expiry SHALL fail the inventory check. The inventory report SHALL count recognised binaries per tier and
SHALL report `0 RECOGNISED` rather than a bare zero.

#### Scenario: A root-package test runs nowhere
- **WHEN** a binary under the root `cqlite` package's `tests/` is compiled but no tier lane runs it
- **THEN** the inventory check fails, naming the binary

#### Scenario: An expired quarantine
- **WHEN** a quarantined target's expiry date has passed
- **THEN** the inventory check fails, naming the target and its issue

### Requirement: Tests are consolidated into themed binaries per tier

Integration tests SHALL live in a bounded number of themed binaries per crate and tier, with one module
per subject. A new test SHALL be added as a module of an existing themed binary. An issue regression
SHALL be a module named after its issue inside a themed binary, not a binary of its own.

#### Scenario: A regression test for a fixed bug
- **WHEN** a contributor adds a regression test for issue N
- **THEN** it is a module `issue_N_<slug>` in the themed binary for its subject and tier, and no new
  `tests/*.rs` target is created

### Requirement: A new test binary needs a recorded isolation reason

A new test binary SHALL be allowed only when the test needs process isolation that a module cannot give
(process-global state, a custom harness, a signal or a crash). Its registry entry SHALL state that
reason.

#### Scenario: A new binary without a reason
- **WHEN** a PR adds a new integration test target whose registry entry states no isolation reason
- **THEN** the inventory check fails

### Requirement: Each tier declares its feature-set matrix and runs each lib suite once per set

Each tier SHALL declare, in the registry, the feature sets it compiles and runs for each crate. A lib
test suite SHALL run at most once per declared feature set per tier. A feature set SHALL be in a tier's
matrix only when it changes the compiled code under test (load-bearing, #1698). A feature set whose code
no tier executes SHALL be reported by the inventory check.

#### Scenario: Redundant lib reruns
- **WHEN** two lanes of the same tier run the cqlite-core lib tests under the same effective feature set
- **THEN** the inventory check fails, naming both lanes

#### Scenario: A feature compiled but never executed
- **WHEN** a declared feature's cfg sites are compiled by clippy but executed by no tier lane
- **THEN** the inventory report lists the feature as `compiled-not-executed`

### Requirement: The required M check is the PR gate of record

After the cutover, a single required CI check SHALL run S and M for every PR and SHALL be the PR gate of
record, replacing the `required` aggregator's five polled tiers. The local full gate SHALL become a
reproduction of that check: one documented command SHALL run the same S and M lanes locally with the
same registry.

#### Scenario: Local reproduction of a red M
- **WHEN** a PR's M check fails
- **THEN** the documented local command, run on the PR head, runs the same lanes and the same tests

### Requirement: The cutover to M requires recorded evidence

The cutover SHALL happen only when (a) a committed coverage-equivalence record maps every component and
test that the old required tiers and the local full gate executed to an S, M or L lane, or to a recorded
removal with its reason, and (b) the M check has met its budget on at least ten consecutive PR runs.
Until both hold, the current gate-of-record rules stand.

#### Scenario: A component would be dropped silently
- **WHEN** the coverage-equivalence record omits a component the old `required` tiers executed
- **THEN** the cutover check fails, naming the component

#### Scenario: Not enough in-budget runs
- **WHEN** only seven consecutive PR runs of the M check met the budget
- **THEN** branch protection keeps the old required context

### Requirement: L certifies main and releases, never a PR

L lanes SHALL run on `main` on a schedule (nightly and weekly) and on a release candidate, and SHALL NOT
be a required PR check. A red L run on `main` SHALL open or update a tracking issue the same day, naming
the lane, the commit and the failing tests. A release SHALL require a green L run on the release commit.
An infrastructure red followed by a green rerun on the same commit SHALL count as green (owner Q31).

#### Scenario: A nightly L red
- **WHEN** the nightly L run on `main` fails
- **THEN** a tracking issue is opened or updated with the lane, commit and tests, and no PR check
  changes state

#### Scenario: Release with a red L
- **WHEN** a release is tagged and the last L run on the release commit is red with no green rerun
- **THEN** the release checklist fails

### Requirement: Cassandra reads CQLite's output in M

M SHALL include a harness that runs Cassandra 5.0.8 offline tools (`sstabledump`, and `sstableverify`
where it applies) from a pinned container image over CQLite-written SSTables and compares the result to
committed expected rows. All outputs of one M run SHALL go through a single container invocation.

#### Scenario: A shared framing error
- **WHEN** the writer and the reader share a framing error, so a CQLite round trip passes
- **THEN** the M harness fails, because Cassandra's `sstabledump` rejects or misreads the output

### Requirement: Every write path has a Cassandra-read leg

Each write path and write verb SHALL have at least one output in the M Cassandra-read harness (#4496 B).
A CQLite-write then CQLite-read comparison SHALL NOT be the only oracle for an on-disk encoding property.

#### Scenario: A write verb without a Cassandra-read leg
- **WHEN** a write verb lands with no output in the M Cassandra-read harness
- **THEN** the inventory check fails, naming the verb

#### Scenario: A framing test cites only a round trip
- **WHEN** a PR adds an on-disk encoding test whose only oracle is CQLite writing then CQLite reading
- **THEN** review blocks the PR until a Cassandra-written or Cassandra-read oracle is added
  **(review-enforced)**

### Requirement: A shared module provides the write-verb metamorphic relations

A shared test-support module SHALL provide the #4496 A relations as reusable assertions: split-then-merge
equality, extract-plus-complement equality, scrub of healthy input as identity with an empty loss
manifest, BIG↔BTI convert preserving query results, rekey preserving every cell, timestamp, TTL and
deletion, and counts equal or explained by a loss manifest. Comparisons SHALL use `SELECT *` and assert
the column set in both directions (#3890).

#### Scenario: A read error during a relation
- **WHEN** a verb's output cannot be read during a relation check
- **THEN** the check fails with the error, never with an empty or shorter result

### Requirement: Each write verb calls or names every relation

Each write verb's test module SHALL call every relation that applies and SHALL name, with a reason, each
one that does not. These relation tests are M and fail closed on a missing fixture (#3220).

#### Scenario: A verb skips a relation silently
- **WHEN** a write verb's test module neither calls nor names a relation from the shared module
- **THEN** review blocks the PR **(review-enforced)**

#### Scenario: A missing relation fixture
- **WHEN** a relation test's committed fixture is absent
- **THEN** the test fails, naming the fixture

### Requirement: Every Cassandra leg pins the authority version

Every test leg that runs Cassandra code (offline tools in M, live clusters in L, fixture regeneration)
SHALL pin Cassandra 5.0.8 by image digest. A fixture carried over from an older release SHALL be
declared in the parity manifest's `cassandra_source.carried_over`.

#### Scenario: A workflow uses a floating or older tag
- **WHEN** a workflow or harness references a Cassandra image that is not the pinned 5.0.8 digest
- **THEN** the inventory check fails, naming the file and the reference

### Requirement: Campaigns never run in CI

A property or fuzz run with an open-ended seed or a duration longer than its tier's fixed depth is a
campaign. Campaigns SHALL NOT run on GitHub Actions runners. They SHALL run on the dev box's reserved
cores or in freeside windows. Each campaign SHALL record its target, commit, seed and configuration so
that the run can be replayed.

#### Scenario: A workflow starts a campaign
- **WHEN** a CI workflow invokes a fuzz target or property test with an unbounded duration or a fresh
  seed
- **THEN** the inventory check fails, naming the workflow

#### Scenario: Replaying a campaign finding
- **WHEN** a developer reruns a campaign's recorded seed and configuration at the recorded commit
- **THEN** the same finding reproduces

### Requirement: Campaign findings are minimised and promoted to M

A campaign finding SHALL be deduplicated by its failure signature, minimised, and promoted
automatically: a PR SHALL add the minimised reproducer to the M replay set, and an issue SHALL be filed
with the seed, configuration and reproduction command. A finding SHALL NOT block an unrelated merge. A
finding in a shipped tool SHALL block the next release until fixed or waived by the owner.

#### Scenario: A fuzz crash overnight
- **WHEN** a nightly fuzz campaign finds a new crash
- **THEN** a single issue and a single PR adding the minimised input to the M replay set are opened,
  and a repeat of the same crash updates them instead of opening new ones

#### Scenario: The fix lands
- **WHEN** the fix for a promoted finding merges
- **THEN** the M replay of that input passes and stays in the replay set

### Requirement: Campaigns have live observability

Each running and completed campaign SHALL publish, per target: coverage over time, executions per
second, time since new coverage, and the deduplicated findings with their status. The publication SHALL
be readable without shell access to the host running the campaign.

#### Scenario: A stalled campaign
- **WHEN** a campaign has found no new coverage for its configured stall window
- **THEN** the observability surface shows the target as stalled with the time since new coverage

### Requirement: Freeside campaign windows are bounded and self-cleaning

Freeside clusters for testing SHALL be created only by the campaign scheduler, each with a recorded
purpose, within these windows (owner Q61): nightly 01:00–07:00 up to 12 CPU and 16 GiB in total; a
weekly deep run on the weekend; a release run on demand; and at most one 4 CPU / 6 GiB campaign cluster
in the daytime. A window SHALL yield when freeside reports capacity pressure. Each cluster SHALL sync its
results out and SHALL be deleted when its window closes.

#### Scenario: Window closes
- **WHEN** the nightly window ends
- **THEN** every cluster the scheduler created for it has synced its results and been deleted, and the
  scheduler reports any cluster it could not delete

#### Scenario: Capacity pressure
- **WHEN** freeside reports capacity pressure during a window
- **THEN** the scheduler stops creating clusters and scales down its own

### Requirement: The randomized burn test is a replayable campaign

The random schema and mutation-history burn test (#4257) SHALL be a campaign. It SHALL seed every random
dimension and record the resolved value of each, so that the seed plus the configuration replays the
run.

#### Scenario: Replaying a burn run
- **WHEN** a developer reruns a burn with its recorded seed and configuration at the recorded commit
- **THEN** it generates the same schemas, histories and queries

### Requirement: The burn compares exactly against live Cassandra and bundles every mismatch

The burn's oracle SHALL be live Cassandra 5.0.8, compared through an exact typed canonical form in which
a missing column differs from a null column. On a mismatch it SHALL write a repro bundle (seed, DDL, the
partition's operation log, the query, both result sets, a per-column diff, the SSTables), and the shrunk
repro SHALL enter the promotion flow.

#### Scenario: A mismatch in the burn
- **WHEN** the burn finds a query where CQLite and Cassandra differ
- **THEN** a repro bundle is written and the finding enters the promotion flow

#### Scenario: Missing versus null
- **WHEN** CQLite omits a column that Cassandra returns as null
- **THEN** the comparison reports a mismatch

### Requirement: The pipeline is documented once for agents and once for the public

An agent doctrine page SHALL state the tiers, admission and duration rules, the depth axis, the oracle
classes and their blind spots, and the campaign contract. `CLAUDE.md` SHALL link it rather than restate
it. A public "How CQLite Is Tested" section (#4258) SHALL present the pipeline for adopters, with a
known-blind-spots page that links every open gap issue. Public claims SHALL be verified against the
repository and SHALL respect the #1406 write-claim boundary.

#### Scenario: A gap issue closes
- **WHEN** a gap issue linked from the known-blind-spots page is closed
- **THEN** the closing PR updates the page
