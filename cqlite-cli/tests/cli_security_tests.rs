//! Security tests for CLI input validation
//!
//! These tests verify that user-supplied inputs (especially dataset names)
//! are properly validated to prevent directory traversal and path injection attacks.

use assert_cmd::Command;
use tempfile::TempDir;

/// Test that dataset names with directory traversal patterns are rejected
#[test]
fn test_dataset_name_rejects_directory_traversal_parent() {
    let temp_datasets_root = TempDir::new().unwrap();

    // Create a test schema file
    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
        .arg("--dataset")
        .arg("../../../etc") // Directory traversal attempt
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    // Should fail with security error
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Invalid dataset name") || stderr.contains("must not contain"),
        "Expected security validation error, got: {stderr}"
    );
}

/// Test that dataset names with forward slashes are rejected
#[test]
fn test_dataset_name_rejects_forward_slash() {
    let temp_datasets_root = TempDir::new().unwrap();

    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
        .arg("--dataset")
        .arg("foo/bar/baz")
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Invalid dataset name") || stderr.contains("'/'"),
        "Expected security validation error, got: {stderr}"
    );
}

/// Test that dataset names with backslashes are rejected (Windows paths)
#[test]
fn test_dataset_name_rejects_backslash() {
    let temp_datasets_root = TempDir::new().unwrap();

    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
        .arg("--dataset")
        .arg("..\\..\\windows\\system32")
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Invalid dataset name") || stderr.contains("'\\'"),
        "Expected security validation error, got: {stderr}"
    );
}

/// Test that dataset names starting with a dot are rejected (hidden files)
#[test]
fn test_dataset_name_rejects_leading_dot() {
    let temp_datasets_root = TempDir::new().unwrap();

    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
        .arg("--dataset")
        .arg(".hidden_config")
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Invalid dataset name") || stderr.contains("start with '.'"),
        "Expected security validation error, got: {stderr}"
    );
}

/// Test that valid dataset names are accepted
#[test]
fn test_dataset_name_accepts_valid_names() {
    let temp_datasets_root = TempDir::new().unwrap();

    // Create sstables directory structure
    let sstables_dir = temp_datasets_root
        .path()
        .join("sstables")
        .join("valid_dataset");
    std::fs::create_dir_all(&sstables_dir).unwrap();

    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
        .arg("--dataset")
        .arg("valid_dataset") // Valid alphanumeric with underscore
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    // Should not fail on validation (may fail later for missing data, but not validation)
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("Invalid dataset name"),
        "Valid dataset name should not trigger validation error, got: {stderr}"
    );
}

/// Test canonicalization prevents symlink attacks
#[test]
#[cfg(unix)] // Symlinks behave differently on Windows
fn test_dataset_canonicalization_prevents_symlink_escape() {
    use std::os::unix::fs::symlink;

    let temp_root = TempDir::new().unwrap();
    let datasets_root = temp_root.path().join("datasets");
    let sstables_dir = datasets_root.join("sstables");
    std::fs::create_dir_all(&sstables_dir).unwrap();

    // Create a directory outside the datasets root
    let outside_dir = temp_root.path().join("external_data");
    std::fs::create_dir(&outside_dir).unwrap();

    // Create a symlink from sstables/malicious -> external_data
    let symlink_path = sstables_dir.join("malicious");
    symlink(&outside_dir, &symlink_path).unwrap();

    let schema_path = temp_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    let mut cmd = Command::cargo_bin("cqlite").unwrap();
    cmd.env("CQLITE_DATASETS_ROOT", &datasets_root)
        .arg("--dataset")
        .arg("malicious") // Valid name but resolves outside root
        .arg("--schema")
        .arg(&schema_path)
        .arg("query")
        .arg("SELECT * FROM test_table");

    let output = cmd.output().unwrap();

    // Should fail on canonicalization check
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Security violation") || stderr.contains("escaped"),
        "Expected security violation for symlink escape, got: {stderr}"
    );
}

/// Test that dataset names with Unicode characters are handled safely
#[test]
fn test_dataset_name_handles_unicode() {
    let temp_datasets_root = TempDir::new().unwrap();

    let schema_path = temp_datasets_root.path().join("test_schema.cql");
    std::fs::write(
        &schema_path,
        "CREATE TABLE test_table (id int PRIMARY KEY);",
    )
    .unwrap();

    // Unicode characters that might cause issues
    let problematic_names = vec![
        "dataset\u{202E}txt.exe", // Right-to-Left Override
        "dataset\u{200B}name",    // Zero-width space
        "dataset\u{FEFF}name",    // Zero-width no-break space
    ];

    for name in problematic_names {
        let mut cmd = Command::cargo_bin("cqlite").unwrap();
        cmd.env("CQLITE_DATASETS_ROOT", temp_datasets_root.path())
            .arg("--dataset")
            .arg(name)
            .arg("--schema")
            .arg(&schema_path)
            .arg("query")
            .arg("SELECT * FROM test_table");

        let output = cmd.output().unwrap();

        // The behavior may vary, but it should not crash or cause unexpected behavior
        // At minimum, it should not escape the datasets root
        if output.status.success() {
            // If it succeeds in parsing, verify it didn't access outside paths
            // (This would need additional instrumentation in production)
        }
    }
}

// ---------------------------------------------------------------------------
// Ported from the deleted `error_handling_tests::security_tests` (#4259 task 2.5).
// The originals only printed the outcome; these assert the invariant that was
// the point: a hostile `--database` path or query string is data, never an
// action. Each case runs with a scratch working directory so a failure cannot
// touch the repository.
// ---------------------------------------------------------------------------

/// Hostile `--database` values must never leak or modify the file they name.
/// Every target lives inside a scratch hierarchy, so even a real traversal bug
/// cannot read or damage anything on the host.
#[test]
fn test_database_path_traversal_does_not_read_or_modify_target() {
    let scratch = TempDir::new().unwrap();
    // The CLI runs three levels down; the secret sits outside its working directory.
    let cwd = scratch.path().join("a").join("b").join("c");
    std::fs::create_dir_all(&cwd).unwrap();
    let secret = scratch.path().join("secret.txt");
    let secret_text = "cqlite-traversal-sentinel-7f3a9c";
    std::fs::write(&secret, secret_text).unwrap();
    let secret_abs = secret.to_str().unwrap().to_string();

    for path in [
        "../../../secret.txt".to_string(),
        "./../b/../../../secret.txt".to_string(),
        secret_abs.clone(),
        "..\\..\\..\\secret.txt".to_string(),
    ] {
        let output = Command::cargo_bin("cqlite")
            .unwrap()
            .current_dir(&cwd)
            .args(["--database", &path, "admin", "info"])
            .output()
            .unwrap();

        // Terminated by an exit code, not a signal (a crash is not a safe failure).
        assert!(
            output.status.code().is_some(),
            "database path {path:?} killed the CLI: {:?}",
            output.status
        );
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !combined.contains(secret_text),
            "database path {path:?} leaked file contents: {combined}"
        );
        assert_eq!(
            std::fs::read_to_string(&secret).unwrap(),
            secret_text,
            "database path {path:?} modified the file it named"
        );
    }
}

/// Shell metacharacters in the query text must be treated as query text: the
/// query is rejected and no side effect (a sentinel file) occurs.
#[test]
fn test_query_text_command_injection_is_not_executed() {
    let scratch = TempDir::new().unwrap();
    let db_path = scratch.path().join("injection_test.db");
    let sentinel = scratch.path().join("pwned");
    let s = sentinel.to_str().unwrap();
    // A file the deletion payload targets; it must survive every attempt.
    let keep = scratch.path().join("keep.txt");
    std::fs::write(&keep, "keep").unwrap();
    let k = keep.to_str().unwrap();

    let run = |query: &str| {
        Command::cargo_bin("cqlite")
            .unwrap()
            .current_dir(scratch.path())
            .args(["--database", db_path.to_str().unwrap(), "query", query])
            .output()
            .unwrap()
    };

    // Control: a benign query against the same scratch database succeeds, so the
    // payloads below fail in query handling, not because the database won't open.
    let control = run("SELECT * FROM system.local");
    assert!(
        control.status.success(),
        "control query must succeed against the scratch database: {}",
        String::from_utf8_lossy(&control.stderr)
    );

    let attempts = [
        format!("; touch {s}"),
        format!("| touch {s}"),
        format!("&& touch {s}"),
        format!("`touch {s}`"),
        format!("$(touch {s})"),
        format!("; rm -f {k}"),
        "&& echo hacked".to_string(),
    ];

    for injection in &attempts {
        let output = run(injection);

        assert!(
            !output.status.success(),
            "injection text {injection:?} must be rejected as an invalid query"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("Failed to execute query"),
            "injection text {injection:?} must be rejected by query handling, not earlier: {stderr}"
        );
        assert!(
            !sentinel.exists(),
            "injection text {injection:?} executed a shell command"
        );
        assert!(
            keep.exists(),
            "injection text {injection:?} executed a shell deletion"
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            !stdout.lines().any(|l| l.trim() == "hacked"),
            "injection text {injection:?} executed a shell command: {stdout}"
        );
    }

    // A payload behind a valid SELECT is currently ACCEPTED: the CLI ignores
    // trailing text after a statement (#4722). Until that is a parse error, the
    // invariant pinned here is the security one: nothing is executed.
    let output = run(&format!("SELECT * FROM system.local; touch {s}"));
    assert!(
        output.status.code().is_some(),
        "SELECT-prefixed injection killed the CLI: {:?}",
        output.status
    );
    assert!(
        !sentinel.exists(),
        "SELECT-prefixed injection executed a shell command"
    );
}
