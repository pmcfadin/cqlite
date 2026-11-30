//! Shim coverage probes (#4498): glibc flushes a stdio `FILE` through its INTERNAL write, never
//! the interposed `write(2)`, so `fwrite`/`fputc` are interposed in their own right; `linkat`
//! creates a directory entry and is a faultable `create` boundary like `link`.
use super::{run_c_under_shim, shim};
use std::process::Command;
use tempfile::TempDir;

const STDIO: &str = r#"#include <stdio.h>
int main(int c, char **v) {
  FILE *f = fopen(v[1], "w");
  if (!f) return 4;
  size_t n = fwrite("hello", 1, 5, f);
  int k = fputc('x', f);
  fflush(f); fclose(f);
  return (n == 5 && k == 'x') ? 0 : 3;
}"#;

fn root() -> (TempDir, std::path::PathBuf) {
    let d = TempDir::new().expect("tempdir");
    let r = d.path().canonicalize().unwrap();
    (d, r)
}

#[test]
fn fwrite_and_fputc_are_counted_as_write_boundaries() {
    let (_d, root) = root();
    let src = STDIO.replace("v[1]", &format!("\"{}\"", root.join("f").display()));
    let (status, log, _) = run_c_under_shim("stdio", &src, &root);
    assert!(status.success(), "stdio program failed: {status:?}");
    let n = log
        .lines()
        .filter(|l| l.contains(" write ") && l.ends_with("/f"))
        .count();
    assert_eq!(
        n, 2,
        "fwrite + fputc must each log one write boundary: {log:?}"
    );
    assert_eq!(std::fs::read(root.join("f")).unwrap(), b"hellox");
}

#[test]
fn fwrite_boundary_can_be_faulted() {
    let (_d, root) = root();
    let tmp = TempDir::new().unwrap();
    let (c, exe) = (tmp.path().join("s.c"), tmp.path().join("s"));
    std::fs::write(&c, STDIO).unwrap();
    let cc = Command::new("cc")
        .arg(&c)
        .arg("-o")
        .arg(&exe)
        .output()
        .expect("cc");
    assert!(
        cc.status.success(),
        "{}",
        String::from_utf8_lossy(&cc.stderr)
    );
    let run = Command::new(&exe)
        .arg(root.join("f"))
        .env("LD_PRELOAD", shim())
        .env("CQLITE_FAULT_ROOT", &root)
        .env("CQLITE_FAULT_AT", "1")
        .env("CQLITE_FAULT_MODE", "enospc")
        .output()
        .expect("run");
    assert_eq!(
        run.status.code(),
        Some(3),
        "the faulted fwrite must surface as a failure"
    );
    // Only boundary 1 (the fwrite) is faulted: "hello" never lands, the later fputc does.
    assert_eq!(std::fs::read(root.join("f")).unwrap(), b"x");
}

const FMT: &str = r#"#include <stdio.h>
#include <stdarg.h>
static int vf(FILE *f, const char *fmt, ...) { va_list ap; va_start(ap, fmt); int r = vfprintf(f, fmt, ap); va_end(ap); return r; }
int main(int c, char **v) {
  FILE *f = fopen(v[1], "w");
  if (!f) return 4;
  int a = fprintf(f, "ab%d", 1);
  int b = vf(f, "cd%d", 2);
  fflush(f); fclose(f);
  return (a == 3 && b == 3) ? 0 : 3;
}"#;

#[test]
fn fprintf_and_vfprintf_are_counted_and_faultable_write_boundaries() {
    let (_d, root) = root();
    let src = FMT.replace("v[1]", &format!("\"{}\"", root.join("f").display()));
    let (status, log, _) = run_c_under_shim("fmt", &src, &root);
    assert!(status.success(), "fmt program failed: {status:?}");
    let n = log
        .lines()
        .filter(|l| l.contains(" write ") && l.ends_with("/f"))
        .count();
    assert_eq!(
        n, 2,
        "fprintf + vfprintf must each log one boundary: {log:?}"
    );
    assert_eq!(std::fs::read(root.join("f")).unwrap(), b"ab1cd2");

    // Fault boundary 1 (the fprintf): it fails before any byte lands; the vfprintf still writes.
    let tmp = TempDir::new().unwrap();
    let (c, exe) = (tmp.path().join("m.c"), tmp.path().join("m"));
    std::fs::write(&c, FMT).unwrap();
    let cc = Command::new("cc")
        .arg(&c)
        .arg("-o")
        .arg(&exe)
        .output()
        .expect("cc");
    assert!(
        cc.status.success(),
        "{}",
        String::from_utf8_lossy(&cc.stderr)
    );
    let target = root.join("g");
    let run = Command::new(&exe)
        .arg(&target)
        .env("LD_PRELOAD", shim())
        .env("CQLITE_FAULT_ROOT", &root)
        .env("CQLITE_FAULT_AT", "1")
        .env("CQLITE_FAULT_MODE", "enospc")
        .output()
        .expect("run");
    assert_eq!(
        run.status.code(),
        Some(3),
        "the faulted fprintf must surface"
    );
    assert_eq!(std::fs::read(&target).unwrap(), b"cd2");
}

#[test]
fn fortified_fprintf_forwards_through_chk_and_is_counted_and_faultable() {
    // -O2 -D_FORTIFY_SOURCE=2 makes glibc headers emit `__fprintf_chk` / `__vfprintf_chk`.
    let (_d, root) = root();
    let tmp = TempDir::new().unwrap();
    let (c, exe) = (tmp.path().join("c.c"), tmp.path().join("c"));
    std::fs::write(&c, FMT).unwrap();
    let cc = Command::new("cc")
        .args(["-O2", "-D_FORTIFY_SOURCE=2"])
        .arg(&c)
        .arg("-o")
        .arg(&exe)
        .output()
        .expect("cc");
    assert!(
        cc.status.success(),
        "{}",
        String::from_utf8_lossy(&cc.stderr)
    );
    let syms = Command::new("nm").arg("-D").arg(&exe).output().expect("nm");
    assert!(
        String::from_utf8_lossy(&syms.stdout).contains("__fprintf_chk"),
        "the fortified build must import __fprintf_chk"
    );
    let run = |at: &str, out: &std::path::Path| {
        Command::new(&exe)
            .arg(out)
            .env("LD_PRELOAD", shim())
            .env("CQLITE_FAULT_ROOT", &root)
            .env("CQLITE_FAULT_AT", at)
            .env("CQLITE_FAULT_MODE", "enospc")
            .output()
            .expect("run")
    };
    let ok = run("0", &root.join("h"));
    assert_eq!(ok.status.code(), Some(0), "{ok:?}");
    assert_eq!(std::fs::read(root.join("h")).unwrap(), b"ab1cd2");
    let faulted = run("1", &root.join("i"));
    assert_eq!(faulted.status.code(), Some(3));
    assert_eq!(std::fs::read(root.join("i")).unwrap(), b"cd2");
}

#[test]
fn fprintf_to_a_redirected_stderr_inside_the_root_is_a_boundary() {
    // The #4259 case: fprintf(stderr, ...) with fd 2 dup'd onto a file under the fault root.
    let (_d, root) = root();
    let err = root.join("err.log");
    let src = format!(
        "#include <stdio.h>\n#include <fcntl.h>\n#include <unistd.h>\nint main(void) {{ int fd = open(\"{}\", O_WRONLY|O_CREAT, 0644); dup2(fd, 2); return fprintf(stderr, \"boom\") == 4 ? 0 : 3; }}",
        err.display()
    );
    let (status, log, _) = run_c_under_shim("stderr_redirect", &src, &root);
    assert!(status.success(), "{status:?}");
    assert!(
        log.lines()
            .any(|l| l.contains(" write ") && l.ends_with("/err.log")),
        "{log:?}"
    );
}

#[test]
fn linkat_is_a_counted_create_boundary() {
    let (_d, root) = root();
    std::fs::write(root.join("a"), b"x").unwrap();
    let src = format!(
        "#define _GNU_SOURCE\n#include <fcntl.h>\n#include <unistd.h>\nint main(void) {{ return linkat(AT_FDCWD, \"{0}/a\", AT_FDCWD, \"{0}/b\", 0); }}",
        root.display()
    );
    let (status, log, _) = run_c_under_shim("linkat", &src, &root);
    assert!(status.success(), "linkat failed: {status:?}");
    assert!(
        log.lines()
            .any(|l| l.contains(" create ") && l.ends_with("/b")),
        "{log:?}"
    );
    assert!(root.join("b").exists());
}
