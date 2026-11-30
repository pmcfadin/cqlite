//! Issue #4498 — crash-consistency harness for the SSTable WRITE verbs (`salvage`,
//! `rebuild`; each later write verb adds a `Verb` entry).
//!
//! # Mechanism
//!
//! The shipped `cqlite` binary is run under `tests/support/crash_fault_shim.c`, an
//! `LD_PRELOAD` interposer on the libc calls every writer bottoms out in (`write`,
//! `pwrite`, `copy_file_range`/`sendfile` for `fs::copy`, `fsync`, `ftruncate`,
//! `rename`, `open(O_CREAT)`, `unlink`, `mkdir`). A counting run enumerates EVERY such
//! boundary under the work directory (so the set is enumerated from the real run, never
//! sampled); then one run per `(boundary, mode)` faults exactly one of them:
//!
//! * `crash`  — SIGKILL before the boundary takes effect (no destructor or cleanup runs),
//! * `enospc` — the boundary fails with `ENOSPC`,
//! * `short`  — a write persists half its bytes and returns the short count, after which the
//!   disk is "full" (`write_all` retries a bare short write, so the full disk is what makes
//!   it observable).
//!
//! No fault code exists in the product: nothing to compile out of release builds, and
//! `release_cli_binary_contains_no_fault_hook` proves it on a release build (AC7).
//!
//! # What is asserted after every injected fault
//!
//! * AC3  the input is byte-identical;
//! * AC5  `enospc`/`short` exit non-zero NAMING the cause ("No space left on device");
//!   `crash` dies by SIGKILL (proving the fault fired);
//! * AC2  the CQLite publication contract: a `*-TOC.txt` is the publication barrier
//!   (`discover_salvage_inputs`; rebuild design D2/D4 "always written LAST"), so if any
//!   TOC exists the generation next to it must be COMPLETE (byte-equal to an uninterrupted
//!   run) and `verify --mode full`-clean;
//! * AC4  re-running the verb into the same `--out` after the failure exits 0 and leaves
//!   exactly the uninterrupted run's bytes.
//!
//! # Cassandra's discoverability rule (cassandra-5.0.8)
//!
//! `Directories.SSTableLister.getFilter` groups EVERY file whose name parses as an SSTable
//! component into a `Descriptor`; there is no "needs a TOC" filter — only the lifecycle
//! transaction log (`LifecycleTransaction`) decides what is live, and `TOCComponent.loadOrCreate`
//! REBUILDS a missing TOC from whatever components are on disk. So against Cassandra's rules
//! the TOC barrier is a CQLite convention, and any final-named component left behind by a
//! crash is discoverable as a (partial) SSTable. `cassandra_discoverable_partial_sets_*`
//! measures that stricter property.

// Linux on x86_64/aarch64 only: the shim's fixed-arity `syscall` interposer and its raw-offset
// decoding (`pwritev`/`pwritev2` split offsets) are written for the 64-bit SysV argument order.
// Every other platform is named by `issue_4498_non_linux_notice`.
#![cfg(all(
    feature = "write-support",
    not(feature = "tombstones"),
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
// The sweep harness is shared with `large_crash_consistency` (the full fault-at-every-boundary sweeps
// and the release-build scan moved there, #4259 task 2.6); items only the other includer uses are
// legitimately dead here.
#![allow(dead_code, unused_imports)]

include!("support/crash_consistency_harness.rs");

// ---- Confirmed product defects (issues named per test), each reproduced by running ONLY the
// matrix cells `defects()` lists for it. Removing `#[ignore]` (and the entries) after a fix
// proves the fix.

/// Regression for #4527 (fixed): an ENOSPC on `Filter.db`'s write must exit non-zero naming the
/// cause. `tokio::fs::File` defers the write error and `sync_all` dropped it.
#[test]
fn issue_4527_filter_enospc_exits_nonzero() {
    check_verbs(
        &[Verb::Rebuild, Verb::Salvage],
        Scope::Only("-Filter.db", Mode::Enospc),
        fixtures(),
    );
}

/// Regression for #4528 (fixed): salvage's `--manifest` write error (ENOSPC / short write) fails
/// the run non-zero instead of exiting 0 with no manifest. The write boundary is on the
/// dot-prefixed `.manifest.json.<pid>-<n>.wtmp` unique sibling (#4549).
#[test]
fn issue_4528_salvage_manifest_write_error_fails_the_run() {
    for mode in [Mode::Enospc, Mode::Short] {
        check(
            Verb::Salvage,
            Scope::Only(".manifest.json.<tmp>.wtmp", mode),
            fixtures(),
        );
    }
}

/// Regression for #4549 (fixed): `--manifest` is published by temp + fsync + rename + directory
/// fsync, so a crash, ENOSPC or short write can never leave a torn manifest (the post-fault
/// manifest check in `sweep` requires absent-or-complete).
#[test]
fn issue_4549_manifest_is_published_atomically() {
    for mode in [Mode::Crash, Mode::Enospc, Mode::Short] {
        check_verbs(
            &[Verb::Rebuild, Verb::Salvage],
            Scope::Only(".manifest.json.<tmp>.wtmp", mode),
            fixtures(),
        );
    }
}

// ---- Shim coverage guard ---------------------------------------------------------------

/// Run `nm -D` and return the symbol names (version suffix stripped). Fails closed, naming `nm`.
fn dynamic_symbols(bin: &Path, which: &str) -> Vec<String> {
    let out = Command::new("nm")
        .args(["-D", which])
        .arg(bin)
        .output()
        .unwrap_or_else(|e| {
            panic!("FAIL CLOSED: `nm` (binutils) is required for the shim-coverage guard ({e})")
        });
    assert!(
        out.status.success(),
        "nm -D {which} {} failed",
        bin.display()
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.split_whitespace().last())
        .map(|n| n.split('@').next().unwrap_or(n).to_string())
        .collect()
}

/// Strip glibc's `_FORTIFY_SOURCE` decoration (`__X_chk`) so the checked variant of a write
/// function is judged as the function itself. Which variant the linker sees depends on the
/// optimization level (#4259: `fprintf` at opt-level 0, `__fprintf_chk` at 1), so without this a
/// `__write_chk` / `__fprintf_chk` import would slip past the `starts_with` scan below.
fn unfortified(sym: &str) -> &str {
    sym.strip_prefix("__")
        .and_then(|s| s.strip_suffix("_chk"))
        .unwrap_or(sym)
}

/// Imported libc symbols that mutate or may mutate the filesystem. Anything the CLI imports that
/// matches is a potential write boundary and MUST be interposed by the shim, or be listed in
/// [`NOT_A_WRITE_BOUNDARY`] with a reason.
fn is_io_mutating(sym: &str) -> bool {
    let sym = unfortified(sym);
    [
        "write",
        "pwrite",
        "fwrite",
        "fsync",
        "fdatasync",
        "rename",
        "open",
        "creat",
        "unlink",
        "mkdir",
        "rmdir",
        "truncate",
        "ftruncate",
        "copy_file_range",
        "sendfile",
        "splice",
        "link",
        "symlink",
        "fallocate",
        "posix_fallocate",
        "chmod",
        "fchmod",
        "chown",
        "fchown",
        "lchown",
        "utime",
        "futimens",
        "utimensat",
        "mknod",
        "mkfifo",
        "setxattr",
        "fsetxattr",
        "lsetxattr",
        "removexattr",
        "fremovexattr",
        "lremovexattr",
        "ioctl",
        "utimes",
        "futimes",
        "lutimes",
        "mmap",
        "mprotect",
        "munmap",
        "madvise",
        "mremap",
        "msync",
        "remove",
        "syscall",
        "aio_",
        "io_uring",
        "fputs",
        "fputc",
        "putc",
        "fprintf",
        "dprintf",
    ]
    .iter()
    .any(|k| sym.starts_with(k))
}

/// Matched by [`is_io_mutating`] but not a data/directory-entry write boundary, each with the reason.
const META: &str = "metadata only; no data or directory-entry change a crash could tear";
const MAP: &str = "acts on a mapping already checked (writable shared aborts at mmap)";
/// zstd's dictionary trainer (zstd-sys 2.0.13+zstd.1.5.6, `lib/dictBuilder/{cover,fastcover,zdict}.c`)
/// is the ONLY object in the link that imports `fprintf` (`nm -A` over every `.o`/`.rlib` under
/// the target dir, #4259). Its three call sites are the `DISPLAY`/`DISPLAYLEVEL` macros, each
/// hard-coded `fprintf(stderr, ...)` (cover.c:63, fastcover.c:59, zdict.c:77): the stream is the
/// literal `stderr`, never a caller-supplied `FILE*`, so no data file or fd under the fault root
/// can reach it. At opt-level 0 the C dependency keeps those diagnostics as real `fprintf`
/// imports; at opt-level 1 they appear as `__fprintf_chk` (fortify). Both spellings are exempt.
const ZSTD_STDERR: &str =
    "zstd dictBuilder DISPLAY macro: fprintf(stderr, ...) only, never a data stream";
const NOT_A_WRITE_BOUNDARY: &[(&str, &str)] = &[
    ("fprintf", ZSTD_STDERR),
    ("__fprintf_chk", ZSTD_STDERR),
    ("opendir", "directory read"),
    ("fdopendir", "directory read"),
    ("readlink", "read-only"),
    ("fchmod", META),
    ("chmod", META),
    ("chown", META),
    ("fchown", META),
    ("lchown", META),
    ("futimens", META),
    ("utimensat", META),
    ("msync", MAP),
    ("mremap", MAP),
    (
        "posix_spawn_file_actions_addchdir_np",
        "process spawn plumbing",
    ),
    (
        "posix_spawn_file_actions_addchdir",
        "process spawn plumbing",
    ),
    ("posix_spawn_file_actions_adddup2", "process spawn plumbing"),
    ("posix_spawn_file_actions_destroy", "process spawn plumbing"),
    ("posix_spawn_file_actions_init", "process spawn plumbing"),
    ("posix_spawnattr_destroy", "process spawn plumbing"),
    ("posix_spawnattr_init", "process spawn plumbing"),
    ("posix_spawnattr_setflags", "process spawn plumbing"),
    ("posix_spawnattr_setpgroup", "process spawn plumbing"),
    ("posix_spawnattr_setsigdefault", "process spawn plumbing"),
    ("posix_spawnp", "process spawn"),
    ("posix_spawn", "process spawn"),
];

/// `syscall` is interposed but only for the mutating raw numbers it has wrappers for; every OTHER
/// mutating number aborts the run (exit 97, `unhandled_mutating_raw_syscall_aborts_the_run`).
///
/// The CLI must not import an I/O-mutating libc symbol the shim does not interpose: a future
/// writer using a new call (`pwritev2`, `linkat`, ...) would otherwise go invisible to the matrix.
#[test]
fn every_imported_io_symbol_is_interposed_by_the_shim() {
    let cli = PathBuf::from(env!("CARGO_BIN_EXE_cqlite"));
    let imported: Vec<String> = dynamic_symbols(&cli, "--undefined-only")
        .into_iter()
        .filter(|s| is_io_mutating(s))
        .collect();
    let interposed = dynamic_symbols(shim(), "--defined-only");
    let mut checked = Vec::new();
    let mut unaccounted = Vec::new();
    for sym in &imported {
        if interposed.contains(sym) {
            checked.push(format!("{sym}=interposed"));
        } else if let Some((_, why)) = NOT_A_WRITE_BOUNDARY.iter().find(|(n, _)| n == sym) {
            checked.push(format!("{sym}=exempt({why})"));
        } else {
            unaccounted.push(sym.clone());
        }
    }
    eprintln!("shim coverage: {}", checked.join(", "));
    assert!(
        !imported.is_empty() && !checked.is_empty(),
        "no I/O imports found in the CLI: the guard's symbol scan is broken"
    );
    assert!(
        unaccounted.is_empty(),
        "the cqlite binary imports I/O symbol(s) the fault shim does NOT interpose and that are \
         not in NOT_A_WRITE_BOUNDARY: {unaccounted:?} — add them to tests/support/crash_fault_shim.c \
         (or, if provably not a write boundary, to NOT_A_WRITE_BOUNDARY with the reason)"
    );
}

#[path = "issue_4498_crash_consistency/stdio_and_linkat.rs"]
mod stdio_and_linkat;
#[path = "issue_4498_crash_consistency/strict_publish.rs"]
mod strict_publish;
// ---- `syscall(2)` interposer: raw-ABI decode and the blind-spot abort --------------------

/// Compile `src` (a one-file C program) and run it under the shim with the fault root `root`.
/// Returns `(exit status, boundary log text)`.
fn run_c_under_shim(
    tag: &str,
    src: &str,
    root: &Path,
) -> (std::process::ExitStatus, String, String) {
    let tmp = TempDir::new().expect("tempdir");
    let c = tmp.path().join(format!("{tag}.c"));
    let exe = tmp.path().join(tag);
    std::fs::write(&c, src).expect("write c");
    let out = Command::new("cc")
        .arg(&c)
        .arg("-o")
        .arg(&exe)
        .output()
        .unwrap_or_else(|e| panic!("FAIL CLOSED: `cc` could not be run ({e})"));
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let log = tmp.path().join("log");
    let run = Command::new(&exe)
        .env("LD_PRELOAD", shim())
        .env("CQLITE_FAULT_ROOT", root)
        .env("CQLITE_FAULT_LOG", &log)
        .output()
        .expect("run c program");
    (
        run.status,
        std::fs::read_to_string(&log).unwrap_or_default(),
        String::from_utf8_lossy(&run.stderr).into_owned(),
    )
}

/// A raw `syscall(SYS_pwritev2, ...)` is decoded with the KERNEL's argument order (flags is the
/// sixth argument, after the split offset) and counted as one write-class boundary; the data is
/// still written.
#[test]
fn raw_pwritev2_syscall_is_decoded_with_the_kernel_abi_and_counted() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path().canonicalize().unwrap();
    let file = root.join("f.bin");
    let src = format!(
        r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>
int main(void) {{
  int fd = open("{}", O_CREAT | O_WRONLY, 0644);
  struct iovec iov[2] = {{ {{ "ab", 2 }}, {{ "cd", 2 }} }};
  long r = syscall(SYS_pwritev2, fd, iov, 2, 0L, 0L, 0L);
  return r == 4 ? 0 : 3;
}}"#,
        file.display()
    );
    let (status, log, _) = run_c_under_shim("pwritev2", &src, &root);
    assert!(status.success(), "pwritev2 program failed: {status:?}");
    assert!(
        log.lines()
            .any(|l| l.contains(" pwrite ") && l.ends_with("f.bin")),
        "raw pwritev2 was not counted as a write-class boundary: {log:?}"
    );
    assert_eq!(std::fs::read(&file).unwrap(), b"abcd");
}

/// A raw syscall that is neither handled nor on the non-mutating allowlist must ABORT the run
/// loudly (exit 97, number named), never pass unseen. The allowlist is an ALLOWlist: mutating
/// calls nobody thought of (mknodat, fchmodat, fchownat, setxattr, ...) are covered by default.
#[test]
fn unlisted_raw_syscalls_abort_the_run_including_mutating_ones_nobody_listed() {
    for (name, call) in [
        ("truncate", r#"syscall(SYS_truncate, "ROOT/x", 0L)"#),
        (
            "mknodat",
            r#"syscall(SYS_mknodat, AT_FDCWD, "ROOT/n", 0100644, 0L)"#,
        ),
        (
            "fchmodat",
            r#"syscall(SYS_fchmodat, AT_FDCWD, "ROOT/x", 0600, 0L)"#,
        ),
        (
            "fchownat",
            r#"syscall(SYS_fchownat, AT_FDCWD, "ROOT/x", 0L, 0L, 0L)"#,
        ),
        (
            "setxattr",
            r#"syscall(SYS_setxattr, "ROOT/x", "user.k", "v", 1L, 0L)"#,
        ),
    ] {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().canonicalize().unwrap();
        let src = format!(
            r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>
int main(void) {{ {} ; return 0; }}"#,
            call.replace("ROOT", &root.display().to_string())
        );
        let (status, _, stderr) = run_c_under_shim(name, &src, &root);
        assert_eq!(
            status.code(),
            Some(97),
            "{name}: expected the blind-spot abort, got {status:?}"
        );
        assert!(
            stderr.contains("UNHANDLED raw syscall"),
            "{name}: {stderr:?}"
        );
    }
}

/// Roborev r5: memory mappings are not a blanket exemption. A writable shared file mapping under
/// the fault root (or making one writable later, or hole-punching the file) bypasses every write
/// boundary, so the shim ABORTS the run, naming the cause; read-only, private and anonymous
/// mappings stay allowed. The positive and negative probes run the real shim.
#[test]
fn writable_file_mappings_under_the_fault_root_abort_and_harmless_ones_pass() {
    const PRELUDE: &str = r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
int main(void) {
  int fd = open("ROOT/f", O_RDWR | O_CREAT, 0644);
  if (fd < 0 || ftruncate(fd, 4096) != 0) return 3;
"#;
    let cases: &[(&str, &str, Option<i32>)] = &[
        // NEGATIVE evidence: each of these must abort with exit 97 and the named cause.
        ("shared_rw", "void *m = mmap(0, 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0); (void)m; return 0;", Some(97)),
        ("shared_w_only", "void *m = mmap(0, 4096, PROT_WRITE, MAP_SHARED, fd, 0); (void)m; return 0;", Some(97)),
        ("raw_syscall_shared_rw", "long m = syscall(SYS_mmap, 0L, 4096L, (long)(PROT_READ | PROT_WRITE), (long)MAP_SHARED, (long)fd, 0L); (void)m; return 0;", Some(97)),
        ("mprotect_upgrade", "void *m = mmap(0, 4096, PROT_READ, MAP_SHARED, fd, 0); if (m == MAP_FAILED) return 4; mprotect(m, 4096, PROT_READ | PROT_WRITE); return 0;", Some(97)),
        ("madvise_remove", "void *m = mmap(0, 4096, PROT_READ, MAP_SHARED, fd, 0); if (m == MAP_FAILED) return 4; madvise(m, 4096, MADV_REMOVE); return 0;", Some(97)),
        // POSITIVE controls: harmless mappings are untouched (exit 0), so the guard is not "abort on everything".
        ("shared_readonly", "void *m = mmap(0, 4096, PROT_READ, MAP_SHARED, fd, 0); if (m == MAP_FAILED) return 4; munmap(m, 4096); return 0;", Some(0)),
        ("private_writable", "void *m = mmap(0, 4096, PROT_READ | PROT_WRITE, MAP_PRIVATE, fd, 0); if (m == MAP_FAILED) return 4; ((char *)m)[0] = 1; munmap(m, 4096); return 0;", Some(0)),
        ("anonymous_writable", "void *m = mmap(0, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0); if (m == MAP_FAILED) return 4; ((char *)m)[0] = 1; return 0;", Some(0)),
        ("madvise_dontneed_ok", "void *m = mmap(0, 4096, PROT_READ, MAP_SHARED, fd, 0); if (m == MAP_FAILED) return 4; madvise(m, 4096, MADV_DONTNEED); munmap(m, 4096); return 0;", Some(0)),
        ("mprotect_after_unmap_ok", "void *m = mmap(0, 4096, PROT_READ, MAP_SHARED, fd, 0); if (m == MAP_FAILED) return 4; munmap(m, 4096); void *a = mmap(0, 4096, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); if (a == MAP_FAILED) return 5; return mprotect(a, 4096, PROT_READ | PROT_WRITE) == 0 ? 0 : 6;", Some(0)),
    ];
    for (name, body, want) in cases {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().canonicalize().unwrap();
        let src = format!(
            "{}{}\n}}",
            PRELUDE.replace("ROOT", &root.display().to_string()),
            body
        );
        let (status, _, stderr) = run_c_under_shim(name, &src, &root);
        assert_eq!(
            status.code(),
            *want,
            "{name}: unexpected status {status:?}; stderr: {stderr}"
        );
        if *want == Some(97) {
            assert!(
                stderr.contains("WRITABLE FILE MAPPING UNDER THE FAULT ROOT"),
                "{name}: aborted without naming the cause: {stderr:?}"
            );
        }
    }
}

/// Roborev r6 #1: the raw `pwritev`/`pwritev2` offset. On LP64 the kernel's `pos_from_hilo` shifts
/// `pos_h` out entirely (`(hi << 32 << 32) | lo`), so `pos_l` carries the WHOLE 64-bit offset and
/// forwarding it alone is exact. Probed against the real kernel through the shim: a 5 GiB offset
/// in `pos_l` lands at 5 GiB, and a nonzero `pos_h` does NOT move the write (offset 1 stays 1).
#[test]
fn raw_pwritev_offsets_follow_the_lp64_kernel_abi() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path().canonicalize().unwrap();
    let src = format!(
        r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>
int main(void) {{
  int fd = open("{root}/big.bin", O_CREAT | O_RDWR, 0644);
  int fd2 = open("{root}/hi.bin", O_CREAT | O_RDWR, 0644);
  struct iovec iov[1] = {{ {{ "ab", 2 }} }};
  long five_gib = 5L << 30;
  if (syscall(SYS_pwritev, fd, iov, 1, five_gib, 0L) != 2) return 3;
  if (syscall(SYS_pwritev2, fd, iov, 1, five_gib + 4096, 0L, 0L) != 2) return 4;
  /* nonzero pos_h on LP64 is shifted out by the kernel: the write lands at pos_l = 1 */
  if (syscall(SYS_pwritev, fd2, iov, 1, 1L, 1L) != 2) return 5;
  char buf[2];
  if (pread(fd, buf, 2, five_gib) != 2 || buf[0] != 'a') return 6;
  if (pread(fd, buf, 2, five_gib + 4096) != 2 || buf[1] != 'b') return 7;
  struct stat st;
  if (fstat(fd2, &st) != 0 || st.st_size != 3) return 8; /* offset 1 + 2 bytes */
  return 0;
}}"#,
        root = root.display()
    );
    let (status, log, stderr) = run_c_under_shim("pwritev_hilo", &src, &root);
    assert_eq!(
        status.code(),
        Some(0),
        "raw pwritev offset probe failed: {status:?} {stderr}"
    );
    assert!(
        log.lines().filter(|l| l.contains(" pwrite ")).count() >= 3,
        "{log:?}"
    );
}

/// Roborev r6 #2: tracking changes only on a SUCCESSFUL unmap, and a partial unmap keeps the
/// retained part tracked, so `mprotect(PROT_WRITE)` on it still aborts.
#[test]
fn failed_and_partial_unmaps_keep_the_shared_mapping_tracked() {
    const PRELUDE: &str = r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
int main(void) {
  int fd = open("ROOT/f", O_RDWR | O_CREAT, 0644);
  if (fd < 0 || ftruncate(fd, 8192) != 0) return 3;
  char *m = mmap(0, 8192, PROT_READ, MAP_SHARED, fd, 0);
  if (m == MAP_FAILED) return 4;
"#;
    for (name, body, want) in [
        // munmap FAILS (unaligned address): the mapping is still live and still tracked
        ("failed_unmap_then_mprotect", "if (munmap(m + 1, 4096) == 0) return 5; mprotect(m, 4096, PROT_READ | PROT_WRITE); return 0;", 97),
        // unmap the FIRST page: the retained SECOND page is still a shared file mapping
        ("partial_unmap_then_mprotect_retained", "if (munmap(m, 4096) != 0) return 5; mprotect(m + 4096, 4096, PROT_READ | PROT_WRITE); return 0;", 97),
        // unmap the SECOND page: the retained FIRST page likewise
        ("partial_unmap_tail_then_mprotect_retained", "if (munmap(m + 4096, 4096) != 0) return 5; mprotect(m, 4096, PROT_READ | PROT_WRITE); return 0;", 97),
        // control: after unmapping EVERYTHING nothing is tracked, so a fresh anonymous mprotect is fine
        ("full_unmap_then_unrelated_mprotect_ok", "if (munmap(m, 8192) != 0) return 5; char *a = mmap(0, 4096, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); if (a == MAP_FAILED) return 6; return mprotect(a, 4096, PROT_READ | PROT_WRITE) == 0 ? 0 : 7;", 0),
    ] {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().canonicalize().unwrap();
        let src = format!("{}{}\n}}", PRELUDE.replace("ROOT", &root.display().to_string()), body);
        let (status, _, stderr) = run_c_under_shim(name, &src, &root);
        assert_eq!(status.code(), Some(want), "{name}: {status:?}; stderr: {stderr}");
        if want == 97 {
            assert!(stderr.contains("WRITABLE FILE MAPPING UNDER THE FAULT ROOT"), "{name}: {stderr:?}");
        }
    }
}

/// Roborev r6 #3: filesystem-mutating libc entry points that are not write(2): node creation and
/// extended attributes are counted, faultable boundaries; `ioctl` fails closed on the file-mutating
/// requests under the fault root and passes everything else. All probes call libc DIRECTLY.
#[test]
fn node_creation_xattr_and_mutating_ioctls_are_boundaries_or_fail_closed() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path().canonicalize().unwrap();
    let src = format!(
        r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <unistd.h>
int main(void) {{
  int fd = open("{root}/f", O_RDWR | O_CREAT, 0644);
  if (fd < 0) return 3;
  mknod("{root}/node", S_IFREG | 0644, 0);
  mkfifo("{root}/fifo", 0644);
  setxattr("{root}/f", "user.k", "v", 1, 0);
  fsetxattr(fd, "user.k", "v", 1, 0);
  removexattr("{root}/f", "user.k");
  int n = 0;
  if (ioctl(fd, FIONREAD, &n) != 0 && n != 0) return 4; /* harmless request: passes through */
  return 0;
}}"#,
        root = root.display()
    );
    let (status, log, stderr) = run_c_under_shim("libc_mutators", &src, &root);
    assert_eq!(status.code(), Some(0), "{status:?} {stderr}");
    for (kind, tail) in [("create", "/node"), ("create", "/fifo"), ("xattr", "/f")] {
        assert!(
            log.lines()
                .any(|l| l.contains(&format!(" {kind} ")) && l.ends_with(tail)),
            "no counted `{kind}` boundary for {tail}: {log:?}"
        );
    }
    assert!(
        log.lines().filter(|l| l.contains(" xattr ")).count() >= 3,
        "{log:?}"
    );

    // Fail closed: reflink/dedupe/flag-setting ioctls under the fault root abort, named.
    for (name, call) in [
        ("ficlone", "ioctl(fd, FICLONE, fd2)"),
        (
            "setflags",
            "{ int fl = 0; ioctl(fd, FS_IOC_SETFLAGS, &fl); }",
        ),
    ] {
        let dir = TempDir::new().expect("tempdir");
        let root = dir.path().canonicalize().unwrap();
        let src = format!(
            r#"#define _GNU_SOURCE
#include <fcntl.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <unistd.h>
int main(void) {{
  int fd = open("{root}/a", O_RDWR | O_CREAT, 0644);
  int fd2 = open("{root}/b", O_RDWR | O_CREAT, 0644);
  {call};
  return 0;
}}"#,
            root = root.display()
        );
        let (status, _, stderr) = run_c_under_shim(name, &src, &root);
        assert_eq!(status.code(), Some(97), "{name}: {status:?} {stderr}");
        assert!(stderr.contains("file-mutating ioctl"), "{name}: {stderr:?}");
    }
}

/// The allowlist forwards a futex untouched (the one raw number the real verbs issue).
#[test]
fn allowlisted_raw_syscall_is_forwarded() {
    let dir = TempDir::new().expect("tempdir");
    let root = dir.path().canonicalize().unwrap();
    let src = r#"#define _GNU_SOURCE
#include <sys/syscall.h>
#include <unistd.h>
int main(void) { return syscall(SYS_gettid) > 0 ? 0 : 5; }"#;
    let (status, _, _) = run_c_under_shim("gettid", src, &root);
    assert!(status.success(), "{status:?}");
}
