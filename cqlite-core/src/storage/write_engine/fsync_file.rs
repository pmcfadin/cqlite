//! Durability and removal of already-written files that may be read-only (issue #4726).
//!
//! fsync(2) is valid on an `O_RDONLY` descriptor, but Windows' `FlushFileBuffers` needs a handle
//! with write access (`File::open(p)?.sync_all()` fails there with os error 5), and a file carrying
//! the readonly attribute can be neither opened for writing nor (by `DeleteFileW`) deleted. These
//! helpers hide that difference. No error is ever swallowed: a failed fsync is lost durability.
//!
//! `SSTableWriter`'s async `fsync_component` (issue #1392) also opens for writing, but does not
//! handle the readonly attribute: it only syncs components the writer itself has just created.

use std::io;
use std::path::Path;

/// fsync an existing file without modifying its content.
///
/// Unix: opened read-only on purpose (also covers F_FULLFSYNC on macOS), so a file of mode 0o444
/// is synced as it is.
#[cfg(not(windows))]
pub(crate) fn sync_existing_file(path: &Path) -> io::Result<()> {
    std::fs::File::open(path)?.sync_all()
}

/// fsync an existing file without modifying its content.
///
/// Windows: opened for writing (no truncate). The readonly attribute only blocks the OPEN, so it is
/// cleared just long enough to open the handle and is back before the flush, which persists it.
#[cfg(windows)]
pub(crate) fn sync_existing_file(path: &Path) -> io::Result<()> {
    with_writable(path, path, || {
        std::fs::OpenOptions::new().write(true).open(path)
    })?
    .sync_all()
}

/// Remove `victim`, one of two hard links to a file whose other link is `survivor`.
#[cfg(not(windows))]
pub(crate) fn remove_link(victim: &Path, _survivor: &Path) -> io::Result<()> {
    std::fs::remove_file(victim)
}

/// Remove `victim`, one of two hard links to a file whose other link is `survivor`.
///
/// Windows: the readonly attribute belongs to the file, not the link, so clearing it to delete
/// `victim` also clears it on `survivor`, where it is restored.
#[cfg(windows)]
pub(crate) fn remove_link(victim: &Path, survivor: &Path) -> io::Result<()> {
    with_writable(victim, survivor, || std::fs::remove_file(victim))
}

/// Run `op` with the readonly flag of `path` cleared, then restore the original permissions through
/// `restore_via` (a path naming the same file that still exists after `op`), whether or not `op`
/// succeeded. A failure to restore is an error.
#[cfg(any(windows, test))]
fn with_writable<T>(
    path: &Path,
    restore_via: &Path,
    op: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let original = std::fs::metadata(path)?.permissions();
    if !original.readonly() {
        return op();
    }
    let mut writable = original.clone();
    // On Windows this clears one attribute; the original permissions are put back below. (The
    // lint is about unix, where this path is compiled for tests only.)
    #[allow(clippy::permissions_set_readonly_false)]
    writable.set_readonly(false);
    std::fs::set_permissions(path, writable)?;
    let result = op();
    let restored = std::fs::set_permissions(restore_via, original);
    match (result, restored) {
        (result, Ok(())) => result,
        (Ok(_), Err(e)) => Err(io::Error::new(
            e.kind(),
            format!(
                "failed to restore the readonly flag on {}: {e}",
                restore_via.display()
            ),
        )),
        (Err(op_err), Err(e)) => Err(io::Error::new(
            op_err.kind(),
            format!(
                "{op_err}; also failed to restore the readonly flag on {}: {e}",
                restore_via.display()
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_only_file(path: &Path, body: &[u8]) {
        std::fs::write(path, body).unwrap();
        let mut p = std::fs::metadata(path).unwrap().permissions();
        p.set_readonly(true);
        std::fs::set_permissions(path, p).unwrap();
    }

    fn is_read_only(path: &Path) -> bool {
        std::fs::metadata(path).unwrap().permissions().readonly()
    }

    #[test]
    fn a_writable_and_a_read_only_file_sync_unchanged() {
        let tmp = tempfile::tempdir().unwrap();
        let (rw, ro) = (tmp.path().join("rw"), tmp.path().join("ro"));
        std::fs::write(&rw, b"rw").unwrap();
        read_only_file(&ro, b"ro");
        sync_existing_file(&rw).unwrap();
        sync_existing_file(&ro).unwrap();
        assert_eq!(std::fs::read(&rw).unwrap(), b"rw");
        assert_eq!(std::fs::read(&ro).unwrap(), b"ro");
        assert!(!is_read_only(&rw) && is_read_only(&ro));
    }

    #[test]
    fn syncing_a_missing_file_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let err = sync_existing_file(&tmp.path().join("absent")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn removing_one_link_of_a_read_only_file_leaves_the_other_read_only() {
        let tmp = tempfile::tempdir().unwrap();
        let (a, b) = (tmp.path().join("a"), tmp.path().join("b"));
        read_only_file(&a, b"x");
        std::fs::hard_link(&a, &b).unwrap();
        remove_link(&a, &b).unwrap();
        assert!(!a.exists());
        assert!(is_read_only(&b));
    }

    #[test]
    fn the_read_only_flag_is_restored_when_the_operation_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("f");
        read_only_file(&f, b"x");
        let err = with_writable(&f, &f, || {
            assert!(!is_read_only(&f), "cleared while the operation runs");
            Err::<(), _>(io::Error::other("injected"))
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "injected");
        assert!(is_read_only(&f));
    }

    #[test]
    fn a_failed_restore_is_reported() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("f");
        read_only_file(&f, b"x");
        let err = with_writable(&f, &tmp.path().join("absent"), || Ok(())).unwrap_err();
        assert!(err.to_string().contains("restore"), "{err}");
    }
}
