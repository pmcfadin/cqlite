//! The publish path with read-only staged files (issue #4726), on every platform: `0o444` on Unix,
//! the readonly attribute on Windows. CI runs these on Windows too, where a read-only handle cannot
//! be flushed and a readonly file cannot simply be deleted.

use super::{find_leftover, Op, StagedPublish};
use std::path::Path;

const COMPS: [&str; 3] = ["Index.db", "TOC.txt", "Data.db"];

fn stage_read_only_set(stage: &Path, id: u64) {
    let dir = stage.join("ks").join("t");
    std::fs::create_dir_all(&dir).unwrap();
    for c in COMPS {
        let f = dir.join(format!("nb-{id}-big-{c}"));
        std::fs::write(&f, c).unwrap();
        let mut p = std::fs::metadata(&f).unwrap().permissions();
        p.set_readonly(true);
        std::fs::set_permissions(&f, p).unwrap();
    }
}

fn assert_published_read_only(table: &Path, id: u64) {
    for c in COMPS {
        let f = table.join(format!("nb-{id}-big-{c}"));
        assert_eq!(std::fs::read_to_string(&f).unwrap(), c, "{c}");
        let meta = std::fs::metadata(&f).unwrap();
        assert!(meta.permissions().readonly(), "{c} must stay read-only");
    }
}

#[test]
fn read_only_staged_files_publish_on_every_platform() {
    let tmp = tempfile::tempdir().unwrap();
    let sp = StagedPublish::begin(tmp.path(), "1").unwrap();
    stage_read_only_set(sp.dir(), 1);
    sp.publish().unwrap();
    assert_published_read_only(&tmp.path().join("ks").join("t"), 1);
    assert!(find_leftover(tmp.path()).is_none(), "staging dir removed");
}

/// The race is lost on the last file, after the others were linked: the rollback must remove those
/// read-only links, and the retry under the next id must publish them still read-only.
#[test]
fn a_lost_race_rolls_back_read_only_links_and_republishes() {
    let tmp = tempfile::tempdir().unwrap();
    let table = tmp.path().join("ks").join("t");
    let mut sp = StagedPublish::begin(tmp.path(), "1").unwrap();
    stage_read_only_set(sp.dir(), 1);
    let theirs = table.join("nb-1-big-Data.db");
    let err = sp
        .publish_observed(&mut |op| {
            if matches!(op, Op::Rename(p) if p == &theirs) {
                std::fs::write(&theirs, "theirs").unwrap();
            }
            Ok(())
        })
        .unwrap_err()
        .to_string();
    assert!(err.contains("refusing to publish over"), "{err}");
    for c in ["Index.db", "TOC.txt"] {
        assert!(!table.join(format!("nb-1-big-{c}")).exists(), "{c} left");
    }
    assert_eq!(std::fs::read_to_string(&theirs).unwrap(), "theirs");
    sp.renumber = Some((1, 2));
    sp.publish_observed(&mut |_| Ok(())).unwrap();
    assert_published_read_only(&table, 2);
    assert!(find_leftover(tmp.path()).is_none(), "staging dir removed");
}

/// A refusal before any rename removes the stage, read-only files and all.
#[test]
fn a_refused_publish_of_read_only_files_leaves_no_stage() {
    let tmp = tempfile::tempdir().unwrap();
    let table = tmp.path().join("ks").join("t");
    std::fs::create_dir_all(&table).unwrap();
    std::fs::write(table.join("nb-1-big-Data.db"), "old").unwrap();
    let sp = StagedPublish::begin(tmp.path(), "1").unwrap();
    stage_read_only_set(sp.dir(), 1);
    sp.publish().unwrap_err();
    assert!(find_leftover(tmp.path()).is_none(), "staging dir removed");
}
