//! L-tier half of the #4205 find-corpus oracle (#4259 task 2.6): the absent-key sweep over every
//! corpus case, which the D4 duration rule (a test over 10 s belongs in L) places in `large`. The
//! two fast cases stay in `issue_4205_find_corpus` (M); both include `tests/support/find_corpus_harness.rs`.

#![cfg(all(feature = "state_machine", not(feature = "tombstones")))]

#[path = "large_find_corpus/issue_4205_absent_keys.rs"]
mod issue_4205_absent_keys;
