//! Memo of resolved schema type strings for the block-path value decode entry.
//!
//! `SSTableReader::parse_value_with_schema_type` is handed the column's CQL type
//! as a string with every value. Resolving it
//! ([`ComparatorType::from_data_type`]: `CqlType::parse`, then
//! `ComparatorType::from_cql_type`) is a pure function of the string's bytes: it
//! consults no registry and no reader state. A column's type is fixed, so every
//! value after the first repeated a parse whose result was already known.
//!
//! [`resolve_data_type`] keeps the successful results, keyed by the exact bytes
//! of the type string, and hands back a shared comparator on a repeat.
//!
//! Behaviour is the uncached path's for every input:
//!
//! * The key is the string exactly as given: no trim, no case folding. `"INT"`,
//!   `" int"` and `"int"` are three keys, each holding what the parser returned
//!   for that spelling.
//! * Only `Ok` results are stored. A string the parser refuses is parsed again on
//!   every call, so every error and its message come from the parser itself.
//! * A string longer than [`MAX_MEMO_KEY_BYTES`], or one met when the memo already
//!   holds [`MAX_MEMO_ENTRIES`] strings, is resolved by the uncached path and not
//!   stored.
//!
//! The memo is per thread (`thread_local!`), so it needs no lock and no atomic
//! reference count, and adds nothing to `SSTableReader`. Its size is bounded per
//! thread: at most `MAX_MEMO_ENTRIES` keys of at most `MAX_MEMO_KEY_BYTES` bytes,
//! each with one comparator tree, whose node count cannot exceed the key's byte
//! count. Nothing is evicted, so the bound is permanent for the thread's life:
//! once a thread has stored `MAX_MEMO_ENTRIES` strings, every other string it
//! meets is resolved by the uncached path each time, until the thread exits. The
//! distinct type strings of a schema are few.
//!
//! The map is std's `HashMap` with its default keyed hasher, not `FxHashMap`:
//! the keys are type strings from a user schema or an SSTable header, and the
//! crate keeps `rustc-hash` to integer/digest-keyed maps (issue #1590, E8).

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use crate::types::ComparatorType;
use crate::Result;

/// Most type strings one thread's memo holds. Further strings are resolved by
/// the uncached path each time.
const MAX_MEMO_ENTRIES: usize = 256;

/// Longest type string (in bytes) the memo stores. Longer strings are resolved
/// by the uncached path each time.
const MAX_MEMO_KEY_BYTES: usize = 256;

thread_local! {
    static RESOLVED: RefCell<HashMap<Box<str>, Rc<ComparatorType>>> =
        RefCell::new(HashMap::new());
}

/// Resolve a schema type string to its comparator: the result of
/// [`ComparatorType::from_data_type`], shared when this thread has already
/// resolved the same bytes.
pub(super) fn resolve_data_type(data_type: &str) -> Result<Rc<ComparatorType>> {
    // `try_with`/`try_borrow`: if the thread-local is gone (thread teardown) or
    // borrowed, fall through to the uncached path instead of panicking.
    let hit = RESOLVED
        .try_with(|memo| {
            memo.try_borrow()
                .ok()
                .and_then(|memo| memo.get(data_type).cloned())
        })
        .ok()
        .flatten();
    match hit {
        Some(comparator) => Ok(comparator),
        None => resolve_uncached(data_type),
    }
}

/// The miss path: today's resolution, then store an `Ok` result if it fits.
#[cold]
#[inline(never)]
fn resolve_uncached(data_type: &str) -> Result<Rc<ComparatorType>> {
    // No borrow of the memo is held across this call.
    let comparator = Rc::new(ComparatorType::from_data_type(data_type)?);
    if data_type.len() <= MAX_MEMO_KEY_BYTES {
        // A failed `try_with`/`try_borrow_mut` only means the result is not stored.
        let _ = RESOLVED.try_with(|memo| {
            if let Ok(mut memo) = memo.try_borrow_mut() {
                if memo.len() < MAX_MEMO_ENTRIES {
                    memo.insert(Box::from(data_type), Rc::clone(&comparator));
                }
            }
        });
    }
    Ok(comparator)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Empties this thread's memo, so a test's assertions about what is stored
    /// hold even when the harness runs several tests on one thread.
    fn clear_memo() {
        RESOLVED.with(|memo| memo.borrow_mut().clear());
    }

    /// Number of strings this thread's memo holds.
    fn memo_len() -> usize {
        RESOLVED.with(|memo| memo.borrow().len())
    }

    fn memo_holds(data_type: &str) -> bool {
        RESOLVED.with(|memo| memo.borrow().contains_key(data_type))
    }

    /// The uncached path's answer, in a form two calls can be compared by:
    /// `Ok` by the comparator's `Debug` text, `Err` by the error's `Debug` text
    /// (variant and message).
    fn rendered(result: Result<ComparatorType>) -> std::result::Result<String, String> {
        match result {
            Ok(comparator) => Ok(format!("{comparator:?}")),
            Err(error) => Err(format!("{error:?}")),
        }
    }

    /// Asserts that a first call (a miss on a fresh thread) and a second call (a
    /// hit when the result was stored) both equal the uncached path.
    fn assert_same_as_uncached(data_type: &str) {
        let expected = ComparatorType::from_data_type(data_type);
        for call in ["first", "second", "third"] {
            let got = resolve_data_type(data_type);
            match (&expected, &got) {
                (Ok(want), Ok(have)) => assert_eq!(
                    want, &**have,
                    "{call} call for {data_type:?} differs from from_data_type"
                ),
                (Err(want), Err(have)) => assert_eq!(
                    format!("{want:?}"),
                    format!("{have:?}"),
                    "{call} call for {data_type:?}: error differs from from_data_type"
                ),
                _ => panic!(
                    "{call} call for {data_type:?}: from_data_type gave {:?}, memo gave {:?}",
                    rendered(ComparatorType::from_data_type(data_type)),
                    rendered(got.map(|comparator| (*comparator).clone())),
                ),
            }
        }
    }

    /// Every type string `benches/decode_bench.rs` hands the decode entry.
    const BENCH_TYPE_STRINGS: &[&str] = &[
        "boolean",
        "tinyint",
        "smallint",
        "int",
        "bigint",
        "counter",
        "float",
        "double",
        "text",
        "varchar",
        "ascii",
        "blob",
        "timestamp",
        "date",
        "time",
        "uuid",
        "timeuuid",
        "inet",
        "varint",
        "decimal",
        "duration",
        "json",
        "list<int>",
        "set<int>",
        "map<text,text>",
        "tuple<int,text>",
        "tuple<int,text,int>",
        "frozen<list<int>>",
    ];

    #[test]
    fn bench_type_strings_resolve_as_uncached() {
        clear_memo();
        for data_type in BENCH_TYPE_STRINGS {
            assert_same_as_uncached(data_type);
            assert!(
                memo_holds(data_type),
                "{data_type:?} resolves, so the second call must be a memo hit"
            );
        }
    }

    /// Spellings the parser treats specially: aliases, upper and mixed case,
    /// surrounding whitespace, the `udt:` arm, the `Custom` fall-through, nested
    /// and vector types. Each is its own key and must give the parser's answer
    /// for that spelling.
    #[test]
    fn other_spellings_resolve_as_uncached() {
        clear_memo();
        for data_type in [
            "bool",
            "integer",
            "long",
            "INT",
            "Int",
            " int",
            "int ",
            "\tTEXT\n",
            "SET<TEXT>",
            "List<Int>",
            "FROZEN<MAP<TEXT, INT>>",
            "map<text, frozen<list<int>>>",
            "list<frozen<tuple<int, text>>>",
            "frozen<set<uuid>>",
            "tuple<>",
            "vector<float, 3>",
            "vector",
            "address_type",
            "Address_Type",
            "ks.Address",
            "my-custom",
            "org.apache.cassandra.db.marshal.Int32Type",
            "",
            " ",
        ] {
            assert_same_as_uncached(data_type);
        }
        // Distinct spellings never share an entry.
        assert_eq!(
            rendered(resolve_data_type("Address_Type").map(|c| (*c).clone())),
            rendered(ComparatorType::from_data_type("Address_Type"))
        );
        assert_eq!(
            rendered(resolve_data_type("address_type").map(|c| (*c).clone())),
            rendered(ComparatorType::from_data_type("address_type"))
        );
    }

    /// Strings the parser refuses are refused the same way on every call, and
    /// are never stored.
    #[test]
    fn malformed_strings_fail_as_uncached_and_are_not_stored() {
        clear_memo();
        let too_deep = "list<".repeat(64) + "int" + &">".repeat(64);
        let refused: [&str; 5] = [
            "map<int>",
            "map<int,text,text>",
            "frozen<int>",
            "map<list<int,text>",
            too_deep.as_str(),
        ];
        for data_type in refused {
            assert!(
                ComparatorType::from_data_type(data_type).is_err(),
                "{data_type:?} is expected to be refused by the parser"
            );
            assert_same_as_uncached(data_type);
            assert!(
                !memo_holds(data_type),
                "a refused string must not be stored: {data_type:?}"
            );
        }
        // Malformed spellings whose outcome is whatever the parser says.
        for data_type in [
            "list<int",
            "list<>",
            "<int>",
            "vector<float>",
            "vector<float, x>",
        ] {
            assert_same_as_uncached(data_type);
            assert_eq!(
                memo_holds(data_type),
                ComparatorType::from_data_type(data_type).is_ok(),
                "{data_type:?} is stored exactly when the parser accepts it"
            );
        }
    }

    /// The memo stops growing at its bounds and still answers as the uncached
    /// path beyond them.
    #[test]
    fn memo_is_bounded() {
        clear_memo();
        let long = format!("udt_{}", "x".repeat(MAX_MEMO_KEY_BYTES));
        assert_same_as_uncached(&long);
        assert!(!memo_holds(&long), "an over-long string is not stored");

        for i in 0..(MAX_MEMO_ENTRIES + 50) {
            let data_type = format!("custom_type_{i}");
            assert_same_as_uncached(&data_type);
            assert!(memo_len() <= MAX_MEMO_ENTRIES);
        }
        assert_eq!(memo_len(), MAX_MEMO_ENTRIES);
        // A string met after the memo filled is resolved correctly, unstored.
        assert_same_as_uncached("list<bigint>");
        assert!(!memo_holds("list<bigint>"));
        assert_eq!(memo_len(), MAX_MEMO_ENTRIES);
    }
}
