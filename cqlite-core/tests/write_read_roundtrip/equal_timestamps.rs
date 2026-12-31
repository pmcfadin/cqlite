//! Equal-timestamp ties and empty partitions (audit of #4744). Cassandra 5.0.8:
//!
//! - `db/LivenessInfo.java` `supersedes` (applied by `db/rows/BTreeRow.java` `merge`): at equal
//!   timestamps the expiring marker wins.
//! - `db/rows/Cells.java` `resolveRegular`: at equal timestamps a tombstone beats a value.
//! - `db/rows/EncodingStats.java`: an unset minimum timestamp is `TIMESTAMP_EPOCH`.

#![cfg(all(feature = "write-support", feature = "state_machine"))]

use cqlite_core::storage::write_engine::mutation::{
    ClusteringKey, MarkerMode, Mutation, PartitionKey, TableId,
};
use cqlite_core::types::Value;

use super::row_liveness::{row, DiskRow, Table};

/// Both arrival orders, in one memtable and across two flushes plus compaction.
async fn both_orders(a: &str, b: &str, check: impl Fn(&[DiskRow]) -> bool) -> Vec<String> {
    let mut failures = Vec::new();
    for pair in [[a, b], [b, a]] {
        for split in [false, true] {
            let mut t = Table::new();
            t.exec(&pair[..1]);
            if split {
                t.flush().await;
            }
            t.exec(&pair[1..]).flush().await;
            let got = if split {
                let out = t.compact().await;
                t.disk(&[out])
            } else {
                t.disk(&t.flushed)
            };
            if !check(&got) {
                failures.push(format!("{pair:?} split={split}: {got:?}"));
            }
        }
    }
    failures
}

#[tokio::test]
async fn the_expiring_marker_wins_an_equal_timestamp_tie() {
    let mut want = row(1, Some(100), &[]);
    want.marker = Some((100, Some(600)));
    let failures = both_orders(
        "INSERT INTO liv.t (pk, ck) VALUES (1, 1) USING TIMESTAMP 100 AND TTL 600",
        "INSERT INTO liv.t (pk, ck) VALUES (1, 1) USING TIMESTAMP 100",
        |got| got == std::slice::from_ref(&want),
    )
    .await;
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_static_tombstone_wins_an_equal_timestamp_tie() {
    let mut failures = Vec::new();
    for delete in [
        "UPDATE liv.t USING TIMESTAMP 100 SET s = null WHERE pk = 1",
        "DELETE s FROM liv.t USING TIMESTAMP 100 WHERE pk = 1",
    ] {
        failures.extend(
            both_orders(
                "UPDATE liv.t USING TIMESTAMP 100 SET s = 'x' WHERE pk = 1",
                delete,
                |got| got.len() == 1 && got[0].cells == [("s".to_string(), false, 100)],
            )
            .await,
        );
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn statements_that_write_nothing_leave_no_sstable_or_partition() {
    // No marker, no operation, no deletion. No single CQL statement lowers to this since a
    // multi-cell `null` is refused, so it is built directly; an empty batch writes nothing too.
    let nothing = || Mutation {
        marker_mode: MarkerMode::Explicit(None),
        ..Mutation::new(
            TableId::new("liv", "t"),
            PartitionKey::single("pk", Value::Integer(1)),
            Some(ClusteringKey::single("ck", Value::Integer(1))),
            vec![],
            200,
            None,
        )
    };
    const EMPTY_BATCH: &str = "BEGIN BATCH APPLY BATCH";
    let write = |t: &mut Table| {
        let engine = t.engine.as_mut().expect("engine");
        engine.write(nothing()).expect("write");
        engine.execute(EMPTY_BATCH).expect("empty batch");
    };

    let mut t = Table::new();
    write(&mut t);
    let flushed = t.engine.as_mut().expect("engine").flush().await;
    assert!(flushed.expect("flush").is_none(), "an SSTable of nothing");

    // Beside real content, after WAL replay, no empty partition appears.
    let mut t = Table::new();
    write(&mut t);
    t.exec(&["UPDATE liv.t USING TIMESTAMP 300 SET v = 'a' WHERE pk = 2 AND ck = 1"])
        .crash_and_replay()
        .flush()
        .await;
    assert_eq!(t.disk(&t.flushed), [row(1, None, &[("v", true, 300)])]);
}
