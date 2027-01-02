//! Multi-cell (non-frozen collection / UDT) writes as Cassandra applies them
//! (#4739, #4741).
//!
//! A whole-column `Write` of a multi-cell column is an ASSIGNMENT: Cassandra
//! deletes the column and then adds the new cells. At `cassandra-5.0.8`,
//! `cql3/{Lists,Sets,Maps,UserTypes}.java` `Setter.execute` call
//! `UpdateParameters.setComplexDeletionTimeForOverwrite`, which deletes at the
//! write timestamp MINUS ONE, and they do so for an empty value and `null` too.
//! An append (`Adder` / `Appender` / `Putter`) adds cells and deletes nothing.
//!
//! # Where the rewrite happens
//!
//! `WriteEngine` runs it as it accepts a write, before the WAL, and
//! `SSTableWriter::write_partition` runs it for direct callers. It ignores
//! `MarkerMode`: that says who decides the ROW marker, not what a column write
//! means. Rows read back from SSTables carry element cells rather than whole
//! writes; flush, compaction and salvage never lower. Whole writes an older
//! version logged are handled by `legacy_wal.rs`.
//!
//! The rewrite produces per-element ops, which [`reconcile_complex_ops`] merges
//! cell by cell with later appends and element writes to the same row.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use super::*;
use crate::parser::enhanced_statistics_parser::marshal_collection_key_to_cql;
use crate::schema::CqlType;
use crate::storage::partition_key_codec::deserialize_value_bytes;
use crate::storage::sstable::reader::parsing::comparator_value_parsing::parse_value_with_comparator;
use crate::storage::write_engine::mutation::CellOperation;
use crate::storage::write_engine::reconcile_rules;
use crate::types::ComparatorType;

/// One multi-cell column's surviving `(complex deletion, element cells)`.
pub(super) type ComplexColumns<'a> = BTreeMap<&'a str, ComplexColumnGroup>;

/// The element cells of `value`, a whole or appended value of a multi-cell
/// column, all stamped with one write timestamp and TTL.
///
/// `list_path(i)` supplies the `i`-th list element's cell path (a TimeUUID).
/// `NULL` yields no cells.
pub(super) fn element_ops(
    column: &Column,
    value: &Value,
    timestamp_micros: i64,
    ttl_seconds: Option<u32>,
    local_deletion_time: Option<i32>,
    mut list_path: impl FnMut(u64) -> [u8; 16],
) -> Result<Vec<CellOperation>> {
    let value = match value {
        Value::Frozen(inner) => inner.as_ref(),
        other => other,
    };
    let cell = |cell_path: Vec<u8>, value: Option<Value>| CellOperation::WriteComplexElement {
        column: column.name.clone(),
        cell_path,
        value,
        timestamp_micros,
        ttl_seconds,
        local_deletion_time,
        is_deleted: false,
    };
    let dt = column.data_type.to_lowercase();
    let mut ops = Vec::new();
    match value {
        Value::Null => {}
        Value::Set(elements)
            if dt.starts_with("set<")
                || dt.starts_with("org.apache.cassandra.db.marshal.settype(") =>
        {
            for element in elements {
                let mut path = Vec::new();
                serialize_set_cell_path_element_into(element, &column.data_type, &mut path)?;
                ops.push(cell(path, None));
            }
        }
        Value::Map(entries)
            if dt.starts_with("map<")
                || dt.starts_with("org.apache.cassandra.db.marshal.maptype(") =>
        {
            // `cql3/Maps.java` `Literal.bind`: a repeated key keeps its last value.
            let mut seen = HashMap::new();
            for (key, val) in entries {
                if matches!(key, Value::Null) {
                    return Err(Error::InvalidInput(
                        "MAP keys cannot be null (CQL semantics)".to_string(),
                    ));
                }
                let mut path = Vec::new();
                serialize_map_cell_path_key_into(key, &column.data_type, &mut path)?;
                let entry = cell(path.clone(), Some(val.clone()));
                match seen.get(&path) {
                    Some(&at) => ops[at] = entry,
                    None => {
                        seen.insert(path, ops.len());
                        ops.push(entry);
                    }
                }
            }
        }
        Value::List(elements)
            if dt.starts_with("list<")
                || dt.starts_with("org.apache.cassandra.db.marshal.listtype(") =>
        {
            for (i, element) in elements.iter().enumerate() {
                if matches!(element, Value::Null) {
                    return Err(Error::InvalidInput(
                        "LIST elements cannot be null (CQL semantics)".to_string(),
                    ));
                }
                ops.push(cell(list_path(i as u64).to_vec(), Some(element.clone())));
            }
        }
        // A UDT field's cell path is its DECLARED index (issue #927).
        Value::Udt(udt) if is_udt_marshal(&dt) => {
            let declared = udt_declared_field_names(&column.data_type)?;
            for field in &udt.fields {
                let Some(field_value) = &field.value else {
                    continue;
                };
                let index = declared
                    .iter()
                    .position(|name| name == &field.name)
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "UDT column '{}': literal field '{}' is not a declared field of {}",
                            column.name, field.name, column.data_type
                        ))
                    })?;
                let path = (index as u16).to_be_bytes().to_vec();
                ops.push(cell(path, Some(field_value.clone())));
            }
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "Column '{}' has type '{}' but value is {:?}",
                column.name, column.data_type, other
            )))
        }
    }
    Ok(ops)
}

/// The complex deletion at `timestamp_micros - 1` and the cells of `value`, with
/// list cell paths taken from the clock now.
fn overwrite_ops(
    column: &Column,
    value: &Value,
    timestamp_micros: i64,
    ttl_seconds: Option<u32>,
    expires: Option<i32>,
    deleted_at: i32,
) -> Result<Vec<CellOperation>> {
    let ttl = ttl_seconds.filter(|t| *t != 0);
    let expires =
        ttl.map(|t| expires.unwrap_or_else(|| wall_clock_seconds().saturating_add(t as i32)));
    let mut operations = vec![CellOperation::ComplexDeletion {
        column: column.name.clone(),
        marked_for_delete_at: timestamp_micros.saturating_sub(1),
        local_deletion_time: deleted_at,
    }];
    operations.extend(element_ops(
        column,
        value,
        timestamp_micros,
        ttl,
        expires,
        |_| cell_path_clock::append_path(),
    )?);
    Ok(operations)
}

/// An ASSIGNMENT as a statement states it, expanded while the statements are
/// still in order, so a batch's list paths follow its statements. `None` when
/// `column` is not multi-cell or `value` is `NULL` (the caller keeps its write).
pub(crate) fn assignment_ops(
    column: &Column,
    value: &Value,
    timestamp_micros: i64,
    ttl_seconds: Option<u32>,
) -> Option<Result<Vec<CellOperation>>> {
    if !is_complex_column(&column.data_type) || matches!(value, Value::Null) {
        return None;
    }
    Some(overwrite_ops(
        column,
        value,
        timestamp_micros,
        ttl_seconds,
        None,
        wall_clock_seconds(),
    ))
}

/// The cells an APPEND (`column += value`) adds: no deletion, and list cell
/// paths taken from the clock, as Cassandra's `nextTimeUUIDAsBytes` does, so a
/// later append sorts after an earlier one. `None` when `column` is not
/// multi-cell (the caller keeps its whole-value write).
pub(crate) fn append_element_ops(
    column: &Column,
    value: &Value,
    timestamp_micros: i64,
    ttl_seconds: Option<u32>,
) -> Option<Result<Vec<CellOperation>>> {
    if !is_complex_column(&column.data_type) {
        return None;
    }
    let ttl = ttl_seconds.filter(|t| *t != 0);
    let expires = ttl.map(|t| wall_clock_seconds().saturating_add(t as i32));
    Some(element_ops(
        column,
        value,
        timestamp_micros,
        ttl,
        expires,
        |_| cell_path_clock::append_path(),
    ))
}

/// The cells a list PREPEND (`column = value + column`) adds. Cassandra's
/// `Lists.Prepender` mirrors the clock around 2010-01-01
/// (`PrecisionTime.REFERENCE_TIME`), so each prepend sorts before everything
/// written so far while keeping its own element order.
pub(crate) fn prepend_element_ops(
    column: &Column,
    value: &Value,
    timestamp_micros: i64,
    ttl_seconds: Option<u32>,
) -> Option<Result<Vec<CellOperation>>> {
    if !is_complex_column(&column.data_type) {
        return None;
    }
    let ttl = ttl_seconds.filter(|t| *t != 0);
    let expires = ttl.map(|t| wall_clock_seconds().saturating_add(t as i32));
    // Reserve one path per element `element_ops` will write.
    let list = match value {
        Value::Frozen(inner) => inner.as_ref(),
        other => other,
    };
    let count = match list {
        Value::List(elements) => elements.len() as u64,
        _ => 0,
    };
    let paths = cell_path_clock::prepend_paths(count);
    Some(element_ops(
        column,
        value,
        timestamp_micros,
        ttl,
        expires,
        paths,
    ))
}

/// The multi-cell column `op` assigns or deletes as a whole, if it does.
pub(super) fn whole_target<'s>(op: &CellOperation, schema: &'s TableSchema) -> Option<&'s Column> {
    let name = match op {
        CellOperation::Write { column, value }
        | CellOperation::WriteWithTtl { column, value, .. }
            if !matches!(value, Value::Tombstone(_)) =>
        {
            column
        }
        CellOperation::Delete { column, .. } => column,
        _ => return None,
    };
    schema
        .columns
        .iter()
        .find(|c| &c.name == name)
        .filter(|c| is_complex_column(&c.data_type))
}

/// The marker mode plays no part: it states who decides the ROW marker, and a
/// stated one (a CQL statement, a hand-built `UPDATE`) still assigns. Rows read
/// back from SSTables carry element cells, never a whole write, and compaction
/// does not come through here.
fn needs_lowering(mutation: &Mutation, schema: &TableSchema) -> bool {
    mutation
        .operations
        .iter()
        .any(|op| whole_target(op, schema).is_some() && !already_lowered(mutation, op))
}

/// A `NULL` write beside its column's complex deletion only carries the row's
/// liveness: it is what [`lower`] leaves behind, and what the WAL replays.
pub(super) fn already_lowered(mutation: &Mutation, op: &CellOperation) -> bool {
    let CellOperation::Write {
        column,
        value: Value::Null,
    } = op
    else {
        return false;
    };
    mutation.operations.iter().any(
        |other| matches!(other, CellOperation::ComplexDeletion { column: c, .. } if c == column),
    )
}

fn lower(mutation: &Mutation, schema: &TableSchema) -> Result<Mutation> {
    let now = wall_clock_seconds();
    let mut operations = Vec::with_capacity(mutation.operations.len());
    for op in &mutation.operations {
        let target = whole_target(op, schema).filter(|_| !already_lowered(mutation, op));
        let Some(column) = target else {
            operations.push(op.clone());
            continue;
        };
        let timestamp = mutation.cell_write_timestamp(&column.name);
        let (value, ttl, expires) = match op {
            CellOperation::Write { value, .. } => (value, mutation.ttl_seconds, None),
            CellOperation::WriteWithTtl {
                value,
                ttl_seconds,
                local_deletion_time,
                ..
            } => (value, Some(*ttl_seconds), *local_deletion_time),
            // `DELETE column` deletes at the write timestamp itself
            // (`UpdateParameters.setComplexDeletionTime`).
            _ => {
                operations.push(CellOperation::ComplexDeletion {
                    column: column.name.clone(),
                    marked_for_delete_at: timestamp,
                    local_deletion_time: op_cell_local_deletion_time(op, mutation),
                });
                continue;
            }
        };
        let deleted_at = mutation.local_deletion_time.unwrap_or(now);
        operations.extend(overwrite_ops(
            column, value, timestamp, ttl, expires, deleted_at,
        )?);
        // The statement still writes the row's liveness, also when the new
        // value has no cells. A NULL write carries that and emits nothing.
        operations.push(CellOperation::Write {
            column: column.name.clone(),
            value: Value::Null,
        });
    }
    Ok(Mutation {
        operations,
        ..mutation.clone()
    })
}

/// Rewrite every whole write of a multi-cell column into Cassandra's
/// delete-then-add form. Borrows when there is nothing to rewrite.
///
/// Apply ONCE: the rewritten form keeps a `NULL` write per column (liveness),
/// which a second pass would read as `column = null`.
pub(crate) fn lower_collection_writes<'a>(
    mutations: &'a [Mutation],
    schema: &TableSchema,
) -> Result<Cow<'a, [Mutation]>> {
    if !mutations.iter().any(|m| needs_lowering(m, schema)) {
        return Ok(Cow::Borrowed(mutations));
    }
    mutations
        .iter()
        .map(|m| {
            if needs_lowering(m, schema) {
                lower(m, schema)
            } else {
                Ok(m.clone())
            }
        })
        .collect::<Result<Vec<_>>>()
        .map(Cow::Owned)
}

/// [`lower_collection_writes`] for a caller that owns the mutations.
pub(crate) fn lower_owned_collection_writes(
    mutations: Vec<Mutation>,
    schema: &TableSchema,
) -> Result<Vec<Mutation>> {
    Ok(match lower_collection_writes(&mutations, schema)? {
        Cow::Owned(lowered) => lowered,
        Cow::Borrowed(_) => mutations,
    })
}

/// Cassandra `db/rows/Cells.resolveRegular` for two versions of one element:
/// newer wins; at a tie a tombstone or expiring cell beats a live one, a
/// tombstone beats an expiring cell, then the later `localDeletionTime`, then
/// the shorter TTL, then the greater value bytes.
fn element_wins(candidate: &CellOperation, existing: &CellOperation) -> bool {
    fn rank(op: &CellOperation) -> (i64, bool, bool, i64, std::cmp::Reverse<u32>, Vec<u8>) {
        let CellOperation::WriteComplexElement {
            value,
            timestamp_micros,
            ttl_seconds,
            local_deletion_time,
            is_deleted,
            ..
        } = op
        else {
            return (i64::MIN, false, false, 0, std::cmp::Reverse(0), Vec::new());
        };
        let mut bytes = Vec::new();
        if let Some(value) = value {
            // An unserializable value compares as empty; the writer rejects it.
            if serialize_value_into(value, &mut bytes).is_err() {
                bytes.clear();
            }
        }
        (
            *timestamp_micros,
            *is_deleted || ttl_seconds.is_some(),
            *is_deleted,
            local_deletion_time.map_or(i64::MIN, |t| i64::from(t as u32)),
            std::cmp::Reverse(ttl_seconds.unwrap_or(0)),
            bytes,
        )
    }
    rank(candidate) >= rank(existing)
}

/// Reconcile one row's complex ops: drop the cells a same-column complex
/// deletion covers (issue #887, shadow-before-purge) and keep one cell per
/// `(column, cell path)`.
pub(super) fn reconcile_complex_ops<T>(items: &mut Vec<T>, op: impl Fn(&T) -> &CellOperation) {
    if items.is_empty() {
        return;
    }
    // The active deletion per column: STRICTLY GREATER supersedes (issue #947).
    let mut active: HashMap<String, i64> = HashMap::new();
    for item in items.iter() {
        if let CellOperation::ComplexDeletion {
            column,
            marked_for_delete_at,
            ..
        } = op(item)
        {
            let supersedes = active.get(column).is_none_or(|existing| {
                reconcile_rules::complex_deletion_supersedes(*marked_for_delete_at, *existing)
            });
            if supersedes {
                active.insert(column.clone(), *marked_for_delete_at);
            }
        }
    }
    let covered = |item: &T| match op(item) {
        CellOperation::WriteComplexElement {
            column,
            timestamp_micros,
            ..
        } => active.get(column).is_some_and(|mfda| {
            !reconcile_rules::element_survives_complex_deletion(*timestamp_micros, *mfda)
        }),
        _ => false,
    };
    let mut winners: HashMap<(&str, &[u8]), usize> = HashMap::new();
    let mut keep: Vec<bool> = vec![true; items.len()];
    for (index, item) in items.iter().enumerate() {
        if covered(item) {
            keep[index] = false;
        } else if let CellOperation::WriteComplexElement {
            column, cell_path, ..
        } = op(item)
        {
            let key = (column.as_str(), cell_path.as_slice());
            match winners.get(&key) {
                Some(&previous) if !element_wins(op(item), op(&items[previous])) => {
                    keep[index] = false;
                }
                previous => {
                    if let Some(&previous) = previous {
                        keep[previous] = false;
                    }
                    winners.insert(key, index);
                }
            }
        }
    }
    let mut keep = keep.into_iter();
    items.retain(|_| keep.next().unwrap_or(true));
}

/// Group complex ops by column: the strongest deletion and the element cells.
pub(super) fn group_complex_ops<'a>(
    ops: impl Iterator<Item = &'a CellOperation>,
) -> ComplexColumns<'a> {
    let mut per_column: ComplexColumns<'a> = BTreeMap::new();
    for op in ops {
        match op {
            CellOperation::WriteComplexElement {
                column,
                cell_path,
                value,
                timestamp_micros,
                ttl_seconds,
                local_deletion_time,
                is_deleted,
            } => {
                let entry = per_column.entry(column.as_str()).or_default();
                entry.1.push(ComplexElementWrite {
                    cell_path: cell_path.clone(),
                    value: value.clone(),
                    timestamp_micros: *timestamp_micros,
                    ttl_seconds: *ttl_seconds,
                    local_deletion_time: *local_deletion_time,
                    // Carried verbatim (roborev #885): an expiring SET member
                    // is NOT a tombstone, whatever its value/ldt shape.
                    is_deleted: *is_deleted,
                });
            }
            CellOperation::ComplexDeletion {
                column,
                marked_for_delete_at,
                local_deletion_time,
            } => {
                let entry = per_column.entry(column.as_str()).or_default();
                // Keep the strongest (highest markedForDeleteAt) marker.
                let candidate = (*marked_for_delete_at, *local_deletion_time);
                entry.0 = Some(match entry.0 {
                    Some(existing) if existing.0 >= candidate.0 => existing,
                    _ => candidate,
                });
            }
            _ => {}
        }
    }
    per_column
}

/// The column of a whole `NULL` write that only carries liveness for a column
/// whose complex ops are in the same row.
pub(super) fn liveness_carrier(
    op: &CellOperation,
    has_complex_ops: impl Fn(&str) -> bool,
) -> Option<&str> {
    match op {
        CellOperation::Write {
            column,
            value: Value::Null,
        } if has_complex_ops(column) => Some(column.as_str()),
        _ => None,
    }
}

/// Put one column's element cells into Cassandra's `cellPathComparator` order:
/// lists by TimeUUID, UDTs by signed field index, sets and maps by their
/// DECLARED element/key type. A type that does not resolve here keeps unsigned
/// byte order.
pub(super) fn order_elements(declared: &str, elements: &mut [&ComplexElementWrite]) {
    let dt = declared.to_lowercase();
    if dt.starts_with("list<") || dt.starts_with("org.apache.cassandra.db.marshal.listtype(") {
        elements.sort_by(|a, b| crate::uuid_order::timeuuid_path_cmp(&a.cell_path, &b.cell_path));
        return;
    }
    let is_udt = is_udt_marshal(&dt);
    let keys: Option<(Vec<Option<Value>>, bool)> =
        element_order(declared).and_then(|(cmp, timeuuid)| {
            elements
                .iter()
                .map(|e| match e.cell_path.as_slice() {
                    [] => Some(None),
                    path => deserialize_value_bytes(path, &cmp)
                        .or_else(|_| parse_value_with_comparator(path, &cmp))
                        .ok()
                        .map(Some),
                })
                .collect::<Option<Vec<_>>>()
                .map(|keys| (keys, timeuuid))
        });
    let Some((keys, timeuuid)) = keys else {
        elements.sort_by(|a, b| compare_cell_paths(&a.cell_path, &b.cell_path, is_udt));
        return;
    };
    let mut keyed: Vec<_> = keys.into_iter().zip(elements.iter().copied()).collect();
    keyed.sort_by(|a, b| match (&a.0, &b.0) {
        (Some(x), Some(y)) => compare_collection_elements_typed(x, y, timeuuid),
        (x, y) => x.is_some().cmp(&y.is_some()),
    });
    for (slot, (_, element)) in elements.iter_mut().zip(keyed) {
        *slot = element;
    }
}

/// How a set's elements or a map's keys compare, for a type declared either way:
/// the comparator, and whether they are `timeuuid`.
fn element_order(declared: &str) -> Option<(ComparatorType, bool)> {
    let mut element = match marshal_collection_key_to_cql(declared) {
        Some(element) => CqlType::parse(&element).ok()?,
        None => {
            let mut ty = CqlType::parse(declared).ok()?;
            while let CqlType::Frozen(inner) = ty {
                ty = *inner;
            }
            match ty {
                CqlType::Set(element) => *element,
                CqlType::Map(key, _) => *key,
                _ => return None,
            }
        }
    };
    while let CqlType::Frozen(inner) = element {
        element = *inner;
    }
    let comparator = ComparatorType::from_cql_type(&element).ok()?;
    Some((comparator, matches!(element, CqlType::TimeUuid)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::KeyColumn;
    use crate::storage::write_engine::mutation::{MarkerMode, PartitionKey, RowMarker, TableId};

    fn set_schema() -> TableSchema {
        let column = |name: &str, data_type: &str| Column {
            name: name.to_string(),
            data_type: data_type.to_string(),
            nullable: name != "pk",
            default: None,
            is_static: false,
        };
        TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            partition_keys: vec![KeyColumn {
                name: "pk".to_string(),
                data_type: "int".to_string(),
                position: 0,
            }],
            clustering_keys: vec![],
            columns: vec![column("pk", "int"), column("s", "set<int>")],
            comments: Default::default(),
            dropped_columns: Default::default(),
        }
    }

    /// `Rows.java:76-78` counts a complex column only when it has cells, so one
    /// holding nothing but its deletion adds nothing to `totalColumnsSet`.
    #[test]
    fn a_column_holding_only_a_deletion_is_not_counted() {
        let schema = set_schema();
        let mut stats = StatisticsMetadata::new();
        stats.min_timestamp = 1_000_000;
        stats.min_local_deletion_time = 1_700_000_000;
        let mutation = Mutation::new(
            TableId::new("ks", "t"),
            PartitionKey::single("pk", Value::Integer(1)),
            None,
            vec![CellOperation::ComplexDeletion {
                column: "s".to_string(),
                marked_for_delete_at: 1_500_000,
                local_deletion_time: 1_700_000_005,
            }],
            2_000_000,
            None,
        );
        let row = DataWriter::merge_row_group(&[&mutation], &schema, false, None);
        assert!(row.is_some(), "a deletion is a row");
        let Some(row) = row else { return };
        let written = DataWriter::new(stats).write_merged_row_with_prev_size(&row, &schema, 0);
        assert!(matches!(written, Ok((_, 0))), "{written:?}");
    }

    /// A whole write whose row has a later liveness timestamp keeps its own,
    /// exactly as the element cells of the same write do.
    #[test]
    fn a_whole_write_borrows_only_an_equal_row_timestamp() {
        let column = set_schema().columns[1].clone();
        let mut stats = StatisticsMetadata::new();
        stats.min_timestamp = 50;
        stats.min_local_deletion_time = 1_700_000_000;
        let writer = DataWriter::new(stats);
        let value = Value::Set(vec![Value::Integer(7)]);
        let elements = element_ops(&column, &value, 100, None, None, |_| [0; 16]);
        assert!(elements.is_ok(), "{elements:?}");
        let elements = group_complex_ops(elements.unwrap_or_default().iter())
            .remove("s")
            .map(|(_, cells)| cells)
            .unwrap_or_default();

        for row_ts in [Some(100), Some(200), None] {
            let mut whole = Vec::new();
            let row_ts_or_none = row_ts.unwrap_or(i64::MIN);
            let written = writer.write_complex_column(
                &mut whole,
                &column,
                &value,
                100,
                row_ts_or_none,
                None,
                0,
            );
            assert!(written.is_ok(), "{written:?}");
            let mut per_element = Vec::new();
            let written = writer.write_complex_column_per_element(
                &mut per_element,
                &column,
                None,
                &elements,
                row_ts_or_none,
            );
            assert!(written.is_ok(), "{written:?}");
            assert_eq!(whole, per_element, "row timestamp {row_ts:?}");
        }
    }

    #[test]
    fn a_stated_row_marker_does_not_stop_the_overwrite_deletion() {
        let schema = set_schema();
        let marker = RowMarker {
            timestamp_micros: 100,
            ttl_seconds: None,
            local_expiration_time: None,
        };
        for mode in [
            MarkerMode::Derive,
            MarkerMode::Explicit(None),
            MarkerMode::Explicit(Some(marker)),
        ] {
            let mut mutation = Mutation::new(
                TableId::new("ks", "t"),
                PartitionKey::single("pk", Value::Integer(1)),
                None,
                vec![CellOperation::Write {
                    column: "s".to_string(),
                    value: Value::Set(vec![Value::Integer(7)]),
                }],
                100,
                None,
            );
            mutation.marker_mode = mode;
            let lowered = lower_collection_writes(std::slice::from_ref(&mutation), &schema);
            assert!(lowered.is_ok(), "{mode:?}");
            let Ok(lowered) = lowered else { continue };
            assert_eq!(lowered[0].marker_mode, mode);
            assert!(
                matches!(
                    lowered[0].operations.as_slice(),
                    [
                        CellOperation::ComplexDeletion {
                            marked_for_delete_at: 99,
                            ..
                        },
                        CellOperation::WriteComplexElement { .. },
                        ..
                    ]
                ),
                "{mode:?}: {:?}",
                lowered[0].operations
            );
        }
    }

    /// A frozen wrapper reserves as many paths as the list inside it writes, so
    /// a later prepend never reuses one.
    #[test]
    fn a_frozen_wrapped_prepend_reserves_a_path_for_each_element() {
        let column = Column {
            name: "l".to_string(),
            data_type: "list<int>".to_string(),
            nullable: true,
            default: None,
            is_static: false,
        };
        let list = || Value::List(vec![Value::Integer(1), Value::Integer(2)]);
        let paths = |value: Value| -> Vec<Vec<u8>> {
            let ops = prepend_element_ops(&column, &value, 1, None);
            let ops = ops.and_then(|ops| ops.ok()).unwrap_or_default();
            ops.iter()
                .filter_map(|op| match op {
                    CellOperation::WriteComplexElement { cell_path, .. } => Some(cell_path.clone()),
                    _ => None,
                })
                .collect()
        };
        let earlier = paths(list());
        let later = paths(Value::Frozen(Box::new(list())));
        let mut ordered: Vec<_> = later.iter().chain(&earlier).cloned().collect();
        assert_eq!(ordered.len(), 4);
        let expected = ordered.clone();
        ordered.sort_by(|a, b| crate::uuid_order::timeuuid_path_cmp(a, b));
        ordered.dedup();
        assert_eq!(ordered, expected);
    }
}
