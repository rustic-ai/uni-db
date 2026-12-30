// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which of the stored versions of a node or relationship still count.
//!
//! A table keeps every version of a row until compaction merges them. A
//! declaration that moves values into a typed column looks at all of them, but
//! only the newest version of a row that exists can stand in its way: nobody
//! reads the value of a deleted row, and only a reader pinned to an earlier
//! version reads one that a newer row replaced.

use anyhow::{Result, anyhow};
use arrow_array::{Array, BooleanArray, RecordBatch, UInt8Array, UInt64Array};

/// `op` of a delta row that deletes its relationship.
const OP_DELETE: u8 = 1;

/// The columns that say which row a stored version is of, and whether it
/// removes that row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowColumns {
    /// `_vid` of a label's table, `eid` of a delta table.
    pub id: &'static str,
    /// `_deleted` of a label's table, `op` of a delta table.
    pub removed: &'static str,
    /// How a message names the id: `vid` or `eid`.
    pub kind: &'static str,
}

impl RowColumns {
    /// Those of `table`, which is a label's table or a delta table.
    pub(crate) fn of_table(table: &str) -> Self {
        if table.starts_with("vertices_") {
            Self {
                id: "_vid",
                removed: "_deleted",
                kind: "vid",
            }
        } else {
            Self {
                id: "eid",
                removed: "op",
                kind: "eid",
            }
        }
    }

    /// The columns to read for [`standings_of`].
    pub(crate) fn names(self) -> [String; 3] {
        [
            self.id.to_string(),
            "_version".to_string(),
            self.removed.to_string(),
        ]
    }
}

/// What a stored version of a row is to its readers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    /// The newest version, of a row that exists.
    Current,
    /// It says that the row is deleted: nobody reads its values.
    Removed,
    /// A newer version, `by`, replaced it. A reader pinned below `by` and not
    /// below this version still reads it.
    Replaced { by: u64 },
}

/// The id and version of row `row`, as `(id, version)`.
pub(crate) fn key_of(batch: &RecordBatch, columns: RowColumns, row: usize) -> Result<(u64, u64)> {
    let ids = u64_column(batch, columns.id)?;
    let versions = u64_column(batch, "_version")?;
    let version = if versions.is_null(row) {
        0
    } else {
        versions.value(row)
    };
    Ok((ids.value(row), version))
}

/// The standing of every row of `batches`, which hold a whole table, by batch
/// and row. Of two rows of one version the later one counts, as for readers.
///
/// # Errors
///
/// Fails when a batch lacks one of the columns or has it with another type.
pub(crate) fn standings_of(
    batches: &[RecordBatch],
    columns: RowColumns,
) -> Result<Vec<Vec<Standing>>> {
    let mut versions: Vec<(u64, u64, usize, usize)> = Vec::new();
    for (b, batch) in batches.iter().enumerate() {
        for row in 0..batch.num_rows() {
            let (id, version) = key_of(batch, columns, row)?;
            versions.push((id, version, b, row));
        }
    }
    versions.sort_unstable();

    let mut standings: Vec<Vec<Standing>> = batches
        .iter()
        .map(|batch| vec![Standing::Current; batch.num_rows()])
        .collect();
    for (i, &(id, _, b, row)) in versions.iter().enumerate() {
        standings[b][row] = if is_removal(&batches[b], columns, row)? {
            Standing::Removed
        } else {
            match versions.get(i + 1) {
                Some(&(next, by, _, _)) if next == id => Standing::Replaced { by },
                _ => Standing::Current,
            }
        };
    }
    Ok(standings)
}

/// Whether row `row` says that its node or relationship is deleted.
fn is_removal(batch: &RecordBatch, columns: RowColumns, row: usize) -> Result<bool> {
    let column = batch
        .column_by_name(columns.removed)
        .ok_or_else(|| anyhow!("a stored table lacks its column '{}'", columns.removed))?;
    if column.is_null(row) {
        return Ok(false);
    }
    if let Some(deleted) = column.as_any().downcast_ref::<BooleanArray>() {
        return Ok(deleted.value(row));
    }
    if let Some(op) = column.as_any().downcast_ref::<UInt8Array>() {
        return Ok(op.value(row) == OP_DELETE);
    }
    Err(anyhow!(
        "column '{}' of a stored table has the type {:?}",
        columns.removed,
        column.data_type()
    ))
}

fn u64_column<'b>(batch: &'b RecordBatch, name: &str) -> Result<&'b UInt64Array> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| anyhow!("a stored table lacks its integer column '{name}'"))
}

/// A stored value that a declared type cannot hold, of a version that a newer
/// one replaced.
#[derive(Debug, Clone)]
pub(crate) struct ReplacedValue {
    /// `vid N` or `eid N`.
    pub row: String,
    /// The versions a reader has to be pinned at to read it.
    pub read_at: std::ops::Range<u64>,
    /// The value.
    pub value: uni_common::Value,
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn nodes(rows: &[(u64, u64, bool)]) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("_vid", DataType::UInt64, false),
            Field::new("_version", DataType::UInt64, false),
            Field::new("_deleted", DataType::Boolean, false),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.2)))),
            ],
        )
        .expect("a batch")
    }

    /// Versions are found across batches, in any order; a deletion hides what
    /// it is of, and a row written again after one counts.
    #[test]
    fn only_the_newest_version_of_a_row_that_exists_is_current() {
        let columns = RowColumns::of_table("vertices_A");
        let batches = [
            nodes(&[(1, 9, false), (2, 3, false), (3, 1, false)]),
            nodes(&[(1, 4, false), (2, 7, true), (4, 2, true), (4, 5, false)]),
        ];
        assert_eq!(
            standings_of(&batches, columns).expect("standings"),
            [
                vec![
                    Standing::Current,
                    Standing::Replaced { by: 7 },
                    Standing::Current,
                ],
                vec![
                    Standing::Replaced { by: 9 },
                    Standing::Removed,
                    Standing::Removed,
                    Standing::Current,
                ],
            ]
        );
    }

    #[test]
    fn a_delta_row_says_with_its_op_that_it_deletes() {
        let columns = RowColumns::of_table("deltas_T_fwd");
        let schema = Schema::new(vec![
            Field::new("eid", DataType::UInt64, false),
            Field::new("_version", DataType::UInt64, false),
            Field::new("op", DataType::UInt8, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(UInt64Array::from(vec![1, 1, 2])),
                Arc::new(UInt64Array::from(vec![1, 2, 1])),
                Arc::new(UInt8Array::from(vec![0, 1, 0])),
            ],
        )
        .expect("a batch");
        assert_eq!(
            standings_of(&[batch], columns).expect("standings"),
            [vec![
                Standing::Replaced { by: 2 },
                Standing::Removed,
                Standing::Current,
            ]]
        );
    }
}
