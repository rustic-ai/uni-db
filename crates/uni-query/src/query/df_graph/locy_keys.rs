// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which derived facts are the same, and how a merged fact is written.
//!
//! Every comparison the Locy engine makes between rows (fact identity, KEY,
//! FOLD groups, BEST BY, PRIORITY, `IS NOT`, provenance and the semi-naive
//! delta) goes through [`KeyColumns`], which appends the key
//! [`uni_common::semantics::push_key`] gives a value to a row's bytes. Two rows
//! have the same bytes exactly when their values are equivalent one by one:
//! `1` and `1.0` are one value, `NaN` and null are each one value, and the
//! Arrow type of a column plays no part, so an integer column and a column of
//! any value compare directly.
//!
//! # The spelling of a merged fact
//!
//! Equivalent rows are one fact, which can show only one of their spellings.
//! It keeps the spelling of the fixpoint round that first derives it, so a
//! fact other facts were derived from never changes. Among the rows of one
//! round, and among all rows of a FOLD group, the least spelling is shown
//! ([`KeyColumns::spelling`]): an integer before the equal float, `0.0` before
//! `-0.0`, and otherwise the order of the values' encodings. Neither depends
//! on the order rows or partitions arrive in.
//!
//! # Convergence
//!
//! A recursive rule compares floats after rounding them to 1e-12
//! ([`KeyColumns::settled`]): sums that differ only by the order they were
//! taken in must be one fact, and a value decaying toward 0 around a cycle
//! must reach it, or the fixpoint never ends. The facts keep their exact
//! values. A rule evaluated in one pass has nothing to converge and compares
//! exactly.

// Rust guideline compliant

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array,
    LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, UInt64Array,
};
use arrow_schema::{DataType as ArrowDataType, Field};
use datafusion::common::Result as DFResult;
use datafusion::common::hash_map::EntryRef;
use uni_common::core::id::Vid;
use uni_common::cypher_value_codec as codec;
use uni_common::semantics::{order_key, push_entity_key, push_key, push_text_key};
use uni_common::value::EntityRef;
use uni_common::{DataType, Value};
use uni_store::storage::arrow_convert::{arrow_to_value, field_type_hint};

use crate::query::planner_locy_types::{FOLD_DISCRIMINATOR_COL_PREFIX, LIN_COL_PREFIX};

/// Above this magnitude neighboring floats are more than 1e-12 apart, so
/// rounding to 1e-12 could only distort them.
const SETTLED_BELOW: f64 = 8192.0;

/// Before a derivation discriminator in a key; no value's key begins with it.
const HASH: u8 = 0xff;

/// `f` rounded to 1e-12, the precision at which a fixpoint settles.
fn settle(f: f64) -> f64 {
    if f.abs() < SETTLED_BELOW {
        (f * 1e12).round() / 1e12
    } else {
        f
    }
}

/// `value` with every float in it, at any depth of lists and maps, settled.
fn settle_value(value: Value) -> Value {
    match value {
        Value::Float(f) => Value::Float(settle(f)),
        Value::List(items) => Value::List(items.into_iter().map(settle_value).collect()),
        Value::Map(map) if value_is_plain_map(&map) => {
            Value::Map(map.into_iter().map(|(k, v)| (k, settle_value(v))).collect())
        }
        other => other,
    }
}

/// Whether `map` is a map of values rather than the map form of an entity.
fn value_is_plain_map(map: &std::collections::HashMap<String, Value>) -> bool {
    uni_common::value::entity_ref_from_map(map).is_none()
}

/// Whether a column of this name holds lineage, whose bytes are not a value.
fn is_lineage(name: &str) -> bool {
    name.starts_with(LIN_COL_PREFIX) || name.starts_with(FOLD_DISCRIMINATOR_COL_PREFIX)
}

/// One column, with its type resolved once.
#[derive(Debug, Clone)]
enum Column {
    /// An engine identity column.
    Id(UInt64Array),
    Int(Int64Array),
    Float(Float64Array),
    Bool(BooleanArray),
    Text(StringArray),
    LargeText(LargeStringArray),
    /// Encoded Cypher values.
    Encoded(LargeBinaryArray),
    /// A derivation discriminator: bytes that stand for themselves.
    Hash(FixedSizeBinaryArray),
    /// A lineage column's bytes, which likewise stand for themselves.
    Raw(BinaryArray),
    /// Any other type, read through its [`Value`].
    Other(ArrayRef, Option<&'static DataType>),
}

impl Column {
    fn new(array: &ArrayRef, field: &Field) -> Self {
        let hint = field_type_hint(field);
        match array.data_type() {
            ArrowDataType::UInt64 => Self::Id(array.as_primitive::<UInt64Type>().clone()),
            ArrowDataType::Int64 => Self::Int(array.as_primitive::<Int64Type>().clone()),
            ArrowDataType::Float64 => Self::Float(array.as_primitive::<Float64Type>().clone()),
            ArrowDataType::Boolean => Self::Bool(array.as_boolean().clone()),
            ArrowDataType::Utf8 => Self::Text(array.as_string::<i32>().clone()),
            ArrowDataType::LargeUtf8 => Self::LargeText(array.as_string::<i64>().clone()),
            ArrowDataType::LargeBinary if hint.is_none() => {
                Self::Encoded(array.as_binary::<i64>().clone())
            }
            ArrowDataType::FixedSizeBinary(super::locy_row_hash::ROW_HASH_WIDTH) => {
                Self::Hash(array.as_fixed_size_binary().clone())
            }
            ArrowDataType::FixedSizeBinary(_) => {
                Self::Other(Arc::clone(array), Some(&DataType::Btic))
            }
            ArrowDataType::Binary if is_lineage(field.name()) => {
                Self::Raw(array.as_binary::<i32>().clone())
            }
            _ => Self::Other(Arc::clone(array), hint),
        }
    }

    /// Whether two equivalent values of this column can be written
    /// differently.
    fn respells(&self) -> bool {
        match self {
            Self::Float(_) | Self::Encoded(_) => true,
            Self::Other(array, _) => array.data_type().is_nested(),
            _ => false,
        }
    }

    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Id(a) => a.is_null(row),
            Self::Int(a) => a.is_null(row),
            Self::Float(a) => a.is_null(row),
            Self::Bool(a) => a.is_null(row),
            Self::Text(a) => a.is_null(row),
            Self::LargeText(a) => a.is_null(row),
            Self::Encoded(a) => a.is_null(row),
            Self::Hash(a) => a.is_null(row),
            Self::Raw(a) => a.is_null(row),
            Self::Other(a, _) => a.is_null(row),
        }
    }

    /// Appends the key of row `row`; whether the value equals itself.
    fn push(&self, row: usize, settled: bool, buf: &mut Vec<u8>) -> DFResult<bool> {
        if self.is_null(row) {
            return Ok(push_key(&Value::Null, buf));
        }
        Ok(match self {
            Self::Id(a) => {
                push_entity_key(EntityRef::Vertex(Vid::new(a.value(row))), buf);
                true
            }
            Self::Int(a) => push_key(&Value::Int(a.value(row)), buf),
            Self::Float(a) => {
                let f = a.value(row);
                push_key(&Value::Float(if settled { settle(f) } else { f }), buf)
            }
            Self::Bool(a) => push_key(&Value::Bool(a.value(row)), buf),
            Self::Text(a) => {
                push_text_key(a.value(row), buf);
                true
            }
            Self::LargeText(a) => {
                push_text_key(a.value(row), buf);
                true
            }
            Self::Hash(a) => {
                buf.push(HASH);
                buf.extend_from_slice(a.value(row));
                true
            }
            Self::Encoded(_) | Self::Raw(_) | Self::Other(..) => {
                let value = self.value(row)?;
                push_key(&if settled { settle_value(value) } else { value }, buf)
            }
        })
    }

    /// Row `row` as a value.
    fn value(&self, row: usize) -> DFResult<Value> {
        if self.is_null(row) {
            return Ok(Value::Null);
        }
        match self {
            Self::Id(a) => Ok(Value::from_id_bits(a.value(row))),
            Self::Int(a) => Ok(Value::Int(a.value(row))),
            Self::Float(a) => Ok(Value::Float(a.value(row))),
            Self::Bool(a) => Ok(Value::Bool(a.value(row))),
            Self::Text(a) => Ok(Value::String(a.value(row).to_string())),
            Self::LargeText(a) => Ok(Value::String(a.value(row).to_string())),
            Self::Hash(a) => Ok(Value::Bytes(a.value(row).to_vec())),
            Self::Raw(a) => Ok(Value::Bytes(a.value(row).to_vec())),
            // A body column can hold raw bytes that no field marks.
            Self::Encoded(a) => codec::decode_or_opaque(a.value(row)).map_err(unreadable),
            Self::Other(a, hint) => arrow_to_value(a.as_ref(), row, *hint).map_err(unreadable),
        }
    }

    /// Orders two equivalent values by how they are written.
    fn spelling(&self, row: usize, other: &Self, other_row: usize) -> DFResult<Ordering> {
        Ok(match (self, other) {
            (Self::Float(a), Self::Float(b)) => {
                let (x, y) = (a.value(row), b.value(other_row));
                // Settled floats can differ in value; equal ones only in sign.
                x.partial_cmp(&y)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| x.is_sign_negative().cmp(&y.is_sign_negative()))
            }
            // Encodings are canonical, an integer's begins below a float's,
            // and a float's is its bits with the sign first.
            (Self::Encoded(a), Self::Encoded(b)) => a.value(row).cmp(b.value(other_row)),
            (Self::Other(a, _), Self::Other(..)) if a.data_type().is_nested() => {
                codec::encode(&self.value(row)?).cmp(&codec::encode(&other.value(other_row)?))
            }
            _ => Ordering::Equal,
        })
    }
}

fn unreadable(e: impl Into<anyhow::Error>) -> datafusion::error::DataFusionError {
    let e = e.into();
    crate::typed_error::df_error_with(format!("a Locy fact cannot be read: {e}"), e)
}

/// The columns that say whether two rows of a batch are the same.
#[derive(Debug, Clone)]
pub(crate) struct KeyColumns {
    columns: Vec<Column>,
    settled: bool,
    respells: bool,
}

impl KeyColumns {
    /// The columns of `batch` at `indices`, compared exactly.
    ///
    /// An index past the last column is left out, as a rule's inferred schema
    /// can name more columns than its rows turn out to have.
    pub(crate) fn new(batch: &RecordBatch, indices: &[usize]) -> Self {
        let schema = batch.schema_ref();
        Self::of(
            indices
                .iter()
                .filter(|&&i| i < batch.num_columns())
                .map(|&i| (batch.column(i), schema.field(i))),
        )
    }

    /// Every column of `batch`, compared exactly.
    pub(crate) fn all(batch: &RecordBatch) -> Self {
        Self::of(
            batch
                .columns()
                .iter()
                .zip(batch.schema_ref().fields())
                .map(|(c, f)| (c, f.as_ref())),
        )
    }

    /// `columns`, each with the field that says how to read it.
    pub(crate) fn of<'a>(columns: impl Iterator<Item = (&'a ArrayRef, &'a Field)>) -> Self {
        let columns: Vec<Column> = columns
            .map(|(array, field)| Column::new(array, field))
            .collect();
        Self {
            respells: columns.iter().any(Column::respells),
            columns,
            settled: false,
        }
    }

    /// The same columns, compared as a fixpoint does (see the module).
    pub(crate) fn settled(mut self) -> Self {
        self.settled = true;
        self
    }

    /// Whether equivalent rows can be written differently.
    pub(crate) fn respells(&self) -> bool {
        self.respells
    }

    /// Appends the key of row `row`; whether every value equals itself, which
    /// a null and a NaN do not.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read.
    pub(crate) fn push(&self, row: usize, buf: &mut Vec<u8>) -> DFResult<bool> {
        let mut equal = true;
        for column in &self.columns {
            equal &= column.push(row, self.settled, buf)?;
        }
        Ok(equal)
    }

    /// The key of row `row`: the bytes equivalent rows share.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read.
    pub(crate) fn key(&self, row: usize) -> DFResult<Vec<u8>> {
        let mut buf = Vec::with_capacity(16 * self.columns.len());
        self.push(row, &mut buf)?;
        Ok(buf)
    }

    /// Orders row `row` and the equivalent row `other_row` of `other`, a batch
    /// of the same columns, by their spelling: `Less` is the one to show.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read.
    pub(crate) fn spelling(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
    ) -> DFResult<Ordering> {
        if !self.respells {
            return Ok(Ordering::Equal);
        }
        for (a, b) in self.columns.iter().zip(&other.columns) {
            if a.is_null(row) || b.is_null(other_row) {
                continue;
            }
            let order = a.spelling(row, b, other_row)?;
            if order.is_ne() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// Row `row` as text for a message, such as `[1, "a"]`.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read.
    pub(crate) fn describe(&self, row: usize) -> DFResult<String> {
        let values = self
            .columns
            .iter()
            .map(|c| c.value(row).map(|v| v.to_string()))
            .collect::<DFResult<Vec<_>>>()?;
        Ok(format!("[{}]", values.join(", ")))
    }
}

/// Numbers keys from 0 in the order they are first seen.
#[derive(Debug, Default, Clone)]
pub(crate) struct KeyIndex {
    numbers: datafusion::common::HashMap<Vec<u8>, usize>,
}

impl KeyIndex {
    /// The number of `key`, and whether it is new.
    pub(crate) fn insert(&mut self, key: &[u8]) -> (usize, bool) {
        let next = self.numbers.len();
        match self.numbers.entry_ref(key) {
            EntryRef::Occupied(e) => (*e.get(), false),
            EntryRef::Vacant(e) => {
                e.insert(next);
                (next, true)
            }
        }
    }

    /// The number of `key`, if it was inserted.
    pub(crate) fn get(&self, key: &[u8]) -> Option<usize> {
        self.numbers.get(key).copied()
    }

    /// How many keys there are.
    pub(crate) fn len(&self) -> usize {
        self.numbers.len()
    }
}

/// The rows of one batch, grouped by key in the order groups first appear.
#[derive(Debug, Default)]
pub(crate) struct RowGroups {
    /// Each group's rows, ascending.
    pub(crate) rows: Vec<Vec<usize>>,
    /// Each group's row whose spelling of the key is shown.
    pub(crate) shown: Vec<u32>,
    /// The group of each key.
    pub(crate) index: KeyIndex,
}

impl RowGroups {
    /// Groups the first `rows` rows by `keys`.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read.
    pub(crate) fn new(keys: &KeyColumns, rows: usize) -> DFResult<Self> {
        let mut groups = Self::default();
        let mut key = Vec::new();
        for row in 0..rows {
            key.clear();
            keys.push(row, &mut key)?;
            let (group, new) = groups.index.insert(&key);
            if new {
                groups.rows.push(vec![row]);
                groups.shown.push(row as u32);
                continue;
            }
            groups.rows[group].push(row);
            if keys.respells()
                && keys
                    .spelling(row, keys, groups.shown[group] as usize)?
                    .is_lt()
            {
                groups.shown[group] = row as u32;
            }
        }
        Ok(groups)
    }
}

/// The facts of a rule, by key.
///
/// It holds the keys of all facts across rounds, so a round costs its
/// candidates and not the facts.
#[derive(Debug, Default)]
pub(crate) struct SeenFacts {
    index: KeyIndex,
    settled: bool,
}

impl SeenFacts {
    /// No facts, for a rule evaluated in one pass: rows compare exactly.
    pub(crate) fn exact() -> Self {
        Self::default()
    }

    /// No facts, for a fixpoint: rows compare settled (see the module).
    pub(crate) fn settled() -> Self {
        Self {
            settled: true,
            ..Self::default()
        }
    }

    /// The rows of `candidates`, one round's derivations, that are new facts:
    /// each once, in the spelling to show.
    ///
    /// # Errors
    ///
    /// When a cell cannot be read, or Arrow fails to filter a batch.
    pub(crate) fn admit(&mut self, candidates: &[RecordBatch]) -> DFResult<Vec<RecordBatch>> {
        let known = self.index.len();
        let keys: Vec<KeyColumns> = candidates
            .iter()
            .map(|batch| {
                let keys = KeyColumns::all(batch);
                if self.settled { keys.settled() } else { keys }
            })
            .collect();
        // The candidate that stands for each fact this round adds.
        let mut shown: Vec<(usize, usize)> = Vec::new();
        let mut key = Vec::new();
        for (b, columns) in keys.iter().enumerate() {
            for row in 0..candidates[b].num_rows() {
                key.clear();
                columns.push(row, &mut key)?;
                let (fact, new) = self.index.insert(&key);
                if new {
                    shown.push((b, row));
                } else if fact >= known && columns.respells() {
                    let held = &mut shown[fact - known];
                    if columns.spelling(row, &keys[held.0], held.1)?.is_lt() {
                        *held = (b, row);
                    }
                }
            }
        }
        let mut keep: Vec<Vec<bool>> = candidates
            .iter()
            .map(|batch| vec![false; batch.num_rows()])
            .collect();
        for (b, row) in shown {
            keep[b][row] = true;
        }
        let mut admitted = Vec::with_capacity(candidates.len());
        for (batch, keep) in candidates.iter().zip(keep) {
            if keep.iter().all(|k| *k) {
                if !keep.is_empty() {
                    admitted.push(batch.clone());
                }
            } else if keep.iter().any(|k| *k) {
                admitted.push(
                    arrow::compute::filter_record_batch(batch, &BooleanArray::from(keep))
                        .map_err(super::common::arrow_err)?,
                );
            }
        }
        Ok(admitted)
    }
}

/// `column` in a form whose Arrow order is the order of `ORDER BY`, nulls
/// staying null for the caller to place.
///
/// Equivalent values tie, so `1` and `1.0`, `0.0` and `-0.0`, and one instant
/// in two zones do not rank apart by their encodings. A column of raw bytes is
/// returned as it is.
///
/// # Errors
///
/// When a cell cannot be read.
pub(crate) fn order_column(column: &ArrayRef, field: &Field) -> DFResult<ArrayRef> {
    match Column::new(column, field) {
        Column::Float(a) => Ok(Arc::new(a.unary::<_, Float64Type>(|f| {
            if f.is_nan() {
                f64::NAN
            } else {
                // Turns -0.0 into 0.0.
                f + 0.0
            }
        }))),
        Column::Encoded(a) => {
            let keys = a
                .iter()
                .map(|bytes| {
                    bytes
                        .map(|b| codec::decode(b).map(|v| order_key(&v)))
                        .transpose()
                        .map_err(|e| {
                            crate::typed_error::df_error_with(
                                format!(
                                    "BEST BY: undecodable value in column '{}': {e}",
                                    field.name()
                                ),
                                e,
                            )
                        })
                })
                .collect::<DFResult<LargeBinaryArray>>()?;
            Ok(Arc::new(keys))
        }
        cells @ Column::Other(..) if column.data_type().is_nested() || is_interval(column) => {
            let keys = (0..column.len())
                .map(|row| {
                    (!cells.is_null(row))
                        .then(|| cells.value(row).map(|v| order_key(&v)))
                        .transpose()
                })
                .collect::<DFResult<LargeBinaryArray>>()?;
            Ok(Arc::new(keys))
        }
        _ => Ok(Arc::clone(column)),
    }
}

/// Whether `column` holds temporal intervals, whose bytes have no order.
fn is_interval(column: &ArrayRef) -> bool {
    matches!(column.data_type(), ArrowDataType::FixedSizeBinary(_))
}

/// `column` in a form whose Arrow order is the order of spellings among
/// equivalent values; `None` when they have only one.
///
/// # Errors
///
/// When a cell cannot be read.
pub(crate) fn spelling_column(column: &ArrayRef, field: &Field) -> DFResult<Option<ArrayRef>> {
    let cells = Column::new(column, field);
    Ok(match &cells {
        Column::Float(a) => Some(Arc::new(BooleanArray::from_unary(a, f64::is_sign_negative))),
        Column::Encoded(_) => Some(Arc::clone(column)),
        Column::Other(a, _) if a.data_type().is_nested() => Some(Arc::new(
            (0..column.len())
                .map(|row| cells.value(row).map(|v| Some(codec::encode(&v))))
                .collect::<DFResult<LargeBinaryArray>>()?,
        )),
        _ => None,
    })
}

#[cfg(test)]
mod tests;
