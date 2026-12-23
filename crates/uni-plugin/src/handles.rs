// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Interned values are made whole where they leave a plan.
//!
//! Inside a plan a large list travels as a short reference into the running
//! query's memory (`uni_common::cypher_value_codec::handle`). It means nothing
//! to a plugin, to a caller or to the plan around a sub-plan, so an array that
//! crosses one of those boundaries has its references replaced by the values.

// Rust guideline compliant

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, LargeBinaryArray, make_array};
use arrow_schema::DataType;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use uni_common::cypher_value_codec::{is_handle, materialize};

/// Replace every interned-value reference in `array`, at any nesting.
///
/// Returns `None` when there is none, so the caller keeps its own array.
/// References hide in a list or a struct too: `{a: collect(x)}` is a struct
/// whose child column holds one.
///
/// # Errors
///
/// If a reference can no longer be resolved, which means the query scope that
/// owned the value ended early.
pub fn materialize_array(array: &ArrayRef) -> DFResult<Option<ArrayRef>> {
    if let Some(blobs) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        if !blobs.iter().flatten().any(is_handle) {
            return Ok(None);
        }
        let whole = blobs
            .iter()
            .map(|blob| {
                blob.map(materialize)
                    .transpose()
                    .map_err(|e| DataFusionError::External(Box::new(e)))
            })
            .collect::<DFResult<LargeBinaryArray>>()?;
        return Ok(Some(Arc::new(whole)));
    }
    if !holds_blobs(array.data_type()) {
        return Ok(None);
    }
    let data = array.to_data();
    let mut replaced = false;
    let children = data
        .child_data()
        .iter()
        .map(|child| {
            let child = make_array(child.clone());
            let whole = materialize_array(&child)?;
            replaced |= whole.is_some();
            Ok(whole.unwrap_or(child).to_data())
        })
        .collect::<DFResult<Vec<_>>>()?;
    if !replaced {
        return Ok(None);
    }
    Ok(Some(make_array(
        data.into_builder().child_data(children).build()?,
    )))
}

/// [`materialize_array`] for an argument, which may be a scalar.
///
/// # Errors
///
/// As [`materialize_array`].
pub fn materialize_columnar(value: ColumnarValue) -> DFResult<ColumnarValue> {
    match value {
        ColumnarValue::Array(array) => {
            let whole = materialize_array(&array)?;
            Ok(ColumnarValue::Array(whole.unwrap_or(array)))
        }
        ColumnarValue::Scalar(scalar) => {
            if !holds_blobs(&scalar.data_type()) {
                return Ok(ColumnarValue::Scalar(scalar));
            }
            let whole = materialize_array(&scalar.to_array_of_size(1)?)?;
            Ok(ColumnarValue::Scalar(match whole {
                Some(array) => ScalarValue::try_from_array(&array, 0)?,
                None => scalar,
            }))
        }
    }
}

/// Whether a value of type `t` can contain a `LargeBinary` cell.
fn holds_blobs(t: &DataType) -> bool {
    match t {
        DataType::LargeBinary => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => holds_blobs(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| holds_blobs(f.data_type())),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ListArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use arrow_schema::Field;
    use uni_common::Value;
    use uni_common::cypher_value_codec::handle::HandleScope;
    use uni_common::cypher_value_codec::{decode, encode, encode_handle};

    fn blobs(values: &[Option<Vec<u8>>]) -> ArrayRef {
        Arc::new(LargeBinaryArray::from_iter(values.iter().cloned()))
    }

    /// Every blob of `array`, at any depth, decoded after the scope is gone.
    fn values(array: &ArrayRef) -> Vec<Value> {
        if let Some(b) = array.as_any().downcast_ref::<LargeBinaryArray>() {
            return b.iter().flatten().map(|b| decode(b).unwrap()).collect();
        }
        array
            .to_data()
            .child_data()
            .iter()
            .flat_map(|c| values(&make_array(c.clone())))
            .collect()
    }

    #[test]
    fn references_are_replaced_at_every_nesting() {
        let list = Value::List((0..9).map(Value::Int).collect());
        let field = |name: &str| Arc::new(Field::new(name, DataType::LargeBinary, true));
        let whole: Vec<ArrayRef> = {
            let scope = HandleScope::new();
            let handle = encode_handle(scope.register(Arc::new(list.clone())));
            let flat = blobs(&[Some(handle), None, Some(encode(&Value::Int(1)))]);
            let nested: ArrayRef = Arc::new(ListArray::new(
                field("item"),
                OffsetBuffer::new(vec![0, 1, 3].into()),
                Arc::clone(&flat),
                None,
            ));
            let entity: ArrayRef =
                Arc::new(StructArray::from(vec![(field("a"), Arc::clone(&flat))]));
            [flat, nested, entity]
                .iter()
                .map(|a| {
                    let out = materialize_array(a).unwrap().expect("holds a reference");
                    assert_eq!(out.data_type(), a.data_type());
                    assert_eq!(out.len(), a.len());
                    out
                })
                .collect()
        };
        for array in &whole {
            assert_eq!(values(array), vec![list.clone(), Value::Int(1)]);
        }
    }

    #[test]
    fn an_array_without_references_is_kept() {
        let plain = blobs(&[Some(encode(&Value::Int(1))), Some(vec![15; 40])]);
        assert!(materialize_array(&plain).unwrap().is_none());
    }

    #[test]
    fn a_dead_reference_is_an_error() {
        let dead = {
            let scope = HandleScope::new();
            encode_handle(scope.register(Arc::new(Value::Int(1))))
        };
        let scalar = ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(dead)));
        assert!(materialize_columnar(scalar).is_err());
    }
}
