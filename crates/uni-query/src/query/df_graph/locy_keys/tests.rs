// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which rows are one fact, and which spelling of it is shown.

// Rust guideline compliant

use arrow_array::Int64Array;
use arrow_schema::Schema;
use uni_common::TemporalValue;

use super::*;

fn encoded(values: &[Value]) -> ArrayRef {
    Arc::new(LargeBinaryArray::from_iter(
        values.iter().map(|v| Some(codec::encode(v))),
    ))
}

fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| Field::new(format!("c{i}"), c.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("batch")
}

fn floats(values: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(values.to_vec()))
}

/// Every value of a one-column relation, in order.
fn values(batches: &[RecordBatch]) -> Vec<Value> {
    batches
        .iter()
        .flat_map(|b| {
            let column = Column::new(b.column(0), b.schema_ref().field(0));
            (0..b.num_rows())
                .map(move |row| column.value(row).expect("value"))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn list(items: Vec<Value>) -> Value {
    Value::List(items)
}

#[test]
fn a_value_has_one_key_in_every_column_type() {
    let key = |column: ArrayRef| KeyColumns::all(&batch(vec![column])).key(0).expect("key");
    let one = key(Arc::new(Int64Array::from(vec![1])));
    assert_eq!(one, key(floats(&[1.0])));
    assert_eq!(one, key(encoded(&[Value::Int(1)])));
    assert_eq!(one, key(encoded(&[Value::Float(1.0)])));
    let text = key(Arc::new(StringArray::from(vec!["1"])));
    assert_eq!(text, key(Arc::new(LargeStringArray::from(vec!["1"]))));
    assert_eq!(text, key(encoded(&[Value::from("1")])));
    // Neither text nor a node is the number.
    assert_ne!(one, text);
    assert_ne!(one, key(Arc::new(UInt64Array::from(vec![1]))));
}

#[test]
fn a_row_with_a_null_or_nan_equals_nothing() {
    let rows = batch(vec![encoded(&[
        Value::Int(1),
        Value::Null,
        Value::Float(f64::NAN),
        list(vec![Value::Null]),
    ])]);
    let keys = KeyColumns::all(&rows);
    let equal: Vec<bool> = (0..4)
        .map(|row| keys.push(row, &mut Vec::new()).expect("key"))
        .collect();
    assert_eq!(equal, [true, false, false, false]);
}

/// The spelling shown is the same whatever the order of the rows, and however
/// they are split into batches.
#[test]
fn the_shown_spelling_does_not_depend_on_row_order() {
    let zoned = |offset: i32| {
        Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch: 0,
            offset_seconds: offset,
            timezone_name: None,
        })
    };
    for (least, greatest) in [
        (Value::Int(1), Value::Float(1.0)),
        (Value::Float(0.0), Value::Float(-0.0)),
        (Value::Int(0), Value::Float(-0.0)),
        (
            list(vec![Value::Int(1), Value::Float(2.0)]),
            list(vec![Value::Float(1.0), Value::Int(2)]),
        ),
        (zoned(0), zoned(3600)),
    ] {
        let (least_text, greatest_text) = (format!("{least:?}"), format!("{greatest:?}"));
        for order in [[&least, &greatest], [&greatest, &least]] {
            let together = batch(vec![encoded(&[order[0].clone(), order[1].clone()])]);
            let apart: Vec<RecordBatch> = order
                .iter()
                .map(|v| batch(vec![encoded(&[(*v).clone()])]))
                .collect();
            for candidates in [vec![together.clone()], apart] {
                let facts = values(&SeenFacts::exact().admit(&candidates).expect("admit"));
                assert_eq!(facts.len(), 1, "{least_text} and {greatest_text}");
                assert_eq!(format!("{:?}", facts[0]), least_text);
            }
            let groups = RowGroups::new(&KeyColumns::all(&together), 2).expect("groups");
            assert_eq!(groups.rows, [[0, 1]]);
            let shown = values(&[together.slice(groups.shown[0] as usize, 1)]);
            assert_eq!(format!("{:?}", shown[0]), least_text);
        }
    }
}

#[test]
fn a_fact_keeps_the_spelling_of_its_first_round() {
    let mut facts = SeenFacts::settled();
    let first = facts.admit(&[batch(vec![floats(&[1.0])])]).expect("admit");
    assert_eq!(values(&first), [Value::Float(1.0)]);
    let again = facts
        .admit(&[batch(vec![encoded(&[Value::Int(1)])])])
        .expect("admit");
    assert!(again.is_empty());
}

#[test]
fn only_a_fixpoint_rounds() {
    let near = batch(vec![floats(&[1e-13, 2e-13, 0.1 + 0.2, 0.3])]);
    let count = |mut facts: SeenFacts| {
        values(&facts.admit(std::slice::from_ref(&near)).expect("admit")).len()
    };
    assert_eq!(count(SeenFacts::exact()), 4);
    assert_eq!(count(SeenFacts::settled()), 2);
    // Inside a value too.
    let nested = batch(vec![encoded(&[
        list(vec![Value::Float(0.1 + 0.2)]),
        list(vec![Value::Float(0.3)]),
    ])]);
    let mut settled = SeenFacts::settled();
    assert_eq!(values(&settled.admit(&[nested]).expect("admit")).len(), 1);
}

/// Rounding neither overflows a large float into infinity nor parts it from
/// the equal integer.
#[test]
fn rounding_leaves_large_numbers_alone() {
    for f in [8192.0, 1e15 + 0.125, 9_007_199_254_740_993.0, 1e300, -1e300] {
        assert_eq!(settle(f).to_ne_bytes(), f.to_ne_bytes(), "{f}");
    }
    for i in [0, 1, 7, 4095, 8191] {
        assert_eq!(settle(i as f64), i as f64);
    }
    assert!(settle(f64::NAN).is_nan());
    assert_eq!(settle(f64::INFINITY), f64::INFINITY);
}

#[test]
fn equivalent_values_tie_in_the_order_column() {
    let field = |c: &ArrayRef| Field::new("c", c.data_type().clone(), true);
    let zeros = floats(&[0.0, -0.0, f64::NAN, -f64::NAN]);
    let ordered = order_column(&zeros, &field(&zeros)).expect("order");
    let ordered = ordered.as_primitive::<Float64Type>();
    let bits: Vec<_> = ordered.values().iter().map(|f| f.to_ne_bytes()).collect();
    assert_eq!(bits[0], bits[1]);
    assert_eq!(bits[2], bits[3]);
    let ones = encoded(&[Value::Int(1), Value::Float(1.0), Value::Float(1.5)]);
    let ordered = order_column(&ones, &field(&ones)).expect("order");
    let ordered = ordered.as_binary::<i64>();
    assert_eq!(ordered.value(0), ordered.value(1));
    assert!(ordered.value(1) < ordered.value(2));
}
