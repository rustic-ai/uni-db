// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The output of a guest algorithm, the same for every loader.
//!
//! What an algorithm declares in `yields` decides which of two shapes it has:
//!
//! - **Per vertex**: every column is `int` or `float`. The guest emits each
//!   column as a map over the projection's vertices, and there is one row per
//!   vertex, with the host's `nodeId` column if it is declared.
//! - **Record**: every column is `string`. The guest returns the values, and
//!   there is exactly one row per call, whatever the size of the projection.
//!   One column is returned as a string or as a map; several, as a map keyed
//!   by their names.
//!
//! The two do not mix: a declaration of both is refused when the plugin is
//! loaded ([`declared_fields`]), and a record algorithm that emits is refused
//! when it does.
//
// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, SchemaRef};
use uni_algo::algo::GraphProjection;
use uni_plugin::errors::FnError;

use super::error;
use super::session::AlgoSession;
use super::{HOST_NODE_ID_COLUMN, algorithm_yield_datatype};

/// What a guest algorithm's function returned, in no loader's own types.
///
/// Read only for a record algorithm; a per-vertex algorithm emits its output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Returned {
    /// A string: the value of the one declared column.
    Text(String),
    /// A map from column to value.
    Fields(Vec<(String, ReturnedField)>),
    /// Anything else, by the name of its type.
    Other(String),
}

/// One value of a map a record algorithm returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReturnedField {
    /// A string.
    Text(String),
    /// Anything else, null included, by the name of its type.
    Other(String),
}

impl Returned {
    /// Bytes of the strings returned, names included, for the output limit of
    /// a loader that has not counted them yet.
    #[must_use]
    pub fn text_bytes(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Fields(fields) => fields
                .iter()
                .map(|(name, value)| {
                    name.len()
                        + match value {
                            ReturnedField::Text(text) => text.len(),
                            ReturnedField::Other(_) => 0,
                        }
                })
                .sum(),
            Self::Other(_) => 0,
        }
    }

    /// Reads the bytes a compiled guest returned.
    ///
    /// They are JSON: a string, or an object of strings.
    ///
    /// # Errors
    ///
    /// Returns `0x869` for bytes that are no JSON.
    pub fn from_json(bytes: &[u8]) -> Result<Self, FnError> {
        use serde_json::Value;
        let value: Value = serde_json::from_slice(bytes).map_err(|e| {
            error::emit_schema_mismatch(format!(
                "a record algorithm returns its record as JSON, a string or an object of \
                 strings: {e}"
            ))
        })?;
        let type_name = |v: &Value| {
            match v {
                Value::Null => "null",
                Value::Bool(_) => "a boolean",
                Value::Number(_) => "a number",
                Value::String(_) => "a string",
                Value::Array(_) => "an array",
                Value::Object(_) => "an object",
            }
            .to_owned()
        };
        Ok(match value {
            Value::String(text) => Self::Text(text),
            Value::Object(fields) => Self::Fields(
                fields
                    .into_iter()
                    .map(|(name, value)| {
                        let value = match value {
                            Value::String(text) => ReturnedField::Text(text),
                            other => ReturnedField::Other(type_name(&other)),
                        };
                        (name, value)
                    })
                    .collect(),
            ),
            other => Self::Other(type_name(&other)),
        })
    }
}

/// The output columns of an algorithm that declares `yields`.
///
/// Each item is the column's name and its type token.
///
/// # Errors
///
/// Returns what is wrong with the declaration, for the loader to put its own
/// error around: an unknown type, a name declared twice, a `nodeId` that is
/// not an `int`, or strings beside per-vertex columns.
pub fn declared_fields(yields: &[(String, &str)]) -> Result<Vec<Field>, String> {
    let mut fields: Vec<Field> = Vec::with_capacity(yields.len());
    for (name, token) in yields {
        let data_type = algorithm_yield_datatype(token).ok_or_else(|| {
            format!(
                "yield `{name}` has the type `{token}`, which an algorithm cannot output; \
                 yields must be int or float (one row per vertex), or all string (one row \
                 per call)"
            )
        })?;
        if name == HOST_NODE_ID_COLUMN && data_type != DataType::Int64 {
            return Err(format!(
                "yield `{HOST_NODE_ID_COLUMN}` has the type `{token}`; it is the vertex id the \
                 host fills in, an int"
            ));
        }
        if fields.iter().any(|f| f.name() == name) {
            return Err(format!("yield `{name}` is declared twice"));
        }
        fields.push(Field::new(name, data_type, false));
    }
    let text = fields
        .iter()
        .filter(|f| *f.data_type() == DataType::Utf8)
        .count();
    if text != 0 && text != fields.len() {
        let list: Vec<String> = yields
            .iter()
            .map(|(name, token)| format!("{name}:{token}"))
            .collect();
        return Err(format!(
            "mixed record and vertex output: [{}]; yields must be int or float (one row per \
             vertex), or all string (one row per call)",
            list.join(", ")
        ));
    }
    Ok(fields)
}

/// Whether an algorithm with these output columns returns one record per call.
#[must_use]
pub fn is_record(fields: &[Field]) -> bool {
    !fields.is_empty() && fields.iter().all(|f| *f.data_type() == DataType::Utf8)
}

/// The output of a guest that has finished, as the one batch it yields.
///
/// `returned` reads what the guest's function returned. It is called for a
/// record algorithm only, so a per-vertex guest may return anything, as before.
///
/// # Errors
///
/// Returns `0x869` when the output is not the declared one: a column missing,
/// not declared, null or of another type. Returns `0x864` for a record larger
/// than what is left of the session's memory.
pub fn finish(
    session: &mut AlgoSession,
    schema: &SchemaRef,
    graph: &GraphProjection,
    returned: impl FnOnce() -> Result<Returned, FnError>,
) -> Result<RecordBatch, FnError> {
    if is_record_schema(schema) {
        return record_batch(session, schema, returned()?);
    }
    vertex_batch(schema, graph, &session.finish_emitted()?)
}

/// Bytes a per-vertex guest emitted into `batch`, for its output limit.
///
/// Every emitted value takes eight bytes. The `nodeId` column is the host's.
/// None for a record: a loader measures that as the value the guest returned.
#[must_use]
pub fn emitted_bytes(batch: &RecordBatch) -> usize {
    let schema = batch.schema_ref();
    if is_record_schema(schema) {
        return 0;
    }
    let emitted = schema
        .fields()
        .iter()
        .filter(|f| f.name() != HOST_NODE_ID_COLUMN)
        .count();
    emitted * batch.num_rows() * size_of::<f64>()
}

fn is_record_schema(schema: &SchemaRef) -> bool {
    !schema.fields().is_empty()
        && schema
            .fields()
            .iter()
            .all(|f| *f.data_type() == DataType::Utf8)
}

/// The one row of a record algorithm.
fn record_batch(
    session: &mut AlgoSession,
    schema: &SchemaRef,
    returned: Returned,
) -> Result<RecordBatch, FnError> {
    let names = || {
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        names.join(", ")
    };
    let mut given = match returned {
        Returned::Text(text) if schema.fields().len() == 1 => {
            vec![(schema.field(0).name().clone(), ReturnedField::Text(text))]
        }
        Returned::Fields(fields) => fields,
        Returned::Text(_) => {
            return Err(error::emit_schema_mismatch(format!(
                "the algorithm returned one string for the columns {}; return a map keyed by \
                 their names",
                names()
            )));
        }
        Returned::Other(type_name) => {
            return Err(error::emit_schema_mismatch(format!(
                "the algorithm declares the string columns {} and returned {type_name}; it \
                 returns its record",
                names()
            )));
        }
    };
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let at = given
            .iter()
            .position(|(name, _)| name == field.name())
            .ok_or_else(|| {
                error::emit_schema_mismatch(format!(
                    "the returned record lacks the declared column `{}`",
                    field.name()
                ))
            })?;
        let text = match given.swap_remove(at).1 {
            ReturnedField::Text(text) => text,
            ReturnedField::Other(type_name) => {
                return Err(error::emit_schema_mismatch(format!(
                    "column `{}` is declared a string and is {type_name}",
                    field.name()
                )));
            }
        };
        session.reserve_record(text.len())?;
        columns.push(Arc::new(StringArray::from(vec![text])));
    }
    if let Some((name, _)) = given.first() {
        return Err(error::emit_schema_mismatch(format!(
            "the returned record has `{name}`, which is not a declared column"
        )));
    }
    into_batch(schema, columns)
}

/// One row per vertex of `graph`, from the emitted columns and the vertex ids.
fn vertex_batch(
    schema: &SchemaRef,
    graph: &GraphProjection,
    emitted: &[(String, Vec<f64>)],
) -> Result<RecordBatch, FnError> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if field.name() == HOST_NODE_ID_COLUMN {
            #[expect(
                clippy::cast_possible_wrap,
                reason = "vids fit i64 in practice; Cypher integers are i64"
            )]
            let ids: Vec<i64> = (0..graph.vertex_count() as u32)
                .map(|slot| graph.to_vid(slot).as_u64() as i64)
                .collect();
            columns.push(Arc::new(Int64Array::from(ids)));
            continue;
        }
        let (_, values) = emitted
            .iter()
            .find(|(name, _)| name == field.name())
            .ok_or_else(|| {
                error::emit_schema_mismatch(format!(
                    "guest did not emit declared column `{}`",
                    field.name()
                ))
            })?;
        match field.data_type() {
            DataType::Float64 => columns.push(Arc::new(Float64Array::from(values.clone()))),
            #[expect(
                clippy::cast_possible_truncation,
                reason = "int columns hold whole f64 values"
            )]
            DataType::Int64 => {
                let ints: Vec<i64> = values.iter().map(|&v| v as i64).collect();
                columns.push(Arc::new(Int64Array::from(ints)));
            }
            other => {
                return Err(error::shape_mismatch(format!(
                    "unsupported emit column type {other:?} for `{}`",
                    field.name()
                )));
            }
        }
    }
    into_batch(schema, columns)
}

fn into_batch(schema: &SchemaRef, columns: Vec<ArrayRef>) -> Result<RecordBatch, FnError> {
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|e| FnError::new(0x15, format!("algorithm output: {e}")))
}

#[cfg(test)]
mod tests {
    use super::super::{Arena, WorkBudget};
    use super::*;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_schema::Schema;

    fn session(bytes: usize) -> AlgoSession {
        AlgoSession::new(1, WorkBudget::new(1_000), Arena::new(bytes, 16))
    }

    fn schema(names: &[&str]) -> SchemaRef {
        let fields: Vec<Field> = names
            .iter()
            .map(|n| Field::new(*n, DataType::Utf8, false))
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn text(s: &str) -> ReturnedField {
        ReturnedField::Text(s.to_owned())
    }

    fn declared(yields: &[(&str, &'static str)]) -> Result<Vec<Field>, String> {
        let yields: Vec<(String, &str)> =
            yields.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect();
        declared_fields(&yields)
    }

    #[test]
    fn strings_make_a_record_and_do_not_mix() {
        assert!(is_record(&declared(&[("packet", "string")]).unwrap()));
        assert!(is_record(
            &declared(&[("a", "string"), ("b", "Utf8")]).unwrap()
        ));
        assert!(!is_record(
            &declared(&[("nodeId", "int"), ("a", "float")]).unwrap()
        ));
        assert!(!is_record(&declared(&[]).unwrap()));
        for mixed in [
            &[("nodeId", "int"), ("a", "string")][..],
            &[("a", "float"), ("b", "string")][..],
        ] {
            let err = declared(mixed).unwrap_err();
            assert!(err.contains("mixed record and vertex output"), "{err}");
        }
        assert!(declared(&[("a", "bool")]).unwrap_err().contains("`bool`"));
        assert!(
            declared(&[("a", "int"), ("a", "int")])
                .unwrap_err()
                .contains("twice")
        );
        for token in ["string", "float"] {
            assert!(declared(&[("nodeId", token)]).unwrap_err().contains("int"));
        }
    }

    #[test]
    fn a_record_is_one_row_of_what_was_returned() {
        let value = "é\u{1F600}\\n\n\"";
        for returned in [
            Returned::Text(value.to_owned()),
            Returned::Fields(vec![("packet".to_owned(), text(value))]),
        ] {
            let batch =
                record_batch(&mut session(1 << 10), &schema(&["packet"]), returned).unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.column(0).as_string::<i32>().value(0), value);
        }
        // By name, whatever the order.
        let batch = record_batch(
            &mut session(1 << 10),
            &schema(&["a", "b", "c"]),
            Returned::Fields(vec![
                ("c".to_owned(), text("3")),
                ("a".to_owned(), text("")),
                ("b".to_owned(), text("2")),
            ]),
        )
        .unwrap();
        let row: Vec<&str> = batch
            .columns()
            .iter()
            .map(|c| c.as_string::<i32>().value(0))
            .collect();
        assert_eq!(row, ["", "2", "3"]);
        assert_eq!(batch.column(0).null_count(), 0);
    }

    #[test]
    fn a_record_that_is_not_the_declared_one_is_refused() {
        let null = ReturnedField::Other("null".to_owned());
        for (columns, returned) in [
            (&["a"][..], Returned::Other("a number".to_owned())),
            (&["a", "b"][..], Returned::Text("x".to_owned())),
            (&["a"][..], Returned::Fields(vec![("a".to_owned(), null)])),
            (&["a"][..], Returned::Fields(Vec::new())),
            (
                &["a"][..],
                Returned::Fields(vec![
                    ("a".to_owned(), text("x")),
                    ("b".to_owned(), text("y")),
                ]),
            ),
        ] {
            let shown = format!("{returned:?}");
            let err = record_batch(&mut session(1 << 10), &schema(columns), returned).unwrap_err();
            assert_eq!(err.code, error::EMIT_SCHEMA_MISMATCH, "{shown}: {err}");
        }
    }

    #[test]
    fn a_record_is_charged_to_the_sessions_memory() {
        let record = |a: usize, b: usize| {
            Returned::Fields(vec![
                ("a".to_owned(), text(&"x".repeat(a))),
                ("b".to_owned(), text(&"y".repeat(b))),
            ])
        };
        let columns = schema(&["a", "b"]);
        assert!(record_batch(&mut session(100), &columns, record(60, 40)).is_ok());
        let err = record_batch(&mut session(100), &columns, record(60, 41)).unwrap_err();
        assert_eq!(err.code, error::ARENA_CAP_EXCEEDED);
    }

    #[test]
    fn only_what_a_guest_emitted_counts_as_its_output() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Float64Array::from(vec![0.0, 0.5, 1.0])),
        ];
        let fields = declared(&[("nodeId", "int"), ("a", "float")]).unwrap();
        let batch = into_batch(&Arc::new(Schema::new(fields)), columns).unwrap();
        assert_eq!(emitted_bytes(&batch), 3 * 8);
        let record = record_batch(
            &mut session(100),
            &schema(&["a"]),
            Returned::Text("abc".to_owned()),
        )
        .unwrap();
        assert_eq!(emitted_bytes(&record), 0);
        assert_eq!(Returned::Text("abc".to_owned()).text_bytes(), 3);
        let fields = vec![
            ("a".to_owned(), text("bcd")),
            ("b".to_owned(), ReturnedField::Other("null".to_owned())),
        ];
        assert_eq!(Returned::Fields(fields).text_bytes(), 5);
    }

    #[test]
    fn a_record_algorithm_does_not_emit() {
        use super::super::GraphCompute as _;
        let mut session =
            session(1 << 10).with_declared_output(&[Field::new("packet", DataType::Utf8, false)]);
        let err = session.emit(&[]).unwrap_err();
        assert_eq!(err.code, error::EMIT_SCHEMA_MISMATCH);
    }

    #[test]
    fn compiled_guests_return_json() {
        assert_eq!(
            Returned::from_json(br#""a\n\u00e9""#).unwrap(),
            Returned::Text("a\n\u{e9}".to_owned())
        );
        assert_eq!(
            Returned::from_json(br#"{"a": "x", "b": null}"#).unwrap(),
            Returned::Fields(vec![
                ("a".to_owned(), text("x")),
                ("b".to_owned(), ReturnedField::Other("null".to_owned())),
            ])
        );
        assert_eq!(
            Returned::from_json(b"3").unwrap(),
            Returned::Other("a number".to_owned())
        );
        for bytes in [&b""[..], &b"checkpoint"[..], &b"\"\xff\""[..]] {
            assert_eq!(
                Returned::from_json(bytes).unwrap_err().code,
                error::EMIT_SCHEMA_MISMATCH
            );
        }
    }
}
